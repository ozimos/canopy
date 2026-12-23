(ns mb.harness
  "Open-loop, rate-controlled sustained benchmark harness for the Rama microbatch experiment.
   Strictly separates:
     - append_ack_ms  (durable depot :append-ack or PG outbox commit)
     - applied_vis_ms (independent tracker confirms EXACT (tenant, event_id) materialized)
     - strict_raw_ms  (only for synchronous pg-tx and stream-*-ack)
   Includes bounded in-flight admission control, explicit scheduled/admitted/shed counters,
   5-second time-series buckets with RSS/CPU/loadavg, separate drain measurement,
   SHOW transaction_isolation assertions on all PG reads, and oracle/replay checks."
  (:require [cc.fixture :as fx]
            [cc.oracle :as oracle]
            [cc.pg :as pg]
            [clojure.string :as str]
            [mb.client :as mc]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs])
  (:import [java.io File]
           [java.util ArrayList Collections HashSet]
           [java.util.concurrent ConcurrentHashMap ConcurrentLinkedQueue CountDownLatch Executors Future Semaphore TimeUnit]
           [java.util.concurrent.locks LockSupport]))

(def tracker-poll-ms 25)
(def bucket-seconds 5)
(def max-drain-ms 60000)

(defn- now-ns [] (System/nanoTime))
(defn- ms-between [t0 t1] (/ (double (- (long t1) (long t0))) 1e6))
(defn- ms-since [t0] (ms-between t0 (now-ns)))
(defn- r3 [x] (/ (Math/round (* (double x) 1000.0)) 1000.0))
(defn- r2 [x] (/ (Math/round (* (double x) 100.0)) 100.0))

(defn- read-loadavg []
  (try (str/trim (slurp "/proc/loadavg")) (catch Throwable _ "unavailable")))

(defn- loadavg-1m []
  (try (Double/parseDouble (first (str/split (read-loadavg) #"\s+")))
       (catch Throwable _ -1.0)))

(defn- read-cpu-totals []
  (try
    (let [line (first (str/split-lines (slurp "/proc/stat")))
          parts (mapv #(Long/parseLong %) (rest (str/split (str/trim line) #"\s+")))
          idle (+ (nth parts 3 0) (nth parts 4 0))
          total (reduce + 0 parts)]
      [idle total])
    (catch Throwable _ [0 0])))

(defn- cpu-pct-since [[i0 t0] [i1 t1]]
  (let [dt (- t1 t0)
        di (- i1 i0)]
    (if (pos? dt)
      (r2 (* 100.0 (/ (double (- dt di)) (double dt))))
      0.0)))

(defn- target-rss-mb
  "Sums RSS (MiB) across processes belonging to the isolated PG or Rama instance."
  [mode]
  (try
    (let [pg? (str/starts-with? mode "pg-")
          script (if pg?
                   "if [ -f /tmp/canopy-cc-run/pg-data/postmaster.pid ]; then P=$(head -n 1 /tmp/canopy-cc-run/pg-data/postmaster.pid); ps -eo pid,ppid,rss --no-headers | awk -v p=\"$P\" '$1==p || $2==p {s+=$3} END {print s+0}'; else echo 0; fi"
                   "ps -eo rss,args --no-headers | awk '/\\/tmp\\/canopy-cc-run\\/rama-/ && !/awk/ {s+=$1} END {print s+0}'")
          pb (ProcessBuilder. ^"[Ljava.lang.String;" (into-array String ["sh" "-c" script]))
          proc (.start pb)
          out (str/trim (slurp (.getInputStream proc)))
          _ (.waitFor proc)
          kb (Double/parseDouble (if (str/blank? out) "0" out))]
      (r2 (/ kb 1024.0)))
    (catch Throwable _ 0.0)))

(defn- stats-ms [xs]
  (if (empty? xs)
    {:n 0 :p50 0.0 :p95 0.0 :p99 0.0 :mean 0.0 :max 0.0}
    (let [s (vec (sort xs))
          n (count s)
          pct (fn [p] (double (nth s (min (dec n) (max 0 (dec (long (Math/ceil (* p n)))))))))
          sum (double (reduce + 0.0 s))]
      {:n n
       :p50  (r3 (pct 0.50))
       :p95  (r3 (pct 0.95))
       :p99  (r3 (pct 0.99))
       :mean (r3 (/ sum n))
       :max  (r3 (double (peek s)))})))

(defn- check-dashboard-invariants [dash]
  (let [sum (:tenant_summary dash)]
    (cond
      (nil? sum) true
      (not= (long (:over_budget_units sum)) (count (:budget_alerts dash))) false
      (not= (long (:restructure_alerts sum)) (count (:restructure_alerts dash))) false
      (neg? (long (:headcount sum))) false
      (neg? (long (:base_12m_cost sum))) false
      :else true)))

(defn- check-extended-dashboard-invariants [dash]
  (let [sum (:tenant_summary dash)
        root (:root_intelligence dash)]
    (cond
      (nil? sum) true
      (not (check-dashboard-invariants dash)) false
      (nil? root) false
      (not= (long (:headcount sum)) (long (:headcount root))) false
      (not= (long (:openings sum)) (long (:openings root))) false
      (not= (long (:base_12m_cost sum)) (long (:base_12m_cost root))) false
      (not= (long (:annual_budget sum)) (long (:annual_budget root))) false
      :else true)))

(defn- check-snapshot-invariants! [mode tenant expected-ver snap]
  (when (not= (long expected-ver) (long (:version snap)))
    (throw (ex-info "Snapshot version mismatch"
                    {:mode mode :tenant tenant :expected expected-ver :actual (:version snap)})))
  (let [sum (:tenant_summary snap)
        intel (:unit_intelligence snap)
        root (get intel "u-root")
        divs [(get intel "u-eng") (get intel "u-gtm") (get intel "u-ops")]]
    (when-not (= (long (:over_budget_units sum)) (count (:budget_alerts snap)))
      (throw (ex-info "Budget alert count mismatch" {:mode mode :tenant tenant})))
    (when-not (= (long (:restructure_alerts sum)) (count (:restructure_alerts snap)))
      (throw (ex-info "Restructure alert count mismatch" {:mode mode :tenant tenant})))
    (when-not (= (long (:headcount root)) (long (:headcount sum)))
      (throw (ex-info "Root headcount mismatch" {:mode mode :tenant tenant})))
    (when (> (reduce + (map #(long (:headcount %)) divs)) (long (:headcount root)))
      (throw (ex-info "Division headcounts exceed root" {:mode mode :tenant tenant})))
    (doseq [[uid u] intel]
      (when-not (= (long (:headcount u)) (reduce + (map long (:comp_bins u))))
        (throw (ex-info "Comp histogram sum != headcount" {:mode mode :tenant tenant :unit uid}))))))

(defn- pg-applied-ids-batch [db tenant event-ids]
  (if (empty? event-ids)
    []
    (jdbc/with-transaction [tx db {:read-only true :isolation :repeatable-read}]
      (let [iso (:transaction_isolation (jdbc/execute-one! tx ["show transaction_isolation"]
                                                           {:builder-fn rs/as-unqualified-lower-maps}))]
        (when-not (= "repeatable read" (str iso))
          (throw (ex-info "Unexpected isolation in tracker" {:actual iso})))
        (let [arr (.createArrayOf ^java.sql.Connection tx "text" (into-array String event-ids))]
          (try
            (mapv :event_id
                  (jdbc/execute! tx ["select event_id from event_log where tenant_id=? and event_id = any(?)"
                                     tenant arr]
                                 {:builder-fn rs/as-unqualified-lower-maps}))
            (finally (.free arr))))))))

(defn- parse-mode [mode]
  (case mode
    "pg-tx"              {:engine :pg :strict? true  :async? false}
    "pg-async"           {:engine :pg :strict? false :async? true}
    "mb-13p-default"     {:engine :rama :kind "mb-13p"      :strict? false :async? true}
    "mb-13p-tuned"       {:engine :rama :kind "mb-13p"      :strict? false :async? true}
    "mb-cons-default"    {:engine :rama :kind "mb-cons"     :strict? false :async? true}
    "mb-cons-tuned"      {:engine :rama :kind "mb-cons"     :strict? false :async? true}
    "mb-cons-batch"      {:engine :rama :kind "mb-cons"     :strict? false :async? true}
    "stream-13p-ack"     {:engine :rama :kind "stream-13p"  :strict? true  :async? false}
    "stream-13p-append"  {:engine :rama :kind "stream-13p"  :strict? false :async? true}
    "stream-cons-ack"    {:engine :rama :kind "stream-cons" :strict? true  :async? false}
    "stream-cons-append" {:engine :rama :kind "stream-cons" :strict? false :async? true}
    (throw (ex-info "Unknown mode" {:mode mode}))))

(defn- drain-outbox-shard!
  "Drains outbox rows owned by worker-id via hash(tenant_id) mod n_workers.
   Guarantees strict per-tenant FIFO order and zero cross-worker tenant deadlocks."
  [db worker-id n-workers batch-size]
  (if (<= n-workers 1)
    (pg/drain-outbox-once! db batch-size)
    (jdbc/with-transaction [tx db]
      (let [rows (jdbc/execute! tx
                                ["select seq, payload from outbox
                                  where mod(abs(hashtext(tenant_id)), ?) = ?
                                  order by seq limit ? for update skip locked"
                                 (int n-workers) (int worker-id) (int batch-size)]
                                {:builder-fn rs/as-unqualified-lower-maps})]
        (doseq [r rows]
          (jdbc/execute-one! tx ["select cc_apply_event(?)" (:payload r)])
          (jdbc/execute! tx ["delete from outbox where seq=?" (:seq r)]))
        (count rows)))))

(defn- start-pg-workers! [db n-workers batch-size idle-ms]
  (let [running (atom true)
        errors (Collections/synchronizedList (ArrayList.))
        futs (mapv (fn [wid]
                     (future
                       (while @running
                         (try
                           (let [n (drain-outbox-shard! db wid n-workers batch-size)]
                             (when (zero? n)
                               (Thread/sleep (long idle-ms))))
                           (catch Throwable t
                             (.add errors (str (.getMessage t)))
                             (Thread/sleep 10))))))
                   (range n-workers))]
    {:stop! (fn []
              (reset! running false)
              (doseq [f futs] (deref f 15000 nil)))
     :errors errors}))

(defn- eval-tiers
  "Evaluates predeclared PROTOCOL.md freshness tiers."
  [{:keys [offered_rate scheduled admitted shed write_errors read_errors
           missing_after_drain torn_reads extended_torn_reads applied_vis_ms
           read_ms strict? backlog_runaway?]}]
  (let [admit-ok? (and (pos? scheduled) (>= (/ (double admitted) (double scheduled)) 0.99))
        safe-ok? (and (zero? write_errors) (zero? read_errors)
                      (zero? missing_after_drain)
                      (zero? torn_reads) (zero? extended_torn_reads)
                      (not backlog_runaway?)
                      admit-ok?)
        ap95 (double (:p95 applied_vis_ms))
        rp95 (double (:p95 read_ms))]
    {:strict_interactive      (and safe-ok? strict? (<= ap95 50.0) (<= rp95 10.0))
     :interactive_dashboard   (and safe-ok? (<= ap95 500.0) (<= rp95 50.0))
     :near_realtime_analytics (and safe-ok? (<= ap95 5000.0) (<= rp95 100.0))
     :gates {:admit_ratio_ok admit-ok?
             :zero_errors (and (zero? write_errors) (zero? read_errors))
             :zero_missing (zero? missing_after_drain)
             :zero_torn (and (zero? torn_reads) (zero? extended_torn_reads))
             :backlog_stable (not backlog_runaway?)}}))

(defn- backlog-runaway? [buckets offered-rate]
  (if (< (count buckets) 4)
    false
    (let [tail (take-last 4 buckets)
          bls (mapv :backlog tail)
          cap (max 50.0 (* 2.0 (double offered-rate)))
          final-bl (double (last bls))
          strictly-growing? (and (> (nth bls 1) (* 1.2 (max 1.0 (nth bls 0))))
                                 (> (nth bls 2) (* 1.2 (max 1.0 (nth bls 1))))
                                 (> (nth bls 3) (* 1.2 (max 1.0 (nth bls 2)))))]
      (or (> final-bl cap) strictly-growing?))))

(defn run-benchmark!
  "Executes one open-loop rate-controlled sustained run."
  [{:keys [mode traffic rate warmup-s steady-s max-in-flight pg-workers pg-batch-size seed run-label]
    :or {traffic "dist-16" rate 40.0 warmup-s 10 steady-s 30 max-in-flight 256
         pg-workers 1 pg-batch-size 32 seed 4242}}]
  (let [{:keys [engine kind strict? async?]} (parse-mode mode)
        n-tenants (if (= traffic "hot-1") 1 16)
        n-writers 4
        n-readers 4
        run-tag (or run-label (subs (str (random-uuid)) 0 8))
        ;; Pre-generate plenty of events for warmup + steady + headroom
        max-total-events (long (Math/ceil (* (double rate) (+ warmup-s steady-s 30) 1.15)))
        ev-per-tenant (max 64 (long (Math/ceil (/ (double max-total-events) n-tenants))))
        ds (fx/multi-tenant-dataset n-tenants 48 12 ev-per-tenant seed)
        t-map (into {} (for [t (:tenants ds)] [t (str run-tag "-" t)]))
        tenants (vec (sort (vals t-map)))
        remap (fn [ev]
                (assoc ev
                       :tenant (t-map (:tenant ev))
                       :event_id (str run-tag "-" (:event_id ev))))
        seeds-by-t (into {} (for [t (:tenants ds)] [(t-map t) (mapv remap (get-in ds [:seeds t]))]))
        muts-by-t  (into {} (for [t (:tenants ds)] [(t-map t) (mapv remap (get-in ds [:events t]))]))
        ;; Pre-interleave round-robin across tenants so every writer owns disjoint tenants on dist-16!
        ordered-muts (vec (for [i (range ev-per-tenant)
                                t tenants
                                :let [evs (muts-by-t t)]
                                :when (< i (count evs))]
                            (nth evs i)))
        client (when (= engine :rama) (mc/connect kind {}))
        exec-fn
        (fn [db _]
          (let [write-fn (cond
                           (= mode "pg-tx")    #(pg/apply-event-tx! db %)
                           (= mode "pg-async") #(pg/enqueue-event-async! db %)
                           strict?             #(mc/append-ack! client %)
                           :else               #(mc/append-durable! client %))
                read-opts {:isolation :repeatable-read :expected-isolation "repeatable read"}
                read-fn (if (= engine :pg)
                          #(pg/read-dashboard db % read-opts)
                          #(mc/read-dashboard client %))
                snap-fn (if (= engine :pg)
                          #(pg/read-snapshot db %)
                          #(mc/read-snapshot client %))
                batch-applied-fn (if (= engine :pg)
                                   #(pg-applied-ids-batch db %1 %2)
                                   #(mc/applied-ids client %1 %2))
                pg-worker-handle (when (= mode "pg-async")
                                   (start-pg-workers! db pg-workers pg-batch-size 1))
                eff-opts (when (= engine :rama)
                           (try (mc/effective-options kind {})
                                (catch Throwable t {:error (.getMessage t)})))]
            (try
              ;; 1. Seed all tenants synchronously and confirm 100% applied via event_id coverage!
              (let [seed-pool (Executors/newFixedThreadPool (int (min 8 n-tenants)))
                    futs (doall
                          (for [t tenants]
                            (.submit seed-pool
                                     ^Runnable (fn []
                                                 (doseq [ev (seeds-by-t t)]
                                                   (write-fn ev))))))]
                (try (doseq [^Future f futs] (.get f))
                     (finally (.shutdown seed-pool))))
              (let [seed-deadline (+ (now-ns) (* max-drain-ms 1000000))]
                (doseq [t tenants]
                  (let [needed (set (map :event_id (seeds-by-t t)))]
                    (loop [remaining needed]
                      (when (seq remaining)
                        (when (> (now-ns) seed-deadline)
                          (throw (ex-info "Seed drain timeout" {:tenant t :remaining (count remaining)})))
                        (let [hits (set (batch-applied-fn t (take 128 remaining)))]
                          (if (empty? hits)
                            (do (Thread/sleep 15) (recur remaining))
                            (recur (reduce disj remaining hits)))))))))

              ;; Shared state for open-loop run
              (let [sem (Semaphore. (int max-in-flight))
                    writer-queues (vec (repeatedly n-writers #(ConcurrentLinkedQueue.)))
                    writer-done? (atom false)
                    steady-active? (atom false)
                    stop-readers? (atom false)
                    stop-tracker? (atom false)
                    ;; Track EVERY steady-state admitted event by (tenant -> event_id -> {:admitted-ns :scheduled-ns})
                    pending-by-t (into {} (for [t tenants] [t (ConcurrentHashMap.)]))
                    applied-events (Collections/synchronizedList (ArrayList.))
                    all-admitted-by-t (into {} (for [t tenants] [t (Collections/synchronizedList (ArrayList.))]))
                    seed-count-by-t (into {} (for [t tenants] [t (count (seeds-by-t t))]))
                    ;; Metrics collectors (steady-state window only!)
                    sched-jitter-ms (Collections/synchronizedList (ArrayList.))
                    append-svc-ms   (Collections/synchronizedList (ArrayList.))
                    append-e2e-ms   (Collections/synchronizedList (ArrayList.))
                    applied-vis-ms  (Collections/synchronizedList (ArrayList.))
                    strict-raw-ms   (Collections/synchronizedList (ArrayList.))
                    read-lats-ms    (Collections/synchronizedList (ArrayList.))
                    ;; Counters (steady-state window only!)
                    c-scheduled (atom 0)
                    c-admitted  (atom 0)
                    c-shed      (atom 0)
                    c-append-ok (atom 0)
                    c-applied-ok (atom 0)
                    c-w-errs    (atom 0)
                    c-r-errs    (atom 0)
                    c-r-total   (atom 0)
                    c-pg-iso-ok (atom 0)
                    c-torn      (atom 0)
                    c-ext-torn  (atom 0)
                    ;; Time-series bucket accumulators
                    b-sched (atom 0)
                    b-admit (atom 0)
                    b-shed  (atom 0)
                    b-append (atom 0)
                    b-applied (atom 0)
                    b-append-lats (ConcurrentLinkedQueue.)
                    b-applied-lats (ConcurrentLinkedQueue.)
                    b-read-lats (ConcurrentLinkedQueue.)
                    in-flight-cnt (atom 0)
                    ;; Writer executor (disjoint tenants per writer on dist-16!)
                    w-pool (Executors/newFixedThreadPool n-writers)
                    writer-futs
                    (doall
                     (for [wi (range n-writers)]
                       (.submit w-pool
                                ^Runnable
                                (fn []
                                  (let [^ConcurrentLinkedQueue q (nth writer-queues wi)]
                                    (loop []
                                      (if-let [item (.poll q)]
                                        (let [{:keys [ev scheduled-ns admitted-ns steady?]} item
                                              eid (:event_id ev)
                                              t (:tenant ev)]
                                          (try
                                            (write-fn ev)
                                            (let [ack-ns (now-ns)]
                                              (when steady?
                                                (let [svc (ms-between admitted-ns ack-ns)
                                                      e2e (ms-between scheduled-ns ack-ns)]
                                                  (.add append-svc-ms svc)
                                                  (.add append-e2e-ms e2e)
                                                  (.add b-append-lats svc)
                                                  (swap! c-append-ok inc)
                                                  (swap! b-append inc)
                                                  (when strict?
                                                    (.add strict-raw-ms svc)
                                                    (.add applied-vis-ms svc)
                                                    (.add b-applied-lats svc)
                                                    (swap! c-applied-ok inc)
                                                    (swap! b-applied inc)
                                                    (swap! in-flight-cnt dec)
                                                    (.remove ^ConcurrentHashMap (pending-by-t t) eid)
                                                    (.add applied-events eid)
                                                    (.release sem))))
                                            (when (and (not steady?) strict?)
                                              (.release sem)))
                                            ;; Non-strict (warmup & steady): keep semaphore held and entry
                                            ;; in pending-by-t until independent tracker confirms applied!
                                            (catch Throwable _
                                              (when steady? (swap! c-w-errs inc))
                                              (when-let [mi (.remove ^ConcurrentHashMap (pending-by-t t) eid)]
                                                (when (:steady? mi) (swap! in-flight-cnt dec)))
                                              (.release sem)))
                                          (recur))
                                        (when (not @writer-done?)
                                          (LockSupport/parkNanos 200000)
                                          (recur)))))))))

                    ;; Independent event_id visibility tracker (only needed for async/microbatch!)
                    tracker-fut
                    (when (not strict?)
                      (future
                        (while (not @stop-tracker?)
                          (let [cycle-start (now-ns)]
                            (doseq [t tenants]
                              (let [^ConcurrentHashMap pm (pending-by-t t)]
                                (when (pos? (.size pm))
                                  (let [ids (vec (take 128 (.keySet pm)))]
                                    (try
                                      (let [hits (batch-applied-fn t ids)
                                            hit-ns (now-ns)]
                                        (doseq [eid hits]
                                          (when-let [meta-info (.remove pm eid)]
                                            (when (:steady? meta-info)
                                              (let [vis (ms-between (:admitted-ns meta-info) hit-ns)]
                                                (.add applied-vis-ms vis)
                                                (.add b-applied-lats vis)
                                                (swap! c-applied-ok inc)
                                                (swap! b-applied inc)
                                                (swap! in-flight-cnt dec)
                                                (.add applied-events eid)))
                                            (.release sem))))
                                      (catch Throwable t
                                        (binding [*out* *err*]
                                          (println "TRACKER ERR:" (.getClass t) (.getMessage t)))))))))
                            (let [spent-ms (ms-since cycle-start)
                                  rem-ms (max 1.0 (- (double tracker-poll-ms) spent-ms))]
                              (Thread/sleep (long rem-ms)))))))

                    ;; Continuous 4-reader dashboard checker
                    r-pool (Executors/newFixedThreadPool n-readers)
                    reader-futs
                    (doall
                     (for [ri (range n-readers)]
                       (.submit r-pool
                                ^Runnable
                                (fn []
                                  (loop [idx ri]
                                    (when (not @stop-readers?)
                                      (let [t (nth tenants (mod idx n-tenants))
                                            t0 (now-ns)]
                                        (try
                                          (let [dash (read-fn t)
                                                dt (ms-since t0)]
                                            (when @steady-active?
                                              (swap! c-r-total inc)
                                              (when (= engine :pg) (swap! c-pg-iso-ok inc))
                                              (.add read-lats-ms dt)
                                              (.add b-read-lats dt)
                                              (when-not (check-dashboard-invariants dash)
                                                (swap! c-torn inc))
                                              (when-not (check-extended-dashboard-invariants dash)
                                                (swap! c-ext-torn inc))))
                                          (catch Throwable _
                                            (when @steady-active? (swap! c-r-errs inc)))))
                                      (Thread/sleep 2)
                                      (recur (inc idx))))))))

                    ;; Resource & time-series sampler (every 5s during steady state)
                    buckets (Collections/synchronizedList (ArrayList.))
                    sampler-stop? (atom false)
                    sampler-fut
                    (future
                      (while (not @steady-active?)
                        (Thread/sleep 50))
                      (let [t-zero (now-ns)
                            prev-cpu (atom (read-cpu-totals))]
                        (while (not @sampler-stop?)
                          (Thread/sleep (* bucket-seconds 1000))
                          (let [now-cpu (read-cpu-totals)
                                cpu (cpu-pct-since @prev-cpu now-cpu)
                                _ (reset! prev-cpu now-cpu)
                                ap-l (loop [acc []] (if-let [x (.poll b-append-lats)] (recur (conj acc x)) acc))
                                av-l (loop [acc []] (if-let [x (.poll b-applied-lats)] (recur (conj acc x)) acc))
                                rd-l (loop [acc []] (if-let [x (.poll b-read-lats)] (recur (conj acc x)) acc))]
                            (.add buckets
                                  {:elapsed_s (r2 (/ (ms-since t-zero) 1000.0))
                                   :scheduled (long (first (swap-vals! b-sched (constantly 0))))
                                   :admitted  (long (first (swap-vals! b-admit (constantly 0))))
                                   :shed      (long (first (swap-vals! b-shed (constantly 0))))
                                   :append_done (long (first (swap-vals! b-append (constantly 0))))
                                   :applied_done (long (first (swap-vals! b-applied (constantly 0))))
                                   :backlog   (long @in-flight-cnt)
                                   :append_p95_ms (:p95 (stats-ms ap-l))
                                   :applied_p95_ms (:p95 (stats-ms av-l))
                                   :read_p95_ms (:p95 (stats-ms rd-l))
                                   :rss_mb    (target-rss-mb mode)
                                   :cpu_pct   cpu
                                   :loadavg_1m (loadavg-1m)})))))]
                ;; 2. Open-loop arrival loop: warmup -> steady state
                (let [interval-ns (/ 1e9 (double rate))
                      warmup-ns (long (* warmup-s 1e9))
                      steady-ns (long (* steady-s 1e9))
                      t-origin (now-ns)
                      t-warmup-end (+ t-origin warmup-ns)
                      t-end (+ t-warmup-end steady-ns)
                      ev-idx (atom 0)
                      next-ev! (fn []
                                 (let [i (swap! ev-idx inc)]
                                   (nth ordered-muts (mod (dec i) (count ordered-muts)))))]
                  (let [t-steady-start (atom nil)]
                    (loop [i 0]
                      (let [sched-ns (+ t-origin (long (* i interval-ns)))]
                        (when (< sched-ns t-end)
                          ;; Park until scheduled arrival time
                          (let [wait (- sched-ns (now-ns))]
                            (when (> wait 100000)
                              (LockSupport/parkNanos wait)))
                          (let [now (now-ns)
                                steady? (>= now t-warmup-end)]
                            (when (and steady? (nil? @t-steady-start))
                              (reset! t-steady-start now)
                              (reset! steady-active? true))
                            (when steady?
                              (swap! c-scheduled inc)
                              (swap! b-sched inc))
                            (let [raw-ev (next-ev!)
                                  ;; Ensure unique event_id even if sequence wraps
                                  ev (assoc raw-ev :event_id (format "%s-%s-s%07d" run-tag (:tenant raw-ev) (inc i)))
                                  t (:tenant ev)
                                  t-idx (max 0 (.indexOf tenants t))
                                  w-idx (if (= n-tenants 1)
                                          (mod i n-writers)
                                          (mod t-idx n-writers))]
                              (if (.tryAcquire sem)
                                (let [adm-ns (now-ns)]
                                  (when steady?
                                    (swap! c-admitted inc)
                                    (swap! b-admit inc)
                                    (swap! in-flight-cnt inc)
                                    (.add sched-jitter-ms (ms-between sched-ns adm-ns))
                                    (.add ^java.util.List (all-admitted-by-t t) ev)
                                    (.put ^ConcurrentHashMap (pending-by-t t) (:event_id ev)
                                          {:admitted-ns adm-ns :scheduled-ns sched-ns :steady? true}))
                                  (when (not steady?)
                                    ;; Track warmup events in all-admitted so post-drain oracle includes them!
                                    (.add ^java.util.List (all-admitted-by-t t) ev)
                                    (when (not strict?)
                                      (.put ^ConcurrentHashMap (pending-by-t t) (:event_id ev)
                                            {:admitted-ns adm-ns :scheduled-ns sched-ns :steady? false})))
                                  (.offer ^ConcurrentLinkedQueue (nth writer-queues w-idx)
                                          {:ev ev :scheduled-ns sched-ns :admitted-ns adm-ns :steady? steady?}))
                                (when steady?
                                  (swap! c-shed inc)
                                  (swap! b-shed inc)))))
                          (recur (inc i)))))

                    ;; Capture steady-state end metrics BEFORE starting separate drain phase!
                    (let [actual-steady-ms (ms-since (or @t-steady-start t-warmup-end))
                          _ (reset! steady-active? false)
                          _ (reset! sampler-stop? true)
                          _ (deref sampler-fut 10000 nil)
                          _ (reset! writer-done? true)
                          drain-start (now-ns)
                          _ (doseq [^Future f writer-futs] (.get f))
                          _ (.shutdown w-pool)
                          ;; Drain any remaining pending IDs across ALL tenants (including warmup!)
                          _ (when (= mode "pg-async")
                              (pg/wait-outbox-empty! db max-drain-ms))
                          ;; Poll until pending-by-t empty for all tenants
                          _ (when (not strict?)
                              (let [deadline (+ (now-ns) (* max-drain-ms 1000000))]
                                (loop []
                                  (let [rem-cnt (reduce + (map #(.size ^ConcurrentHashMap %) (vals pending-by-t)))]
                                    (cond
                                      (zero? rem-cnt) nil
                                      (> (now-ns) deadline) (throw (ex-info "Drain timeout" {:remaining rem-cnt}))
                                      :else (do (Thread/sleep 15) (recur)))))))
                          _ (reset! stop-tracker? true)
                          _ (when tracker-fut (deref tracker-fut 10000 nil))
                          _ (reset! stop-readers? true)
                          _ (doseq [^Future f reader-futs] (.get f))
                          _ (.shutdown r-pool)
                          drain-ms (ms-since drain-start)
                          ;; Verify 100% event_id coverage + oracle equality (dist-16) + duplicate replay no-op!
                          missing-cnt
                          (reduce +
                                  (for [t tenants]
                                    (let [expected-ids (set (map :event_id (seq (all-admitted-by-t t))))
                                          hits (loop [rem expected-ids found #{}]
                                                 (if (empty? rem)
                                                   found
                                                   (let [chunk (vec (take 128 rem))
                                                         h (set (batch-applied-fn t chunk))]
                                                     (recur (reduce disj rem (set chunk)) (into found h)))))]
                                      (count (filter #(not (contains? hits %)) expected-ids)))))
                          ordered-per-tenant? (> n-tenants 1)
                          oracle-verified
                          (count
                           (for [t (take (if ordered-per-tenant? 4 1) tenants)]
                             (let [snap (snap-fn t)
                                   evs (concat (seeds-by-t t) (seq (all-admitted-by-t t)))
                                   exp-ver (count evs)]
                               (check-snapshot-invariants! mode t exp-ver snap)
                               (when ordered-per-tenant?
                                 (let [orac (oracle/recompute-all evs)]
                                   (when-let [d (oracle/diff-snapshots orac snap)]
                                     (throw (ex-info "Oracle mismatch after drain!"
                                                     {:mode mode :tenant t :diff d})))))
                               t)))
                          ;; Duplicate replay no-op check: replay 20 already-applied events on tenant 0
                          dup-check
                          (let [t0 (first tenants)
                                before (snap-fn t0)
                                sample-evs (vec (take 20 (seq (all-admitted-by-t t0))))]
                            (doseq [ev sample-evs]
                              (write-fn ev))
                            (when (= mode "pg-async") (pg/wait-outbox-empty! db 15000))
                            (when (and (= engine :rama) (not strict?))
                              (Thread/sleep 1500))
                            (let [after (snap-fn t0)]
                              (= before after)))
                          bucket-vec (vec (seq buckets))
                          bl-runaway? (backlog-runaway? bucket-vec rate)
                          app-stats (stats-ms (vec (seq append-svc-ms)))
                          app-e2e-stats (stats-ms (vec (seq append-e2e-ms)))
                          vis-stats (stats-ms (vec (seq applied-vis-ms)))
                          rd-stats  (stats-ms (vec (seq read-lats-ms)))
                          jit-stats (stats-ms (vec (seq sched-jitter-ms)))
                          sr-stats  (when strict? (stats-ms (vec (seq strict-raw-ms))))
                          steady-s-actual (/ actual-steady-ms 1000.0)
                          res {:mode mode
                               :traffic traffic
                               :n_tenants n-tenants
                               :n_writers n-writers
                               :n_readers n-readers
                               :offered_rate_ops_s (double rate)
                               :warmup_s warmup-s
                               :steady_s_target steady-s
                               :steady_s_actual (r2 steady-s-actual)
                               :max_in_flight max-in-flight
                               :tracker_poll_interval_ms tracker-poll-ms
                               :pg_workers (when (= mode "pg-async") pg-workers)
                               :pg_batch_size (when (= mode "pg-async") pg-batch-size)
                               :scheduled @c-scheduled
                               :admitted @c-admitted
                               :shed @c-shed
                               :append_completed @c-append-ok
                               :applied_completed @c-applied-ok
                               :admitted_rate_ops_s (r2 (/ (double @c-admitted) (max 0.001 steady-s-actual)))
                               :append_rate_ops_s (r2 (/ (double @c-append-ok) (max 0.001 steady-s-actual)))
                               :applied_rate_ops_s (r2 (/ (double @c-applied-ok) (max 0.001 steady-s-actual)))
                               :drain_ms (r2 drain-ms)
                               :final_steady_backlog (long (or (:backlog (last bucket-vec)) 0))
                               :backlog_runaway bl-runaway?
                               :write_errors @c-w-errs
                               :read_errors @c-r-errs
                               :total_reads @c-r-total
                               :pg_isolation_assertions (when (= engine :pg) @c-pg-iso-ok)
                               :torn_reads @c-torn
                               :extended_torn_reads @c-ext-torn
                               :missing_after_drain missing-cnt
                               :verification_mode (if ordered-per-tenant? "oracle-exact" "version-and-invariants")
                               :verified_tenants oracle-verified
                               :duplicate_replay_noop dup-check
                               :strict_raw_ms sr-stats
                               :append_ack_ms app-stats
                               :append_e2e_ms app-e2e-stats
                               :applied_vis_ms vis-stats
                               :read_ms rd-stats
                               :sched_jitter_ms jit-stats
                               :source_limited (> (double (:p95 jit-stats)) 50.0)
                               :effective_options eff-opts
                               :buckets bucket-vec}]
                      (assoc res :tiers (eval-tiers (assoc res :strict? strict?)))))))
              (finally
                (when pg-worker-handle ((:stop! pg-worker-handle)))))))]
    (try
      (if (= engine :pg)
        (pg/with-schema exec-fn :pool-size (int (max 16 (+ n-writers n-readers pg-workers 8))))
        (exec-fn nil nil))
      (finally
        (when client (mc/close! client))))))
