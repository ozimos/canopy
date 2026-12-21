(ns chart.mixed
  (:require [chart.access :as access] [chart.finance :as finance]
            [chart.rollup :as roll] [chart.worker :as worker])
  (:import [java.util.concurrent LinkedBlockingQueue CountDownLatch]))

(defn ms [start] (/ (- (System/nanoTime) start) 1e6))

(defn stats [xs]
  (let [sorted (vec (sort xs))
        pct #(sorted (dec (long (Math/ceil (* % (count xs))))))]
    {:samples (vec xs) :p50 (pct 0.50) :p95 (pct 0.95) :p99 (pct 0.99)}))

;; The depth-two chart is stable. Each change below it affects one or more
;; visible summaries. Each target is unique within a run.
(defn change [rows n]
  (let [i (quot n 4)
        employee (+ 4101 (* 8 i))
        vacancy (+ 800 (* 8 i))
        [kind index field f]
        (case (mod n 4)
          0 ["raise" employee :base_salary #(+ % 501)]
          1 ["transfer" (inc employee) :unit_id (constantly "u1")]
          2 ["budget" (+ 8000 vacancy) :base_salary #(+ % 709)]
          3 ["move-opening" (+ 8000 vacancy 1) :unit_id (constantly "u1")])
        person? (< index 8000)
        row (if person? ((:people rows) index) ((:jobs rows) (- index 8000)))
        next-row (update row field f)
        id (or (:employee_id row) (:request_id row))
        sql (str "update " (if person? "employments" "headcount_requests")
                 " set " (name field) "=? where " (if person? "employee_id" "request_id") "=?")]
    {:id id :kind kind :index index :old (finance/fact row) :new (finance/fact next-row)
     :apply [sql (field next-row) id] :undo [sql (field row) id]}))

(defn plan [rows batches]
  (let [events (mapv #(change rows %) (range 100))
        states (vec (reductions
                     (fn [groups {:keys [old new]}]
                       (-> groups (roll/fold [old] 21 -1) (roll/fold [new] 21 1)))
                     (roll/runtime batches 21) events))
        versions (zipmap states (range))]
    (assert (= 101 (count versions)))
    {:events events :states states :versions versions}))

(defn version [versions groups]
  (or (versions groups) (throw (ex-info "Inconsistent financial snapshot" {}))))

;; Recheck the version at the response boundary. A grant change during
;; assembly discards the old response without repeating the database read.
(defn authorize [policy tree groups before-release]
  (loop [initial @policy]
    (let [reply (finance/attach tree groups (access/by-id (:viewer initial)))]
      (before-release)
      (let [current @policy]
        (if (= current initial) [reply (:viewer current)] (recur current))))))

(defn flip! [policy]
  (swap! policy (fn [{:keys [epoch viewer]}]
                  {:epoch (inc epoch) :viewer (if (= viewer "partner") "staff" "partner")})))

(defn revoke-test! [tree groups]
  (let [policy (atom {:epoch 0 :viewer "partner"})
        ready (promise) resume (promise)
        reader (future (authorize policy tree groups #(do (deliver ready true) @resume)))]
    (try
      (assert (deref ready 10000 false))
      (flip! policy)
      (finally (deliver resume true)))
    (let [[reply viewer] @reader]
      (assert (= "staff" viewer))
      (assert (zero? (:open reply)))
      (doseq [p (:people reply)]
        (assert (and (not (contains? p :salary)) (empty? (:roles p))
                     (= 0 (get-in p [:summary :open]) (get-in p [:summary :cost]))))))))

(defn write! [{:keys [db send!]} pages queue event undo?]
  (let [{:keys [index id]} event]
    (if queue
      (do (worker/change! db id (if undo? (:undo event) (:apply event)))
          (.put queue :drain))
      (let [key (quot index 128)
            page ((swap! pages assoc-in [key :facts (mod index 128)]
                         (if undo? (:old event) (:new event))) key)]
        (send! page)))))

(defn run-profile [{:keys [db batches sources engines] :as context}
                   {:keys [events states versions]} name writes]
  (let [pg? (.startsWith name "pg")
        pages (atom batches)
        queue (when pg? (LinkedBlockingQueue.))
        consumer (when pg? (future (loop []
                                     (when (= :drain (.take queue))
                                       (worker/drain! db)
                                       (recur)))))
        policy (atom {:epoch 0 :viewer "partner"})
        fetch #(let [tree ((engines (if pg? "pg" "bounded")) 2)]
                 [tree ((sources name) (long 21))])
        reference ((engines "pg") 2)
        expected (into {} (for [viewer ["staff" "partner"]]
                            [viewer (mapv #(finance/attach reference % (access/by-id viewer))
                                          (take (inc (* 10 writes)) states))]))
        committed (atom 0)
        read! (fn []
                (let [required @committed
                      t (System/nanoTime)
                      [tree groups] (fetch)
                      [reply viewer] (authorize policy tree groups (constantly nil))
                      latency (ms t)
                      v (version versions groups)]
                  {:ms latency :version v :required required :viewer viewer
                   :valid (= reply (get-in expected [viewer v]))}))
        burst (fn [start]
                (let [begin (System/nanoTime)
                      acks (mapv (fn [i]
                                   (let [t (System/nanoTime)]
                                     (write! context pages queue (events i) false)
                                     (swap! committed inc)
                                     (ms t)))
                                 (range start (+ start writes)))
                      last-ack (System/nanoTime)]
                  (loop []
                    (when (and consumer (realized? consumer)) @consumer)
                    (when (> (ms last-ack) 30000) (throw (ex-info "Visibility timeout" {:reader name})))
                    (let [v (version versions (second (fetch)))]
                      (if (= v @committed)
                        {:acks acks :visible (ms begin) :catchup (ms last-ack)}
                        (do (Thread/sleep 2) (recur)))))))]
    (try
      (apply revoke-test! (fetch))
      (dotimes [_ 5] (read!))
      (let [rounds
            (mapv (fn [round]
                    (let [ready (CountDownLatch. 5) gate (promise)
                          launch (fn [f] (future (.countDown ready) @gate (f)))
                          clients (mapv (fn [i]
                                          (launch #(mapv (fn [_] (read!)) (range i (- 20 writes) 4))))
                                        (range 4))
                          writer (launch #(do (flip! policy) (burst (* round writes))))]
                      (.await ready)
                      (let [t (System/nanoTime)]
                        (deliver gate true)
                        (let [reads (vec (mapcat deref clients))
                              result @writer]
                          (assoc result :reads reads :elapsed (ms t))))))
                  (range 10))
            reads (mapcat :reads rounds)
            elapsed (reduce + (map :elapsed rounds))
            violations (count (remove :valid reads))]
        (when (pos? violations)
          (throw (ex-info "Unauthorized or inconsistent response" {:count violations})))
        (assert (= (states @committed) ((sources name) (long 21))))
        {:engine name :writePercent (* 5 writes) :clients 4 :elapsed elapsed
         :ops (/ 200000.0 elapsed) :read (stats (map :ms reads))
         :ack (stats (mapcat :acks rounds)) :visible (stats (map :visible rounds))
         :catchup (stats (map :catchup rounds))
         :stale (count (filter #(< (:version %) (:required %)) reads))
         :restricted (count (filter #(= "staff" (:viewer %)) reads))
         :trace (mapv #(select-keys % [:viewer :required :version]) reads)
         :violations violations :revocations (quot (:epoch @policy) 2) :grants (quot (:epoch @policy) 2)})
      (finally
        (when queue (.put queue :stop) @consumer)
        (doseq [event (reverse (take @committed events))]
          (if pg? (worker/change! db (:id event) (:undo event))
              (write! context pages nil event true)))
        (when pg? (worker/drain! db))
        (assert (= (states 0) (finance/check! sources 21)))))))

(defn measure [context rows]
  (let [schedule (plan rows (:batches context))]
    {:date (str (java.time.Instant/now)) :workload "mixed" :depth 2
     :events (mapv #(select-keys % [:id :kind]) (:events schedule))
     :results (vec (for [writes [1 4 10] name finance/order]
                     (do (println "Mixed" name writes)
                         (run-profile context schedule name writes))))}))
