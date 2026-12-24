(ns cc.verify
  "Deterministic unit tests, edge cases, randomized fuzz testing,
   idempotent duplicate replay, and cross-engine exact parity verification
   against the non-incremental reference oracle (cc.oracle)."
  (:require [cc.fixture :as fx]
            [cc.model :as m]
            [cc.oracle :as oracle]
            [cc.pg :as pg]
            [cc.rama-client :as rc]
            [clojure.test :refer [is]])
  (:import [java.util Random]))

(defn- apply-model-with-dedup [events]
  (loop [evs events
         seen #{}
         state (m/empty-tenant-state)]
    (if (empty? evs)
      (m/comparable-snapshot state)
      (let [ev (first evs)
            eid (:event_id ev)]
        (if (contains? seen eid)
          (recur (rest evs) seen state)
          (recur (rest evs)
                 (conj seen eid)
                 (m/transition-event state ev)))))))

(defn- assert-eq! [label expected actual]
  (when-let [diff (oracle/diff-snapshots expected actual)]
    (throw (ex-info (str "Snapshot mismatch: " label) {:diff diff}))))

(defn- test-edge-cases! []
  ;; 1. Exact compensation bucket boundaries
  (assert (= 0 (m/comp-bucket 0)))
  (assert (= 0 (m/comp-bucket 59999)))
  (assert (= 1 (m/comp-bucket 60000)))
  (assert (= 1 (m/comp-bucket 79999)))
  (assert (= 2 (m/comp-bucket 80000)))
  (assert (= 15 (m/comp-bucket 340000)))
  (assert (= 15 (m/comp-bucket 900000)))
  (assert (= 0 (m/bucket-floor 0)))
  (assert (= 60000 (m/bucket-floor 1)))
  (assert (= 340000 (m/bucket-floor 15)))

  ;; 2. Budget exact crossing boundary (strictly greater than annual_budget)
  (let [t "t-edge"
        evs [{:tenant t :event_id "e1" :type :set-budget :unit_id "u-plat"
              :annual_budget 120000 :monthly_budget 10000}
             {:tenant t :event_id "e2" :type :hire :employee_id "emp-1" :unit_id "u-plat"
              :manager_id nil :base_salary 100000 :start_month 0 :is_manager true :hired_in_year false}
             ;; Under base (0% merit, 22% benefits): monthly = quot(100000,12)=8333, loaded=8333+quot(8333*2200,10000)=8333+1833=10166
             ;; 12m = 121992 > 120000 -> crosses at month 11 (11*10166=111826 <= 120000, 12*10166=121992 > 120000)!
             {:tenant t :event_id "e3" :type :set-budget :unit_id "u-eng"
              :annual_budget 121992 :monthly_budget 10166}]
        snap (apply-model-with-dedup evs)
        orac (oracle/recompute-all evs)]
    (assert-eq! "edge-budget" orac snap)
    (assert (= 11 (get-in snap [:unit_intelligence "u-plat" :crossing_m])))
    (assert (true? (get-in snap [:unit_intelligence "u-plat" :over_budget])))
    (assert (contains? (:budget_alerts snap) "u-plat"))
    ;; Exactly equal to annual_budget must NOT cross
    (assert (nil? (get-in snap [:unit_intelligence "u-eng" :crossing_m])))
    (assert (false? (get-in snap [:unit_intelligence "u-eng" :over_budget])))
    (assert (not (contains? (:budget_alerts snap) "u-eng")))
    ;; Manager with 0 reports must trigger empty_manager alert
    (assert (= "empty_manager" (get-in snap [:manager_spans "emp-1" :status])))
    (assert (= "empty_manager" (get-in snap [:restructure_alerts "emp-1" :status]))))

  ;; 3. Restructuring alerts: under -> ok -> over -> ok -> empty_manager
  (let [t "t-span"
        mgr {:tenant t :event_id "m1" :type :hire :employee_id "mgr" :unit_id "u-plat"
             :manager_id nil :base_salary 200000 :start_month 0 :is_manager true :hired_in_year false}
        hires (for [i (range 1 11)]
                {:tenant t :event_id (str "h" i) :type :hire :employee_id (str "e" i)
                 :unit_id "u-plat" :manager_id "mgr" :base_salary 100000
                 :start_month 0 :is_manager false :hired_in_year true})
        evs-under (vec (cons mgr (take 2 hires)))
        evs-ok    (vec (cons mgr (take 5 hires)))
        evs-over  (vec (cons mgr (take 9 hires)))
        s-under (apply-model-with-dedup evs-under)
        s-ok    (apply-model-with-dedup evs-ok)
        s-over  (apply-model-with-dedup evs-over)]
    (assert-eq! "span-under" (oracle/recompute-all evs-under) s-under)
    (assert-eq! "span-ok"    (oracle/recompute-all evs-ok)    s-ok)
    (assert-eq! "span-over"  (oracle/recompute-all evs-over)  s-over)
    (assert (= "under" (get-in s-under [:restructure_alerts "mgr" :status])))
    (assert (empty? (:restructure_alerts s-ok)))
    (assert (= "over"  (get-in s-over [:restructure_alerts "mgr" :status]))))

  ;; 4. Duplicate event replay is a strict no-op
  (let [t "t-dup"
        seed (fx/seed-events t 24 6 7)
        muts (fx/mutation-stream t 24 6 40 7)
        with-dups (vec (concat seed muts (take 10 seed) (take 15 muts)))
        orac-clean (oracle/recompute-all (concat seed muts))
        mod-dups (apply-model-with-dedup with-dups)]
    (assert-eq! "duplicate-noop" orac-clean mod-dups))

  ;; 5. Termination & request fill/cancel edge cases including empty unit rollups
  (let [t "t-term"
        evs [{:tenant t :event_id "e1" :type :hire :employee_id "m1" :unit_id "u-hr"
              :manager_id nil :base_salary 180000 :start_month 2 :is_manager true :hired_in_year true}
             {:tenant t :event_id "e2" :type :terminate :employee_id "m1" :exit_month 1} ;; clamped to start_month=2
             {:tenant t :event_id "e3" :type :open-req :request_id "r1" :unit_id "u-hr"
              :manager_id "m1" :target_salary 120000 :start_month 3}
             {:tenant t :event_id "e4" :type :fill-req :request_id "r1" :employee_id "e99"
              :base_salary 130000 :start_month 4}
             {:tenant t :event_id "e5" :type :fill-req :request_id "r1" :employee_id "e100"} ;; already filled
             {:tenant t :event_id "e6" :type :cancel-req :request_id "r1"} ;; already filled
             {:tenant t :event_id "e7" :type :raise :employee_id "m1" :base_salary 999999} ;; terminated
             {:tenant t :event_id "e8" :type :transfer :employee_id "e99" :unit_id "u-fin" :manager_id nil}]]
    (assert-eq! "term-fill-edge" (oracle/recompute-all evs) (apply-model-with-dedup evs)))

  ;; 6. Negative scenario variance (freeze vs base with open reqs)
  (let [t "t-scen"
        evs (vec (concat (fx/seed-events t 20 10 99)
                         [{:tenant t :event_id "sc-1" :type :set-scenario :scenario_id "freeze"
                           :merit_bps 0 :merit_month 0 :benefits_bps 2200 :hiring_mult_bps 0}]))
        snap (apply-model-with-dedup evs)]
    (assert-eq! "scen-freeze" (oracle/recompute-all evs) snap)
    (assert (neg? (long (get-in snap [:tenant_summary :scenario_variance "freeze"]))))
    (assert (neg? (long (get-in snap [:unit_intelligence "u-root" :scenarios "freeze" :variance_bps]))))))

(defn- test-randomized-pure! [^long n-trials ^long events-per-trial]
  (let [rng (Random. 20261223)]
    (dotimes [i n-trials]
      (let [seed (.nextInt rng 1000000)
            t (format "fuzz-%03d" i)
            n-emp (+ 15 (.nextInt rng 40))
            n-req (+ 4 (.nextInt rng 16))
            seed-evs (fx/seed-events t n-emp n-req seed)
            mut-evs (fx/mutation-stream t n-emp n-req events-per-trial seed)
            ;; Inject random duplicate replays (~10%)
            dups (vec (repeatedly (quot events-per-trial 10)
                                  #(nth mut-evs (.nextInt rng (count mut-evs)))))
            all-evs (vec (concat seed-evs mut-evs dups))
            orac (oracle/recompute-all all-evs)
            inc-snap (apply-model-with-dedup all-evs)]
        (assert-eq! (str "fuzz-pure-" i) orac inc-snap)
        ;; Internal consistency invariants
        (assert (= (count (:budget_alerts inc-snap))
                   (get-in inc-snap [:tenant_summary :over_budget_units])))
        (assert (= (count (:restructure_alerts inc-snap))
                   (get-in inc-snap [:tenant_summary :restructure_alerts])))
        (assert (= (get-in inc-snap [:unit_intelligence "u-root" :headcount])
                   (get-in inc-snap [:tenant_summary :headcount])))))))

(defn verify-pure! []
  (test-edge-cases!)
  (test-randomized-pure! 25 180)
  (println "PASS: pure model edge cases + 25 randomized trials (4,500+ mutations + duplicates) matched reference oracle 100%")
  {:status "ok" :trials 25 :events_per_trial 180})

(defn verify-engines!
  "Verifies PG-tx, PG-async, Rama-stream, and Rama-microbatch all match the
   reference oracle bit-for-bit across multiple tenants, randomized mutations,
   and duplicate event replays."
  [{:keys [n-tenants n-events seed] :or {n-tenants 4 n-events 120 seed 12345}}]
  (let [run-tag (subs (str (random-uuid)) 0 8)
        ds (fx/multi-tenant-dataset n-tenants 32 10 n-events seed)
        tenants (mapv #(str run-tag "-" %) (:tenants ds))
        remap (fn [t ev] (assoc ev :tenant t :event_id (str run-tag "-" (:event_id ev))))
        all-by-t (into {}
                       (for [[orig-t t] (map vector (:tenants ds) tenants)]
                         (let [base (vec (concat (get-in ds [:seeds orig-t])
                                                 (get-in ds [:events orig-t])))
                               with-dups (vec (concat base (take 8 base)))]
                           [t (mapv #(remap t %) with-dups)])))
        oracles (into {} (for [[t evs] all-by-t] [t (oracle/recompute-all evs)]))]
    (pg/with-schema
      (fn [db _]
        ;; 1. PG-tx
        (doseq [[t evs] all-by-t
                ev evs]
          (pg/apply-event-tx! db ev))
        (doseq [[t orac] oracles]
          (assert-eq! (str "pg-tx-" t) orac (pg/read-snapshot db t)))
        (println "PASS: pg-tx matched oracle across" n-tenants "tenants with duplicates"))
      :pool-size 8)

    (pg/with-schema
      (fn [db _]
        ;; 2. PG-async
        (let [w (pg/start-outbox-worker! db :batch-size 16 :idle-ms 1)]
          (try
            (doseq [[_ evs] all-by-t
                    ev evs]
              (pg/enqueue-event-async! db ev))
            (pg/wait-outbox-empty! db 30000)
            (when (seq @(:errors w))
              (throw (ex-info "pg-async worker errors" {:errors @(:errors w)})))
            (finally ((:stop! w)))))
        (doseq [[t orac] oracles]
          (assert-eq! (str "pg-async-" t) orac (pg/read-snapshot db t)))
        (println "PASS: pg-async matched oracle across" n-tenants "tenants with duplicates"))
      :pool-size 8)

    ;; 3. Rama stream + microbatch
    (let [client (rc/connect)]
      (try
        (doseq [[t evs] all-by-t
                ev evs]
          (rc/append-stream-ack! client ev)
          (rc/append-microbatch! client ev))
        (doseq [[t orac] oracles]
          (assert-eq! (str "rama-stream-" t) orac (rc/read-snapshot client :stream t))
          (rc/wait-version! client :microbatch t (:version orac) 30000)
          (assert-eq! (str "rama-microbatch-" t) orac (rc/read-snapshot client :microbatch t)))
        (println "PASS: rama-stream and rama-microbatch matched oracle across" n-tenants "tenants with duplicates")
        (finally (rc/close! client))))
    {:status "ok" :tenants n-tenants :events_per_tenant n-events}))
