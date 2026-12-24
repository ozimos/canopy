(ns cc.recovery
  "Restart, replay, rollback, and crash-recovery checks for PostgreSQL and Rama."
  (:require [cc.fixture :as fx]
            [cc.oracle :as oracle]
            [cc.pg :as pg]
            [cc.rama-client :as rc]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]))

(defn- assert-eq! [label expected actual]
  (when-let [diff (oracle/diff-snapshots expected actual)]
    (throw (ex-info (str "Recovery mismatch: " label) {:diff diff}))))

(defn test-pg-recovery!
  "Tests:
   1. Mid-transaction abort in pg-tx rolls back completely (zero partial state).
   2. Committed outbox rows in pg-async survive worker failure/stop and recover
      exact oracle snapshot on restart.
   3. Duplicate event replay after recovery is a strict no-op."
  []
  (let [t "t-pg-rec"
        seed (fx/seed-events t 24 6 101)
        muts (fx/mutation-stream t 24 6 30 101)
        ev-fail (first muts)
        expected-before (oracle/recompute-all seed)
        expected-after (oracle/recompute-all (concat seed muts))]
    ;; 1. PG transactional rollback check
    (pg/with-schema
      (fn [db _]
        (doseq [ev seed] (pg/apply-event-tx! db ev))
        (assert-eq! "pg-tx-before-rollback" expected-before (pg/read-snapshot db t))
        (let [threw? (try
                       (jdbc/with-transaction [tx db]
                         (pg/apply-event-tx! tx ev-fail)
                         (throw (ex-info "simulated crash before commit" {})))
                       false
                       (catch clojure.lang.ExceptionInfo e
                         (= "simulated crash before commit" (.getMessage e))))]
          (assert threw? "Expected simulated crash exception"))
        ;; Must still match exact pre-crash snapshot
        (assert-eq! "pg-tx-after-rollback" expected-before (pg/read-snapshot db t))
        ;; Retry remaining events including the aborted one
        (doseq [ev muts] (pg/apply-event-tx! db ev))
        ;; Replay duplicates
        (doseq [ev (take 10 muts)] (pg/apply-event-tx! db ev))
        (assert-eq! "pg-tx-after-retry-and-replay" expected-after (pg/read-snapshot db t)))
      :pool-size 4)

    ;; 2. PG async outbox survival & restart drain check
    (pg/with-schema
      (fn [db _]
        (doseq [ev seed] (pg/enqueue-event-async! db ev))
        (doseq [ev muts] (pg/enqueue-event-async! db ev))
        ;; No worker running yet -> outbox holds all events durably
        (let [pending (pg/outbox-depth db)]
          (assert (= (+ (count seed) (count muts)) pending)))
        ;; Drain partially (10 rows), stop, confirm partial consistency, then restart drain
        (let [n1 (pg/drain-outbox-once! db 10)
              _ (assert (= 10 n1))
              snap-mid (pg/read-snapshot db t)]
          (assert (= 10 (:version snap-mid)))
          ;; Enqueue duplicates of already-applied seed events while stopped
          (doseq [ev (take 5 seed)] (pg/enqueue-event-async! db ev))
          ;; Restart worker to drain remaining
          (let [w (pg/start-outbox-worker! db :batch-size 16 :idle-ms 1)]
            (try
              (pg/wait-outbox-empty! db 15000)
              (finally ((:stop! w)))))
          ;; Drain again -> no-op
          (assert (zero? (pg/drain-outbox-once! db 32)))
          (assert-eq! "pg-async-after-restart-drain" expected-after (pg/read-snapshot db t))))
      :pool-size 4)

    {:status "ok"
     :pg_tx_rollback "verified"
     :pg_async_outbox_restart_drain "verified"
     :pg_duplicate_replay "verified"}))

(defn seed-rama-recovery!
  "Phase 1 (before worker kill): seeds a tenant via both stream-ack and microbatch,
   verifies parity with oracle, and prints the tenant tag for Phase 2."
  [tag]
  (let [t (str "rec-" tag)
        seed (mapv #(assoc % :tenant t :event_id (str tag "-" (:event_id %)))
                   (fx/seed-events t 24 6 202))
        muts (mapv #(assoc % :tenant t :event_id (str tag "-" (:event_id %)))
                   (fx/mutation-stream t 24 6 30 202))
        all-evs (vec (concat seed muts))
        expected (oracle/recompute-all all-evs)
        client (rc/connect)]
    (try
      (doseq [ev all-evs]
        (rc/append-stream-ack! client ev)
        (rc/append-microbatch! client ev))
      (rc/wait-version! client :microbatch t (:version expected) 30000)
      (assert-eq! "rama-pre-kill-stream" expected (rc/read-snapshot client :stream t))
      (assert-eq! "rama-pre-kill-mb" expected (rc/read-snapshot client :microbatch t))
      {:status "seeded" :tenant t :expected_version (:version expected)}
      (finally (rc/close! client)))))

(defn verify-rama-recovery!
  "Phase 2 (after isolated worker kill & supervisor restart):
   verifies previously acknowledged state survived intact, duplicate replay is a no-op,
   and subsequent new mutations converge cleanly to the oracle snapshot."
  [tag]
  (let [t (str "rec-" tag)
        seed (mapv #(assoc % :tenant t :event_id (str tag "-" (:event_id %)))
                   (fx/seed-events t 24 6 202))
        muts (mapv #(assoc % :tenant t :event_id (str tag "-" (:event_id %)))
                   (fx/mutation-stream t 24 6 45 202))
        before-evs (vec (concat seed (take 30 muts)))
        after-evs (vec (concat seed muts))
        expected-before (oracle/recompute-all before-evs)
        expected-after (oracle/recompute-all after-evs)
        client (rc/connect)
        t0 (System/nanoTime)]
    (try
      ;; Wait briefly for leader/query readiness after worker restart
      (loop [attempt 1]
        (let [ok (try
                   (let [s (rc/read-snapshot client :stream t)]
                     (= (:version expected-before) (:version s)))
                   (catch Throwable _ false))]
          (cond
            ok true
            (> attempt 60) (throw (ex-info "Rama did not recover within 60s" {:tenant t}))
            :else (do (Thread/sleep 1000) (recur (inc attempt))))))
      (let [recover-ms (/ (- (System/nanoTime) t0) 1e6)]
        ;; 1. Verify pre-kill acknowledged state survived intact
        (assert-eq! "rama-post-kill-stream" expected-before (rc/read-snapshot client :stream t))
        (assert-eq! "rama-post-kill-mb" expected-before (rc/read-snapshot client :microbatch t))
        ;; 2. Duplicate replay of already-acked events is a no-op
        (doseq [ev (take 10 muts)]
          (rc/append-stream-ack! client ev)
          (rc/append-microbatch! client ev))
        (assert-eq! "rama-post-kill-dup-stream" expected-before (rc/read-snapshot client :stream t))
        ;; 3. Apply new post-restart mutations
        (doseq [ev (drop 30 muts)]
          (rc/append-stream-ack! client ev)
          (rc/append-microbatch! client ev))
        (rc/wait-version! client :microbatch t (:version expected-after) 30000)
        (assert-eq! "rama-post-kill-final-stream" expected-after (rc/read-snapshot client :stream t))
        (assert-eq! "rama-post-kill-final-mb" expected-after (rc/read-snapshot client :microbatch t))
        {:status "ok"
         :tenant t
         :recover_poll_ms recover-ms
         :pre_kill_version (:version expected-before)
         :post_restart_version (:version expected-after)
         :stream_survived "verified"
         :microbatch_survived "verified"
         :duplicate_replay "verified"})
      (finally (rc/close! client)))))
