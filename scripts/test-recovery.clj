;; Use only a disposable schema and (for the optional restart) a dedicated cluster.
(require '[chart.fixture :as fx] '[chart.finance :as finance] '[chart.module :as m]
         '[chart.worker :as w] '[chart.mixed :as mixed] '[chart.rollup :as roll]
         '[com.rpl.rama :as r] '[next.jdbc :as jdbc])

(defn disconnect! [db f]
  ;; Interrupt our own backend after the SQL but before COMMIT.
  (with-open [tx (jdbc/get-connection db)]
    (.setAutoCommit tx false)
    (f tx)
    (let [pid (:pid (first (w/execute tx ["select pg_backend_pid() pid"])))]
      (assert (:stopped (first (w/execute db ["select pg_terminate_backend(?,5000) stopped" pid])))))
    (try (.commit tx) (throw (ex-info "Unexpected commit" {}))
         (catch java.sql.SQLException e
           (assert (contains? #{"57P01" "08006" "08003"} (.getSQLState e)))))))

(defn postgres! [rows event]
  (fx/with-fixture rows
    (fn [db]
      (w/setup! db)
      (w/drain! db)
      (let [initial (w/read-groups db true 21)
            changed (-> initial (roll/fold [(:old event)] 21 -1) (roll/fold [(:new event)] 21 1))
            stage #(w/stage! % (:id event) (:apply event))
            check (fn [source view pending]
                    (assert (= source (w/read-groups db false 21)))
                    (assert (= view (w/read-groups db true 21)))
                    (assert (= pending (:n (first (w/execute db ["select count(*) n from pending"]))))))]
        (assert (not= initial changed))
        (disconnect! db #(do (stage %) (w/apply-deltas! %)))
        (check initial initial 0)
        (w/transactional! db (:id event) (:apply event))
        (check changed changed 0)
        (w/transactional! db (:id event) (:undo event))
        (w/change! db (:id event) (:apply event))
        (disconnect! db w/apply-deltas!)
        (check changed initial 2)
        ;; Simulate startup reconciliation without the original in-memory ticket.
        (w/drain! db)
        (w/drain! db)
        (check changed changed 0)
        (println "PG rollback, retry, pending recovery and repeat drain passed")))))

(defn rama! [rows event]
  (with-open [cm (r/open-cluster-manager {"conductor.host" "127.0.0.1"})]
    (let [module (r/get-module-name m/Chart)
          depot (r/foreign-depot cm module "*finance")
          org (str (random-uuid))
          send! #(r/foreign-append! depot % :ack)
          page ((finance/pages org rows) (quot (:index event) 128))
          edit (assoc-in page [:facts (mod (:index event) 128)] (:new event))
          check (fn [p]
                  (doseq [q ["runtime" "projected"]]
                    (assert (= (roll/runtime [p] 21)
                               (into {} (r/foreign-invoke-query (r/foreign-query cm module q) org 21))))))]
      (send! page)
      (send! edit)
      (check edit)
      (println "ACK verified. Restart the isolated worker, wait for readiness and press Enter.")
      (flush)
      (when (nil? (read-line)) (throw (ex-info "Restart confirmation required" {})))
      (check edit)
      (send! edit)
      (check edit)
      (send! page)
      (check page)
      (println "Rama post-restart state, duplicate delivery and subsequent update passed"))))

(try
  (let [rows (fx/access-data) event (mixed/change rows 0)]
    (postgres! rows event)
    (when (= "--restart" (first *command-line-args*)) (rama! rows event)))
  (finally (shutdown-agents)))
