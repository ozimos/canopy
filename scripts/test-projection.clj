(require '[chart.experiment :as exp] '[chart.projection :as p] '[chart.rollup :as roll]
         '[chart.fixture :as fx] '[chart.worker :as w] '[next.jdbc :as jdbc])

(defn rejected? [f]
  (try (f) false (catch clojure.lang.ExceptionInfo _ true)))

(doseq [bad [(assoc p/baseline :dimensions [])
             (assoc p/baseline :dimensions [:team :team])
             (assoc p/baseline :dimensions [:team :invalid])
             (assoc p/baseline :measures [:n])
             (update p/benefits :measures conj [:benefits 20])
             (update p/baseline :measures conj [:benefits "1; delete from totals"])
             (assoc p/baseline :extra :unknown)]]
  (assert (rejected? #(p/plan bad))))
(assert (rejected? #(roll/accumulate {:k [1 2]} :k [1 2 3])))
(let [fact {:path [0] :team "A" :track "IC" :grade 4 :n 1 :vacancies 0 :payroll 9999 :budget 0}
      job (assoc fact :n 0 :vacancies 1 :payroll 0 :budget 10000)
      expected {0 {["A" "IC" 4 0] [2 0 19998 0 2998] ["A" "IC" 4 1] [0 1 0 10000 0]}}]
  ;; Truncate benefits on each employee, before summing, never on vacancies.
  (assert (= expected (p/reference (p/plan p/revised) [fact fact job] 1))))

(defn migrate! [db spec rollback?]
  (let [plan (p/plan spec)]
    (jdbc/with-transaction [tx db {:rollback-only rollback?}]
      (doseq [sql ["drop table totals,deltas" "drop view inputs" (:view plan) (:ddl plan)
                   "create table deltas as select * from inputs with no data"]]
        (w/execute tx [sql]))
      (w/execute tx [(:rebuild plan) (fx/eid 341)]))))

(try
  (let [rows (fx/access-data)
        facts (mapv exp/normalize (concat (:people rows) (:jobs rows)))
        check (fn [db spec]
                (let [plan (p/plan spec)]
                  (exp/verify! (p/reference plan facts 341) (exp/pg-read db plan 341) :migration)))]
    (fx/with-fixture rows
      (fn [db]
        (exp/install! db (p/plan p/baseline))
        (check db p/baseline)
        (migrate! db p/banded true)
        (check db p/baseline)
        (doseq [spec [p/banded p/benefits p/revised
                      {:dimensions [:grade :team] :measures [:vacancies :n :budget]}
                      p/baseline]]
          (migrate! db spec false)
          (check db spec))
        ;; Failed source command must roll back the staged negative contribution.
        (assert (rejected? #(exp/pg-edit! db (p/plan p/baseline)
                                          {:id (fx/eid 1) :sql ["delete from employments where false"]})))
        (assert (empty? (w/execute db ["select * from deltas"])))
        (check db p/baseline))))
  (println "Projection validation, rounding, rollback and rebuild checks passed")
  (finally (shutdown-agents)))
