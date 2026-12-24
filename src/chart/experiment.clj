(ns chart.experiment
  (:require [chart.fixture :as fx] [chart.manual :as hand] [chart.mixed :as mixed]
            [chart.module :as module] [chart.projection :as p] [chart.worker :as w]
            [com.rpl.rama :as r] [jsonista.core :as json] [next.jdbc :as jdbc]))

(defn normalize [row]
  (let [emp (:employee_id row)
        owner (parse-long (subs (or emp (:reporting_manager row)) 4))]
    {:id (or emp (:request_id row))
     :path (vec (take 5 (reverse (fx/lineage owner))))
     :team (fx/teams (parse-long (subs (:unit_id row) 1)))
     :track (:job_track row) :grade (:job_level row)
     :n (if emp 1 0) :vacancies (if emp 0 1)
     :payroll (if emp (:base_salary row) 0) :budget (if emp 0 (:base_salary row))}))

(defn trace [seed]
  (let [rng (java.util.Random. seed)]
    (vec
     (mapcat
      (fn [i]
        (let [id (fx/eid (+ 4000 (.nextInt rng 4000)))
              unit (.nextInt rng 5)
              amount (+ 90000 (.nextInt rng 180000))
              job (format "req-%05d" (.nextInt rng 2000))
              new-id (str "new-" i)
              manager (+ 100 (.nextInt rng 400))]
          [[id ["update employments set base_salary=? where employee_id=?" amount id]
            #(assoc % :payroll amount)]
           [job ["update headcount_requests set unit_id=?,base_salary=? where request_id=?"
                 (str "u" unit) amount job] #(assoc % :team (fx/teams unit) :budget amount)]
           [new-id ["insert into headcount_requests(request_id,unit_id,status,reporting_manager,job_track,job_level,base_salary)
                     values (?,'u2','approved',?,'IC',3,?)" new-id (fx/eid manager) amount]
            (constantly (normalize {:request_id new-id :unit_id "u2" :reporting_manager (fx/eid manager)
                                    :job_track "IC" :job_level 3 :base_salary amount}))]
           [new-id ["delete from headcount_requests where request_id=?" new-id] (constantly nil)]]))
      (range 12)))))

(defn schedule [plan initial events]
  (loop [facts initial remaining events result []]
    (if-let [[id sql edit] (first remaining)]
      (let [next-fact (edit (facts id))
            updated (if next-fact (assoc facts id next-fact) (dissoc facts id))]
        (recur updated (next remaining)
               (conj result {:id id :sql sql :fact next-fact
                             :expected (p/reference plan (vals updated) 21)})))
      {:steps result :final (p/reference plan (vals facts) 341)})))

(defn install! [db plan]
  (jdbc/with-transaction [tx db]
    (doseq [stmt [w/facts-sql (:view plan) (:ddl plan)
                  "create table deltas as select * from inputs with no data"]]
      (w/execute tx [stmt]))
    (w/execute tx [(:rebuild plan) (fx/eid 341)])))

(defn pg-edit! [db plan {:keys [id sql]}]
  (jdbc/with-transaction [tx db]
    (let [rows (fn [stmt] (:next.jdbc/update-count (jdbc/execute-one! tx stmt)))
          old (rows [(:subtract plan) id])]
      (when-not (= 1 (rows sql)) (throw (ex-info "Expected one source edit" {:id id})))
      (let [new (rows ["insert into deltas select * from inputs where id=?" id])
            upserts (rows [(:merge plan) (fx/eid 341)])
            deletes (rows ["delete from totals where n=0 and vacancies=0"])]
        ;; Count staging insertions and removals separately.
        (+ 1 (* 2 (+ old new)) upserts deletes)))))

(defn pg-read [db plan limit]
  (reduce (fn [m row]
            (let [[k v] ((:decode plan) row)]
              (assoc-in m [(parse-long (subs (:ancestor_id row) 4)) k] v)))
          {} (w/execute db ["select * from totals where ancestor_id < ?" (fx/eid limit)])))

(defn verify! [expected actual where]
  (when-not (= expected actual)
    (throw (ex-info "Projection mismatch" {:at where :groups (count actual)}))))

(defn measure [{:keys [steps final initial]} setup edit read-groups]
  (let [start (System/nanoTime)
        _ (setup)
        build (mixed/ms start)]
    (verify! initial (read-groups 341) :backfill)
    (let [samples (mapv (fn [step]
                          (let [t (System/nanoTime)
                                rows (edit step)
                                ack (mixed/ms t)
                                t2 (System/nanoTime)
                                actual (read-groups 21)
                                read-ms (mixed/ms t2)]
                            (verify! (:expected step) actual (:id step))
                            [ack read-ms rows])) steps)
          timed (subvec samples 8)]
      (verify! final (read-groups 341) :final)
      (cond-> {:buildMs build :ack (mixed/stats (map first timed))
               :read (mixed/stats (map second timed)) :verified (count samples)}
        (some? (last (first timed))) (assoc :sqlRows (mapv last timed))))))

(defn rama-run [cm scenario facts schedule]
  (let [m (r/get-module-name module/Chart)
        depot (r/foreign-depot cm m "*finance")
        q (r/foreign-query cm m "projected")
        org (str (random-uuid))
        ;; Only immutable rows share pages. Each writable row has its own key.
        ids (zipmap (distinct (map :id (:steps schedule))) (range))
        send! (fn [key xs]
                (r/foreign-append! depot {:org org :key key
                                          :facts (mapv #(hand/rama-fact scenario %) xs)} :ack)
                nil)]
    (measure schedule
             #(do (doseq [[id key] ids :when (facts id)] (send! key [(facts id)]))
                  (doseq [[i page] (map-indexed vector (partition-all 128 (vals (apply dissoc facts (keys ids)))))]
                    (send! (+ (count ids) i) page)))
             (fn [{:keys [id fact]}] (send! (ids id) (if fact [fact] [])))
             #(into {} (r/foreign-invoke-query q org (long %))))))

(defn run-experiment [cm]
  (let [rows (fx/access-data)
        facts (into (sorted-map) (map (juxt :id identity) (map normalize (concat (:people rows) (:jobs rows)))))
        seed 8217
        engines [:manual :generated :rama]]
    {:workload "declarative" :date (str (java.time.Instant/now)) :seed seed
     :results
     (vec (for [[scenario spec] p/scenarios
                :let [compiled (p/plan spec)
                      workload (assoc (schedule compiled facts (trace seed))
                                      :initial (p/reference compiled (vals facts) 341))]
                trial (range 3)
                engine (take 3 (drop trial (cycle engines)))]
            (do
              (println scenario trial engine)
              (assoc
               (if (= engine :rama)
                 (rama-run cm scenario facts workload)
                 (fx/with-fixture rows
                   (fn [db]
                     (let [plan (if (= engine :manual) (hand/plan scenario) compiled)]
                       (measure workload #(install! db plan)
                                #(pg-edit! db plan %) #(pg-read db plan %))))))
               :scenario scenario :trial (inc trial) :engine engine))))}))

(defn -main [& _]
  (try
    (with-open [cm (r/open-cluster-manager {"conductor.host" (or (System/getenv "RAMA_HOST") "127.0.0.1")})]
      (println (json/write-value-as-string (run-experiment cm))))
    (finally (shutdown-agents))))
