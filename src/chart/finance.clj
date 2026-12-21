(ns chart.finance
  (:require [chart.access :as access] [chart.bench :as bench] [chart.fixture :as fx]
            [chart.module :as m] [chart.rollup :as roll] [chart.worker :as worker]
            [com.rpl.rama :as r]))

(defn fact [row]
  (let [employee (:employee_id row)
        owner (parse-long (subs (or employee (:reporting_manager row)) 4))
        path (vec (take 5 (reverse (fx/lineage owner))))
        team (fx/teams (parse-long (subs (:unit_id row) 1)))]
    [path [team (:job_track row) (:job_level row)]
     (if employee [1 0 (:base_salary row) 0] [0 1 0 (:base_salary row)])]))

(defn pages [org rows]
  (mapv (fn [i batch] {:org org :key i :facts (mapv fact batch)})
        (range) (partition-all 128 (concat (:people rows) (:jobs rows)))))

(defn attach [tree groups user]
  (update (access/project tree user) :people
          (fn [people]
            (mapv (fn [p]
                    (let [id (parse-long (subs (:id p) 4))]
                      (assoc p :summary (roll/visible (or (get groups id) (throw (ex-info "Missing group" {:id id}))) (:grants user)))))
                  people))))

(def order ["pg-live" "pg-view" "rama-live" "rama-view"])

(defn readers [engines sources user]
  (into {} (for [[name source] sources]
             [name (fn [depth]
                     (let [tree ((engines (if (.startsWith name "pg") "pg" "bounded")) depth)]
                       ;; Match the Long keys in the subindexed PState range.
                       (attach tree (source (long (count (:people tree)))) user)))])))

(defn check! [sources limit]
  (let [values (mapv #((sources %) limit) order)]
    (doseq [[name groups] (map vector order values)]
      (when-not (and (= limit (count groups)) (= (first values) groups))
        (throw (ex-info "Financial groups differ" {:reader name :limit limit :count (count groups)}))))
    (first values)))

(defn init! [db cm rows org engines]
  (let [module (r/get-module-name m/Chart)
        depot (r/foreign-depot cm module "*finance")
        send! #(r/foreign-append! depot % :ack)
        query (fn [name]
                (let [q (r/foreign-query cm module name)]
                  #(r/foreign-invoke-query q org %)))
        sources {"pg-live" #(worker/read-groups db false %)
                 "pg-view" #(worker/read-groups db true %)
                 "rama-live" (query "runtime") "rama-view" (comp #(into {} %) (query "projected"))}
        batches (pages org rows)]
    (worker/setup! db)
    (let [job (future (worker/drain! db))]
      (run! send! batches)
      @job)
    ;; Exercise a pay raise and a vacancy moving across permission scopes.
    ;; These rows are below display depth four. Restore before timing.
    (let [initial (check! sources 341)
          root (fn [groups viewer] (roll/visible (groups 0) (:grants (access/by-id viewer))))]
      (doseq [[i before after sql restore]
              [[4097 "emp-04097" (update (get-in rows [:people 4097]) :base_salary + 500)
                "update employments set base_salary=base_salary+500 where employee_id=?"
                "update employments set base_salary=base_salary-500 where employee_id=?"]
               [8800 "req-00800" (assoc (get-in rows [:jobs 800]) :unit_id "u2")
                "update headcount_requests set unit_id='u2' where request_id=?"
                "update headcount_requests set unit_id='u1' where request_id=?"]]]
        (let [page (batches (quot i 128))
              changed (assoc-in page [:facts (mod i 128)] (fact after))]
          (worker/change! db before [sql before])
          @(future (worker/drain! db))
          (send! changed)
          (send! changed)
          (let [updated (check! sources 341)]
            (if (:employee_id after)
              (assert (= 500 (- (:payroll (root updated "director"))
                                (:payroll (root initial "director")))))
              (do
                (assert (= 1 (- (:open (root initial "partner")) (:open (root updated "partner")))))
                (assert (= (:base_salary after) (- (:budget (root initial "partner"))
                                                    (:budget (root updated "partner")))))))
            (assert (= (root initial "staff") (root updated "staff"))))
          (worker/change! db before [restore before])
          @(future (worker/drain! db))
          (send! page)
          (assert (= initial (check! sources 341))))))
    (doseq [depth (range 5)]
      (let [limit (reduce + (take (inc depth) (iterate #(* 4 %) 1)))
            groups (check! sources limit)]
        (doseq [user access/users]
          (let [root (roll/visible (groups 0) (:grants user))]
            (assert (= 8000 (:employees root)))
            (when (= (:id user) "staff") (assert (= 0 (:cost root) (:open root))))
            (when (= (:id user) "director") (assert (= 2000 (:open root))))))))
    (println "Verified four financial readers, five depths, salary and vacancy changes, replay and restore")
    {:db db :engines engines :sources sources :batches batches :send! send!
     :readers (fn [user] (readers engines sources user))}))

(defn measure [paths depth user]
  (let [tree ((paths "pg-live") depth)]
    (doseq [name (rest order)]
      (let [other ((paths name) depth)]
        (when-not (= tree other)
          (throw (ex-info "Chart or financial summary mismatch" {:reader name})))))
    {:date (str (java.time.Instant/now)) :mode "Subtree financials" :workload "finance"
     :viewer (:id user) :depth depth :people (count (:people tree)) :roles (:open tree)
     :summary (get-in tree [:people 0 :summary])
     :results (vec (for [clients [1 4] name order]
                     (bench/phase name (paths name) depth clients)))}))
