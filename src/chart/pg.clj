(ns chart.pg
  (:require [chart.fixture :as fx]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]))

(defn tree [people edges jobs units totals]
  (let [names (into {} (map (juxt :unit_id :name) units))
        role (fn [job]
               (cond-> (select-keys job [:request_id :title :status])
                 (:job_track job) (assoc :team (names (:unit_id job)) :track (:job_track job)
                                         :grade (:job_level job) :salary (:base_salary job))))
        children (group-by :manager_id edges)
        openings (group-by :reporting_manager jobs)]
    {:employees (:active_employee_count totals) :open (:chart_headcount_count totals)
     :people (mapv (fn [p]
                     (let [id (:employee_id p)]
                       (cond-> {:id id :name (str (:first_name p) " " (:last_name p))
                        :title (:job_title p) :team (names (:unit_id p))
                        :level (:min_depth p) :salary (:base_salary p)
                        :children (mapv :reportee_id (children id))
                        :roles (mapv role (openings id))}
                         (:access totals) (assoc :track (:job_track p) :grade (:job_level p)))))
                   people)}))

(defn read-tree
  ([db depth] (read-tree db depth false))
  ([db depth access?]
  (jdbc/with-transaction [c db {:read-only true}]
    (let [query #(jdbc/execute! c % {:builder-fn rs/as-unqualified-maps})
          people (query ["select e.*, m.*, r.depth as min_depth
                          from org_reporting_roots t join reporting_closure r
                          on t.org_id=r.org_id and t.employee_id=r.ancestor_id
                          join employees e on e.employee_id=r.descendant_id and e.org_id=r.org_id
                          join employments m on m.employee_id=e.employee_id and m.org_id=e.org_id
                          where t.org_id=? and r.depth<=? and r.valid_to is null
                          and e.status='active' and m.status='active' order by e.employee_id"
                         fx/org depth])
          ids (.createArrayOf c "text" (into-array String (map :employee_id people)))]
      (try
        (tree people
              (query ["select manager_id,reportee_id from reporting_edges
                       where org_id=? and manager_id=any(?) and valid_to is null
                       order by manager_id,reportee_id" fx/org ids])
              (query [(str "select request_id,title,status,reporting_manager"
                           (when access? ",unit_id,job_track,job_level,base_salary")
                           " from headcount_requests
                       where org_id=? and status='approved' and reporting_manager=any(?)
                       order by created_at,request_id") fx/org ids])
              (query ["select unit_id,name from org_units where org_id=?" fx/org])
              (assoc (first (query ["select * from org_workforce_totals where org_id=?" fx/org])) :access access?))
        (finally (.free ids)))))))
