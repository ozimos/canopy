(ns chart.pg
  (:require [chart.fixture :as fx]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]))

(defn tree [people edges jobs units totals]
  (let [names (into {} (map (juxt :unit_id :name) units))
        children (group-by :manager_id edges)
        openings (group-by :reporting_manager jobs)]
    {:employees (:active_employee_count totals) :open (:chart_headcount_count totals)
     :people (mapv (fn [p]
                     (let [id (:employee_id p)]
                       {:id id :name (str (:first_name p) " " (:last_name p))
                        :title (:job_title p) :team (names (:unit_id p))
                        :level (:min_depth p) :salary (:base_salary p)
                        :children (mapv :reportee_id (children id))
                        :roles (mapv #(select-keys % [:request_id :title :status]) (openings id))}))
                   people)}))

(defn read-tree [db depth]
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
              (query ["select request_id,title,status,reporting_manager from headcount_requests
                       where org_id=? and status='approved' and reporting_manager=any(?)
                       order by created_at,request_id" fx/org ids])
              (query ["select unit_id,name from org_units where org_id=?" fx/org])
              (first (query ["select * from org_workforce_totals where org_id=?" fx/org])))
        (finally (.free ids))))))
