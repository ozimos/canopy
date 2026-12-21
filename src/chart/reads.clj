(ns chart.reads
  (:require [chart.fixture :as fx] [chart.pg :as pg] [chart.module :as m]
            [com.rpl.rama :as r] [com.rpl.rama.path :as path]))

;; Store raw facts in bounded pages. A manager owns outgoing edges, including
;; the ids just below the visible boundary, and their open roles.
(defn seed! [cm {:keys [people edges jobs access]}]
  (let [module (r/get-module-name m/Chart)
        depot (r/foreign-depot cm module "*pages")
        stream (str (random-uuid))
        reports (group-by :manager_id edges)
        roles (group-by :reporting_manager jobs)]
    (doseq [[level rows] (group-by :min_depth people)
            [i group] (map-indexed vector (partition-all 128 rows))]
      (r/foreign-append! depot
        (cond-> {:org stream :key (+ (* 1000 level) i) :level level
                 :people (vec group)
                 :edges (vec (mapcat (comp reports :employee_id) group))
                 :jobs (vec (mapcat (comp roles :employee_id) group))}
          (zero? level) (assoc :units fx/units
                               :totals {:access access :active_employee_count (count people)
                                        :chart_headcount_count (count jobs)})) :ack))
    [stream (r/foreign-pstate cm module "$$levels")]))

(defn rama-chart [[stream state] bounded? depth]
  (let [pages (r/foreign-select [(path/keypath stream)
                                 (path/sorted-map-range 0 (* 1000 (if bounded? (inc depth) 100)))
                                 path/MAP-VALS] state)
        visible (sort-by :key (filter #(<= (:level %) depth) pages))
        {:keys [units totals]} (first visible)
        people (vec (mapcat :people visible))
        jobs (vec (mapcat :jobs visible))]
    (pg/tree people (mapcat :edges visible) jobs units totals)))

(defn engines [db index access?]
  (let [sql (if-let [adapter (System/getenv "CHART_SQL_READER")]
              (requiring-resolve (symbol adapter)) pg/read-tree)]
    {"pg" (if access? #(pg/read-tree db % true) #(sql db %))
     "bounded" #(rama-chart index true %)
     "broad" #(rama-chart index false %)}))
