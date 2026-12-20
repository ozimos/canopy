(require '[chart.fixture :as fx] '[chart.pg :as pg] '[jsonista.core :as json])
(let [{:keys [people edges jobs]} (fx/data)
      visible (filterv #(<= (:min_depth %) 4) people)
      tree (pg/tree visible edges jobs fx/units
                    {:active_employee_count (count people) :chart_headcount_count (count jobs)})]
  (assert (= 341 (count visible)))
  (spit "site/chart.json" (json/write-value-as-string tree)))
