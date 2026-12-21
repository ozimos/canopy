(require '[chart.fixture :as fx] '[chart.pg :as pg] '[chart.access :as access] '[jsonista.core :as json])
(let [{:keys [people edges jobs]} (fx/access-data)
      visible (filterv #(<= (:min_depth %) 4) people)
      tree (pg/tree visible edges jobs fx/units {:access true :active_employee_count (count people)})]
  (assert (= 341 (count visible)))
  (spit "site/chart.json" (json/write-value-as-string
                           {:people (:people tree) :users access/users :teams fx/teams})))
