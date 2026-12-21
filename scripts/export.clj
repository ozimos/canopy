(require '[chart.fixture :as fx] '[chart.pg :as pg] '[chart.access :as access]
         '[chart.finance :as finance] '[chart.rollup :as roll] '[jsonista.core :as json])
(let [{:keys [people edges jobs] :as rows} (fx/access-data)
      visible (filterv #(<= (:min_depth %) 4) people)
      tree (pg/tree visible edges jobs fx/units {:access true :active_employee_count (count people)})
      groups (roll/runtime (finance/pages "preview" rows) (count visible))]
  (assert (= 341 (count visible) (count groups)))
  (spit "site/chart.json" (json/write-value-as-string
                           {:people (:people tree) :users access/users :teams fx/teams
                            :groups (mapv #(vec (sort-by key (groups %))) (range (count visible)))})))
