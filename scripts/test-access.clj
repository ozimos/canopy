(require '[chart.access :as a] '[chart.fixture :as fx] '[chart.pg :as pg])
(let [{:keys [people edges jobs]} (fx/access-data)
      tree (pg/tree (take 21 people) edges jobs fx/units {:access true :active_employee_count 8000
                                                         :chart_headcount_count 2000})
      view #(a/project tree (a/by-id %))
      paid #(filter (fn [row] (contains? row :salary)) %)
      roles #(mapcat :roles (:people %))]
  (doseq [id (keys a/by-id)]
    (let [result (view id)]
      (assert (= (map :id (:people tree)) (map :id (:people result))))
      (assert (= (:open result) (count (roles result))))))
  (assert (= [0 12 3 0 21] (map (comp :open view :id) a/users)))
  (assert (empty? (paid (:people (view "staff")))))
  (assert (empty? (paid (roles (view "recruiter")))))
  (assert (= 21 (count (paid (:people (view "payroll"))))))
  (assert (= 21 (count (paid (roles (view "director"))))))
  (assert (= ["req-00000" "req-00016"] (map :request_id (paid (roles (view "partner"))))))
  (assert (= ["emp-00005" "emp-00013"] (map :id (paid (:people (view "partner"))))))
  (assert (= (view "staff") (view "unknown")))
  (assert (not (a/allowed? [{:action "pay" :team "Design" :track "IC" :maxLevel 5}
                             {:action "pay" :team "Engineering" :track "M" :maxLevel 5}]
                            "pay" {:team "Engineering" :track "IC" :grade 5})))
  (println "Access checks passed"))
