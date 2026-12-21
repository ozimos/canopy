(require '[chart.rollup :as roll] '[chart.access :as access])
(let [facts [[[0 1] ["Engineering" "IC" 5] [1 0 100 0]]
             [[0 1] ["Engineering" "IC" 6] [0 1 0 70]]
             [[0 2] ["Design" "M" 4] [0 1 0 80]]
             [[0 2] ["Engineering" "IC" 4] [0 1 0 90]]]
      page {:facts facts}
      groups (roll/runtime [page] 3)
      summary (fn [id viewer]
                (roll/visible (groups id) (:grants (access/by-id viewer))))
      values #(mapv % [:employees :open :payroll :budget :cost])]
  (assert (= [1 2 100 90 190] (values (summary 0 "partner"))))
  (assert (= [1 1 100 0 100] (values (summary 1 "partner"))))
  (assert (= [0 1 0 90 90] (values (summary 2 "partner"))))
  (assert (= [1 0 100 0 100] (values (summary 0 "payroll"))))
  (assert (= [1 0 0 0 0] (values (summary 0 "staff"))))
  (assert (= [1 2 0 0 0] (values (summary 0 "recruiter")))
          "Recruiter cannot see management openings")
  (assert (= [1 3 100 240 340] (values (summary 0 "director"))))
  (assert (empty? (:breakdown (summary 2 "staff"))))
  (assert (= (select-keys groups [0]) (roll/runtime [page] 1)))
  (assert (= groups (merge-with #(roll/merge-change %2 %1) groups (into {} (roll/changes page page)))))
  (println "Financial policy tests passed"))
