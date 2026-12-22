;; Run with the optional pay-band.patch on a disposable fixture.
(require '[chart.fixture :as fx] '[chart.finance :as finance] '[chart.worker :as w]
         '[chart.module :as m] '[com.rpl.rama :as r])
(try
  (let [rows (fx/access-data)
        org (str (random-uuid))
        i 4101
        row (get-in rows [:people i])
        page-id (quot i 128)
        page ((finance/pages org rows) page-id)
        edit (assoc-in page [:facts (mod i 128)] (finance/fact (update row :base_salary + 10000)))]
    (fx/with-fixture rows
      (fn [db]
        (with-open [cm (r/open-cluster-manager {"conductor.host" "127.0.0.1"})]
          (let [{:keys [sources send!]} (finance/init! db cm rows org {})
                initial (finance/check! sources 21)
                sql "update employments set base_salary=base_salary+? where employee_id=?"]
            (assert (every? #(= 4 (count %)) (keys (initial 0))))
            (w/transactional! db (:employee_id row) [sql 10000 (:employee_id row)])
            (send! edit)
            (let [changed (finance/check! sources 21)]
              (assert (not= (map (fn [[k v]] [k (first v)]) (sort (initial 0)))
                            (map (fn [[k v]] [k (first v)]) (sort (changed 0))))))
            (w/change! db (:employee_id row) [sql -10000 (:employee_id row)])
            (w/drain! db)
            (send! page)
            (assert (= initial (finance/check! sources 21)))
            (println "Fourth dimension, band crossing and restoration passed"))))))
  (finally (shutdown-agents)))
