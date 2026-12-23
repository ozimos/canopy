(ns rp.oracle
  "Pure-Clojure reference evaluator for the reactive planning model.
   Cross-checked against the independent Python oracle in scripts/oracle.py."
  (:require [rp.core :as core]))

(defn apply-edit-to-state
  "Applies one deterministic edit map to an in-memory model state map."
  [state edit]
  (let [fx-map (:fx_rates state)]
    (case (:op edit)
      "salary_edit"
      (let [eid (:entity_id edit)]
        (update-in state [:employees eid]
                   (fn [e]
                     (when-not e (throw (ex-info "Unknown employee" {:id eid})))
                     (let [ccy (or (:new_currency edit) (:currency e))
                           new-sal (if (contains? edit :new_salary)
                                     (long (:new_salary edit))
                                     (+ (long (:base_salary e)) (long (:delta_salary edit 0))))]
                       (assoc e
                              :currency ccy
                              :base_salary new-sal
                              :usd_salary (core/to-usd new-sal (fx-map ccy)))))))

      "transfer"
      (let [eid (:entity_id edit)]
        (update-in state [:employees eid]
                   (fn [e]
                     (when-not e (throw (ex-info "Unknown employee" {:id eid})))
                     (cond-> (assoc e :unit_id (:new_unit_id edit))
                       (:new_track edit) (assoc :job_track (:new_track edit))
                       (:new_level edit) (assoc :job_level (long (:new_level edit)))))))

      "hiring_plan_add"
      (let [rid (:entity_id edit)
            ccy (:currency edit)
            sal (long (:base_salary edit))]
        (assoc-in state [:vacancies rid]
                  {:request_id rid
                   :title (:title edit)
                   :status (or (:status edit) "planned")
                   :reporting_manager (:reporting_manager edit)
                   :unit_id (:unit_id edit)
                   :job_track (:job_track edit)
                   :job_level (long (:job_level edit))
                   :hire_quarter (:hire_quarter edit)
                   :base_salary sal
                   :currency ccy
                   :usd_salary (core/to-usd sal (fx-map ccy))}))

      "hiring_plan_update"
      (let [rid (:entity_id edit)]
        (update-in state [:vacancies rid]
                   (fn [v]
                     (when-not v (throw (ex-info "Unknown vacancy" {:id rid})))
                     (let [ccy (or (:new_currency edit) (:currency v))
                           sal (if (contains? edit :new_salary)
                                 (long (:new_salary edit))
                                 (long (:base_salary v)))]
                       (assoc v
                              :unit_id (or (:new_unit_id edit) (:unit_id v))
                              :hire_quarter (or (:new_quarter edit) (:hire_quarter v))
                              :status (or (:new_status edit) (:status v))
                              :currency ccy
                              :base_salary sal
                              :usd_salary (core/to-usd sal (fx-map ccy)))))))

      "budget_edit"
      (let [key [(:unit_id edit) (:quarter edit)]]
        (update-in state [:budgets key]
                   (fn [b]
                     (when-not b (throw (ex-info "Unknown budget" {:key key})))
                     (let [ccy (:currency b)
                           new-b (if (contains? edit :new_budget)
                                   (long (:new_budget edit))
                                   (+ (long (:budget_local b)) (long (:delta_budget edit 0))))]
                       (assoc b
                              :budget_local new-b
                              :budget_usd (core/to-usd new-b (fx-map ccy)))))))

      "fx_rate_edit"
      (let [ccy (:currency edit)
            rate (long (:rate_micro edit))
            reprice #(if (= ccy (:currency %))
                       (assoc % :usd_salary (core/to-usd (:base_salary %) rate))
                       %)]
        (-> state
            (assoc-in [:fx_rates ccy] rate)
            (update :employees #(update-vals % reprice))
            (update :vacancies #(update-vals % reprice))
            (update :budgets #(update-vals % (fn [b]
                                               (if (= ccy (:currency b))
                                                 (assoc b :budget_usd (core/to-usd (:budget_local b) rate))
                                                 b)))))))))

(defn fixture->state [fixture]
  {:fx_rates (into {} (map (juxt :currency :rate_micro) (:fx_rates fixture)))
   :units (into {} (map (juxt :unit_id identity) (:units fixture)))
   :employees (into {} (map (juxt :employee_id identity) (:people fixture)))
   :vacancies (into {} (map (juxt :request_id identity) (:vacancies fixture)))
   :budgets (into {} (map (juxt (juxt :unit_id :quarter) identity) (:budgets fixture)))})

(defn authorize-and-rollup
  "Computes the exact authorized summary view for `grants` from `state`."
  [state grants]
  (let [empty-dept (fn [uid]
                     {:unit_id uid
                      :name (core/unit-name-by-id uid)
                      :emp_count 0
                      :vac_count 0
                      :visible_payroll_usd 0
                      :visible_vac_budget_usd 0
                      :budget_usd 0
                      :variance_usd 0
                      :by_currency {}
                      :by_quarter {"Q1" {:vac_count 0 :vac_budget_usd 0 :budget_usd 0}
                                   "Q2" {:vac_count 0 :vac_budget_usd 0 :budget_usd 0}
                                   "Q3" {:vac_count 0 :vac_budget_usd 0 :budget_usd 0}
                                   "Q4" {:vac_count 0 :vac_budget_usd 0 :budget_usd 0}}})
        depts0 (into (sorted-map) (map (fn [u] [(:unit_id u) (empty-dept (:unit_id u))]) core/units))
        pay-unit-set (set (core/budget-unit-ids grants))
        depts1 (reduce-kv
                (fn [ds _ e]
                  (if (= "active" (:status e))
                    (let [uid (:unit_id e)
                          attrs {:team (core/unit-name-by-id uid)
                                 :track (:job_track e)
                                 :grade (:job_level e)}
                          can-pay? (core/allowed? grants "pay" attrs)]
                      (update ds uid
                              (fn [d]
                                (cond-> (update d :emp_count inc)
                                  can-pay? (-> (update :visible_payroll_usd + (:usd_salary e))
                                               (update-in [:by_currency (:currency e)]
                                                          (fnil + 0) (:base_salary e)))))))
                    ds))
                depts0
                (:employees state))
        depts2 (reduce-kv
                (fn [ds _ v]
                  (if (contains? #{"approved" "planned"} (:status v))
                    (let [uid (:unit_id v)
                          attrs {:team (core/unit-name-by-id uid)
                                 :track (:job_track v)
                                 :grade (:job_level v)}
                          can-open? (core/allowed? grants "open" attrs)
                          can-pay? (and can-open? (core/allowed? grants "pay" attrs))
                          q (:hire_quarter v)]
                      (if-not can-open?
                        ds
                        (update ds uid
                                (fn [d]
                                  (cond-> (-> d
                                              (update :vac_count inc)
                                              (update-in [:by_quarter q :vac_count] inc))
                                    can-pay? (-> (update :visible_vac_budget_usd + (:usd_salary v))
                                                 (update-in [:by_quarter q :vac_budget_usd] + (:usd_salary v))
                                                 (update-in [:by_currency (:currency v)]
                                                            (fnil + 0) (:base_salary v))))))))
                    ds))
                depts1
                (:vacancies state))
        depts3 (reduce-kv
                (fn [ds [uid q] b]
                  (if (contains? pay-unit-set uid)
                    (update ds uid
                            (fn [d]
                              (-> d
                                  (update :budget_usd + (:budget_usd b))
                                  (update-in [:by_quarter q :budget_usd] + (:budget_usd b)))))
                    ds))
                depts2
                (:budgets state))
        depts-final (vec (for [[_ d] depts3]
                           (let [cost (+ (:visible_payroll_usd d) (:visible_vac_budget_usd d))]
                             (assoc d
                                    :visible_cost_usd cost
                                    :variance_usd (- (:budget_usd d) cost)
                                    :by_currency (into (sorted-map) (:by_currency d))))))
        totals (reduce (fn [t d]
                         (-> t
                             (update :emp_count + (:emp_count d))
                             (update :vac_count + (:vac_count d))
                             (update :visible_payroll_usd + (:visible_payroll_usd d))
                             (update :visible_vac_budget_usd + (:visible_vac_budget_usd d))
                             (update :visible_cost_usd + (:visible_cost_usd d))
                             (update :budget_usd + (:budget_usd d))
                             (update :variance_usd + (:variance_usd d))))
                       {:emp_count 0 :vac_count 0 :visible_payroll_usd 0
                        :visible_vac_budget_usd 0 :visible_cost_usd 0
                        :budget_usd 0 :variance_usd 0}
                       depts-final)]
    {:totals totals :departments depts-final}))
