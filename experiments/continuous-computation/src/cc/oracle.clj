(ns cc.oracle
  "Non-incremental full reference recomputation from raw event log.
   Zero delta math, zero cached rollups — recomputes every unit, subtree,
   manager span, alert, scenario variance, and tenant summary from scratch.
   Used to verify incremental PG, Rama stream, and Rama microbatch engines."
  (:require [cc.model :as m]))

(defn- apply-raw-fact
  "Updates ONLY raw entity maps (employees, requests, budgets, scenarios)
   with zero incremental derived computation."
  [raw ev]
  (case (:type ev)
    :hire
    (assoc-in raw [:employees (:employee_id ev)]
              {:employee_id   (:employee_id ev)
               :unit_id       (:unit_id ev)
               :manager_id    (:manager_id ev)
               :base_salary   (long (:base_salary ev))
               :start_month   (long (:start_month ev))
               :exit_month    nil
               :status        "active"
               :is_manager    (boolean (:is_manager ev))
               :hired_in_year (boolean (:hired_in_year ev))})

    :raise
    (if-let [emp (get-in raw [:employees (:employee_id ev)])]
      (if (= "active" (:status emp))
        (assoc-in raw [:employees (:employee_id ev) :base_salary] (long (:base_salary ev)))
        raw)
      raw)

    :transfer
    (if-let [emp (get-in raw [:employees (:employee_id ev)])]
      (if (= "active" (:status emp))
        (let [nu (or (:unit_id ev) (:unit_id emp))
              nm (if (contains? ev :manager_id) (:manager_id ev) (:manager_id emp))]
          (assoc-in raw [:employees (:employee_id ev)] (assoc emp :unit_id nu :manager_id nm)))
        raw)
      raw)

    :terminate
    (if-let [emp (get-in raw [:employees (:employee_id ev)])]
      (if (= "active" (:status emp))
        (let [exit-m (max (long (:start_month emp)) (long (:exit_month ev)))]
          (assoc-in raw [:employees (:employee_id ev)] (assoc emp :status "terminated" :exit_month exit-m)))
        raw)
      raw)

    :open-req
    (assoc-in raw [:requests (:request_id ev)]
              {:request_id    (:request_id ev)
               :unit_id       (:unit_id ev)
               :manager_id    (:manager_id ev)
               :target_salary (long (:target_salary ev))
               :start_month   (long (:start_month ev))
               :status        "open"})

    :fill-req
    (let [req (get-in raw [:requests (:request_id ev)])]
      (if (and req (= "open" (:status req)))
        (-> raw
            (assoc-in [:requests (:request_id ev) :status] "filled")
            (assoc-in [:employees (:employee_id ev)]
                      {:employee_id   (:employee_id ev)
                       :unit_id       (:unit_id req)
                       :manager_id    (or (:manager_id ev) (:manager_id req))
                       :base_salary   (long (or (:base_salary ev) (:target_salary req)))
                       :start_month   (long (or (:start_month ev) (:start_month req)))
                       :exit_month    nil
                       :status        "active"
                       :is_manager    (boolean (:is_manager ev))
                       :hired_in_year true}))
        raw))

    :cancel-req
    (let [req (get-in raw [:requests (:request_id ev)])]
      (if (and req (= "open" (:status req)))
        (assoc-in raw [:requests (:request_id ev) :status] "cancelled")
        raw))

    :set-budget
    (assoc-in raw [:budgets (:unit_id ev)]
              {:unit_id        (:unit_id ev)
               :annual_budget  (long (:annual_budget ev))
               :monthly_budget (long (:monthly_budget ev))})

    :set-scenario
    (assoc-in raw [:scenarios (:scenario_id ev)]
              {:scenario_id     (:scenario_id ev)
               :merit_bps       (long (:merit_bps ev))
               :merit_month     (long (:merit_month ev))
               :benefits_bps    (long (:benefits_bps ev))
               :hiring_mult_bps (long (:hiring_mult_bps ev))})))

(defn recompute-from-raw
  "Given raw {:employees :requests :budgets :scenarios :version},
   recomputes every rollup, span, intelligence record, alert, and summary from scratch."
  [raw]
  (let [emps (:employees raw)
        reqs (:requests raw)
        budgets (:budgets raw)
        scenarios (:scenarios raw)
        ;; 1. Build subtree rollups by direct full scan of all employees & requests
        subtree-rollups
        (let [base (reduce-kv
                    (fn [acc _ emp]
                      (let [c (m/employee-rollup emp)]
                        (reduce #(update %1 %2 m/rollup-add c)
                                acc
                                (m/unit-ancestors (:unit_id emp)))))
                    {}
                    emps)]
          (reduce-kv
           (fn [acc _ req]
             (let [c (m/request-rollup req)]
               (reduce #(update %1 %2 m/rollup-add c)
                       acc
                       (m/unit-ancestors (:unit_id req)))))
           base
           reqs))
        ;; 2. Compute intelligence and budget alerts for all 13 units
        unit-intel (into {}
                         (for [uid m/all-unit-ids]
                           [uid (m/compute-unit-intelligence uid (get subtree-rollups uid)
                                                             (get budgets uid) scenarios)]))
        budget-alerts (into {}
                            (keep (fn [[uid u]]
                                    (when-let [a (m/budget-alert-for u)]
                                      [uid a]))
                                  unit-intel))
        ;; 3. Full scan of active employees for manager spans & restructuring alerts
        direct-counts (reduce-kv
                       (fn [acc _ emp]
                         (if (and (= "active" (:status emp)) (:manager_id emp))
                           (update acc (:manager_id emp) (fnil inc 0))
                           acc))
                       {}
                       emps)
        all-mgrs (set (concat (keys direct-counts)
                              (keep (fn [[eid emp]]
                                      (when (and (= "active" (:status emp)) (:is_manager emp))
                                        eid))
                                    emps)))
        spans (into {}
                    (for [mid all-mgrs
                          :let [cnt (long (get direct-counts mid 0))
                                emp (get emps mid)
                                is-mgr? (and emp (= "active" (:status emp)) (boolean (:is_manager emp)))
                                st (m/span-status cnt is-mgr?)]]
                      [mid {:manager_id mid :unit_id (:unit_id emp)
                            :direct_reports cnt :status st}]))
        r-alerts (into {}
                       (keep (fn [[mid s]]
                               (when-let [a (m/restructure-alert-for
                                             mid (:direct_reports s) (:status s) (:unit_id s))]
                                 [mid a]))
                             spans))
        summary (m/compute-tenant-summary unit-intel budget-alerts r-alerts)]
    {:version            (long (:version raw))
     :tenant_summary     summary
     :unit_intelligence  (into (sorted-map) unit-intel)
     :budget_alerts      (into (sorted-map) budget-alerts)
     :manager_spans      (into (sorted-map) spans)
     :restructure_alerts (into (sorted-map) r-alerts)}))

(defn recompute-all
  "Applies events with event_id deduplication and returns canonical comparable snapshot."
  [events]
  (loop [evs events
         seen #{}
         raw {:employees {} :requests {} :budgets {} :scenarios m/default-scenarios :version 0}]
    (if (empty? evs)
      (recompute-from-raw raw)
      (let [ev (first evs)
            eid (:event_id ev)]
        (if (contains? seen eid)
          (recur (rest evs) seen raw)
          (recur (rest evs)
                 (conj seen eid)
                 (-> (apply-raw-fact raw ev)
                     (update :version inc))))))))

(defn diff-snapshots
  "Returns a human-readable diff map if two snapshots differ, or nil if equal."
  [expected actual]
  (when (not= expected actual)
    (let [keys-to-check [:version :tenant_summary :budget_alerts :restructure_alerts :manager_spans :unit_intelligence]]
      (into {}
            (keep (fn [k]
                    (let [e (get expected k)
                          a (get actual k)]
                      (when (not= e a)
                        [k (if (and (map? e) (map? a))
                             (let [all-k (set (concat (keys e) (keys a)))]
                               (into {}
                                     (keep (fn [subk]
                                             (when (not= (get e subk) (get a subk))
                                               [subk {:expected (get e subk) :actual (get a subk)}]))
                                           (take 5 (filter #(not= (get e %) (get a %)) (sort all-k))))))
                             {:expected e :actual a})])))
                  keys-to-check)))))
