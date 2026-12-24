(ns cc.model
  "Pure continuous workforce intelligence domain model.
   All arithmetic uses exact 64-bit integer truncation (quot) so Clojure,
   PostgreSQL bigint arithmetic, and Rama PStates agree bit-for-bit.")

(def months 12)
(def quarters 4)
(def comp-bucket-count 16)
(def comp-bucket-width 20000)
(def comp-bucket-min 60000)

(def span-under-threshold 3)
(def span-over-threshold 8)

(def default-scenarios
  {"base"   {:scenario_id "base"   :merit_bps 0   :merit_month 0 :benefits_bps 2200 :hiring_mult_bps 10000}
   "growth" {:scenario_id "growth" :merit_bps 400 :merit_month 3 :benefits_bps 2400 :hiring_mult_bps 12000}
   "freeze" {:scenario_id "freeze" :merit_bps 0   :merit_month 0 :benefits_bps 2200 :hiring_mult_bps 0}})

(def scenario-ids ["base" "growth" "freeze"])

;; Fixed depth-3 unit hierarchy per tenant: 1 root -> 3 divisions -> 9 teams (13 units).
(def unit-defs
  [{:unit_id "u-root" :parent_id nil     :name "Company"     :depth 0}
   {:unit_id "u-eng"  :parent_id "u-root" :name "Engineering" :depth 1}
   {:unit_id "u-gtm"  :parent_id "u-root" :name "GTM"         :depth 1}
   {:unit_id "u-ops"  :parent_id "u-root" :name "Operations"  :depth 1}
   {:unit_id "u-plat" :parent_id "u-eng"  :name "Platform"    :depth 2}
   {:unit_id "u-prod" :parent_id "u-eng"  :name "Product"     :depth 2}
   {:unit_id "u-data" :parent_id "u-eng"  :name "Data"        :depth 2}
   {:unit_id "u-sale" :parent_id "u-gtm"  :name "Sales"       :depth 2}
   {:unit_id "u-mktg" :parent_id "u-gtm"  :name "Marketing"   :depth 2}
   {:unit_id "u-cs"   :parent_id "u-gtm"  :name "CS"          :depth 2}
   {:unit_id "u-fin"  :parent_id "u-ops"  :name "Finance"     :depth 2}
   {:unit_id "u-hr"   :parent_id "u-ops"  :name "People"      :depth 2}
   {:unit_id "u-leg"  :parent_id "u-ops"  :name "Legal"       :depth 2}])

(def all-unit-ids (mapv :unit_id unit-defs))
(def leaf-unit-ids (mapv :unit_id (filter #(= 2 (:depth %)) unit-defs)))

(def unit-parent-map
  (into {} (map (juxt :unit_id :parent_id) unit-defs)))

(defn unit-ancestors
  "Returns inclusive lineage from unit-id up to u-root."
  [unit-id]
  (loop [cur unit-id acc []]
    (if (nil? cur)
      acc
      (recur (unit-parent-map cur) (conj acc cur)))))

(def unit-ancestors-map
  (into {} (map (juxt identity unit-ancestors) all-unit-ids)))

(defn comp-bucket
  "Maps an integer annual salary to a fixed bucket index 0..15.
   Buckets: 0 (<60k), 1 (60k..79999), ..., 14 (320k..339999), 15 (>=340k)."
  [^long salary]
  (cond
    (< salary comp-bucket-min) 0
    :else (let [idx (inc (quot (- salary comp-bucket-min) comp-bucket-width))]
            (min (dec comp-bucket-count) idx))))

(defn bucket-floor
  "Lower bound label (USD) for a compensation bucket index."
  [^long idx]
  (cond
    (<= idx 0) 0
    :else (+ comp-bucket-min (* (dec idx) comp-bucket-width))))

(defn month->quarter [^long m]
  (cond
    (< m 0) 0
    (> m 11) 3
    :else (quot m 3)))

(defn monthly-rate [^long annual-salary]
  (quot annual-salary 12))

;; Additive rollup vector per (tenant, unit).
;; All fields are exact integers and strictly invertible (+delta / -delta).
(defn zero-rollup []
  {:payroll_m  (vec (repeat months 0))
   :open_m     (vec (repeat months 0))
   :hires_q    (vec (repeat quarters 0))
   :exits_q    (vec (repeat quarters 0))
   :comp_bins  (vec (repeat comp-bucket-count 0))
   :headcount  0
   :openings   0
   :opened_req 0
   :filled_req 0
   :sum_salary 0
   :start_hc   0
   :hires_12m  0
   :exits_12m  0})

(defn zero-rollup? [r]
  (and (zero? (:headcount r))
       (zero? (:openings r))
       (zero? (:opened_req r))
       (zero? (:filled_req r))
       (zero? (:sum_salary r))
       (zero? (:start_hc r))
       (zero? (:hires_12m r))
       (zero? (:exits_12m r))
       (every? zero? (:payroll_m r))
       (every? zero? (:open_m r))
       (every? zero? (:hires_q r))
       (every? zero? (:exits_q r))
       (every? zero? (:comp_bins r))))

(defn vec-add [a b]
  (mapv (fn [^long x ^long y] (+ x y)) a b))

(defn vec-neg [a]
  (mapv (fn [^long x] (- x)) a))

(defn rollup-neg [r]
  {:payroll_m  (vec-neg (:payroll_m r))
   :open_m     (vec-neg (:open_m r))
   :hires_q    (vec-neg (:hires_q r))
   :exits_q    (vec-neg (:exits_q r))
   :comp_bins  (vec-neg (:comp_bins r))
   :headcount  (- (long (:headcount r)))
   :openings   (- (long (:openings r)))
   :opened_req (- (long (:opened_req r)))
   :filled_req (- (long (:filled_req r)))
   :sum_salary (- (long (:sum_salary r)))
   :start_hc   (- (long (:start_hc r)))
   :hires_12m  (- (long (:hires_12m r)))
   :exits_12m  (- (long (:exits_12m r)))})

(defn rollup-add [a b]
  (let [a (or a (zero-rollup))
        b (or b (zero-rollup))]
    {:payroll_m  (vec-add (:payroll_m a) (:payroll_m b))
     :open_m     (vec-add (:open_m a) (:open_m b))
     :hires_q    (vec-add (:hires_q a) (:hires_q b))
     :exits_q    (vec-add (:exits_q a) (:exits_q b))
     :comp_bins  (vec-add (:comp_bins a) (:comp_bins b))
     :headcount  (+ (long (:headcount a)) (long (:headcount b)))
     :openings   (+ (long (:openings a)) (long (:openings b)))
     :opened_req (+ (long (:opened_req a)) (long (:opened_req b)))
     :filled_req (+ (long (:filled_req a)) (long (:filled_req b)))
     :sum_salary (+ (long (:sum_salary a)) (long (:sum_salary b)))
     :start_hc   (+ (long (:start_hc a)) (long (:start_hc b)))
     :hires_12m  (+ (long (:hires_12m a)) (long (:hires_12m b)))
     :exits_12m  (+ (long (:exits_12m a)) (long (:exits_12m b)))}))

(defn employee-rollup
  "Additive contribution of a single employee record (active or terminated).
   Active employees contribute monthly payroll for months [start_month..11],
   compensation histogram bin, headcount, and sum_salary.
   Employees hired within the horizon (hired_this_year=true) contribute to hires_q/hires_12m.
   Employees present at start (hired_this_year=false) contribute to start_hc.
   Terminated employees contribute payroll for [start_month..exit_month-1] and exits_q/exits_12m."
  [emp]
  (if (nil? emp)
    (zero-rollup)
    (let [active? (= "active" (:status emp))
          salary (long (:base_salary emp))
          mrate (monthly-rate salary)
          start-m (long (:start_month emp))
          exit-m (long (or (:exit_month emp) months))
          hired-in-year? (boolean (:hired_in_year emp))
          payroll-m (mapv (fn [m]
                            (if (and (>= m start-m) (< m exit-m))
                              mrate
                              0))
                          (range months))
          hires-q (if hired-in-year?
                    (assoc (vec (repeat quarters 0)) (month->quarter start-m) 1)
                    (vec (repeat quarters 0)))
          exits-q (if (not active?)
                    (assoc (vec (repeat quarters 0)) (month->quarter (min 11 exit-m)) 1)
                    (vec (repeat quarters 0)))
          comp-bins (if active?
                      (assoc (vec (repeat comp-bucket-count 0)) (comp-bucket salary) 1)
                      (vec (repeat comp-bucket-count 0)))]
      {:payroll_m  payroll-m
       :open_m     (vec (repeat months 0))
       :hires_q    hires-q
       :exits_q    exits-q
       :comp_bins  comp-bins
       :headcount  (if active? 1 0)
       :openings   0
       :opened_req 0
       :filled_req 0
       :sum_salary (if active? salary 0)
       :start_hc   (if hired-in-year? 0 1)
       :hires_12m  (if hired-in-year? 1 0)
       :exits_12m  (if active? 0 1)})))

(defn request-rollup
  "Additive contribution of a single headcount request (open, filled, or cancelled)."
  [req]
  (if (nil? req)
    (zero-rollup)
    (let [status (:status req)
          open? (= "open" status)
          filled? (= "filled" status)
          salary (long (:target_salary req))
          mrate (monthly-rate salary)
          start-m (long (:start_month req))
          open-m (if open?
                   (mapv (fn [m] (if (>= m start-m) mrate 0)) (range months))
                   (vec (repeat months 0)))]
      {:payroll_m  (vec (repeat months 0))
       :open_m     open-m
       :hires_q    (vec (repeat quarters 0))
       :exits_q    (vec (repeat quarters 0))
       :comp_bins  (vec (repeat comp-bucket-count 0))
       :headcount  0
       :openings   (if open? 1 0)
       :opened_req 1
       :filled_req (if filled? 1 0)
       :sum_salary 0
       :start_hc   0
       :hires_12m  0
       :exits_12m  0})))

(defn delta-by-unit
  "Returns {unit-id rollup-delta} with zero entries omitted."
  [old-unit old-contrib new-unit new-contrib]
  (let [m {}
        m (if (and old-unit (not (zero-rollup? old-contrib)))
            (update m old-unit rollup-add (rollup-neg old-contrib))
            m)
        m (if (and new-unit (not (zero-rollup? new-contrib)))
            (update m new-unit rollup-add new-contrib)
            m)]
    (into {} (remove (fn [[_ v]] (zero-rollup? v))) m)))

(defn expand-ancestors
  "Expands {unit-id delta} into {ancestor-id aggregated-delta}."
  [unit-deltas]
  (reduce-kv (fn [acc unit-id delta]
               (reduce (fn [a anc]
                         (update a anc rollup-add delta))
                       acc
                       (unit-ancestors-map unit-id)))
             {}
             unit-deltas))

;; Derived calculations from additive subtree rollup + budget + scenarios.

(defn percentile-bucket-floor
  "Returns lower-bound USD of the bucket containing the target rank (1-indexed).
   pct-num / pct-den e.g. 50/100 for p50, 90/100 for p90."
  [bins ^long total ^long pct-num ^long pct-den]
  (if (<= total 0)
    0
    (let [target (max 1 (quot (+ (* total pct-num) (dec pct-den)) pct-den))]
      (loop [i 0 cum 0]
        (if (>= i comp-bucket-count)
          (bucket-floor (dec comp-bucket-count))
          (let [c (+ cum (long (nth bins i)))]
            (if (>= c target)
              (bucket-floor i)
              (recur (inc i) c))))))))

(defn min-bucket-floor [bins ^long total]
  (if (<= total 0)
    0
    (loop [i 0]
      (if (>= i comp-bucket-count) 0
          (if (pos? (long (nth bins i)))
            (bucket-floor i)
            (recur (inc i)))))))

(defn max-bucket-floor [bins ^long total]
  (if (<= total 0)
    0
    (loop [i (dec comp-bucket-count)]
      (if (< i 0) 0
          (if (pos? (long (nth bins i)))
            (bucket-floor i)
            (recur (dec i)))))))

(defn scenario-monthly-costs
  "Computes 12-month loaded cost vector under a scenario using exact integer quot."
  [rollup scenario]
  (let [merit-bps (long (:merit_bps scenario))
        merit-m (long (:merit_month scenario))
        benefits-bps (long (:benefits_bps scenario))
        hiring-bps (long (:hiring_mult_bps scenario))
        payroll-m (:payroll_m rollup)
        open-m (:open_m rollup)]
    (mapv (fn [m]
            (let [base (long (nth payroll-m m))
                  open (long (nth open-m m))
                  merit-adj (if (>= m merit-m) (quot (* base merit-bps) 10000) 0)
                  eff-base (+ base merit-adj)
                  eff-open (quot (* open hiring-bps) 10000)
                  subtotal (+ eff-base eff-open)]
              (+ subtotal (quot (* subtotal benefits-bps) 10000))))
          (range months))))

(defn cumulative-vec [xs]
  (vec (reductions + (map long xs))))

(defn crossing-month
  "First 0-based month where cumulative cost > annual_budget, or nil."
  [cum-costs ^long annual-budget]
  (loop [m 0]
    (cond
      (>= m months) nil
      (> (long (nth cum-costs m)) annual-budget) m
      :else (recur (inc m)))))

(defn compute-unit-intelligence
  "Derives the full continuous intelligence record for one unit from its
   subtree rollup, budget config, and tenant scenarios map."
  [unit-id subtree-rollup budget scenarios]
  (let [r (or subtree-rollup (zero-rollup))
        annual-budget (long (or (:annual_budget budget) 0))
        monthly-budget (long (or (:monthly_budget budget) 0))
        hc (long (:headcount r))
        bins (:comp_bins r)
        base-scen (get scenarios "base" (get default-scenarios "base"))
        base-m (scenario-monthly-costs r base-scen)
        base-cum (cumulative-vec base-m)
        base-12m (long (last base-cum))
        base-cross (crossing-month base-cum annual-budget)
        overrun-months (count (filter #(> (long %) monthly-budget) base-m))
        util-bps (quot (* base-12m 10000) (max 1 annual-budget))
        over-budget? (or (some? base-cross) (> base-12m annual-budget))
        scen-results
        (into {}
              (for [sid scenario-ids]
                (let [sc (get scenarios sid (get default-scenarios sid))
                      costs-m (scenario-monthly-costs r sc)
                      cum (cumulative-vec costs-m)
                      total (long (last cum))
                      cross (crossing-month cum annual-budget)
                      var-usd (- total base-12m)
                      var-bps (quot (* var-usd 10000) (max 1 base-12m))]
                  [sid {:costs_m       costs-m
                        :total_12m     total
                        :crossing_m    cross
                        :over_budget   (or (some? cross) (> total annual-budget))
                        :variance_usd  var-usd
                        :variance_bps  var-bps}])))
        attr-denom (max 1 (long (:start_hc r)))
        attrition-bps (quot (* (long (:exits_12m r)) 10000) attr-denom)
        fill-rate-bps (quot (* (long (:filled_req r)) 10000) (max 1 (long (:opened_req r))))]
    {:unit_id         unit-id
     :headcount       hc
     :openings        (long (:openings r))
     :annual_budget   annual-budget
     :monthly_budget  monthly-budget
     :base_costs_m    base-m
     :base_12m_cost   base-12m
     :crossing_m      base-cross
     :overrun_months  overrun-months
     :utilization_bps util-bps
     :over_budget     over-budget?
     :hires_q         (:hires_q r)
     :exits_q         (:exits_q r)
     :hires_12m       (long (:hires_12m r))
     :exits_12m       (long (:exits_12m r))
     :net_delta_12m   (- (long (:hires_12m r)) (long (:exits_12m r)))
     :attrition_bps   attrition-bps
     :opened_req      (long (:opened_req r))
     :filled_req      (long (:filled_req r))
     :fill_rate_bps   fill-rate-bps
     :sum_salary      (long (:sum_salary r))
     :mean_salary     (if (pos? hc) (quot (long (:sum_salary r)) hc) 0)
     :min_band        (min-bucket-floor bins hc)
     :p50_band        (percentile-bucket-floor bins hc 50 100)
     :p90_band        (percentile-bucket-floor bins hc 90 100)
     :max_band        (max-bucket-floor bins hc)
     :comp_bins       bins
     :scenarios       scen-results}))

(defn budget-alert-for [intel]
  (when (:over_budget intel)
    {:unit_id         (:unit_id intel)
     :severity        (if (>= (long (:utilization_bps intel)) 11500) "critical" "warning")
     :crossing_m      (:crossing_m intel)
     :overrun_months  (:overrun_months intel)
     :base_12m_cost   (:base_12m_cost intel)
     :annual_budget   (:annual_budget intel)
     :utilization_bps (:utilization_bps intel)}))

(defn span-status [^long direct-reports is-manager?]
  (cond
    (<= direct-reports 0) (if is-manager? "empty_manager" "ic")
    (> direct-reports span-over-threshold) "over"
    (< direct-reports span-under-threshold) "under"
    :else "ok"))

(defn restructure-alert-for [manager-id ^long direct-reports status unit-id]
  (when (#{"over" "under" "empty_manager"} status)
    {:manager_id     manager-id
     :unit_id        unit-id
     :direct_reports direct-reports
     :status         status
     :severity       (case status
                       "over" "high"
                       "under" "low"
                       "empty_manager" "medium")}))

(defn compute-tenant-summary
  "Builds tenant-level rolled-up summary from root intelligence + alert maps."
  [intel-by-unit budget-alerts restructure-alerts]
  (let [root (get intel-by-unit "u-root")
        scen-var (into {}
                       (for [sid scenario-ids]
                         [sid (get-in root [:scenarios sid :variance_usd] 0)]))
        newly-crossing (into {}
                             (for [sid scenario-ids]
                               [sid (count (filter (fn [[_ u]]
                                                     (and (not (:over_budget u))
                                                          (get-in u [:scenarios sid :over_budget])))
                                                   intel-by-unit))]))]
    {:headcount            (long (or (:headcount root) 0))
     :openings             (long (or (:openings root) 0))
     :base_12m_cost        (long (or (:base_12m_cost root) 0))
     :annual_budget        (long (or (:annual_budget root) 0))
     :hires_12m            (long (or (:hires_12m root) 0))
     :exits_12m            (long (or (:exits_12m root) 0))
     :over_budget_units    (count budget-alerts)
     :restructure_alerts   (count restructure-alerts)
     :scenario_variance    scen-var
     :newly_crossing_units newly-crossing}))

;; Pure single-event state transition returning updated state and affected sets.
;; Used identically by the Rama stream/microbatch topologies and verified against oracle.
(defn empty-tenant-state []
  (let [zero-intel (into {}
                         (for [uid all-unit-ids]
                           [uid (compute-unit-intelligence uid nil nil default-scenarios)]))]
    {:employees          {}
     :requests           {}
     :budgets            {}
     :scenarios          default-scenarios
     :unit_monthly       {}
     :subtree_monthly    {}
     :manager_counts     {}
     :manager_spans      {}
     :restructure_alerts {}
     :unit_intelligence  zero-intel
     :budget_alerts      {}
     :tenant_summary     (compute-tenant-summary zero-intel {} {})
     :version            0}))

(defn apply-manager-delta
  "Updates manager_counts, manager_spans, restructure_alerts for affected managers."
  [employees mgr-counts mgr-spans alerts mgr-deltas]
  (reduce-kv
   (fn [[mc ms al] mgr-id delta]
     (if (nil? mgr-id)
       [mc ms al]
       (let [new-cnt (+ (long (get mc mgr-id 0)) (long delta))
             mc' (if (zero? new-cnt) (dissoc mc mgr-id) (assoc mc mgr-id new-cnt))
             emp (get employees mgr-id)
             is-mgr? (and emp (= "active" (:status emp)) (boolean (:is_manager emp)))
             unit-id (:unit_id emp)
             st (if (or (pos? new-cnt) is-mgr?)
                  (span-status new-cnt is-mgr?)
                  nil)
             ms' (if st
                   (assoc ms mgr-id {:manager_id mgr-id :unit_id unit-id
                                     :direct_reports new-cnt :status st})
                   (dissoc ms mgr-id))
             alert (when st (restructure-alert-for mgr-id new-cnt st unit-id))
             al' (if alert
                   (assoc al mgr-id alert)
                   (dissoc al mgr-id))]
         [mc' ms' al'])))
   [mgr-counts mgr-spans alerts]
   mgr-deltas))

(defn recompute-units
  "Recomputes unit_intelligence and budget_alerts for affected unit-ids."
  [subtree-monthly budgets scenarios intel alerts affected-units]
  (reduce
   (fn [[in al] uid]
     (let [u-intel (compute-unit-intelligence uid (get subtree-monthly uid) (get budgets uid) scenarios)
           ba (budget-alert-for u-intel)]
       [(assoc in uid u-intel)
        (if ba (assoc al uid ba) (dissoc al uid))]))
   [intel alerts]
   affected-units))

(defn apply-rollup-deltas
  "Applies unit-deltas to unit_monthly and expanded ancestor deltas to subtree_monthly.
   Returns [unit_monthly' subtree_monthly' affected-ancestors]."
  [unit-monthly subtree-monthly unit-deltas]
  (if (empty? unit-deltas)
    [unit-monthly subtree-monthly #{}]
    (let [um' (reduce-kv (fn [m uid d]
                           (let [nv (rollup-add (get m uid) d)]
                             (if (zero-rollup? nv) (dissoc m uid) (assoc m uid nv))))
                         unit-monthly
                         unit-deltas)
          anc-deltas (expand-ancestors unit-deltas)
          sm' (reduce-kv (fn [m uid d]
                           (let [nv (rollup-add (get m uid) d)]
                             (if (zero-rollup? nv) (dissoc m uid) (assoc m uid nv))))
                         subtree-monthly
                         anc-deltas)]
      [um' sm' (set (keys anc-deltas))])))

(defn transition-event
  "Applies one normalized domain event to a tenant state map (without dedup;
   caller handles event_id dedup). Returns updated tenant state."
  [state event]
  (let [etype (:type event)
        emp-map (:employees state)
        req-map (:requests state)
        budgets (:budgets state)
        scenarios (:scenarios state)
        mgr-counts (:manager_counts state)
        mgr-spans (:manager_spans state)
        r-alerts (:restructure_alerts state)
        um (:unit_monthly state)
        sm (:subtree_monthly state)
        intel (:unit_intelligence state)
        b-alerts (:budget_alerts state)
        [emp-map' req-map' budgets' scenarios' unit-deltas mgr-deltas extra-units]
        (case etype
          :hire
          (let [eid (:employee_id event)
                old (get emp-map eid)
                new {:employee_id   eid
                     :unit_id       (:unit_id event)
                     :manager_id    (:manager_id event)
                     :base_salary   (long (:base_salary event))
                     :start_month   (long (:start_month event))
                     :exit_month    nil
                     :status        "active"
                     :is_manager    (boolean (:is_manager event))
                     :hired_in_year (boolean (:hired_in_year event))}
                ud (delta-by-unit (:unit_id old) (employee-rollup old)
                                  (:unit_id new) (employee-rollup new))
                md (cond-> {}
                     (and old (= "active" (:status old)) (:manager_id old))
                     (update (:manager_id old) (fnil dec 0))
                     (:manager_id new)
                     (update (:manager_id new) (fnil inc 0))
                     (:is_manager new)
                     (update eid (fnil + 0)))]
            [(assoc emp-map eid new) req-map budgets scenarios ud md #{}])

          :raise
          (let [eid (:employee_id event)
                old (get emp-map eid)]
            (if (or (nil? old) (not= "active" (:status old)))
              [emp-map req-map budgets scenarios {} {} #{}]
              (let [new (assoc old :base_salary (long (:base_salary event)))
                    ud (delta-by-unit (:unit_id old) (employee-rollup old)
                                      (:unit_id new) (employee-rollup new))]
                [(assoc emp-map eid new) req-map budgets scenarios ud {} #{}])))

          :transfer
          (let [eid (:employee_id event)
                old (get emp-map eid)]
            (if (or (nil? old) (not= "active" (:status old)))
              [emp-map req-map budgets scenarios {} {} #{}]
              (let [new-unit (or (:unit_id event) (:unit_id old))
                    new-mgr (if (contains? event :manager_id) (:manager_id event) (:manager_id old))
                    new (assoc old :unit_id new-unit :manager_id new-mgr)
                    ud (delta-by-unit (:unit_id old) (employee-rollup old)
                                      (:unit_id new) (employee-rollup new))
                    md (cond-> {}
                         (not= (:manager_id old) new-mgr)
                         (cond->
                           (:manager_id old) (update (:manager_id old) (fnil dec 0))
                           new-mgr (update new-mgr (fnil inc 0)))
                         (and (:is_manager new) (not= (:unit_id old) new-unit))
                         (update eid (fnil + 0)))]
                [(assoc emp-map eid new) req-map budgets scenarios ud md #{}])))

          :terminate
          (let [eid (:employee_id event)
                old (get emp-map eid)]
            (if (or (nil? old) (not= "active" (:status old)))
              [emp-map req-map budgets scenarios {} {} #{}]
              (let [exit-m (max (long (:start_month old)) (long (:exit_month event)))
                    new (assoc old :status "terminated" :exit_month exit-m)
                    ud (delta-by-unit (:unit_id old) (employee-rollup old)
                                      (:unit_id new) (employee-rollup new))
                    md (cond-> {}
                         (:manager_id old) (update (:manager_id old) (fnil dec 0))
                         (:is_manager old) (update eid (fnil + 0)))]
                [(assoc emp-map eid new) req-map budgets scenarios ud md #{}])))

          :open-req
          (let [rid (:request_id event)
                old (get req-map rid)
                new {:request_id    rid
                     :unit_id       (:unit_id event)
                     :manager_id    (:manager_id event)
                     :target_salary (long (:target_salary event))
                     :start_month   (long (:start_month event))
                     :status        "open"}
                ud (delta-by-unit (:unit_id old) (request-rollup old)
                                  (:unit_id new) (request-rollup new))]
            [emp-map (assoc req-map rid new) budgets scenarios ud {} #{}])

          :fill-req
          (let [rid (:request_id event)
                old-req (get req-map rid)]
            (if (or (nil? old-req) (not= "open" (:status old-req)))
              [emp-map req-map budgets scenarios {} {} #{}]
              (let [new-req (assoc old-req :status "filled")
                    eid (:employee_id event)
                    old-emp (get emp-map eid)
                    new-emp {:employee_id   eid
                             :unit_id       (:unit_id old-req)
                             :manager_id    (or (:manager_id event) (:manager_id old-req))
                             :base_salary   (long (or (:base_salary event) (:target_salary old-req)))
                             :start_month   (long (or (:start_month event) (:start_month old-req)))
                             :exit_month    nil
                             :status        "active"
                             :is_manager    (boolean (:is_manager event))
                             :hired_in_year true}
                    ud1 (delta-by-unit (:unit_id old-req) (request-rollup old-req)
                                       (:unit_id new-req) (request-rollup new-req))
                    ud2 (delta-by-unit (:unit_id old-emp) (employee-rollup old-emp)
                                       (:unit_id new-emp) (employee-rollup new-emp))
                    ud (reduce-kv (fn [m k v] (update m k rollup-add v)) ud1 ud2)
                    md (cond-> {}
                         (and old-emp (= "active" (:status old-emp)) (:manager_id old-emp))
                         (update (:manager_id old-emp) (fnil dec 0))
                         (:manager_id new-emp)
                         (update (:manager_id new-emp) (fnil inc 0))
                         (:is_manager new-emp)
                         (update eid (fnil + 0)))]
                [(assoc emp-map eid new-emp) (assoc req-map rid new-req) budgets scenarios ud md #{}])))

          :cancel-req
          (let [rid (:request_id event)
                old-req (get req-map rid)]
            (if (or (nil? old-req) (not= "open" (:status old-req)))
              [emp-map req-map budgets scenarios {} {} #{}]
              (let [new-req (assoc old-req :status "cancelled")
                    ud (delta-by-unit (:unit_id old-req) (request-rollup old-req)
                                      (:unit_id new-req) (request-rollup new-req))]
                [emp-map (assoc req-map rid new-req) budgets scenarios ud {} #{}])))

          :set-budget
          (let [uid (:unit_id event)
                nb {:unit_id        uid
                    :annual_budget  (long (:annual_budget event))
                    :monthly_budget (long (:monthly_budget event))}]
            [emp-map req-map (assoc budgets uid nb) scenarios {} {} #{uid}])

          :set-scenario
          (let [sid (:scenario_id event)
                ns {:scenario_id     sid
                    :merit_bps       (long (:merit_bps event))
                    :merit_month     (long (:merit_month event))
                    :benefits_bps    (long (:benefits_bps event))
                    :hiring_mult_bps (long (:hiring_mult_bps event))}]
            [emp-map req-map budgets (assoc scenarios sid ns) {} {} (set all-unit-ids)]))
        [um' sm' anc-units] (apply-rollup-deltas um sm unit-deltas)
        [mc' ms' ra'] (apply-manager-delta emp-map' mgr-counts mgr-spans r-alerts mgr-deltas)
        affected-units (into anc-units extra-units)
        [intel' ba'] (recompute-units sm' budgets' scenarios' intel b-alerts affected-units)
        summary' (compute-tenant-summary intel' ba' ra')]
    {:employees          emp-map'
     :requests           req-map'
     :budgets            budgets'
     :scenarios          scenarios'
     :unit_monthly       um'
     :subtree_monthly    sm'
     :manager_counts     mc'
     :manager_spans      ms'
     :restructure_alerts ra'
     :unit_intelligence  intel'
     :budget_alerts      ba'
     :tenant_summary     summary'
     :version            (inc (long (:version state)))}))

(defn comparable-snapshot
  "Canonical snapshot shape used for exact cross-engine parity verification."
  [state]
  {:version            (long (:version state))
   :tenant_summary     (:tenant_summary state)
   :unit_intelligence  (into (sorted-map) (:unit_intelligence state))
   :budget_alerts      (into (sorted-map) (:budget_alerts state))
   :manager_spans      (into (sorted-map) (:manager_spans state))
   :restructure_alerts (into (sorted-map) (:restructure_alerts state))})
