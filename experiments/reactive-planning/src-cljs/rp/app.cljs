(ns rp.app
  "Interactive ClojureScript financial planning app comparing:
   A) PostgreSQL on-demand SQL queries (version heartbeat via ElectricSQL)
   B) Synchronous transactional projections (planning_buckets via ElectricSQL)
   C) Authorized browser-side ClojureScript computation (normalized shapes via ElectricSQL)
   D) PostgreSQL baseline + local scenario deltas (server revalidation on approve)

   Security invariant: server Shape Proxy strips unauthorized rows/columns BEFORE bytes
   leave the server; client additionally checks grants defensively and purges local state
   immediately on any policy_changed event or 409 response."
  (:require ["@electric-sql/client" :refer [ShapeStream]]
            [clojure.string :as str]
            [goog.dom :as gdom]))

;; ---------------------------------------------------------------------------
;; Exact fixed-point integer FX math (matches PostgreSQL, Clojure, Python oracle)
;; ---------------------------------------------------------------------------

(defn to-usd [amount rate-micro]
  (let [a (js/Number amount)
        r (js/Number rate-micro)
        prod (* a r)]
    (if (< prod 0)
      (- (js/Math.trunc (/ (+ (- prod) 500000) 1000000)))
      (js/Math.trunc (/ (+ prod 500000) 1000000)))))

(defn parse-int-or [v fallback]
  (let [n (js/Number v)]
    (if (js/Number.isFinite n) (js/Math.trunc n) fallback)))

(def quarters ["Q1" "Q2" "Q3" "Q4"])

;; ---------------------------------------------------------------------------
;; Defensive client-side ABAC check (mirrors chart.access/allowed?)
;; ---------------------------------------------------------------------------

(defn allowed? [grants action {:keys [team track grade]}]
  (boolean
   (and team track grade
        (some (fn [g]
                (and (= action (:action g))
                     (contains? #{"*" team} (:team g))
                     (contains? #{"*" track} (:track g))
                     (<= 1 grade (:maxLevel g))))
              grants))))

(defn budget-unit-ids [grants unit-name-by-id]
  (let [pay-grants (filter #(= "pay" (:action %)) grants)]
    (if (some #(= "*" (:team %)) pay-grants)
      (set (keys unit-name-by-id))
      (set (keep (fn [[uid uname]]
                   (when (some #(= uname (:team %)) pay-grants) uid))
                 unit-name-by-id)))))

;; ---------------------------------------------------------------------------
;; Reactive application state
;; ---------------------------------------------------------------------------

(defonce state
  (atom {:mode "C"
         :status "booting"
         :users []
         :session nil           ;; {:user_id :name :token :policy_epoch :grants}
         :units {}              ;; unit_id -> {:unit_id :name :default_currency}
         :unit-names {}         ;; unit_id -> name
         :fx-rates {}           ;; currency -> rate_micro
         :model-version 0
         :policy-epoch 0
         :online true
         :sync-ready {}         ;; shape-name -> bool
         :electric-ops {}       ;; shape-name -> count of insert/update/delete msgs received
         :render-rev 0          ;; bumped after each DOM render so observers avoid polling full rollups unnecessarily
         :revocation-count 0
         :last-error nil
         :last-metrics {}
         :logs []
         ;; Normalized client store (Mode C)
         :employees {}          ;; employee_id -> row (no salary)
         :employee-comp {}      ;; employee_id -> row (authorized only)
         :vacancies {}          ;; request_id -> row (authorized open only)
         :vacancy-comp {}       ;; request_id -> row (authorized open+pay only)
         :dept-budgets {}       ;; "unit_id|quarter" -> row (authorized only)
         ;; Projection client store (Mode B & D baseline)
         :headcount-buckets {}  ;; bucket_key -> row (no pay cols)
         :payroll-buckets {}    ;; bucket_key -> row (authorized pay cols)
         ;; Server-fetched snapshot (Mode A, or cross-check)
         :snapshot-a nil
         :snapshot-b nil
         ;; Sandbox scenario overlay (Mode D)
         :scenario {:id "scn-local-1"
                    :title "Sandbox Plan"
                    :base-version nil
                    :deltas []
                    :last-result nil}
         ;; UI form state
         :form {:op "salary_edit"
                :entity-id "emp-00013"
                :delta-salary 2500
                :new-unit-id "u1"
                :new-quarter "Q2"
                :unit-id "u1"
                :quarter "Q1"
                :delta-budget 25000}}))

(defonce active-controllers (atom []))
(defonce event-source (atom nil))
(defonce render-fn (atom nil))
(defonce snapshot-req-seq (atom 0))
(defonce connected-epoch (atom 0))
(defonce reauth-in-flight? (atom false))
(defonce shape-origins (atom []))

(defn log! [msg]
  (let [ts (.toISOString (js/Date.))]
    (swap! state update :logs
           (fn [xs] (vec (take-last 25 (conj xs (str (subs ts 11 23) " " msg))))))))

(defn purge-sensitive-store!
  "Synchronously wipes all compensation, vacancy, budget, bucket, and snapshot caches."
  []
  (swap! state merge
         {:employees {}
          :employee-comp {}
          :vacancies {}
          :vacancy-comp {}
          :dept-budgets {}
          :headcount-buckets {}
          :payroll-buckets {}
          :snapshot-a nil
          :snapshot-b nil
          :sync-ready {}
          :electric-ops {}
          :scenario {:id "scn-local-1"
                     :title "Sandbox Plan"
                     :base-version nil
                     :deltas []
                     :last-result nil}}))

(defn stop-streams! []
  (doseq [^js ac @active-controllers]
    (try (.abort ac) (catch :default _)))
  (reset! active-controllers []))

(defn stop-sse! []
  (when-let [^js es @event-source]
    (try (.close es) (catch :default _))
    (reset! event-source nil)))

(defn schedule-render! []
  (when-let [f @render-fn] (f)))

;; ---------------------------------------------------------------------------
;; Pure Rollup Engines: Mode C (normalized), Mode B (buckets), Mode D (baseline+deltas)
;; ---------------------------------------------------------------------------

(defn- empty-dept [uid uname]
  {:unit_id uid
   :name uname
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

(defn- finalize-depts [depts]
  (let [sorted-depts (mapv (fn [[_ d]]
                             (let [cost (+ (:visible_payroll_usd d) (:visible_vac_budget_usd d))]
                               (assoc d
                                      :visible_cost_usd cost
                                      :variance_usd (- (:budget_usd d) cost)
                                      :by_currency (into (sorted-map) (:by_currency d)))))
                           (sort-by first depts))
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
                       sorted-depts)]
    {:totals totals :departments sorted-depts}))

(defn rollup-normalized
  "Mode C: computes authorized financial rollup directly from normalized browser tables."
  [{:keys [unit-names employees employee-comp vacancies vacancy-comp dept-budgets session]}]
  (let [grants (or (:grants session) [])
        pay-units (budget-unit-ids grants unit-names)
        depts0 (into {} (map (fn [[uid uname]] [uid (empty-dept uid uname)]) unit-names))
        depts1 (reduce-kv
                (fn [ds eid e]
                  (if (= "active" (:status e))
                    (let [uid (:unit_id e)
                          uname (get unit-names uid)
                          attrs {:team uname :track (:job_track e) :grade (parse-int-or (:job_level e) 0)}
                          comp-row (get employee-comp eid)
                          can-pay? (and comp-row (allowed? grants "pay" attrs))]
                      (if-not (contains? ds uid)
                        ds
                        (update ds uid
                                (fn [d]
                                  (cond-> (update d :emp_count inc)
                                    can-pay? (-> (update :visible_payroll_usd + (parse-int-or (:usd_salary comp-row) 0))
                                                 (update-in [:by_currency (:currency comp-row)]
                                                            (fnil + 0) (parse-int-or (:base_salary comp-row) 0))))))))
                    ds))
                depts0
                employees)
        depts2 (reduce-kv
                (fn [ds rid v]
                  (if (contains? #{"approved" "planned"} (:status v))
                    (let [uid (:unit_id v)
                          uname (get unit-names uid)
                          q (:hire_quarter v)
                          attrs {:team uname :track (:job_track v) :grade (parse-int-or (:job_level v) 0)}
                          can-open? (allowed? grants "open" attrs)
                          vc (get vacancy-comp rid)
                          can-pay? (and can-open? vc (allowed? grants "pay" attrs))]
                      (if-not (and can-open? (contains? ds uid))
                        ds
                        (update ds uid
                                (fn [d]
                                  (cond-> (-> d
                                              (update :vac_count inc)
                                              (update-in [:by_quarter q :vac_count] inc))
                                    can-pay? (-> (update :visible_vac_budget_usd + (parse-int-or (:usd_salary vc) 0))
                                                 (update-in [:by_quarter q :vac_budget_usd] + (parse-int-or (:usd_salary vc) 0))
                                                 (update-in [:by_currency (:currency vc)]
                                                            (fnil + 0) (parse-int-or (:base_salary vc) 0))))))))
                    ds))
                depts1
                vacancies)
        depts3 (reduce-kv
                (fn [ds _ b]
                  (let [uid (:unit_id b)
                        q (:quarter b)]
                    (if (and (contains? pay-units uid) (contains? ds uid))
                      (update ds uid
                              (fn [d]
                                (-> d
                                    (update :budget_usd + (parse-int-or (:budget_usd b) 0))
                                    (update-in [:by_quarter q :budget_usd] + (parse-int-or (:budget_usd b) 0)))))
                      ds)))
                depts2
                dept-budgets)]
    (finalize-depts depts3)))

(defn rollup-buckets
  "Mode B & D baseline: merges non-pay headcount buckets + authorized payroll buckets + budgets."
  [{:keys [unit-names headcount-buckets payroll-buckets dept-budgets session]}]
  (let [grants (or (:grants session) [])
        pay-units (budget-unit-ids grants unit-names)
        depts0 (into {} (map (fn [[uid uname]] [uid (empty-dept uid uname)]) unit-names))
        depts1 (reduce-kv
                (fn [ds _ b]
                  (let [uid (:unit_id b)
                        uname (get unit-names uid)
                        attrs {:team uname :track (:job_track b) :grade (parse-int-or (:job_level b) 0)}
                        can-open? (allowed? grants "open" attrs)
                        ec (parse-int-or (:emp_count b) 0)
                        vc (parse-int-or (:vac_count b) 0)
                        q (:quarter b)]
                    (if-not (contains? ds uid)
                      ds
                      (update ds uid
                              (fn [d]
                                (cond-> d
                                  (pos? ec) (update :emp_count + ec)
                                  (and (pos? vc) can-open?)
                                  (-> (update :vac_count + vc)
                                      (update-in [:by_quarter q :vac_count] + vc))))))))
                depts0
                headcount-buckets)
        depts2 (reduce-kv
                (fn [ds _ b]
                  (let [uid (:unit_id b)
                        uname (get unit-names uid)
                        attrs {:team uname :track (:job_track b) :grade (parse-int-or (:job_level b) 0)}
                        can-open? (allowed? grants "open" attrs)
                        can-pay? (allowed? grants "pay" attrs)
                        can-vac-pay? (and can-open? can-pay?)
                        ec (parse-int-or (:emp_count b) 0)
                        vc (parse-int-or (:vac_count b) 0)
                        q (:quarter b)
                        ccy (:currency b)]
                    (if-not (and (contains? ds uid) can-pay?)
                      ds
                      (update ds uid
                              (fn [d]
                                (cond-> d
                                  (not= 0 ec) (-> (update :visible_payroll_usd + (parse-int-or (:payroll_usd b) 0))
                                                  (update-in [:by_currency ccy] (fnil + 0) (parse-int-or (:payroll_local b) 0)))
                                  (and (not= 0 vc) can-vac-pay?)
                                  (-> (update :visible_vac_budget_usd + (parse-int-or (:vac_budget_usd b) 0))
                                      (update-in [:by_quarter q :vac_budget_usd] + (parse-int-or (:vac_budget_usd b) 0))
                                      (update-in [:by_currency ccy] (fnil + 0) (parse-int-or (:vac_budget_local b) 0)))))))))
                depts1
                payroll-buckets)
        depts3 (reduce-kv
                (fn [ds _ b]
                  (let [uid (:unit_id b)
                        q (:quarter b)]
                    (if (and (contains? pay-units uid) (contains? ds uid))
                      (update ds uid
                              (fn [d]
                                (-> d
                                    (update :budget_usd + (parse-int-or (:budget_usd b) 0))
                                    (update-in [:by_quarter q :budget_usd] + (parse-int-or (:budget_usd b) 0)))))
                      ds)))
                depts2
                dept-budgets)]
    (finalize-depts depts3)))

(defn apply-scenario-deltas-to-rollup
  "Mode D: applies compact local scenario deltas incrementally onto the baseline rollup."
  [base-rollup st]
  (let [deltas (get-in st [:scenario :deltas] [])]
    (if (empty? deltas)
      base-rollup
      (let [fx-rates (:fx-rates st)
            unit-names (:unit-names st)
            grants (get-in st [:session :grants] [])
            pay-units (budget-unit-ids grants unit-names)
            depts-map (into {} (map (juxt :unit_id identity) (:departments base-rollup)))
            depts-next
            (reduce
             (fn [ds d]
               (case (:op d)
                 "salary_edit"
                 (let [eid (:entity_id d)
                       emp (get-in st [:employees eid])
                       comp-row (get-in st [:employee-comp eid])
                       uid (or (:unit_id d) (:unit_id emp))
                       track (or (:job_track d) (:job_track emp))
                       grade (parse-int-or (or (:job_level d) (:job_level emp)) 0)
                       old-ccy (or (:currency d) (:currency comp-row) "USD")
                       new-ccy (or (:new_currency d) old-ccy)
                       old-rate (get fx-rates old-ccy 1000000)
                       new-rate (get fx-rates new-ccy 1000000)
                       old-sal (when (or (some? (:old_salary d)) comp-row)
                                 (parse-int-or (or (:old_salary d) (:base_salary comp-row)) 0))
                       delta-local (if (some? (:delta_salary d))
                                     (parse-int-or (:delta_salary d) 0)
                                     (- (parse-int-or (:new_salary d) 0) (or old-sal 0)))
                       new-sal (if (some? (:new_salary d))
                                 (parse-int-or (:new_salary d) 0)
                                 (+ (or old-sal 0) delta-local))
                       ;; Exact non-additive FX rounding: to_usd(new) - to_usd(old) when old_salary is known.
                       old-usd (if (some? (:old_usd_salary d))
                                 (parse-int-or (:old_usd_salary d) 0)
                                 (when (some? old-sal) (to-usd old-sal old-rate)))
                       delta-usd (if (some? old-usd)
                                   (- (to-usd new-sal new-rate) old-usd)
                                   (to-usd delta-local new-rate))
                       attrs (when (and uid track (pos? grade))
                               {:team (get unit-names uid)
                                :track track
                                :grade grade})]
                   (if (and attrs (allowed? grants "pay" attrs) (contains? ds uid))
                     (update ds uid
                             (fn [dept]
                               (if (and (some? old-sal) (not= old-ccy new-ccy))
                                 (-> dept
                                     (update :visible_payroll_usd + delta-usd)
                                     (update-in [:by_currency old-ccy] (fnil - 0) old-sal)
                                     (update-in [:by_currency new-ccy] (fnil + 0) new-sal))
                                 (-> dept
                                     (update :visible_payroll_usd + delta-usd)
                                     (update-in [:by_currency new-ccy] (fnil + 0) delta-local)))))
                     ds))

                 "budget_edit"
                 (let [uid (:unit_id d)
                       q (:quarter d)
                       b (get-in st [:dept-budgets (str uid "|" q)])
                       ccy (or (:currency d) (:currency b) "USD")
                       rate (get fx-rates ccy 1000000)
                       old-b (when (or (some? (:old_budget d)) b)
                               (parse-int-or (or (:old_budget d) (:budget_local b)) 0))
                       delta-local (if (some? (:delta_budget d))
                                     (parse-int-or (:delta_budget d) 0)
                                     (- (parse-int-or (:new_budget d) 0) (or old-b 0)))
                       new-b (if (some? (:new_budget d))
                               (parse-int-or (:new_budget d) 0)
                               (+ (or old-b 0) delta-local))
                       old-usd (if (some? (:old_budget_usd d))
                                 (parse-int-or (:old_budget_usd d) 0)
                                 (when (some? old-b) (to-usd old-b rate)))
                       delta-usd (if (some? old-usd)
                                   (- (to-usd new-b rate) old-usd)
                                   (to-usd delta-local rate))]
                   (if (and (contains? pay-units uid) (contains? ds uid))
                     (update ds uid
                             (fn [dept]
                               (-> dept
                                   (update :budget_usd + delta-usd)
                                   (update-in [:by_quarter q :budget_usd] + delta-usd))))
                     ds))

                 "hiring_plan_add"
                 (let [uid (:unit_id d)
                       q (:hire_quarter d)
                       ccy (or (:currency d) "USD")
                       sal (parse-int-or (:base_salary d) 0)
                       usd (to-usd sal (get fx-rates ccy 1000000))
                       attrs {:team (get unit-names uid)
                              :track (:job_track d)
                              :grade (parse-int-or (:job_level d) 0)}
                       can-open? (allowed? grants "open" attrs)
                       can-pay? (and can-open? (allowed? grants "pay" attrs))]
                   (if (and can-open? (contains? ds uid))
                     (update ds uid
                             (fn [dept]
                               (cond-> (-> dept
                                           (update :vac_count inc)
                                           (update-in [:by_quarter q :vac_count] inc))
                                 can-pay? (-> (update :visible_vac_budget_usd + usd)
                                              (update-in [:by_quarter q :vac_budget_usd] + usd)
                                              (update-in [:by_currency ccy] (fnil + 0) sal)))))
                     ds))

                 "hiring_plan_update"
                 (let [rid (:entity_id d)
                       v (get-in st [:vacancies rid])
                       vc (get-in st [:vacancy-comp rid])
                       old-uid (or (:old_unit_id d) (:unit_id v))
                       new-uid (or (:new_unit_id d) old-uid)
                       old-q (or (:old_quarter d) (:hire_quarter v))
                       new-q (or (:new_quarter d) old-q)
                       track (or (:job_track d) (:job_track v))
                       grade (parse-int-or (or (:job_level d) (:job_level v)) 0)
                       old-ccy (or (:old_currency d) (:currency vc) "USD")
                       new-ccy (or (:new_currency d) old-ccy)
                       old-sal (parse-int-or (or (:old_salary d) (:base_salary vc)) 0)
                       new-sal (parse-int-or (if (some? (:new_salary d)) (:new_salary d) old-sal) 0)
                       old-usd (if (some? (:old_usd_salary d))
                                 (parse-int-or (:old_usd_salary d) 0)
                                 (to-usd old-sal (get fx-rates old-ccy 1000000)))
                       new-usd (to-usd new-sal (get fx-rates new-ccy 1000000))
                       old-attrs {:team (get unit-names old-uid) :track track :grade grade}
                       new-attrs {:team (get unit-names new-uid) :track track :grade grade}
                       can-open-old? (allowed? grants "open" old-attrs)
                       can-pay-old? (and can-open-old? (allowed? grants "pay" old-attrs))
                       can-open-new? (allowed? grants "open" new-attrs)
                       can-pay-new? (and can-open-new? (allowed? grants "pay" new-attrs))]
                   (-> ds
                       (cond-> (and can-open-old? (contains? ds old-uid))
                         (update old-uid (fn [dept]
                                           (cond-> (-> dept
                                                       (update :vac_count dec)
                                                       (update-in [:by_quarter old-q :vac_count] dec))
                                             can-pay-old? (-> (update :visible_vac_budget_usd - old-usd)
                                                              (update-in [:by_quarter old-q :vac_budget_usd] - old-usd)
                                                              (update-in [:by_currency old-ccy] (fnil - 0) old-sal))))))
                       (cond-> (and can-open-new? (contains? ds new-uid))
                         (update new-uid (fn [dept]
                                           (cond-> (-> dept
                                                       (update :vac_count inc)
                                                       (update-in [:by_quarter new-q :vac_count] inc))
                                             can-pay-new? (-> (update :visible_vac_budget_usd + new-usd)
                                                              (update-in [:by_quarter new-q :vac_budget_usd] + new-usd)
                                                              (update-in [:by_currency new-ccy] (fnil + 0) new-sal))))))))

                 "transfer"
                 (let [eid (:entity_id d)
                       emp (get-in st [:employees eid])
                       comp-row (get-in st [:employee-comp eid])
                       from-uid (or (:from_unit_id d) (:unit_id emp))
                       to-uid (:new_unit_id d)
                       track (or (:job_track d) (:job_track emp))
                       grade (parse-int-or (or (:job_level d) (:job_level emp)) 0)
                       ccy (or (:currency d) (:currency comp-row) "USD")
                       sal (parse-int-or (or (:base_salary d) (:base_salary comp-row)) 0)
                       usd (if (some? (:usd_salary d))
                             (parse-int-or (:usd_salary d) 0)
                             (if comp-row
                               (parse-int-or (:usd_salary comp-row) 0)
                               (to-usd sal (get fx-rates ccy 1000000))))
                       can-pay-from? (and (or comp-row (some? (:base_salary d)))
                                          (allowed? grants "pay" {:team (get unit-names from-uid) :track track :grade grade}))
                       can-pay-to? (and (or comp-row (some? (:base_salary d)))
                                        (allowed? grants "pay" {:team (get unit-names to-uid) :track track :grade grade}))]
                   (if (and from-uid to-uid (contains? ds from-uid) (contains? ds to-uid))
                     (-> ds
                         (update from-uid (fn [dept]
                                            (cond-> (update dept :emp_count dec)
                                              can-pay-from? (-> (update :visible_payroll_usd - usd)
                                                                (update-in [:by_currency ccy] (fnil - 0) sal)))))
                         (update to-uid (fn [dept]
                                          (cond-> (update dept :emp_count inc)
                                            can-pay-to? (-> (update :visible_payroll_usd + usd)
                                                            (update-in [:by_currency ccy] (fnil + 0) sal))))))
                     ds))

                 ds))
             depts-map
             deltas)]
        (finalize-depts depts-next)))))

(defn current-view [st]
  (case (:mode st)
    "A" (or (:snapshot-a st) (finalize-depts {}))
    "B" (rollup-buckets st)
    "C" (rollup-normalized st)
    "D" (apply-scenario-deltas-to-rollup (rollup-buckets st) st)))

;; ---------------------------------------------------------------------------
;; HTTP Helpers
;; ---------------------------------------------------------------------------

(defn fetch-json [url opts]
  (-> (js/fetch url (clj->js opts))
      (.then (fn [resp]
               (-> (.json resp)
                   (.then (fn [body]
                            {:ok (.-ok resp)
                             :status (.-status resp)
                             :data (js->clj body :keywordize-keys true)})))))))

(declare reauthenticate-and-resync!)

(defn refresh-snapshot-a! []
  (when-let [sess (:session @state)]
    (let [req-id (swap! snapshot-req-seq inc)
          t0 (js/performance.now)]
      (-> (fetch-json (str "/api/snapshot/a?token=" (js/encodeURIComponent (:token sess))) {})
          (.then (fn [{:keys [ok status data]}]
                   (cond
                     (= status 409) (reauthenticate-and-resync!)
                     (and ok (= req-id @snapshot-req-seq))
                     (do
                       (swap! state assoc
                              :snapshot-a data
                              :model-version (max (:model-version @state) (or (:version data) 0))
                              :last-metrics (assoc (:last-metrics @state)
                                                   :snapshot_a_ms (- (js/performance.now) t0)
                                                   :snapshot_a_server_ms (:server_ms data)))
                       (schedule-render!)))))))))

;; ---------------------------------------------------------------------------
;; ElectricSQL ShapeStream Subscription Manager
;; ---------------------------------------------------------------------------

(defn- js-row->clj [js-val key-fn]
  (let [m (js->clj js-val :keywordize-keys true)]
    {:k (key-fn m) :v m}))

(defn- apply-shape-messages! [shape-name store-key key-fn msgs]
  (let [batch (atom nil)]
    (swap! state
           (fn [st]
             (reduce
              (fn [s ^js msg]
                (let [hdrs (.-headers msg)
                      ctrl (when hdrs (.-control hdrs))
                      op (when hdrs (.-operation hdrs))]
                  (cond
                    (= ctrl "up-to-date")
                    (-> s
                        (assoc-in [:sync-ready shape-name] true)
                        (assoc :status "live"))

                    (= ctrl "must-refetch")
                    (-> s
                        (assoc store-key {})
                        (assoc-in [:sync-ready shape-name] false))

                    op
                    (let [row (js->clj (.-value msg) :keywordize-keys true)
                          k (key-fn row)
                          s (update-in s [:electric-ops shape-name] (fnil inc 0))]
                      (when (= shape-name "model_state")
                        (reset! batch {:version (when (contains? row :version) (parse-int-or (:version row) 0))
                                       :policy_epoch (when (contains? row :policy_epoch) (parse-int-or (:policy_epoch row) 0))}))
                      (case op
                        "insert"
                        (cond
                          (= shape-name "org_units")
                          (-> s
                              (assoc-in [:units (:unit_id row)] row)
                              (assoc-in [:unit-names (:unit_id row)] (:name row)))
                          (= shape-name "fx_rates")
                          (assoc-in s [:fx-rates (:currency row)] (parse-int-or (:rate_micro row) 1000000))
                          (= shape-name "model_state")
                          (assoc s
                                 :model-version (parse-int-or (:version row) 0)
                                 :policy-epoch (parse-int-or (:policy_epoch row) 0))
                          :else
                          (assoc-in s [store-key k] row))

                        "update"
                        ;; ElectricSQL 1.8 sends primary key + changed columns on update; merge into existing row!
                        (cond
                          (= shape-name "org_units")
                          (let [next-row (merge (get-in s [:units (:unit_id row)]) row)]
                            (-> s
                                (assoc-in [:units (:unit_id row)] next-row)
                                (assoc-in [:unit-names (:unit_id row)] (:name next-row))))
                          (= shape-name "fx_rates")
                          (if (contains? row :rate_micro)
                            (assoc-in s [:fx-rates (:currency row)] (parse-int-or (:rate_micro row) 1000000))
                            s)
                          (= shape-name "model_state")
                          (cond-> s
                            (contains? row :version) (assoc :model-version (parse-int-or (:version row) 0))
                            (contains? row :policy_epoch) (assoc :policy-epoch (parse-int-or (:policy_epoch row) 0)))
                          :else
                          (update-in s [store-key k] merge row))

                        "delete"
                        (if (#{"org_units" "fx_rates" "model_state"} shape-name)
                          s
                          (update s store-key dissoc k))
                        s))
                    :else s)))
              st
              msgs)))
    (when (and (= shape-name "model_state") @batch (= "A" (:mode @state)))
      (refresh-snapshot-a!))
    (schedule-render!)))

(defn subscribe-shape!
  "Starts an authenticated ElectricSQL ShapeStream through /api/electric/:shape."
  [idx {:keys [shape store-key key-fn]}]
  (let [sess (:session @state)
        epoch (:policy_epoch sess)
        token (:token sess)
        ac (js/AbortController.)
        origins (let [os @shape-origins]
                  (if (seq os) os [(.-origin js/location)]))
        origin (nth origins (mod idx (count origins)))
        url (str origin "/api/electric/" shape
                 "?token=" (js/encodeURIComponent token)
                 "&epoch=" epoch)]
    (swap! active-controllers conj ac)
    (let [stream (ShapeStream.
                  #js {:url url
                       :signal (.-signal ac)
                       :parser #js {:int8 (fn [v] (js/Number v))
                                    :int4 (fn [v] (js/Number v))
                                    :int2 (fn [v] (js/Number v))}
                       :onError (fn [err]
                                  (let [status (when err (.-status err))]
                                    (cond
                                      (= status 403)
                                      (do
                                        ;; Expected when user has no grant for this sensitive shape.
                                        (try (.abort ac) (catch :default _))
                                        (swap! state assoc-in [:sync-ready shape] true)
                                        (schedule-render!))
                                      (= status 409)
                                      (do
                                        (try (.abort ac) (catch :default _))
                                        (reauthenticate-and-resync!))
                                      :else
                                      (when-not (.-aborted (.-signal ac))
                                        (log! (str "stream err " shape ": " (.-message err)))
                                        (swap! state assoc :last-error (str shape ": " (.-message err)))
                                        (schedule-render!)))))})]
      (.subscribe stream
                  (fn [msgs]
                    (when (= epoch @connected-epoch)
                      (apply-shape-messages! shape store-key key-fn msgs)))
                  (fn [err]
                    (let [status (when err (.-status err))]
                      (cond
                        (= status 403)
                        (do
                          (swap! state assoc-in [:sync-ready shape] true)
                          (schedule-render!))
                        (= status 409)
                        (reauthenticate-and-resync!))))))))

(defn shapes-for-mode [mode]
  (let [common [{:shape "org_units" :store-key :units :key-fn :unit_id}
                {:shape "fx_rates" :store-key :fx-rates :key-fn :currency}
                {:shape "model_state" :store-key :model-state :key-fn :id}]]
    (case mode
      "A" common
      "B" (into common [{:shape "planning_headcount" :store-key :headcount-buckets :key-fn :bucket_key}
                        {:shape "planning_payroll" :store-key :payroll-buckets :key-fn :bucket_key}
                        {:shape "dept_budgets" :store-key :dept-budgets :key-fn #(str (:unit_id %) "|" (:quarter %))}])
      "C" (into common [{:shape "employees" :store-key :employees :key-fn :employee_id}
                        {:shape "employee_comp" :store-key :employee-comp :key-fn :employee_id}
                        {:shape "vacancies" :store-key :vacancies :key-fn :request_id}
                        {:shape "vacancy_comp" :store-key :vacancy-comp :key-fn :request_id}
                        {:shape "dept_budgets" :store-key :dept-budgets :key-fn #(str (:unit_id %) "|" (:quarter %))}])
      "D" (into common [{:shape "planning_headcount" :store-key :headcount-buckets :key-fn :bucket_key}
                        {:shape "planning_payroll" :store-key :payroll-buckets :key-fn :bucket_key}
                        {:shape "dept_budgets" :store-key :dept-budgets :key-fn #(str (:unit_id %) "|" (:quarter %))}]))))

(defn connect-streams! []
  (stop-streams!)
  (when (:online @state)
    (let [mode (:mode @state)
          sess (:session @state)]
      (reset! connected-epoch (:policy_epoch sess))
      (swap! state assoc :sync-ready {} :status "syncing")
      (doseq [[idx spec] (map-indexed vector (shapes-for-mode mode))]
        (subscribe-shape! idx spec))
      (when (= mode "A")
        (refresh-snapshot-a!))
      (schedule-render!))))

(defn connect-sse! []
  (stop-sse!)
  (when-let [sess (:session @state)]
    (let [es (js/EventSource. (str "/api/events?token=" (js/encodeURIComponent (:token sess))))]
      (set! (.-onmessage es)
            (fn [^js ev]
              (try
                (let [msg (js->clj (js/JSON.parse (.-data ev)) :keywordize-keys true)]
                  (cond
                    (and (= (:type msg) "policy_changed")
                         (= (:user_id msg) (:user_id (:session @state))))
                    (do
                      (log! (str "POLICY REVOKED/CHANGED -> epoch " (:epoch msg)))
                      (swap! state update :revocation-count inc)
                      (reauthenticate-and-resync!))

                    (= (:type msg) "model_reset")
                    (do
                      (log! "MODEL RESET -> resyncing")
                      (purge-sensitive-store!)
                      (connect-streams!))))
                (catch :default _))))
      (reset! event-source es))))

(defn reauthenticate-and-resync!
  "Purges local state IMMEDIATELY, refreshes DB grants/epoch, and resubscribes."
  []
  (when-not @reauth-in-flight?
    (reset! reauth-in-flight? true)
    (stop-streams!)
    (purge-sensitive-store!)
    (schedule-render!)
    (if-let [sess (:session @state)]
      (-> (fetch-json (str "/api/bootstrap?token=" (js/encodeURIComponent (:token sess))) {})
          (.then (fn [{:keys [ok data]}]
                   (reset! reauth-in-flight? false)
                   (when ok
                     (let [u (:user data)]
                       (swap! state assoc
                              :session (assoc sess
                                              :policy_epoch (:policy_epoch u)
                                              :grants (:grants u))
                              :policy-epoch (:policy_epoch data)
                              :model-version (:version data))
                       (log! (str "Resynced under epoch " (:policy_epoch u) " (" (count (:grants u)) " grants)"))
                       (connect-streams!))))))
      (reset! reauth-in-flight? false))))

(defn login-as! [user-id]
  (stop-streams!)
  (stop-sse!)
  (purge-sensitive-store!)
  (-> (fetch-json "/api/session"
                  {:method "POST"
                   :headers {"Content-Type" "application/json"}
                   :body (js/JSON.stringify #js {:user_id user-id})})
      (.then (fn [{:keys [ok data]}]
               (when ok
                 (swap! state assoc
                        :session {:user_id (:id data)
                                  :name (:name data)
                                  :token (:token data)
                                  :policy_epoch (:policy_epoch data)
                                  :grants (:grants data)}
                        :status "connecting")
                 (log! (str "Signed in as " (:name data) " (epoch " (:policy_epoch data) ")"))
                 (connect-sse!)
                 (connect-streams!))))))

(defn switch-mode! [new-mode]
  (when (not= new-mode (:mode @state))
    (swap! state assoc :mode new-mode :last-error nil)
    (log! (str "Switched to Architecture " new-mode))
    (connect-streams!)))

;; ---------------------------------------------------------------------------
;; Mutations: Optimistic Local Edit (Mode C), Authoritative Edit (A/B/C), Scenario (D)
;; ---------------------------------------------------------------------------

(defn- apply-optimistic-c! [edit]
  (let [fx (:fx-rates @state)]
    (case (:op edit)
      "salary_edit"
      (let [eid (:entity_id edit)]
        (when-let [c (get-in @state [:employee-comp eid])]
          (let [ccy (or (:new_currency edit) (:currency c))
                new-sal (if (some? (:new_salary edit))
                          (parse-int-or (:new_salary edit) 0)
                          (+ (parse-int-or (:base_salary c) 0)
                             (parse-int-or (:delta_salary edit) 0)))
                new-usd (to-usd new-sal (get fx ccy 1000000))]
            (swap! state assoc-in [:employee-comp eid]
                   (assoc c :base_salary new-sal :currency ccy :usd_salary new-usd)))))

      "transfer"
      (let [eid (:entity_id edit)
            uid (:new_unit_id edit)]
        (when (get-in @state [:employees eid])
          (swap! state assoc-in [:employees eid :unit_id] uid))
        (when (get-in @state [:employee-comp eid])
          (swap! state assoc-in [:employee-comp eid :unit_id] uid)))

      "hiring_plan_add"
      (let [rid (:entity_id edit)
            ccy (:currency edit)
            sal (parse-int-or (:base_salary edit) 0)
            usd (to-usd sal (get fx ccy 1000000))]
        (swap! state assoc-in [:vacancies rid]
               {:request_id rid :title (:title edit) :status (or (:status edit) "planned")
                :unit_id (:unit_id edit) :job_track (:job_track edit)
                :job_level (:job_level edit) :hire_quarter (:hire_quarter edit)})
        (swap! state assoc-in [:vacancy-comp rid]
               {:request_id rid :unit_id (:unit_id edit) :job_track (:job_track edit)
                :job_level (:job_level edit) :hire_quarter (:hire_quarter edit)
                :base_salary sal :currency ccy :usd_salary usd}))

      "hiring_plan_update"
      (let [rid (:entity_id edit)]
        (when-let [v (get-in @state [:vacancies rid])]
          (swap! state assoc-in [:vacancies rid]
                 (assoc v
                        :unit_id (or (:new_unit_id edit) (:unit_id v))
                        :hire_quarter (or (:new_quarter edit) (:hire_quarter v)))))
        (when-let [vc (get-in @state [:vacancy-comp rid])]
          (let [ccy (or (:new_currency edit) (:currency vc))
                sal (if (some? (:new_salary edit))
                      (parse-int-or (:new_salary edit) 0)
                      (parse-int-or (:base_salary vc) 0))
                usd (to-usd sal (get fx ccy 1000000))]
            (swap! state assoc-in [:vacancy-comp rid]
                   (assoc vc
                          :unit_id (or (:new_unit_id edit) (:unit_id vc))
                          :hire_quarter (or (:new_quarter edit) (:hire_quarter vc))
                          :base_salary sal :currency ccy :usd_salary usd)))))

      "budget_edit"
      (let [k (str (:unit_id edit) "|" (:quarter edit))]
        (when-let [b (get-in @state [:dept-budgets k])]
          (let [ccy (:currency b)
                new-b (if (some? (:new_budget edit))
                        (parse-int-or (:new_budget edit) 0)
                        (+ (parse-int-or (:budget_local b) 0)
                           (parse-int-or (:delta_budget edit) 0)))
                usd (to-usd new-b (get fx ccy 1000000))]
            (swap! state assoc-in [:dept-budgets k]
                   (assoc b :budget_local new-b :budget_usd usd)))))
      nil)))

(defn submit-edit! [edit]
  (let [st @state
        mode (:mode st)
        sess (:session st)
        t0 (js/performance.now)]
    (if (= mode "D")
      (do
        ;; Mode D: purely local scenario delta (zero server write!)
        (swap! state update :scenario
               (fn [sc]
                 (-> sc
                     (update :base-version #(or % (:model-version st)))
                     (update :deltas conj edit))))
        (schedule-render!)
        (js/Promise.resolve #js {:ok true :local true :ms (- (js/performance.now) t0)}))
      (do
        (when (= mode "C")
          (apply-optimistic-c! edit)
          (schedule-render!))
        (let [opt-ms (when (= mode "C") (- (js/performance.now) t0))]
          (-> (fetch-json "/api/edit"
                          {:method "POST"
                           :headers {"Content-Type" "application/json"
                                     "X-RP-Token" (:token sess)}
                           :body (js/JSON.stringify (clj->js {:mode mode :edit edit}))})
              (.then (fn [{:keys [ok status data]}]
                       (let [confirm-ms (- (js/performance.now) t0)]
                         (cond
                           (= status 409) (reauthenticate-and-resync!)
                           ok (do
                                (swap! state assoc
                                       :last-metrics {:confirm_ms confirm-ms
                                                      :server_ms (:server_ms data)
                                                      :optimistic_ms opt-ms
                                                      :version (:version data)})
                                (log! (str (:op edit) " " (:entity_id edit) " -> v" (:version data)
                                           " (" (.toFixed confirm-ms 1) "ms)")))
                           :else (do
                                   (swap! state assoc :last-error (or (:message data) "Edit rejected"))
                                   (log! (str "REJECTED: " (:message data)))))
                         (when (and ok (= mode "A"))
                           (refresh-snapshot-a!))
                         (schedule-render!)
                         (clj->js (assoc data :ok ok :status status :confirm_ms confirm-ms)))))))))))

(defn approve-scenario! [opts]
  (let [st @state
        sess (:session st)
        sc (:scenario st)
        payload {:scenario_id (:id sc)
                 :title (:title sc)
                 :base_version (or (:base_version opts) (:base-version sc))
                 :deltas (:deltas sc)
                 :max_overrun_usd (:max_overrun_usd opts)}
        t0 (js/performance.now)]
    (-> (fetch-json "/api/scenario/approve"
                    {:method "POST"
                     :headers {"Content-Type" "application/json"
                               "X-RP-Token" (:token sess)}
                     :body (js/JSON.stringify (clj->js payload))})
        (.then (fn [{:keys [ok status data]}]
                 (let [ms (- (js/performance.now) t0)]
                   (if ok
                     (swap! state assoc
                            :scenario {:id (str "scn-" (js/Date.now))
                                       :title "Sandbox Plan"
                                       :base-version nil
                                       :deltas []
                                       :last-result (assoc data :ms ms)})
                     (swap! state assoc-in [:scenario :last-result] (assoc data :ms ms :status "rejected")))
                   (log! (str "SCENARIO " (if ok "APPROVED" "REJECTED") " (" (.toFixed ms 1) "ms)"))
                   (schedule-render!)
                   (clj->js (assoc data :ok ok :http_status status :ms ms))))))))

(defn set-online! [online?]
  (swap! state assoc :online online? :status (if online? "reconnecting" "offline"))
  (if online?
    (do
      (log! "RECONNECTING ElectricSQL streams...")
      (connect-streams!))
    (do
      (log! "OFFLINE (streams paused)")
      (stop-streams!)))
  (schedule-render!))

;; ---------------------------------------------------------------------------
;; Formatting & Clean DOM Rendering
;; ---------------------------------------------------------------------------

(defn fmt-usd [n]
  (let [v (parse-int-or n 0)
        abs-v (js/Math.abs v)
        s (.toLocaleString abs-v "en-US")]
    (if (neg? v) (str "-$" s) (str "$" s))))

(defn h [tag attrs & children]
  (let [el (js/document.createElement (name tag))]
    (doseq [[k v] attrs]
      (cond
        (nil? v) nil
        (= k :class) (set! (.-className el) v)
        (= k :value) (set! (.-value el) (str v))
        (= k :checked) (set! (.-checked el) (boolean v))
        (= k :disabled) (set! (.-disabled el) (boolean v))
        (str/starts-with? (name k) "on")
        (.addEventListener el (subs (name k) 2) v)
        :else (.setAttribute el (name k) (str v))))
    (doseq [c (flatten children)]
      (when (some? c)
        (.appendChild el (if (string? c)
                           (js/document.createTextNode c)
                           (if (number? c)
                             (js/document.createTextNode (str c))
                             c)))))
    el))

(defn build-form-edit []
  (let [f (:form @state)]
    (case (:op f)
      "salary_edit" {:op "salary_edit" :entity_id (:entity-id f)
                     :delta_salary (parse-int-or (:delta-salary f) 0)}
      "transfer" {:op "transfer" :entity_id (:entity-id f)
                  :new_unit_id (:new-unit-id f)}
      "hiring_plan_add" {:op "hiring_plan_add"
                         :entity_id (str "req-ui-" (js/Date.now))
                         :title "New Planned Role"
                         :unit_id (:unit-id f)
                         :job_track "IC" :job_level 4
                         :hire_quarter (:quarter f)
                         :reporting_manager "emp-00000"
                         :base_salary 95000 :currency "USD"}
      "budget_edit" {:op "budget_edit"
                     :entity_id (str (:unit-id f) ":" (:quarter f))
                     :unit_id (:unit-id f)
                     :quarter (:quarter f)
                     :delta_budget (parse-int-or (:delta-budget f) 0)})))

(defn render! []
  (let [root (gdom/getElement "app")
        st @state
        view (current-view st)
        totals (:totals view)
        depts (:departments view)
        sess (:session st)
        sc (:scenario st)
        ready-count (count (filter val (:sync-ready st)))
        expected-count (count (shapes-for-mode (:mode st)))
        stale-base? (and (:base-version sc)
                         (not= (:base-version sc) (:model-version st)))
        header
        (h :header {}
           (h :div {:class "brand"}
              (h :h1 {} "Canopy · Reactive Planning Lab")
              (h :span {} "PostgreSQL 16 + ElectricSQL + ClojureScript"))
           (h :div {:class "controls"}
              (h :div {:class "mode-tabs"}
                 (for [m ["A" "B" "C" "D"]]
                   (h :button {:class (when (= m (:mode st)) "active")
                               :onclick #(switch-mode! m)}
                      (str "Mode " m))))
              (h :select {:onchange #(login-as! (.-value (.-target %)))
                          :value (or (:user_id sess) "director")}
                 (for [u (:users st)]
                   (h :option {:value (:id u)} (:name u))))
              (h :button {:onclick #(set-online! (not (:online st)))}
                 (if (:online st) "Disconnect" "Reconnect"))))

        status-bar
        (h :div {:class "status-bar"}
           (h :span {:class (str "badge " (cond (not (:online st)) "warn"
                                                (= ready-count expected-count) "ok"
                                                :else "warn"))}
              (cond (not (:online st)) "OFFLINE"
                    (= ready-count expected-count) "LIVE SYNC"
                    :else (str "SYNC " ready-count "/" expected-count)))
           (h :span {} (str "v" (:model-version st)))
           (h :span {} (str "epoch:" (or (:policy_epoch sess) 0)))
           (h :span {} (str "emp:" (count (:employees st)) " comp:" (count (:employee-comp st))
                            " vac:" (count (:vacancies st)) " bkt:" (count (:headcount-buckets st))))
           (when-let [cm (get-in st [:last-metrics :confirm_ms])]
             (h :span {} (str "ack:" (.toFixed cm 1) "ms")))
           (when-let [err (:last-error st)]
             (h :span {:class "badge err"} err)))

        kpis
        (h :div {:class "kpis"}
           (h :div {:class "kpi"} (h :div {:class "label"} "Employees") (h :div {:class "value" :data-kpi "emp_count"} (str (:emp_count totals))))
           (h :div {:class "kpi"} (h :div {:class "label"} "Visible Vacancies") (h :div {:class "value" :data-kpi "vac_count"} (str (:vac_count totals))))
           (h :div {:class "kpi"} (h :div {:class "label"} "Visible Payroll (USD)") (h :div {:class "value" :data-kpi "visible_payroll_usd"} (fmt-usd (:visible_payroll_usd totals))))
           (h :div {:class "kpi"} (h :div {:class "label"} "Vacancy Budget (USD)") (h :div {:class "value" :data-kpi "visible_vac_budget_usd"} (fmt-usd (:visible_vac_budget_usd totals))))
           (h :div {:class "kpi"} (h :div {:class "label"} "Total Budget (USD)") (h :div {:class "value" :data-kpi "budget_usd"} (fmt-usd (:budget_usd totals))))
           (h :div {:class "kpi"} (h :div {:class "label"} "Variance (USD)")
              (h :div {:class (str "value " (if (neg? (:variance_usd totals)) "neg" "pos"))
                       :data-kpi "variance_usd"}
                 (fmt-usd (:variance_usd totals)))))

        dept-table
        (h :div {:class "card"}
           (h :h2 {} (str "Departments · Mode " (:mode st) " (" (case (:mode st)
                                                                  "A" "PG on-demand SQL"
                                                                  "B" "PG sync projection"
                                                                  "C" "Browser CLJS compute"
                                                                  "D" "PG baseline + local deltas") ")"))
           (h :table {}
              (h :thead {}
                 (h :tr {}
                    (h :th {} "Department")
                    (h :th {:class "num"} "Emp")
                    (h :th {:class "num"} "Vac")
                    (h :th {:class "num"} "Payroll (USD)")
                    (h :th {:class "num"} "Hiring (USD)")
                    (h :th {:class "num"} "Budget (USD)")
                    (h :th {:class "num"} "Variance")
                    (h :th {} "Currencies")))
              (h :tbody {}
                 (for [d depts]
                   (h :tr {:data-dept (:unit_id d)}
                      (h :td {} (:name d))
                      (h :td {:class "num" :data-field "emp_count"} (str (:emp_count d)))
                      (h :td {:class "num" :data-field "vac_count"} (str (:vac_count d)))
                      (h :td {:class "num" :data-field "visible_payroll_usd"} (fmt-usd (:visible_payroll_usd d)))
                      (h :td {:class "num" :data-field "visible_vac_budget_usd"} (fmt-usd (:visible_vac_budget_usd d)))
                      (h :td {:class "num" :data-field "budget_usd"} (fmt-usd (:budget_usd d)))
                      (h :td {:class (str "num " (if (neg? (:variance_usd d)) "neg" "pos"))
                              :data-field "variance_usd"}
                         (fmt-usd (:variance_usd d)))
                      (h :td {:class "mono muted" :data-field "by_currency"}
                         (if (empty? (:by_currency d)) "—"
                             (str/join " · " (map (fn [[c v]] (str (name c) ":" (.toLocaleString v "en-US")))
                                                  (sort-by (comp name first) (:by_currency d)))))))))))

        editor
        (let [f (:form st)]
          (h :div {:class "card"}
             (h :h2 {} (if (= (:mode st) "D") "Add Sandbox Scenario Delta" "Apply Live Edit"))
             (h :div {:class "form-grid"}
                (h :label {} "Operation"
                   (h :select {:value (:op f)
                               :onchange #(do (swap! state assoc-in [:form :op] (.-value (.-target %)))
                                              (schedule-render!))}
                      (h :option {:value "salary_edit"} "Salary edit")
                      (h :option {:value "transfer"} "Department transfer")
                      (h :option {:value "hiring_plan_add"} "Add hiring plan vacancy")
                      (h :option {:value "budget_edit"} "Budget edit")))
                (h :label {} "Employee / Entity"
                   (h :input {:value (:entity-id f)
                              :onchange #(swap! state assoc-in [:form :entity-id] (.-value (.-target %)))}))
                (when (= (:op f) "salary_edit")
                  (h :label {} "Salary Delta (local)"
                     (h :input {:type "number" :value (:delta-salary f)
                                :onchange #(swap! state assoc-in [:form :delta-salary] (.-value (.-target %)))})))
                (when (= (:op f) "transfer")
                  (h :label {} "Target Dept"
                     (h :select {:value (:new-unit-id f)
                                 :onchange #(swap! state assoc-in [:form :new-unit-id] (.-value (.-target %)))}
                        (for [[uid uname] (sort-by first (:unit-names st))]
                          (h :option {:value uid} uname)))))
                (when (#{"budget_edit" "hiring_plan_add"} (:op f))
                  [(h :label {} "Department"
                      (h :select {:value (:unit-id f)
                                  :onchange #(swap! state assoc-in [:form :unit-id] (.-value (.-target %)))}
                         (for [[uid uname] (sort-by first (:unit-names st))]
                           (h :option {:value uid} uname))))
                   (h :label {} "Quarter"
                      (h :select {:value (:quarter f)
                                  :onchange #(swap! state assoc-in [:form :quarter] (.-value (.-target %)))}
                         (for [q quarters] (h :option {:value q} q))))])
                (when (= (:op f) "budget_edit")
                  (h :label {} "Budget Delta (local)"
                     (h :input {:type "number" :value (:delta-budget f)
                                :onchange #(swap! state assoc-in [:form :delta-budget] (.-value (.-target %)))}))))
             (h :div {:class "btn-row"}
                (h :button {:class "primary"
                            :onclick #(submit-edit! (build-form-edit))}
                   (if (= (:mode st) "D") "Stage Delta Locally" "Commit Edit"))
                (when (= (:mode st) "D")
                  [(h :button {:class "primary"
                               :disabled (empty? (:deltas sc))
                               :onclick #(approve-scenario! {})}
                      "Approve & Revalidate")
                   (h :button {:onclick #(do (swap! state assoc-in [:scenario :deltas] [])
                                             (swap! state assoc-in [:scenario :base-version] nil)
                                             (schedule-render!))}
                      "Discard")]))
             (when (= (:mode st) "D")
               (h :div {}
                  (when stale-base?
                    (h :p {:class "badge err"}
                       (str "Stale base: draft v" (:base-version sc) " vs live v" (:model-version st))))
                  (h :ul {:class "delta-list"}
                     (for [d (:deltas sc)]
                       (h :li {}
                          (h :span {} (str (:op d) " " (or (:entity_id d) (:unit_id d))))
                          (h :span {:class "muted"} (or (:quarter d) (:new_unit_id d) (str (:delta_salary d) ""))))))))))

        logs-card
        (h :div {:class "card"}
           (h :h2 {} "Event & Sync Log")
           (h :div {:class "log-box"}
              (if (empty? (:logs st)) "Waiting for ElectricSQL shapes…" (str/join "\n" (:logs st)))))]
    (set! (.-innerHTML root) "")
    (.appendChild root header)
    (.appendChild root (h :main {} status-bar kpis
                          (h :div {:class "grid-2"}
                             dept-table
                             (h :div {} editor logs-card))))
    (swap! state update :render-rev (fnil inc 0))))

;; ---------------------------------------------------------------------------
;; Test / Benchmark Harness API on window.__rp
;; ---------------------------------------------------------------------------

(defn- ready? []
  (let [st @state
        expected (map :shape (shapes-for-mode (:mode st)))]
    (and (some? (:session st))
         (every? #(get-in st [:sync-ready %]) expected)
         (or (not= (:mode st) "A") (some? (:snapshot-a st))))))

(defn- export-api! []
  (set! (.-__rp js/window)
        #js {:getState (fn []
                         (let [st @state]
                           (clj->js {:mode (:mode st)
                                     :status (:status st)
                                     :ready (ready?)
                                     :version (:model-version st)
                                     :snapshot_a_version (when-let [sa (:snapshot-a st)] (parse-int-or (:version sa) 0))
                                     :electric_ops (:electric-ops st)
                                     :render_rev (or (:render-rev st) 0)
                                     :policy_epoch (:policy_epoch (:session st))
                                     :revocation_count (:revocation-count st)
                                     :user_id (:user_id (:session st))
                                     :grants (:grants (:session st))
                                     :counts {:employees (count (:employees st))
                                              :employee_comp (count (:employee-comp st))
                                              :vacancies (count (:vacancies st))
                                              :vacancy_comp (count (:vacancy-comp st))
                                              :dept_budgets (count (:dept-budgets st))
                                              :headcount_buckets (count (:headcount-buckets st))
                                              :payroll_buckets (count (:payroll-buckets st))}
                                     :scenario_deltas (count (get-in st [:scenario :deltas]))
                                     :last_error (:last-error st)
                                     :last_metrics (:last-metrics st)})))
             :getView (fn [] (clj->js (current-view @state)))
             :getRollupA (fn [] (clj->js (:snapshot-a @state)))
             :getRollupB (fn [] (clj->js (rollup-buckets @state)))
             :getRollupC (fn [] (clj->js (rollup-normalized @state)))
             :getRollupD (fn [] (clj->js (apply-scenario-deltas-to-rollup (rollup-buckets @state) @state)))
             :isReady ready?
             :loginAs (fn [uid] (login-as! uid))
             :switchMode (fn [m] (switch-mode! m))
             :submitEdit (fn [js-edit] (submit-edit! (js->clj js-edit :keywordize-keys true)))
             :approveScenario (fn [js-opts] (approve-scenario! (js->clj (or js-opts #js {}) :keywordize-keys true)))
             :discardScenario (fn []
                                (swap! state assoc-in [:scenario :deltas] [])
                                (swap! state assoc-in [:scenario :base-version] nil)
                                (schedule-render!))
             :setOnline (fn [b] (set-online! (boolean b)))
             :refreshA (fn [] (refresh-snapshot-a!))
             :measureInputToRender
             (fn [js-edit]
               (let [edit (js->clj js-edit :keywordize-keys true)
                     mode (:mode @state)
                     t0 (js/performance.now)
                     prev-v (:model-version @state)]
                 (js/Promise.
                  (fn [resolve _]
                    (let [wait-paint (fn []
                                       (js/requestAnimationFrame
                                        (fn []
                                          (js/requestAnimationFrame
                                           (fn [] (- (js/performance.now) t0))))))
                          submit-p (submit-edit! edit)]
                      (case mode
                        "D"
                        (js/requestAnimationFrame
                         (fn [] (js/requestAnimationFrame
                                 (fn []
                                   (let [i2r (- (js/performance.now) t0)]
                                     (resolve #js {:input_to_render_ms i2r
                                                   :confirm_ms nil
                                                   :version prev-v
                                                   :mode "D"}))))))
                        "C"
                        (let [i2r-p (js/Promise.
                                     (fn [res _]
                                       (js/requestAnimationFrame
                                        (fn [] (js/requestAnimationFrame
                                                (fn [] (res (- (js/performance.now) t0))))))))]
                          (-> (js/Promise.all #js [i2r-p submit-p])
                              (.then (fn [arr]
                                       (let [i2r (aget arr 0)
                                             resp (aget arr 1)]
                                         (resolve #js {:input_to_render_ms i2r
                                                       :confirm_ms (.-confirm_ms resp)
                                                       :server_ms (.-server_ms resp)
                                                       :version (.-version resp)
                                                       :ok (.-ok resp)
                                                       :mode "C"}))))))
                        ("A" "B")
                        (let [check-done (atom false)]
                          (-> submit-p
                              (.then (fn [resp]
                                       (let [target-v (.-version resp)
                                             confirm-ms (.-confirm_ms resp)
                                             server-ms (.-server_ms resp)
                                             poll (fn poll []
                                                    (when-not @check-done
                                                      (let [st @state
                                                            synced? (if (= mode "A")
                                                                      (>= (parse-int-or (:version (:snapshot-a st)) 0) target-v)
                                                                      (>= (:model-version st) target-v))]
                                                        (if synced?
                                                          (do
                                                            (reset! check-done true)
                                                            (js/requestAnimationFrame
                                                             (fn []
                                                               (js/requestAnimationFrame
                                                                (fn []
                                                                  (resolve #js {:input_to_render_ms (- (js/performance.now) t0)
                                                                                :confirm_ms confirm-ms
                                                                                :server_ms server-ms
                                                                                :version target-v
                                                                                :ok (.-ok resp)
                                                                                :mode mode}))))))
                                                          (js/setTimeout poll 1)))))]
                                         (poll))))))))))))
             :getMemory (fn []
                          (let [m (.-memory js/performance)]
                            (if m
                              #js {:used_js_heap_bytes (.-usedJSHeapSize m)
                                   :total_js_heap_bytes (.-totalJSHeapSize m)
                                   :heap_limit_bytes (.-jsHeapSizeLimit m)}
                              nil)))
             :hasValueInStore (fn [needle]
                                (let [s (str needle)
                                      st @state
                                      txt (js/JSON.stringify
                                           (clj->js {:emp-comp (:employee-comp st)
                                                     :vac-comp (:vacancy-comp st)
                                                     :budgets (:dept-budgets st)
                                                     :payroll-b (:payroll-buckets st)
                                                     :snap-a (:snapshot-a st)}))]
                                  (.includes txt s)))}))

(defn ^:export init! []
  (reset! render-fn render!)
  (export-api!)
  (let [params (js/URLSearchParams. (.-search js/location))
        init-mode (or (.get params "mode") "C")
        init-user (or (.get params "user") "director")]
    (swap! state assoc :mode init-mode)
    (-> (fetch-json "/api/users" {})
        (.then (fn [{:keys [ok data]}]
                 (when ok
                   (when-let [os (:shape_origins data)]
                     (reset! shape-origins os))
                   (swap! state assoc :users (:users data)))
                 (login-as! init-user))))))
