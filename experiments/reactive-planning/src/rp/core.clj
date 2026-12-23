(ns rp.core
  "Deterministic multi-currency financial planning fixture, exact integer FX math,
   and ABAC SQL predicate builder. Reuses Canopy's chart.fixture and chart.access."
  (:require [chart.access :as access]
            [chart.fixture :as fx]
            [clojure.string :as str]))

(def currencies
  [{:currency "USD" :rate_micro 1000000}
   {:currency "EUR" :rate_micro 1085000}
   {:currency "GBP" :rate_micro 1270000}
   {:currency "CAD" :rate_micro 735000}
   {:currency "JPY" :rate_micro 6700}])

(def default-fx-map
  (into {} (map (juxt :currency :rate_micro) currencies)))

(def quarters ["Q1" "Q2" "Q3" "Q4"])

(def units
  (mapv (fn [i]
          {:unit_id (str "u" i)
           :name (fx/teams i)
           :default_currency (nth ["USD" "USD" "EUR" "GBP" "CAD"] i)})
        (range (count fx/teams))))

(def unit-name-by-id (into {} (map (juxt :unit_id :name) units)))
(def unit-id-by-name (into {} (map (juxt :name :unit_id) units)))

(defn to-usd
  "Exact integer round-half-up FX conversion matching SQL to_usd, CLJS, and Python oracle."
  ^long [^long amount ^long rate-micro]
  (let [prod (* (bigint amount) (bigint rate-micro))]
    (if (neg? prod)
      (long (- (quot (+ (- prod) 500000N) 1000000N)))
      (long (quot (+ prod 500000N) 1000000N)))))

(defn from-usd
  "Deterministic conversion of a USD reference salary into local currency units."
  ^long [^long usd-amount ^long rate-micro]
  (long (quot (+ (* (bigint usd-amount) 1000000N) (quot (bigint rate-micro) 2N))
              (bigint rate-micro))))

(defn bucket-key [unit-id track level currency quarter]
  (str unit-id "|" track "|" level "|" currency "|" quarter))

(defn allowed?
  "Reuses Canopy's chart.access/allowed? verbatim."
  [grants action attrs]
  (boolean (access/allowed? grants action attrs)))

(defn grants-for-action [grants action]
  (filterv #(= action (:action %)) grants))

(defn grant->sql-clause
  "Builds a safe PostgreSQL / ElectricSQL WHERE predicate from a single validated grant.
   All values are validated against closed allowlists to prevent SQL injection."
  [g]
  (let [team (:team g)
        track (:track g)
        max-lvl (long (:maxLevel g))]
    (when-not (or (= "*" team) (contains? unit-id-by-name team))
      (throw (ex-info "Invalid team in grant" {:team team})))
    (when-not (contains? #{"*" "IC" "M"} track)
      (throw (ex-info "Invalid track in grant" {:track track})))
    (when-not (<= 0 max-lvl 8)
      (throw (ex-info "Invalid maxLevel in grant" {:maxLevel max-lvl})))
    (let [clauses (cond-> [(str "job_level >= 1 AND job_level <= " max-lvl)]
                    (not= "*" team) (conj (str "unit_id = '" (unit-id-by-name team) "'"))
                    (not= "*" track) (conj (str "job_track = '" track "'")))]
      (str "(" (str/join " AND " clauses) ")"))))

(defn action-where-sql
  "Builds a complete ElectricSQL-compatible WHERE clause for an action over a table
   having (unit_id, job_track, job_level). Returns nil when user has NO matching grants."
  [grants action]
  (let [matching (grants-for-action grants action)]
    (when (seq matching)
      (str/join " OR " (map grant->sql-clause matching)))))

(defn both-open-and-pay-where-sql
  "Builds a WHERE clause requiring BOTH an 'open' grant AND a 'pay' grant on the same row.
   Vacancy compensation strictly requires both."
  [grants]
  (let [ow (action-where-sql grants "open")
        pw (action-where-sql grants "pay")]
    (when (and ow pw)
      (str "(" ow ") AND (" pw ")"))))

(defn budget-unit-ids
  "Unit IDs for which the user holds at least one 'pay' grant."
  [grants]
  (let [pay-grants (grants-for-action grants "pay")]
    (if (some #(= "*" (:team %)) pay-grants)
      (mapv :unit_id units)
      (->> pay-grants
           (keep #(unit-id-by-name (:team %)))
           distinct
           sort
           vec))))

(defn budget-where-sql [grants]
  (let [ids (budget-unit-ids grants)]
    (when (seq ids)
      (str "unit_id IN (" (str/join "," (map #(str "'" % "'") ids)) ")"))))

(defn initial-users
  "Reuses Canopy's 5 synthetic users plus a scoped multi-currency planner for collaboration."
  []
  (conj (vec access/users)
        {:id "planner_df"
         :name "Tessa · Design/Finance"
         :grants [{:action "open" :team "Design" :track "*" :maxLevel 8}
                  {:action "pay" :team "Design" :track "*" :maxLevel 6}
                  {:action "open" :team "Finance" :track "*" :maxLevel 8}
                  {:action "pay" :team "Finance" :track "*" :maxLevel 8}]}))

(defn currency-for-index [^long i ^String unit-id]
  ;; Deterministic mix: ~50% USD, ~20% EUR, ~12% GBP, ~10% CAD, ~8% JPY
  (case (mod (+ i (parse-long (subs unit-id 1))) 20)
    (0 1 2 3 4 5 6 7 8 9) "USD"
    (10 11 12 13) "EUR"
    (14 15 16) "GBP"
    (17 18) "CAD"
    19 "JPY"))

(defn fixture-data
  "Generates a deterministic multi-currency planning fixture reusing Canopy's org tree shape."
  ([] (fixture-data (or (some-> (System/getenv "RP_EMP_COUNT") parse-long) 8000)
                    (or (some-> (System/getenv "RP_VAC_COUNT") parse-long) 2000)))
  ([^long emp-count ^long vac-count]
   (let [fx-map default-fx-map
         people (mapv (fn [i]
                        (let [base (fx/person i)
                              manager? (or (zero? i) (even? (quot (dec i) 4)))
                              level (if (zero? i) 8 (inc (mod (quot i 3) 7)))
                              track (if manager? "M" "IC")
                              unit-id (:unit_id base)
                              ccy (currency-for-index i unit-id)
                              usd-ref (+ 72000 (* 1200 level) (* 47 (mod i 251)))
                              local-sal (from-usd usd-ref (fx-map ccy))
                              usd-sal (to-usd local-sal (fx-map ccy))]
                          {:employee_id (:employee_id base)
                           :first_name (:first_name base)
                           :last_name (:last_name base)
                           :manager_id (when (pos? i) (fx/eid (fx/parent i)))
                           :unit_id unit-id
                           :job_title (cond (zero? i) "CEO"
                                            manager? (str "Manager, " (unit-name-by-id unit-id))
                                            :else (str "Specialist, " (unit-name-by-id unit-id)))
                           :job_track track
                           :job_level level
                           :status "active"
                           :base_salary local-sal
                           :currency ccy
                           :usd_salary usd-sal}))
                      (range emp-count))
         vacancies (mapv (fn [i]
                           (let [unit-id (str "u" (inc (mod i 4)))
                                 track (if (even? (quot i 4)) "IC" "M")
                                 level (inc (mod (+ i (* 3 (quot i 4))) 8))
                                 quarter (nth quarters (mod i 4))
                                 status (if (zero? (mod i 5)) "planned" "approved")
                                 ccy (currency-for-index (+ i 3) unit-id)
                                 usd-ref (+ 68000 (* 1150 level) (* 53 (mod i 199)))
                                 local-sal (from-usd usd-ref (fx-map ccy))
                                 usd-sal (to-usd local-sal (fx-map ccy))]
                             {:request_id (format "req-%05d" i)
                              :title (str (if (= track "M") "Hiring Manager" "Open Role") " Q" (inc (mod i 4)))
                              :status status
                              :reporting_manager (fx/eid (mod i (max 1 (min emp-count 512))))
                              :unit_id unit-id
                              :job_track track
                              :job_level level
                              :hire_quarter quarter
                              :created_at i
                              :base_salary local-sal
                              :currency ccy
                              :usd_salary usd-sal}))
                         (range vac-count))
         ;; Compute realistic quarterly budget targets (+5% headroom over baseline run-rate / 4 + hiring)
         emp-usd-by-unit (reduce (fn [m p] (update m (:unit_id p) (fnil + 0) (:usd_salary p))) {} people)
         vac-usd-by-uq (reduce (fn [m v] (update m [(:unit_id v) (:hire_quarter v)] (fnil + 0) (:usd_salary v))) {} vacancies)
         budgets (vec
                  (for [u units
                        q quarters
                        :let [uid (:unit_id u)
                              ccy (:default_currency u)
                              base-q (quot (get emp-usd-by-unit uid 0) 4)
                              vac-q (get vac-usd-by-uq [uid q] 0)
                              target-usd (long (quot (* (+ base-q vac-q 50000) 105) 100))
                              local-b (from-usd target-usd (fx-map ccy))
                              usd-b (to-usd local-b (fx-map ccy))]]
                    {:unit_id uid :quarter q :currency ccy
                     :budget_local local-b :budget_usd usd-b}))]
     {:units units
      :fx_rates currencies
      :people people
      :vacancies vacancies
      :budgets budgets
      :users (initial-users)})))

(defn deterministic-edits
  "Produces a deterministic sequence of edits across salary, transfer, hiring plan, and budget.
   Every edit targets an existing deterministic ID or creates a new deterministic vacancy ID."
  [fixture n]
  (let [emp-count (count (:people fixture))
        vac-count (count (:vacancies fixture))
        ;; Target diverse departments (including Engineering IC<=5, IC>5, Design, Finance)
        ops (vec
             (for [i (range n)
                   :let [kind (mod i 4)]]
               (case kind
                 0 (let [idx (mod (+ 13 (* i 17)) emp-count)
                         p (nth (:people fixture) idx)
                         delta (long (if (= "JPY" (:currency p)) 350000 2500))]
                     {:seq i
                      :op "salary_edit"
                      :entity_id (:employee_id p)
                      :delta_salary delta
                      :new_currency (:currency p)})
                 1 (let [idx (mod (+ 19 (* i 23)) emp-count)
                         p (nth (:people fixture) idx)
                         cur-u (parse-long (subs (:unit_id p) 1))
                         next-u (str "u" (mod (inc cur-u) (count units)))]
                     {:seq i
                      :op "transfer"
                      :entity_id (:employee_id p)
                      :new_unit_id next-u})
                 2 (if (= 2 (mod i 8))
                     (let [uid (str "u" (mod i (count units)))
                           ccy (:default_currency (nth units (mod i (count units))))
                           q (nth quarters (mod i 4))
                           sal (if (= ccy "JPY") 12000000 95000)]
                       {:seq i
                        :op "hiring_plan_add"
                        :entity_id (format "req-plan-%04d" i)
                        :title (str "Planned Role #" i)
                        :unit_id uid
                        :job_track (if (even? i) "IC" "M")
                        :job_level (inc (mod i 8))
                        :hire_quarter q
                        :reporting_manager (fx/eid (mod i (min emp-count 200)))
                        :base_salary sal
                        :currency ccy})
                     (let [idx (mod (+ 7 (* i 11)) vac-count)
                           v (nth (:vacancies fixture) idx)
                           next-q (nth quarters (mod (inc (.indexOf quarters (:hire_quarter v))) 4))
                           next-sal (+ (:base_salary v) (if (= "JPY" (:currency v)) 200000 1800))]
                       {:seq i
                        :op "hiring_plan_update"
                        :entity_id (:request_id v)
                        :new_quarter next-q
                        :new_salary next-sal
                        :new_unit_id (:unit_id v)}))
                 3 (let [u (nth units (mod i (count units)))
                         q (nth quarters (mod (quot i 4) 4))]
                     {:seq i
                      :op "budget_edit"
                      :entity_id (str (:unit_id u) ":" q)
                      :unit_id (:unit_id u)
                      :quarter q
                      :delta_budget (if (= (:default_currency u) "JPY") 5000000 25000)}))))]
    ops))
