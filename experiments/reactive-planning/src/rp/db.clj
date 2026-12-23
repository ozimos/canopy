(ns rp.db
  "PostgreSQL data access for Architecture A (on-demand SQL),
   Architecture B (synchronous transactional projections),
   scenario approval server revalidation, and live policy changes."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [jsonista.core :as json]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]
            [rp.core :as core]))

(defn q [conn sql-vec]
  (jdbc/execute! conn sql-vec {:builder-fn rs/as-unqualified-lower-maps}))

(defn q1 [conn sql-vec]
  (first (q conn sql-vec)))

(defn now-ms [] (System/currentTimeMillis))

(defn batch-insert! [conn table cols rows]
  (when (seq rows)
    (let [sql (str "insert into " table " (" (str/join "," (map name cols)) ") values ("
                   (str/join "," (repeat (count cols) "?")) ")")]
      (with-open [ps (.prepareStatement conn sql)]
        (doseq [row rows]
          (doseq [[i k] (map-indexed vector cols)]
            (.setObject ps (inc i) (get row k)))
          (.addBatch ps))
        (.executeBatch ps)))))

(defn rebuild-buckets! [tx]
  (jdbc/execute! tx ["delete from planning_buckets"])
  (jdbc/execute! tx
    ["insert into planning_buckets
        (bucket_key, unit_id, job_track, job_level, currency, quarter,
         emp_count, vac_count, payroll_local, payroll_usd, vac_budget_local, vac_budget_usd)
      select unit_id || '|' || job_track || '|' || job_level || '|' || currency || '|' || quarter,
             unit_id, job_track, job_level, currency, quarter,
             sum(emp_count)::bigint, sum(vac_count)::bigint,
             sum(payroll_local)::bigint, sum(payroll_usd)::bigint,
             sum(vac_budget_local)::bigint, sum(vac_budget_usd)::bigint
        from planning_facts_v
       group by unit_id, job_track, job_level, currency, quarter"]))

(defn apply-bucket-delta!
  "Applies one signed bucket delta atomically inside an open transaction."
  [tx {:keys [unit_id job_track job_level currency quarter
              emp_count vac_count payroll_local payroll_usd
              vac_budget_local vac_budget_usd]}]
  (let [bkey (core/bucket-key unit_id job_track job_level currency quarter)]
    (jdbc/execute! tx
      ["insert into planning_buckets
          (bucket_key, unit_id, job_track, job_level, currency, quarter,
           emp_count, vac_count, payroll_local, payroll_usd, vac_budget_local, vac_budget_usd)
        values (?,?,?,?,?,?,?,?,?,?,?,?)
        on conflict (bucket_key) do update set
          emp_count = planning_buckets.emp_count + excluded.emp_count,
          vac_count = planning_buckets.vac_count + excluded.vac_count,
          payroll_local = planning_buckets.payroll_local + excluded.payroll_local,
          payroll_usd = planning_buckets.payroll_usd + excluded.payroll_usd,
          vac_budget_local = planning_buckets.vac_budget_local + excluded.vac_budget_local,
          vac_budget_usd = planning_buckets.vac_budget_usd + excluded.vac_budget_usd"
       bkey unit_id job_track (long job_level) currency quarter
       (long (or emp_count 0)) (long (or vac_count 0))
       (long (or payroll_local 0)) (long (or payroll_usd 0))
       (long (or vac_budget_local 0)) (long (or vac_budget_usd 0))])
    (jdbc/execute! tx
      ["delete from planning_buckets where bucket_key = ? and emp_count = 0 and vac_count = 0"
       bkey])))

(defn create-publication! [db]
  (try
    (jdbc/execute! db ["create publication electric_pub for table org_units, fx_rates, employees, employee_comp, vacancies, vacancy_comp, dept_budgets, planning_buckets, model_state, user_profiles, edit_log"])
    (catch Exception e
      (when-not (re-find #"already exists" (str (.getMessage e)))
        (throw e)))))

(defn seed! [db fixture]
  (let [ts (now-ms)]
    (jdbc/with-transaction [tx db]
      (doseq [stmt (str/split (slurp (io/resource "schema.sql")) #";(?=(?:[^$]*\$\$[^$]*\$\$)*[^$]*$)")]
        (when-not (str/blank? (str/trim stmt))
          (jdbc/execute! tx [(str/trim stmt)])))
      (batch-insert! tx "org_units" [:unit_id :name :default_currency] (:units fixture))
      (batch-insert! tx "fx_rates" [:currency :rate_micro :updated_at]
                     (map #(assoc % :updated_at ts) (:fx_rates fixture)))
      (batch-insert! tx "employees"
                     [:employee_id :first_name :last_name :manager_id :unit_id
                      :job_title :job_track :job_level :status :updated_at]
                     (map #(assoc % :updated_at ts) (:people fixture)))
      (batch-insert! tx "employee_comp"
                     [:employee_id :unit_id :job_track :job_level :base_salary
                      :currency :usd_salary :status :updated_at]
                     (map #(assoc % :updated_at ts) (:people fixture)))
      (batch-insert! tx "vacancies"
                     [:request_id :title :status :reporting_manager :unit_id
                      :job_track :job_level :hire_quarter :created_at :updated_at]
                     (map #(assoc % :updated_at ts) (:vacancies fixture)))
      (batch-insert! tx "vacancy_comp"
                     [:request_id :unit_id :job_track :job_level :hire_quarter
                      :base_salary :currency :usd_salary :status :updated_at]
                     (map #(assoc % :updated_at ts) (:vacancies fixture)))
      (batch-insert! tx "dept_budgets"
                     [:unit_id :quarter :currency :budget_local :budget_usd :updated_at]
                     (map #(assoc % :updated_at ts) (:budgets fixture)))
      (batch-insert! tx "user_profiles"
                     [:user_id :display_name :policy_epoch :grants_json :updated_at]
                     (map (fn [u]
                            {:user_id (:id u)
                             :display_name (:name u)
                             :policy_epoch 1
                             :grants_json (json/write-value-as-string (:grants u))
                             :updated_at ts})
                          (:users fixture)))
      (jdbc/execute! tx
        ["insert into model_state (id, version, policy_epoch, last_actor, last_op, updated_at)
          values (1, 1, 1, 'seed', 'init', ?)" ts])
      (rebuild-buckets! tx)
      (doseq [t ["employees" "employee_comp" "vacancies" "vacancy_comp" "dept_budgets" "planning_buckets"]]
        (jdbc/execute! tx [(str "analyze " t)]))))
  (create-publication! db))

(defn get-user-profile [db user-id]
  (when-let [row (q1 db ["select user_id, display_name, policy_epoch, grants_json from user_profiles where user_id = ?" user-id])]
    {:id (:user_id row)
     :name (:display_name row)
     :policy_epoch (long (:policy_epoch row))
     :grants (json/read-value (:grants_json row) json/keyword-keys-object-mapper)}))

(defn list-users [db]
  (mapv (fn [row]
          {:id (:user_id row)
           :name (:display_name row)
           :policy_epoch (long (:policy_epoch row))
           :grants (json/read-value (:grants_json row) json/keyword-keys-object-mapper)})
        (q db ["select user_id, display_name, policy_epoch, grants_json from user_profiles order by user_id"])))

(defn get-model-state [db]
  (q1 db ["select version, policy_epoch, last_actor, last_op, updated_at from model_state where id = 1"]))

(defn update-user-grants!
  "Atomically updates a user's grants and increments BOTH their policy_epoch and global policy_epoch."
  [db user-id new-grants]
  (let [ts (now-ms)]
    (jdbc/with-transaction [tx db]
      (let [row (q1 tx ["update user_profiles set grants_json = ?, policy_epoch = policy_epoch + 1, updated_at = ?
                          where user_id = ? returning user_id, display_name, policy_epoch, grants_json"
                        (json/write-value-as-string new-grants) ts user-id])]
        (when-not row (throw (ex-info "Unknown user" {:user_id user-id})))
        (jdbc/execute! tx ["update model_state set policy_epoch = policy_epoch + 1, last_actor = 'admin', last_op = 'policy_change', updated_at = ? where id = 1" ts])
        {:id (:user_id row)
         :name (:display_name row)
         :policy_epoch (long (:policy_epoch row))
         :grants (json/read-value (:grants_json row) json/keyword-keys-object-mapper)}))))

(defn- assemble-snapshot
  "Assembles the authorized department/quarter/currency summary from bucket rows + budgets.
   NEVER leaks unauthorized salary or budget amounts."
  [buckets budgets grants state-row]
  (let [pay-unit-set (set (core/budget-unit-ids grants))
        empty-dept (fn [uid]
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
        depts1 (reduce
                (fn [ds b]
                  (let [uid (:unit_id b)
                        attrs {:team (core/unit-name-by-id uid)
                               :track (:job_track b)
                               :grade (long (:job_level b))}
                        can-open? (core/allowed? grants "open" attrs)
                        can-pay? (core/allowed? grants "pay" attrs)
                        can-vac-pay? (and can-open? can-pay?)
                        qtr (:quarter b)
                        ccy (:currency b)
                        ec (long (:emp_count b))
                        vc (long (:vac_count b))]
                    (update ds uid
                            (fn [d]
                              (cond-> d
                                (pos? ec) (update :emp_count + ec)
                                (and (pos? vc) can-open?)
                                (-> (update :vac_count + vc)
                                    (update-in [:by_quarter qtr :vac_count] + vc))
                                (and (pos? ec) can-pay?)
                                (-> (update :visible_payroll_usd + (long (:payroll_usd b)))
                                    (update-in [:by_currency ccy] (fnil + 0) (long (:payroll_local b))))
                                (and (pos? vc) can-vac-pay?)
                                (-> (update :visible_vac_budget_usd + (long (:vac_budget_usd b)))
                                    (update-in [:by_quarter qtr :vac_budget_usd] + (long (:vac_budget_usd b)))
                                    (update-in [:by_currency ccy] (fnil + 0) (long (:vac_budget_local b)))))))))
                depts0
                buckets)
        depts2 (reduce
                (fn [ds b]
                  (let [uid (:unit_id b)]
                    (if (contains? pay-unit-set uid)
                      (update ds uid
                              (fn [d]
                                (-> d
                                    (update :budget_usd + (long (:budget_usd b)))
                                    (update-in [:by_quarter (:quarter b) :budget_usd] + (long (:budget_usd b))))))
                      ds)))
                depts1
                budgets)
        depts-final (vec (for [[_ d] depts2]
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
    {:version (long (:version state-row))
     :policy_epoch (long (:policy_epoch state-row))
     :totals totals
     :departments depts-final}))

(defn read-snapshot-a
  "Architecture A: on-demand SQL aggregation across normalized tables in one repeatable-read tx."
  [db user-id]
  (jdbc/with-transaction [tx db {:read-only true :isolation :repeatable-read}]
    (let [prof (get-user-profile tx user-id)
          _ (when-not prof (throw (ex-info "Unknown user" {:user_id user-id})))
          state-row (get-model-state tx)
          buckets (q tx ["select unit_id, job_track, job_level, currency, quarter,
                                 sum(emp_count)::bigint as emp_count,
                                 sum(vac_count)::bigint as vac_count,
                                 sum(payroll_local)::bigint as payroll_local,
                                 sum(payroll_usd)::bigint as payroll_usd,
                                 sum(vac_budget_local)::bigint as vac_budget_local,
                                 sum(vac_budget_usd)::bigint as vac_budget_usd
                            from planning_facts_v
                           group by unit_id, job_track, job_level, currency, quarter"])
          budgets (q tx ["select unit_id, quarter, currency, budget_local, budget_usd from dept_budgets"])]
      (assoc (assemble-snapshot buckets budgets (:grants prof) state-row)
             :user_id user-id
             :user_policy_epoch (:policy_epoch prof)
             :mode "A"))))

(defn read-snapshot-b
  "Architecture B: read directly from synchronously maintained planning_buckets projection."
  [db user-id]
  (jdbc/with-transaction [tx db {:read-only true :isolation :repeatable-read}]
    (let [prof (get-user-profile tx user-id)
          _ (when-not prof (throw (ex-info "Unknown user" {:user_id user-id})))
          state-row (get-model-state tx)
          buckets (q tx ["select unit_id, job_track, job_level, currency, quarter,
                                 emp_count, vac_count, payroll_local, payroll_usd,
                                 vac_budget_local, vac_budget_usd
                            from planning_buckets"])
          budgets (q tx ["select unit_id, quarter, currency, budget_local, budget_usd from dept_budgets"])]
      (assoc (assemble-snapshot buckets budgets (:grants prof) state-row)
             :user_id user-id
             :user_policy_epoch (:policy_epoch prof)
             :mode "B"))))

(defn read-authorized-records
  "Returns strictly authorized entities for inspection or initial bootstrap checks."
  [db user-id]
  (jdbc/with-transaction [tx db {:read-only true :isolation :repeatable-read}]
    (let [prof (get-user-profile tx user-id)
          grants (:grants prof)
          state-row (get-model-state tx)
          emp-w (core/action-where-sql grants "pay")
          vac-w (core/action-where-sql grants "open")
          vc-w (core/both-open-and-pay-where-sql grants)
          b-w (core/budget-where-sql grants)]
      {:version (long (:version state-row))
       :policy_epoch (:policy_epoch prof)
       :units (q tx ["select unit_id, name, default_currency from org_units order by unit_id"])
       :fx_rates (q tx ["select currency, rate_micro from fx_rates order by currency"])
       :employees_sample (q tx ["select employee_id, first_name, last_name, unit_id, job_title, job_track, job_level
                                  from employees order by employee_id limit 200"])
       :employee_comp_sample (if emp-w
                               (q tx [(str "select employee_id, unit_id, job_track, job_level, base_salary, currency, usd_salary
                                              from employee_comp where " emp-w " order by employee_id limit 200")])
                               [])
       :vacancies_sample (if vac-w
                           (q tx [(str "select request_id, title, status, unit_id, job_track, job_level, hire_quarter
                                          from vacancies where " vac-w " order by request_id limit 200")])
                           [])
       :vacancy_comp_sample (if vc-w
                              (q tx [(str "select request_id, unit_id, job_track, job_level, hire_quarter, base_salary, currency, usd_salary
                                             from vacancy_comp where " vc-w " order by request_id limit 200")])
                              [])
       :budgets (if b-w
                  (q tx [(str "select unit_id, quarter, currency, budget_local, budget_usd from dept_budgets where " b-w " order by unit_id, quarter")])
                  [])})))

(defn- fx-rate-in-tx [tx currency]
  (let [r (q1 tx ["select rate_micro from fx_rates where currency = ?" currency])]
    (when-not r (throw (ex-info "Unknown currency" {:currency currency})))
    (long (:rate_micro r))))

(defn- check-edit-permission! [grants op attrs]
  (case op
    "salary_edit" (when-not (core/allowed? grants "pay" attrs)
                    (throw (ex-info "Forbidden: missing pay grant" {:op op :attrs attrs :status 403})))
    "transfer" (when-not (core/allowed? grants "pay" attrs)
                 (throw (ex-info "Forbidden: missing pay grant for transfer" {:op op :attrs attrs :status 403})))
    ("hiring_plan_add" "hiring_plan_update")
    (when-not (and (core/allowed? grants "open" attrs)
                   (core/allowed? grants "pay" attrs))
      (throw (ex-info "Forbidden: hiring plan requires open + pay grants" {:op op :attrs attrs :status 403})))
    "budget_edit" (when-not (some #(and (= "pay" (:action %))
                                        (contains? #{"*" (:team attrs)} (:team %)))
                                  grants)
                    (throw (ex-info "Forbidden: missing department pay grant for budget" {:op op :attrs attrs :status 403})))
    "fx_rate_edit" (when-not (core/allowed? grants "pay" {:team "Finance" :track "M" :grade 8})
                     (throw (ex-info "Forbidden: missing finance admin grant for FX edit" {:op op :status 403})))
    (throw (ex-info "Unknown op" {:op op :status 400}))))

(defn apply-edit-in-tx!
  "Applies ONE edit inside an open PostgreSQL transaction.
   Enforces ABAC permission checks, updates normalized tables, and when maintain-projection?
   is true, synchronously maintains planning_buckets in the exact same transaction."
  [tx actor-id grants edit maintain-projection?]
  (let [op (:op edit)
        ts (now-ms)]
    (case op
      "salary_edit"
      (let [eid (:entity_id edit)
            old (q1 tx ["select e.unit_id, e.job_track, e.job_level, c.base_salary, c.currency, c.usd_salary
                           from employees e join employee_comp c on c.employee_id = e.employee_id
                          where e.employee_id = ?" eid])]
        (when-not old (throw (ex-info "Employee not found" {:id eid :status 404})))
        (check-edit-permission! grants op {:team (core/unit-name-by-id (:unit_id old))
                                           :track (:job_track old)
                                           :grade (long (:job_level old))})
        (let [new-ccy (or (:new_currency edit) (:currency old))
              rate (fx-rate-in-tx tx new-ccy)
              new-sal (long (if (contains? edit :new_salary)
                              (:new_salary edit)
                              (+ (long (:base_salary old)) (long (:delta_salary edit 0)))))
              _ (when (neg? new-sal) (throw (ex-info "Negative salary rejected" {:status 400})))
              new-usd (core/to-usd new-sal rate)]
          (jdbc/execute! tx ["update employee_comp set base_salary = ?, currency = ?, usd_salary = ?, updated_at = ? where employee_id = ?"
                             new-sal new-ccy new-usd ts eid])
          (jdbc/execute! tx ["update employees set updated_at = ? where employee_id = ?" ts eid])
          (when maintain-projection?
            (apply-bucket-delta! tx {:unit_id (:unit_id old) :job_track (:job_track old) :job_level (:job_level old)
                                     :currency (:currency old) :quarter "BASE"
                                     :emp_count -1 :payroll_local (- (long (:base_salary old))) :payroll_usd (- (long (:usd_salary old)))})
            (apply-bucket-delta! tx {:unit_id (:unit_id old) :job_track (:job_track old) :job_level (:job_level old)
                                     :currency new-ccy :quarter "BASE"
                                     :emp_count 1 :payroll_local new-sal :payroll_usd new-usd}))
          {:entity_id eid :old_salary (:base_salary old) :new_salary new-sal :new_usd new-usd}))

      "transfer"
      (let [eid (:entity_id edit)
            old (q1 tx ["select e.unit_id, e.job_track, e.job_level, c.base_salary, c.currency, c.usd_salary
                           from employees e join employee_comp c on c.employee_id = e.employee_id
                          where e.employee_id = ?" eid])]
        (when-not old (throw (ex-info "Employee not found" {:id eid :status 404})))
        (let [new-uid (:new_unit_id edit)
              new-track (or (:new_track edit) (:job_track old))
              new-lvl (long (or (:new_level edit) (:job_level old)))]
          (when-not (contains? core/unit-name-by-id new-uid)
            (throw (ex-info "Unknown unit_id" {:unit_id new-uid :status 400})))
          (check-edit-permission! grants op {:team (core/unit-name-by-id (:unit_id old))
                                             :track (:job_track old)
                                             :grade (long (:job_level old))})
          (check-edit-permission! grants op {:team (core/unit-name-by-id new-uid)
                                             :track new-track
                                             :grade new-lvl})
          (jdbc/execute! tx ["update employees set unit_id = ?, job_track = ?, job_level = ?, updated_at = ? where employee_id = ?"
                             new-uid new-track new-lvl ts eid])
          (jdbc/execute! tx ["update employee_comp set unit_id = ?, job_track = ?, job_level = ?, updated_at = ? where employee_id = ?"
                             new-uid new-track new-lvl ts eid])
          (when maintain-projection?
            (apply-bucket-delta! tx {:unit_id (:unit_id old) :job_track (:job_track old) :job_level (:job_level old)
                                     :currency (:currency old) :quarter "BASE"
                                     :emp_count -1 :payroll_local (- (long (:base_salary old))) :payroll_usd (- (long (:usd_salary old)))})
            (apply-bucket-delta! tx {:unit_id new-uid :job_track new-track :job_level new-lvl
                                     :currency (:currency old) :quarter "BASE"
                                     :emp_count 1 :payroll_local (long (:base_salary old)) :payroll_usd (long (:usd_salary old))}))
          {:entity_id eid :from_unit (:unit_id old) :to_unit new-uid}))

      "hiring_plan_add"
      (let [rid (:entity_id edit)
            uid (:unit_id edit)
            track (:job_track edit)
            lvl (long (:job_level edit))
            qtr (:hire_quarter edit)
            ccy (:currency edit)
            sal (long (:base_salary edit))
            status (or (:status edit) "planned")]
        (check-edit-permission! grants op {:team (core/unit-name-by-id uid) :track track :grade lvl})
        (let [rate (fx-rate-in-tx tx ccy)
              usd (core/to-usd sal rate)]
          (jdbc/execute! tx ["insert into vacancies (request_id, title, status, reporting_manager, unit_id, job_track, job_level, hire_quarter, created_at, updated_at)
                              values (?,?,?,?,?,?,?,?,?,?)"
                             rid (or (:title edit) "Planned role") status
                             (or (:reporting_manager edit) "emp-00000")
                             uid track lvl qtr ts ts])
          (jdbc/execute! tx ["insert into vacancy_comp (request_id, unit_id, job_track, job_level, hire_quarter, base_salary, currency, usd_salary, status, updated_at)
                              values (?,?,?,?,?,?,?,?,?,?)"
                             rid uid track lvl qtr sal ccy usd status ts])
          (when maintain-projection?
            (apply-bucket-delta! tx {:unit_id uid :job_track track :job_level lvl
                                     :currency ccy :quarter qtr
                                     :vac_count 1 :vac_budget_local sal :vac_budget_usd usd}))
          {:entity_id rid :usd usd}))

      "hiring_plan_update"
      (let [rid (:entity_id edit)
            old (q1 tx ["select v.unit_id, v.job_track, v.job_level, v.hire_quarter, v.status,
                                c.base_salary, c.currency, c.usd_salary
                           from vacancies v join vacancy_comp c on c.request_id = v.request_id
                          where v.request_id = ?" rid])]
        (when-not old (throw (ex-info "Vacancy not found" {:id rid :status 404})))
        (let [new-uid (or (:new_unit_id edit) (:unit_id old))
              new-qtr (or (:new_quarter edit) (:hire_quarter old))
              new-ccy (or (:new_currency edit) (:currency old))
              new-status (or (:new_status edit) (:status old))
              new-sal (long (if (contains? edit :new_salary) (:new_salary edit) (:base_salary old)))
              rate (fx-rate-in-tx tx new-ccy)
              new-usd (core/to-usd new-sal rate)]
          (check-edit-permission! grants op {:team (core/unit-name-by-id (:unit_id old))
                                             :track (:job_track old) :grade (long (:job_level old))})
          (check-edit-permission! grants op {:team (core/unit-name-by-id new-uid)
                                             :track (:job_track old) :grade (long (:job_level old))})
          (jdbc/execute! tx ["update vacancies set unit_id = ?, hire_quarter = ?, status = ?, updated_at = ? where request_id = ?"
                             new-uid new-qtr new-status ts rid])
          (jdbc/execute! tx ["update vacancy_comp set unit_id = ?, hire_quarter = ?, status = ?, base_salary = ?, currency = ?, usd_salary = ?, updated_at = ? where request_id = ?"
                             new-uid new-qtr new-status new-sal new-ccy new-usd ts rid])
          (when maintain-projection?
            (when (contains? #{"approved" "planned"} (:status old))
              (apply-bucket-delta! tx {:unit_id (:unit_id old) :job_track (:job_track old) :job_level (:job_level old)
                                       :currency (:currency old) :quarter (:hire_quarter old)
                                       :vac_count -1 :vac_budget_local (- (long (:base_salary old))) :vac_budget_usd (- (long (:usd_salary old)))}))
            (when (contains? #{"approved" "planned"} new-status)
              (apply-bucket-delta! tx {:unit_id new-uid :job_track (:job_track old) :job_level (:job_level old)
                                       :currency new-ccy :quarter new-qtr
                                       :vac_count 1 :vac_budget_local new-sal :vac_budget_usd new-usd})))
          {:entity_id rid :new_usd new-usd}))

      "budget_edit"
      (let [uid (:unit_id edit)
            qtr (:quarter edit)
            old (q1 tx ["select currency, budget_local, budget_usd from dept_budgets where unit_id = ? and quarter = ?" uid qtr])]
        (when-not old (throw (ex-info "Budget row not found" {:unit_id uid :quarter qtr :status 404})))
        (check-edit-permission! grants op {:team (core/unit-name-by-id uid)})
        (let [rate (fx-rate-in-tx tx (:currency old))
              new-b (long (if (contains? edit :new_budget)
                            (:new_budget edit)
                            (+ (long (:budget_local old)) (long (:delta_budget edit 0)))))
              new-usd (core/to-usd new-b rate)]
          (jdbc/execute! tx ["update dept_budgets set budget_local = ?, budget_usd = ?, updated_at = ? where unit_id = ? and quarter = ?"
                             new-b new-usd ts uid qtr])
          {:entity_id (str uid ":" qtr) :new_budget new-b :new_usd new-usd}))

      "fx_rate_edit"
      (let [ccy (:currency edit)
            rate (long (:rate_micro edit))]
        (check-edit-permission! grants op {})
        (jdbc/execute! tx ["update fx_rates set rate_micro = ?, updated_at = ? where currency = ?" rate ts ccy])
        (jdbc/execute! tx ["update employee_comp set usd_salary = to_usd(base_salary, ?), updated_at = ? where currency = ?" rate ts ccy])
        (jdbc/execute! tx ["update vacancy_comp set usd_salary = to_usd(base_salary, ?), updated_at = ? where currency = ?" rate ts ccy])
        (jdbc/execute! tx ["update dept_budgets set budget_usd = to_usd(budget_local, ?), updated_at = ? where currency = ?" rate ts ccy])
        (when maintain-projection?
          (rebuild-buckets! tx))
        {:entity_id ccy :rate_micro rate}))))

(defn commit-edit!
  "Commits one edit atomically, bumps model_state.version, and logs to edit_log.
   When mode = 'A', only normalized tables change (buckets rebuilt on demand? Wait:
   to keep switching between A/B/C/D consistent during tests, we optionally maintain
   planning_buckets too EXCEPT when measuring pure A write cost via :skip-projection true!)."
  [db user-id edit & {:keys [skip-projection] :or {skip-projection false}}]
  (jdbc/with-transaction [tx db]
    (let [prof (get-user-profile tx user-id)]
      (when-not prof (throw (ex-info "Unknown user" {:user_id user-id :status 401})))
      (let [res (apply-edit-in-tx! tx user-id (:grants prof) edit (not skip-projection))
            ts (now-ms)
            st (q1 tx ["update model_state set version = version + 1, last_actor = ?, last_op = ?, updated_at = ?
                         where id = 1 returning version, policy_epoch"
                       user-id (:op edit) ts])
            ver (long (:version st))]
        (jdbc/execute! tx ["insert into edit_log (version, actor_id, op_kind, entity_id, payload_json, created_at)
                            values (?,?,?,?,?,?)"
                           ver user-id (:op edit) (str (:entity_id edit))
                           (json/write-value-as-string edit) ts])
        {:ok true :version ver :policy_epoch (long (:policy_epoch st))
         :user_policy_epoch (:policy_epoch prof) :result res}))))

(defn approve-scenario!
  "Server-side transactional revalidation & approval for sandbox scenarios (Mode D).
   Revalidates:
     1. Optimistic concurrency: base_version == current model_state.version
     2. Current DB grants on EVERY delta (fails closed if revoked since draft creation!)
     3. Current FX rates & entity existence (no stale/missing references)
     4. Optional max_overrun_usd budget guardrail (strictly revalidated on server)
   Commits ALL deltas atomically or rolls back ALL deltas and records rejection."
  [db user-id {:keys [scenario_id title base_version deltas max_overrun_usd]}]
  (let [sid (or scenario_id (str "scn-" (java.util.UUID/randomUUID)))
        ts (now-ms)]
    (try
      (jdbc/with-transaction [tx db]
        (let [st (q1 tx ["select version, policy_epoch from model_state where id = 1 for update"])
              cur-ver (long (:version st))
              prof (get-user-profile tx user-id)]
          (when-not prof (throw (ex-info "Unknown user" {:status 401})))
          (when (and base_version (not= (long base_version) cur-ver))
            (throw (ex-info "Stale base version: concurrent baseline edit detected"
                            {:status 409 :code "stale_base"
                             :expected_version (long base_version)
                             :current_version cur-ver})))
          (when (empty? deltas)
            (throw (ex-info "Scenario has no deltas" {:status 400 :code "empty_scenario"})))
          (doseq [d deltas]
            (apply-edit-in-tx! tx user-id (:grants prof) d true))
          ;; Recompute post-approval department variances against budget guardrail
          (let [new-st (q1 tx ["update model_state set version = version + 1, last_actor = ?, last_op = 'scenario_approve', updated_at = ?
                                 where id = 1 returning version, policy_epoch"
                               user-id ts])
                new-ver (long (:version new-st))
                buckets (q tx ["select * from planning_buckets"])
                budgets (q tx ["select * from dept_budgets"])
                snap (assemble-snapshot buckets budgets (:grants prof) new-st)]
            (when (and max_overrun_usd
                       (some #(< (:variance_usd %) (- (long max_overrun_usd))) (:departments snap)))
              (throw (ex-info "Scenario exceeds server-enforced budget variance threshold"
                              {:status 422 :code "budget_exceeded"})))
            (jdbc/execute! tx ["insert into edit_log (version, actor_id, op_kind, entity_id, payload_json, created_at)
                                values (?,?,?,?,?,?)"
                               new-ver user-id "scenario_approve" sid
                               (json/write-value-as-string {:delta_count (count deltas) :title title}) ts])
            (jdbc/execute! tx ["insert into scenarios (scenario_id, owner_id, title, base_version, status, deltas_json, result_json, created_at, updated_at)
                                values (?,?,?,?, 'approved', ?, ?, ?, ?)
                                on conflict (scenario_id) do update set status = 'approved', result_json = excluded.result_json, updated_at = excluded.updated_at"
                               sid user-id (or title "Sandbox scenario") (long (or base_version cur-ver))
                               (json/write-value-as-string deltas)
                               (json/write-value-as-string {:committed_version new-ver :applied_count (count deltas)})
                               ts ts])
            {:ok true :status "approved" :scenario_id sid
             :version new-ver :applied_count (count deltas)
             :snapshot snap})))
      (catch clojure.lang.ExceptionInfo e
        (let [data (ex-data e)
              code (or (:code data) "validation_failed")]
          ;; Persist rejection record without touching baseline tables
          (try
            (jdbc/execute! db ["insert into scenarios (scenario_id, owner_id, title, base_version, status, deltas_json, result_json, created_at, updated_at)
                                values (?,?,?,?, 'rejected', ?, ?, ?, ?)
                                on conflict (scenario_id) do update set status = 'rejected', result_json = excluded.result_json, updated_at = excluded.updated_at"
                               sid user-id (or title "Sandbox scenario") (long (or base_version 0))
                               (json/write-value-as-string (or deltas []))
                               (json/write-value-as-string {:code code :message (.getMessage e)})
                               ts ts])
            (catch Exception _))
          {:ok false :status "rejected" :scenario_id sid
           :http_status (or (:status data) 400)
           :code code :message (.getMessage e)
           :details (dissoc data :status)})))))
