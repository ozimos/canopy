(ns chart.worker
  (:require [chart.fixture :as fx]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]))

(defn execute [db sql]
  (jdbc/execute! db sql {:builder-fn rs/as-unqualified-lower-maps}))

;; Both paths use the same closure. The dataset lives in its own schema.
(defn aggregate [source]
  (str "select c.ancestor_id, team, track, grade, sum(n)::bigint n,
        sum(vacancies)::bigint vacancies, sum(payroll)::bigint payroll, sum(budget)::bigint budget
        from " source " f join reporting_closure c on c.descendant_id=f.owner
        where c.ancestor_id < ? and c.valid_to is null group by 1,2,3,4"))

(def facts-sql
  "create view facts as
                 select employee_id as id, employee_id as owner, name team, job_track track,
                 job_level grade, 1 n, 0 vacancies, base_salary payroll, 0 budget
                 from employments join org_units using(unit_id) where status='active'
                 union all select request_id, reporting_manager, name, job_track, job_level,
                 0, 1, 0, base_salary from headcount_requests join org_units using(unit_id)
                 where status='approved'")

(defn setup! [db]
  (doseq [sql [facts-sql
               "create table pending as select * from facts"
               "create table buckets (ancestor_id text, team text, track text, grade bigint,
                n bigint, vacancies bigint, payroll bigint, budget bigint,
                primary key(ancestor_id,team,track,grade))"]]
    (execute db [sql])))

(defn apply-deltas! [tx]
  (execute tx [(str "with batch as (delete from pending returning *)
                     insert into buckets " (aggregate "batch")
                    " on conflict (ancestor_id,team,track,grade) do update set
                    n=buckets.n+excluded.n, vacancies=buckets.vacancies+excluded.vacancies,
                    payroll=buckets.payroll+excluded.payroll, budget=buckets.budget+excluded.budget")
               (fx/eid 341)])
  (execute tx ["delete from buckets where n=0 and vacancies=0"]))

(defn stage! [tx id statement]
  (execute tx ["insert into pending select id,owner,team,track,grade,-n,-vacancies,-payroll,-budget
                from facts where id=?" id])
  (execute tx statement)
  (execute tx ["insert into pending select * from facts where id=?" id]))

(defn drain! [db]
  (jdbc/with-transaction [tx db] (apply-deltas! tx)))

(defn change! [db id statement]
  (jdbc/with-transaction [tx db] (stage! tx id statement)))

;; Identical delta SQL, one commit. The staging rows never become visible.
(defn transactional! [db id statement]
  (jdbc/with-transaction [tx db]
    (stage! tx id statement)
    (apply-deltas! tx)))

(defn read-groups [db projected? limit]
  (reduce (fn [m {:keys [ancestor_id team track grade n vacancies payroll budget]}]
            (assoc-in m [(parse-long (subs ancestor_id 4)) [team track grade]]
                      [n vacancies payroll budget]))
          {} (execute db [(if projected? "select * from buckets where ancestor_id < ?"
                             (aggregate "facts")) (fx/eid limit)])))
