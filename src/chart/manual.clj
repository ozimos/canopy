(ns chart.manual)

;; Explicit SQL for the same variants. No calls to the projection compiler.
(defn plan [scenario]
  (let [band? (not= scenario :base)
        pct (case scenario :benefits 10 :revised 15 nil)
        grain (if band? "team,track,grade,band" "team,track,grade")
        k (str "ancestor_id," grain)
        query (fn [table]
                (str "select c.ancestor_id," grain ",
                      sum(n)::bigint,sum(vacancies)::bigint,sum(payroll)::bigint,sum(budget)::bigint"
                     (when pct ",sum(benefits)::bigint")
                     " from " table " f join reporting_closure c on c.descendant_id=f.owner
                      where c.ancestor_id < ? and c.valid_to is null group by " k))]
    {:view (str "create view inputs as select id,owner,team,track,grade,"
                (when band? "(payroll+budget)/10000 as band,")
                "n,vacancies,payroll,budget"
                (when pct (str ",payroll*" pct "/100 as benefits")) " from facts")
     :ddl (str "create table totals (ancestor_id text,team text,track text,grade bigint,"
               (when band? "band bigint,")
               "n bigint not null,vacancies bigint not null,payroll bigint not null,budget bigint not null,"
               (when pct "benefits bigint not null,") "primary key(" k "))")
     :rebuild (str "insert into totals " (query "inputs"))
     :subtract (str "insert into deltas select id,owner," grain ",-n,-vacancies,-payroll,-budget"
                    (when pct ",-benefits") " from inputs where id=?")
     :merge (str "with batch as (delete from deltas returning *) insert into totals "
                 (query "batch") " on conflict (" k ") do update set
                 n=totals.n+excluded.n,vacancies=totals.vacancies+excluded.vacancies,
                 payroll=totals.payroll+excluded.payroll,budget=totals.budget+excluded.budget"
                 (when pct ",benefits=totals.benefits+excluded.benefits"))
     :decode (fn [{:keys [team track grade band n vacancies payroll budget benefits]}]
               [(cond-> [team track grade] band? (conj band))
                (cond-> [n vacancies payroll budget] pct (conj benefits))])}))

(defn rama-fact [scenario {:keys [path team track grade n vacancies payroll budget]}]
  [path (cond-> [team track grade] (not= scenario :base) (conj (quot (+ payroll budget) 10000)))
   (cond-> [n vacancies payroll budget]
     (= scenario :benefits) (conj (quot (* payroll 10) 100))
     (= scenario :revised) (conj (quot (* payroll 15) 100)))])
