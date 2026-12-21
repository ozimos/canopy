(ns chart.fixture
  (:require [next.jdbc :as jdbc]
            [clojure.string :as str])
  (:import [com.zaxxer.hikari HikariDataSource]))

(def org "studio")
(def teams ["Strategy" "Engineering" "Design" "Operations" "Finance"])
(def units (mapv (fn [i] {:unit_id (str "u" i) :name (teams i)}) (range 5)))
(defn eid [i] (format "emp-%05d" i))
(defn parent [i] (when (pos? i) (quot (dec i) 4)))
(defn lineage [i] (take-while some? (iterate parent i)))
(defn person [i]
  (let [d (dec (count (lineage i)))
        team (if (zero? i) 0 (inc (mod (dec i) 4)))]
    {:employee_id (eid i) :min_depth d
     :first_name (nth ["Ari" "Nia" "Lou" "Mira" "Sam" "Iris" "Jin" "Ben" "Kira" "Omar" "Lea"] (mod i 11))
     :last_name (nth ["Chen" "Patel" "Silva" "Khan" "Kim" "Shaw" "Diaz"] (mod (* i 3) 7))
     :unit_id (str "u" team)
     :job_title (str (get ["CEO" "VP" "Director" "Manager"] d "Lead")
                     (when (pos? d) (str ", " (teams team))))
     :job_level (- 10 d) :job_track "M" :employee_type "full-time" :location "Remote"
     :base_salary (+ 80000 (* 100 i)) :currency "USD"}))

(defn data []
  {:people (mapv person (range 8000))
   :edges (mapv (fn [i] {:manager_id (eid (parent i)) :reportee_id (eid i)}) (range 1 8000))
   :jobs (mapv (fn [i] {:request_id (format "req-%05d" i)
                        :reporting_manager (eid i) :title "Open role" :status "approved"
                        :unit_id (str "u" (inc (mod i 4))) :created_at i})
               (range 2000))})

(defn insert! [c table cols rows]
  (let [sql (str "insert into " table "(" (str/join "," (map name cols)) ") values ("
                 (str/join "," (repeat (count cols) "?")) ")")]
    (with-open [s (.prepareStatement c sql)]
      (doseq [row rows]
        (doseq [[i k] (map-indexed vector cols)] (.setObject s (inc i) (k row)))
        (.addBatch s))
      (.executeBatch s))))

(defn seed! [db {:keys [people edges jobs]}]
  (jdbc/with-transaction [c db]
    (doseq [resource (cond-> ["schema.sql"] (System/getenv "CHART_SQL_READER") (conj "extra.sql"))
            sql (str/split (slurp (clojure.java.io/resource resource)) #";")]
      (when-not (str/blank? sql) (jdbc/execute! c [sql])))
    (insert! c "org_units" [:unit_id :name] units)
    (insert! c "employees" [:employee_id :first_name :last_name] people)
    (insert! c "employments" [:employee_id :unit_id :job_title :job_level :job_track
                              :employee_type :location :base_salary :currency] people)
    (insert! c "reporting_edges" [:manager_id :reportee_id] edges)
    (insert! c "headcount_requests" (keys (first jobs)) jobs)
    (jdbc/execute! c ["with recursive paths(a,b,d) as (
      select employee_id,employee_id,0 from employees union all
      select e.manager_id,p.b,p.d+1 from paths p join reporting_edges e on e.reportee_id=p.a)
      insert into reporting_closure(ancestor_id,descendant_id,depth) select * from paths"])
    (jdbc/execute! c ["insert into org_workforce_totals select 'studio',count(*),
                      (select count(*) from headcount_requests) from employees"])
    (doseq [t ["employees" "employments" "headcount_requests" "reporting_edges" "reporting_closure"]]
      (jdbc/execute! c [(str "analyze " t)]))))

(defn with-fixture [rows f]
  (let [schema (str "demo_" (str/replace (str (random-uuid)) "-" ""))]
    (with-open [db (doto (HikariDataSource.)
                     (.setJdbcUrl (or (System/getenv "ORG_PG_URL") "jdbc:postgresql://localhost/chart_demo"))
                     (.setUsername (or (System/getenv "ORG_PG_USER") "postgres"))
                     (.setPassword (or (System/getenv "ORG_PG_PASSWORD") "postgres"))
                     (.setConnectionInitSql (str "set search_path to " schema ",public")))]
      (jdbc/execute! db [(str "create schema " schema)])
      (try (seed! db rows) (f db)
           (finally (jdbc/execute! db [(str "drop schema " schema " cascade")]))))))

(defn access-data []
  (let [rows (data)]
    (assoc rows :access true
      :people (mapv (fn [i p]
                      (let [manager (or (zero? i) (even? (quot (dec i) 4)))]
                        (assoc p :job_track (if manager "M" "IC")
                               :job_level (if (zero? i) 8 (inc (mod (quot i 3) 7)))
                               :job_title (cond (zero? i) "CEO" manager "Manager" :else "Specialist"))))
                    (range) (:people rows))
      :jobs (mapv (fn [i job]
                    (assoc job :job_track (if (even? (quot i 4)) "IC" "M")
                           :job_level (inc (mod (+ i (* 3 (quot i 4))) 8)) :base_salary (+ 65000 (* i 75))))
                  (range) (:jobs rows)))))
