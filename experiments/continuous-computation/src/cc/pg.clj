(ns cc.pg
  "PostgreSQL 16 engine adapter supporting:
   - pg-tx: single-transaction ACID incremental projection (strict read-after-write)
   - pg-async: durable outbox commit + background micro-batch drain worker (eventual)
   Uses a dedicated schema per run so isolated runs never collide."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [jsonista.core :as json]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs])
  (:import [com.zaxxer.hikari HikariDataSource]
           [java.sql Array]
           [org.postgresql.util PGobject]))

(defn make-datasource
  [{:keys [jdbc-url user password schema pool-size]
    :or {jdbc-url (or (System/getenv "CC_PG_URL") "jdbc:postgresql://127.0.0.1:55432/cc_bench")
         user (or (System/getenv "CC_PG_USER") "postgres")
         password (or (System/getenv "CC_PG_PASSWORD") "postgres")
         pool-size 36}}]
  (let [ds (doto (HikariDataSource.)
             (.setJdbcUrl jdbc-url)
             (.setUsername user)
             (.setPassword password)
             (.setMaximumPoolSize (int pool-size))
             (.setMinimumIdle (int (min 4 pool-size))))]
    (when schema
      (.setConnectionInitSql ds (str "set search_path to " schema ",public")))
    ds))

(defn split-sql
  "Splits SQL script on top-level semicolons outside $$ ... $$ function bodies."
  [script]
  (loop [lines (str/split-lines script)
         buf []
         in-dollar? false
         stmts []]
    (if (empty? lines)
      (let [tail (str/trim (str/join "\n" buf))]
        (if (str/blank? tail) stmts (conj stmts tail)))
      (let [line (first lines)
            trimmed (str/trim line)
            dollar-hits (count (re-seq #"\$\$" line))
            in-dollar' (if (odd? dollar-hits) (not in-dollar?) in-dollar?)
            buf' (conj buf line)]
        (if (and (not in-dollar')
                 (not (str/starts-with? trimmed "--"))
                 (str/ends-with? trimmed ";"))
          (let [stmt (str/trim (str/join "\n" buf'))]
            (recur (rest lines) [] false (conj stmts stmt)))
          (recur (rest lines) buf' in-dollar' stmts))))))

(defn init-schema! [db schema]
  (jdbc/execute! db [(str "create schema if not exists " schema)])
  (let [script (slurp (io/resource "cc/schema.sql"))
        stmts (split-sql script)]
    (jdbc/with-transaction [tx db]
      (jdbc/execute! tx [(str "set local search_path to " schema ",public")])
      (doseq [s stmts]
        (jdbc/execute! tx [s])))))

(defn drop-schema! [db schema]
  (jdbc/execute! db [(str "drop schema if exists " schema " cascade")]))

(defn with-schema
  "Creates an isolated PostgreSQL schema, loads cc/schema.sql, runs (f db schema), and drops it."
  [f & {:keys [keep? pool-size schema] :or {pool-size 36}}]
  (let [schema (or schema (str "cc_" (str/replace (str (random-uuid)) "-" "")))
        admin (make-datasource {:pool-size 2})]
    (try
      (init-schema! admin schema)
      (with-open [db (make-datasource {:schema schema :pool-size pool-size})]
        (f db schema))
      (finally
        (when-not keep?
          (try (drop-schema! admin schema) (catch Throwable _ nil)))
        (.close admin)))))

(defn- event->jsonb [ev]
  (let [payload (update ev :type name)]
    (doto (PGobject.)
      (.setType "jsonb")
      (.setValue (json/write-value-as-string payload)))))

(defn apply-event-tx!
  "Applies one individual fact mutation inside a single ACID transaction (pg-tx)."
  [db ev]
  (let [row (jdbc/execute-one! db ["select cc_apply_event(?) as ver" (event->jsonb ev)]
                               {:builder-fn rs/as-unqualified-lower-maps})]
    (long (:ver row))))

(defn enqueue-event-async!
  "Enqueues one individual fact mutation into the durable outbox (pg-async TX1)."
  [db ev]
  (let [row (jdbc/execute-one! db ["select cc_enqueue_event(?) as seq" (event->jsonb ev)]
                               {:builder-fn rs/as-unqualified-lower-maps})]
    (long (:seq row))))

(defn drain-outbox-once!
  "Drains up to batch-size rows from outbox in one transaction. Returns count drained."
  [db ^long batch-size]
  (let [row (jdbc/execute-one! db ["select cc_drain_outbox(?) as n" (int batch-size)]
                               {:builder-fn rs/as-unqualified-lower-maps})]
    (long (:n row))))

(defn outbox-depth [db]
  (long (:n (jdbc/execute-one! db ["select count(*)::bigint as n from outbox"]
                               {:builder-fn rs/as-unqualified-lower-maps}))))

(defn start-outbox-worker!
  "Starts a background worker thread draining the outbox in micro-batches.
   Returns {:stop! fn :drained-atom atom :errors-atom atom :thread future}."
  [db & {:keys [batch-size idle-ms] :or {batch-size 32 idle-ms 2}}]
  (let [running (atom true)
        drained (atom 0)
        errors (atom [])
        worker (future
                 (while @running
                   (try
                     (let [n (drain-outbox-once! db batch-size)]
                       (if (pos? n)
                         (swap! drained + n)
                         (Thread/sleep ^long idle-ms)))
                     (catch Throwable t
                       (swap! errors conj (str (.getMessage t)))
                       (Thread/sleep 10)))))]
    {:stop! (fn []
              (reset! running false)
              (deref worker 15000 nil))
     :drained drained
     :errors errors
     :worker worker}))

(defn wait-outbox-empty!
  "Waits until outbox has 0 rows (and drains once directly if needed to confirm)."
  ([db] (wait-outbox-empty! db 30000))
  ([db ^long timeout-ms]
   (let [deadline (+ (System/nanoTime) (* timeout-ms 1000000))]
     (loop []
       (let [d (outbox-depth db)]
         (cond
           (zero? d) true
           (> (System/nanoTime) deadline) (throw (ex-info "PG outbox drain timeout" {:remaining d}))
           :else (do (Thread/sleep 2) (recur))))))))

;; Decoding helpers to match cc.model/comparable-snapshot exactly.

(defn- pg-arr->vec [x]
  (cond
    (nil? x) []
    (instance? Array x) (mapv long (.getArray ^Array x))
    :else (vec x)))

(defn- pg-json->clj [x]
  (let [s (if (instance? PGobject x) (.getValue ^PGobject x) (str x))]
    (json/read-value s)))

(defn- decode-scenarios [json-val]
  (into {}
        (for [[sid m] (pg-json->clj json-val)]
          [sid {:costs_m         (mapv long (get m "costs_m"))
                :total_12m       (long (get m "total_12m"))
                :crossing_m      (when-let [c (get m "crossing_m")] (long c))
                :over_budget     (boolean (get m "over_budget"))
                :variance_usd    (long (get m "variance_usd"))
                :variance_bps    (long (get m "variance_bps"))}])))

(defn- decode-unit-intel [r]
  {:unit_id         (:unit_id r)
   :headcount       (long (:headcount r))
   :openings        (long (:openings r))
   :annual_budget   (long (:annual_budget r))
   :monthly_budget  (long (:monthly_budget r))
   :base_costs_m    (pg-arr->vec (:base_costs_m r))
   :base_12m_cost   (long (:base_12m_cost r))
   :crossing_m      (when-let [c (:crossing_m r)] (long c))
   :overrun_months  (int (:overrun_months r))
   :utilization_bps (long (:utilization_bps r))
   :over_budget     (boolean (:over_budget r))
   :hires_q         (pg-arr->vec (:hires_q r))
   :exits_q         (pg-arr->vec (:exits_q r))
   :hires_12m       (long (:hires_12m r))
   :exits_12m       (long (:exits_12m r))
   :net_delta_12m   (long (:net_delta_12m r))
   :attrition_bps   (long (:attrition_bps r))
   :opened_req      (long (:opened_req r))
   :filled_req      (long (:filled_req r))
   :fill_rate_bps   (long (:fill_rate_bps r))
   :sum_salary      (long (:sum_salary r))
   :mean_salary     (long (:mean_salary r))
   :min_band        (long (:min_band r))
   :p50_band        (long (:p50_band r))
   :p90_band        (long (:p90_band r))
   :max_band        (long (:max_band r))
   :comp_bins       (pg-arr->vec (:comp_bins r))
   :scenarios       (decode-scenarios (:scenarios_json r))})

(defn- assert-tx-isolation!
  "Asserts PostgreSQL's active transaction_isolation matches expected string."
  [tx expected-isolation]
  (let [row (jdbc/execute-one! tx ["show transaction_isolation"]
                               {:builder-fn rs/as-unqualified-lower-maps})
        actual (str (:transaction_isolation row))]
    (when-not (= expected-isolation actual)
      (throw (ex-info "Unexpected PostgreSQL transaction_isolation"
                      {:expected expected-isolation :actual actual})))
    actual))

(defn read-dashboard
  "Reads a tenant dashboard inside a read-only transaction.
   Defaults to PostgreSQL's default isolation (READ COMMITTED) unless
   {:isolation :repeatable-read} is passed. Note: next.jdbc 1.3.1118 reads
   :isolation (not :isolation-level). When :expected-isolation is provided,
   asserts SHOW transaction_isolation inside the transaction."
  ([db tenant] (read-dashboard db tenant nil))
  ([db tenant {:keys [isolation expected-isolation]}]
   (let [tx-opts (cond-> {:read-only true}
                   isolation (assoc :isolation isolation))]
     (jdbc/with-transaction [tx db tx-opts]
       (when expected-isolation
         (assert-tx-isolation! tx expected-isolation))
       (let [q #(jdbc/execute! tx % {:builder-fn rs/as-unqualified-lower-maps})
             ver (long (or (:projected_version (first (q ["select projected_version from tenants where tenant_id=?" tenant]))) 0))
             sum-row (first (q ["select * from tenant_summary where tenant_id=?" tenant]))
             b-alerts (q ["select * from budget_alerts where tenant_id=? order by unit_id" tenant])
             r-alerts (q ["select * from restructure_alerts where tenant_id=? order by manager_id" tenant])
             root-row (first (q ["select * from unit_intelligence where tenant_id=? and unit_id='u-root'" tenant]))]
         {:version ver
          :tenant_summary
          (when sum-row
            {:headcount            (long (:headcount sum-row))
             :openings             (long (:openings sum-row))
             :base_12m_cost        (long (:base_12m_cost sum-row))
             :annual_budget        (long (:annual_budget sum-row))
             :hires_12m            (long (:hires_12m sum-row))
             :exits_12m            (long (:exits_12m sum-row))
             :over_budget_units    (long (:over_budget_units sum-row))
             :restructure_alerts   (long (:restructure_alerts sum-row))
             :scenario_variance    (into {} (for [[k v] (pg-json->clj (:scenario_variance sum-row))] [k (long v)]))
             :newly_crossing_units (into {} (for [[k v] (pg-json->clj (:newly_crossing sum-row))] [k (long v)]))})
          :budget_alerts (into (sorted-map)
                               (for [a b-alerts]
                                 [(:unit_id a) {:unit_id         (:unit_id a)
                                                :severity        (:severity a)
                                                :crossing_m      (when-let [c (:crossing_m a)] (long c))
                                                :overrun_months  (int (:overrun_months a))
                                                :base_12m_cost   (long (:base_12m_cost a))
                                                :annual_budget   (long (:annual_budget a))
                                                :utilization_bps (long (:utilization_bps a))}]))
          :restructure_alerts (into (sorted-map)
                                    (for [a r-alerts]
                                      [(:manager_id a) {:manager_id     (:manager_id a)
                                                        :unit_id        (:unit_id a)
                                                        :direct_reports (long (:direct_reports a))
                                                        :status         (:status a)
                                                        :severity       (:severity a)}]))
          :root_intelligence (when root-row (decode-unit-intel root-row))})))))

(defn read-unit-intelligence [db tenant unit-id]
  (let [row (jdbc/execute-one! db ["select * from unit_intelligence where tenant_id=? and unit_id=?" tenant unit-id]
                               {:builder-fn rs/as-unqualified-lower-maps})]
    (when row (decode-unit-intel row))))

(defn read-snapshot
  "Returns canonical comparable snapshot matching cc.model/comparable-snapshot.
   Uses next.jdbc :isolation :repeatable-read and asserts SHOW transaction_isolation."
  [db tenant]
  (jdbc/with-transaction [tx db {:read-only true :isolation :repeatable-read}]
    (assert-tx-isolation! tx "repeatable read")
    (let [q #(jdbc/execute! tx % {:builder-fn rs/as-unqualified-lower-maps})
          ver (long (or (:projected_version (first (q ["select projected_version from tenants where tenant_id=?" tenant]))) 0))
          sum-row (first (q ["select * from tenant_summary where tenant_id=?" tenant]))
          intel-rows (q ["select * from unit_intelligence where tenant_id=? order by unit_id" tenant])
          ba-rows (q ["select * from budget_alerts where tenant_id=? order by unit_id" tenant])
          span-rows (q ["select * from manager_spans where tenant_id=? order by manager_id" tenant])
          ra-rows (q ["select * from restructure_alerts where tenant_id=? order by manager_id" tenant])]
      {:version ver
       :tenant_summary
       (if sum-row
         {:headcount            (long (:headcount sum-row))
          :openings             (long (:openings sum-row))
          :base_12m_cost        (long (:base_12m_cost sum-row))
          :annual_budget        (long (:annual_budget sum-row))
          :hires_12m            (long (:hires_12m sum-row))
          :exits_12m            (long (:exits_12m sum-row))
          :over_budget_units    (long (:over_budget_units sum-row))
          :restructure_alerts   (long (:restructure_alerts sum-row))
          :scenario_variance    (into {} (for [[k v] (pg-json->clj (:scenario_variance sum-row))] [k (long v)]))
          :newly_crossing_units (into {} (for [[k v] (pg-json->clj (:newly_crossing sum-row))] [k (long v)]))})
       :unit_intelligence (into (sorted-map) (for [r intel-rows] [(:unit_id r) (decode-unit-intel r)]))
       :budget_alerts (into (sorted-map)
                            (for [a ba-rows]
                              [(:unit_id a) {:unit_id         (:unit_id a)
                                             :severity        (:severity a)
                                             :crossing_m      (when-let [c (:crossing_m a)] (long c))
                                             :overrun_months  (int (:overrun_months a))
                                             :base_12m_cost   (long (:base_12m_cost a))
                                             :annual_budget   (long (:annual_budget a))
                                             :utilization_bps (long (:utilization_bps a))}]))
       :manager_spans (into (sorted-map)
                            (for [s span-rows]
                              [(:manager_id s) {:manager_id     (:manager_id s)
                                                :unit_id        (:unit_id s)
                                                :direct_reports (long (:direct_reports s))
                                                :status         (:status s)}]))
       :restructure_alerts (into (sorted-map)
                                 (for [a ra-rows]
                                   [(:manager_id a) {:manager_id     (:manager_id a)
                                                     :unit_id        (:unit_id a)
                                                     :direct_reports (long (:direct_reports a))
                                                     :status         (:status a)
                                                     :severity       (:severity a)}]))})))

(defn read-version [db tenant]
  (long (or (:projected_version (jdbc/execute-one! db ["select projected_version from tenants where tenant_id=?" tenant]
                                                   {:builder-fn rs/as-unqualified-lower-maps}))
            0)))
