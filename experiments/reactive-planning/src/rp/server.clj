(ns rp.server
  "HTTP server for the Canopy reactive-planning experiment.
   Serves static SPA assets, authenticated API endpoints, SSE policy-epoch
   invalidation notifications, and the authenticated ElectricSQL Shape Proxy."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [jsonista.core :as json]
            [next.jdbc :as jdbc]
            [rp.core :as core]
            [rp.db :as db]
            [rp.proxy :as proxy])
  (:import [com.sun.net.httpserver HttpExchange HttpHandler HttpServer]
           [com.zaxxer.hikari HikariDataSource]
           [java.io OutputStream]
           [java.net InetSocketAddress]
           [java.nio.charset StandardCharsets]
           [java.util.concurrent ConcurrentHashMap CopyOnWriteArraySet Executors]))

(defonce sessions (ConcurrentHashMap.))
(defonce sse-clients (CopyOnWriteArraySet.))
(defonce fixture-atom (atom nil))
(defonce shape-origins-atom (atom []))

(defn- send-bytes! [^HttpExchange x status content-type ^bytes bytes]
  (let [hdrs (.getResponseHeaders x)]
    (.set hdrs "Content-Type" content-type)
    (.set hdrs "Cache-Control" "no-store")
    (.sendResponseHeaders x status (alength bytes))
    (with-open [os (.getResponseBody x)]
      (.write os bytes))))

(defn- send-json! [^HttpExchange x status obj]
  (send-bytes! x status "application/json; charset=utf-8"
               (.getBytes (json/write-value-as-string obj) StandardCharsets/UTF_8)))

(defn- read-json-body [^HttpExchange x]
  (let [s (slurp (.getRequestBody x) :encoding "UTF-8")]
    (if (str/blank? s) {} (json/read-value s json/keyword-keys-object-mapper))))

(defn- mime-type [^String path]
  (cond
    (.endsWith path ".html") "text/html; charset=utf-8"
    (.endsWith path ".css") "text/css; charset=utf-8"
    (.endsWith path ".js") "application/javascript; charset=utf-8"
    (.endsWith path ".json") "application/json; charset=utf-8"
    (.endsWith path ".svg") "image/svg+xml"
    :else "application/octet-stream"))

(defn- auth-user-id [^HttpExchange x params]
  (let [tok (or (.getFirst (.getRequestHeaders x) "X-RP-Token")
                (get params "token"))]
    (when tok (.get sessions tok))))

(defn- broadcast-policy-event! [payload]
  (let [msg (.getBytes (str "data: " (json/write-value-as-string payload) "\n\n")
                       StandardCharsets/UTF_8)]
    (doseq [client (vec sse-clients)]
      (try
        (let [^OutputStream os (:os client)]
          (.write os msg)
          (.flush os))
        (catch Exception _
          (.remove sse-clients client))))))

(defn- handle-sse! [^HttpExchange x user-id]
  (let [hdrs (.getResponseHeaders x)]
    (.set hdrs "Content-Type" "text/event-stream; charset=utf-8")
    (.set hdrs "Cache-Control" "no-cache")
    (.set hdrs "Connection" "keep-alive")
    (.sendResponseHeaders x 200 0))
  (let [os (.getResponseBody x)
        client {:os os :user-id user-id}]
    (.add sse-clients client)
    (try
      (.write os (.getBytes ": connected\n\n" StandardCharsets/UTF_8))
      (.flush os)
      (while true
        (Thread/sleep 15000)
        (.write os (.getBytes ": keepalive\n\n" StandardCharsets/UTF_8))
        (.flush os))
      (catch Exception _
        nil)
      (finally
        (.remove sse-clients client)
        (try (.close os) (catch Exception _))))))

(defn- serve-static! [^HttpExchange x path]
  (let [rel (if (= path "/") "index.html" (subs path 1))
        file (io/file "public" rel)
        canon-root (.getCanonicalPath (io/file "public"))
        canon-file (.getCanonicalPath file)]
    (if (and (.startsWith canon-file canon-root) (.isFile file))
      (send-bytes! x 200 (mime-type rel) (java.nio.file.Files/readAllBytes (.toPath file)))
      (send-json! x 404 {:error "not_found"}))))

(defn- make-handler [db electric-url]
  (reify HttpHandler
    (handle [_ x]
      (let [uri (.getRequestURI x)
            path (.getPath uri)
            method (.getRequestMethod x)
            params (proxy/parse-query (.getRawQuery uri))]
        (try
          (cond
            (= method "OPTIONS")
            (do
              (proxy/add-cors-headers! (.getResponseHeaders x))
              (.sendResponseHeaders x 204 -1))

            (= path "/api/health")
            (let [st (db/get-model-state db)]
              (send-json! x 200 {:ok true :version (:version st) :policy_epoch (:policy_epoch st)}))

            (= path "/api/users")
            (send-json! x 200 {:users (db/list-users db)
                               :shape_origins @shape-origins-atom})

            (and (= method "POST") (= path "/api/session"))
            (let [body (read-json-body x)
                  uid (or (:user_id body) "staff")
                  prof (db/get-user-profile db uid)]
              (if-not prof
                (send-json! x 404 {:error "unknown_user"})
                (let [tok (str (java.util.UUID/randomUUID))]
                  (.put sessions tok uid)
                  (send-json! x 200 (assoc prof :token tok)))))

            (= path "/api/events")
            (if-let [uid (auth-user-id x params)]
              (handle-sse! x uid)
              (send-json! x 401 {:error "unauthorized"}))

            (str/starts-with? path "/api/electric/")
            (if-let [uid (auth-user-id x params)]
              (let [shape (subs path (count "/api/electric/"))]
                (proxy/handle-shape-request! x db electric-url shape uid))
              (send-json! x 401 {:error "unauthorized"}))

            (= path "/api/bootstrap")
            (if-let [uid (auth-user-id x params)]
              (let [prof (db/get-user-profile db uid)
                    st (db/get-model-state db)]
                (send-json! x 200 {:user prof
                                    :version (long (:version st))
                                    :policy_epoch (long (:policy_epoch st))
                                    :units core/units
                                    :fx_rates (db/q db ["select currency, rate_micro from fx_rates order by currency"])}))
              (send-json! x 401 {:error "unauthorized"}))

            (re-matches #"/api/snapshot/(a|b)" path)
            (if-let [uid (auth-user-id x params)]
              (let [mode (second (re-matches #"/api/snapshot/(a|b)" path))
                    t0 (System/nanoTime)
                    snap (if (= mode "a")
                           (db/read-snapshot-a db uid)
                           (db/read-snapshot-b db uid))
                    ms (/ (- (System/nanoTime) t0) 1e6)]
                (send-json! x 200 (assoc snap :server_ms ms)))
              (send-json! x 401 {:error "unauthorized"}))

            (and (= method "POST") (= path "/api/edit"))
            (if-let [uid (auth-user-id x params)]
              (let [body (read-json-body x)
                    mode (or (:mode body) "B")
                    skip-proj (= mode "A")
                    t0 (System/nanoTime)
                    res (db/commit-edit! db uid (:edit body) :skip-projection skip-proj)
                    ms (/ (- (System/nanoTime) t0) 1e6)]
                (send-json! x 200 (assoc res :server_ms ms)))
              (send-json! x 401 {:error "unauthorized"}))

            (and (= method "POST") (= path "/api/scenario/approve"))
            (if-let [uid (auth-user-id x params)]
              (let [body (read-json-body x)
                    t0 (System/nanoTime)
                    res (db/approve-scenario! db uid body)
                    ms (/ (- (System/nanoTime) t0) 1e6)]
                (send-json! x (if (:ok res) 200 (or (:http_status res) 400))
                            (assoc (dissoc res :http_status) :server_ms ms)))
              (send-json! x 401 {:error "unauthorized"}))

            (and (= method "POST") (= path "/api/admin/grants"))
            (let [body (read-json-body x)
                  target-uid (:user_id body)
                  grants (:grants body)]
              (if-not (and target-uid (vector? grants))
                (send-json! x 400 {:error "invalid_grants_payload"})
                (let [updated (db/update-user-grants! db target-uid grants)]
                  ;; Immediately abort in-flight ElectricSQL polls for the affected user!
                  (proxy/cancel-user-polls! target-uid)
                  (broadcast-policy-event! {:type "policy_changed"
                                            :user_id target-uid
                                            :epoch (:policy_epoch updated)})
                  (send-json! x 200 {:ok true :user updated}))))

            (and (= method "POST") (= path "/api/admin/rebuild-buckets"))
            (do
              (jdbc/with-transaction [tx db] (db/rebuild-buckets! tx))
              (send-json! x 200 {:ok true}))

            (and (= method "POST") (= path "/api/admin/reset"))
            (let [fx @fixture-atom]
              (jdbc/with-transaction [tx db]
                (doseq [t ["edit_log" "scenarios" "planning_buckets" "vacancy_comp" "vacancies" "employee_comp" "employees" "dept_budgets" "user_profiles" "fx_rates" "org_units" "model_state"]]
                  (jdbc/execute! tx [(str "truncate table " t " cascade")]))
                (let [ts (db/now-ms)]
                  (db/batch-insert! tx "org_units" [:unit_id :name :default_currency] (:units fx))
                  (db/batch-insert! tx "fx_rates" [:currency :rate_micro :updated_at]
                                    (map #(assoc % :updated_at ts) (:fx_rates fx)))
                  (db/batch-insert! tx "employees"
                                    [:employee_id :first_name :last_name :manager_id :unit_id
                                     :job_title :job_track :job_level :status :updated_at]
                                    (map #(assoc % :updated_at ts) (:people fx)))
                  (db/batch-insert! tx "employee_comp"
                                    [:employee_id :unit_id :job_track :job_level :base_salary
                                     :currency :usd_salary :status :updated_at]
                                    (map #(assoc % :updated_at ts) (:people fx)))
                  (db/batch-insert! tx "vacancies"
                                    [:request_id :title :status :reporting_manager :unit_id
                                     :job_track :job_level :hire_quarter :created_at :updated_at]
                                    (map #(assoc % :updated_at ts) (:vacancies fx)))
                  (db/batch-insert! tx "vacancy_comp"
                                    [:request_id :unit_id :job_track :job_level :hire_quarter
                                     :base_salary :currency :usd_salary :status :updated_at]
                                    (map #(assoc % :updated_at ts) (:vacancies fx)))
                  (db/batch-insert! tx "dept_budgets"
                                    [:unit_id :quarter :currency :budget_local :budget_usd :updated_at]
                                    (map #(assoc % :updated_at ts) (:budgets fx)))
                  (db/batch-insert! tx "user_profiles"
                                    [:user_id :display_name :policy_epoch :grants_json :updated_at]
                                    (map (fn [u]
                                           {:user_id (:id u)
                                            :display_name (:name u)
                                            :policy_epoch 1
                                            :grants_json (json/write-value-as-string (:grants u))
                                            :updated_at ts})
                                         (:users fx)))
                  (jdbc/execute! tx
                    ["insert into model_state (id, version, policy_epoch, last_actor, last_op, updated_at)
                      values (1, 1, 1, 'seed', 'reset', ?)" ts])
                  (db/rebuild-buckets! tx)))
              (broadcast-policy-event! {:type "model_reset" :epoch 1})
              (send-json! x 200 {:ok true :version 1}))

            (= path "/api/admin/fixture")
            (let [edit-count (or (some-> (get params "edits") parse-long) 24)
                  fx @fixture-atom]
              (send-json! x 200 {:fixture fx
                                 :edits (core/deterministic-edits fx edit-count)}))

            (= path "/api/admin/edit-log")
            (send-json! x 200 {:entries (db/q db ["select version, actor_id, op_kind, entity_id, payload_json, created_at from edit_log order by version"])})

            (= path "/api/admin/db-stats")
            (let [sz (db/q1 db ["select pg_database_size(current_database()) as db_bytes"])
                  buckets-sz (db/q1 db ["select pg_total_relation_size('planning_buckets') as buckets_bytes,
                                               (select count(*) from planning_buckets) as bucket_rows,
                                               (select count(*) from employees) as emp_rows,
                                               (select count(*) from vacancies) as vac_rows"])
                  pid (.pid (java.lang.ProcessHandle/current))]
              (send-json! x 200 (merge sz buckets-sz {:server_pid pid})))

            (= path "/api/admin/bucket-checksum")
            (let [c (db/q1 db ["select count(*)::bigint as row_count,
                                       coalesce(sum(emp_count),0)::bigint as emp_sum,
                                       coalesce(sum(vac_count),0)::bigint as vac_sum,
                                       coalesce(sum(payroll_local),0)::bigint as payroll_local_sum,
                                       coalesce(sum(payroll_usd),0)::bigint as payroll_usd_sum,
                                       coalesce(sum(vac_budget_local),0)::bigint as vac_budget_local_sum,
                                       coalesce(sum(vac_budget_usd),0)::bigint as vac_budget_usd_sum
                                  from planning_buckets"])]
              (send-json! x 200 c))

            :else
            (serve-static! x path))
          (catch clojure.lang.ExceptionInfo e
            (let [d (ex-data e)
                  status (or (:status d) 400)]
              (send-json! x status {:error (or (:code d) "error") :message (.getMessage e)})))
          (catch Exception e
            (binding [*out* *err*]
              (println "HTTP ERROR" path (.getMessage e)))
            (send-json! x 500 {:error "internal_error" :message (str (.getMessage e))})))))))

(defn -main [& _args]
  (let [pg-url (or (System/getenv "RP_PG_URL") "jdbc:postgresql://127.0.0.1:55432/reactive_planning")
        pg-user (or (System/getenv "RP_PG_USER") "rp")
        pg-pass (or (System/getenv "RP_PG_PASSWORD") (throw (ex-info "RP_PG_PASSWORD is required" {})))
        electric-url (or (System/getenv "RP_ELECTRIC_URL") "http://127.0.0.1:3001")
        port (or (some-> (System/getenv "RP_PORT") parse-long) 8091)
        emp-count (or (some-> (System/getenv "RP_EMP_COUNT") parse-long) 8000)
        vac-count (or (some-> (System/getenv "RP_VAC_COUNT") parse-long) 2000)
        ds (doto (HikariDataSource.)
             (.setJdbcUrl pg-url)
             (.setUsername pg-user)
             (.setPassword pg-pass)
             (.setMaximumPoolSize 24))
        fx (core/fixture-data emp-count vac-count)]
    (reset! fixture-atom fx)
    (println (format "Seeding PostgreSQL fixture (%d employees, %d vacancies)..." emp-count vac-count))
    (db/seed! ds fx)
    (let [handler (make-handler ds electric-url)
          server (HttpServer/create (InetSocketAddress. "127.0.0.1" port) 0)
          ;; Extra loopback origins prevent Chromium's 6-connection HTTP/1.1 per-origin cap
          ;; from stalling Mode C's 8 concurrent ElectricSQL ShapeStreams (HTTP/2 removes this in prod).
          px1 (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
          px2 (HttpServer/create (InetSocketAddress. "127.0.0.1" 0) 0)
          servers [server px1 px2]]
      (doseq [s servers]
        (.setExecutor s (Executors/newVirtualThreadPerTaskExecutor))
        (.createContext s "/" handler)
        (.start s))
      (reset! shape-origins-atom
              (mapv #(str "http://127.0.0.1:" (.getPort (.getAddress %))) servers))
      (println (format "READY http://127.0.0.1:%d (electric=%s, employees=%d, vacancies=%d, shape_origins=%s)"
                       port electric-url emp-count vac-count @shape-origins-atom))
      (.addShutdownHook (Runtime/getRuntime)
                        (Thread. #(do (doseq [s servers] (.stop s 0)) (.close ds))))
      @(promise))))
