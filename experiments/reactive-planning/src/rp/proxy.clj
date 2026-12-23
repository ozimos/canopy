(ns rp.proxy
  "Authenticated ElectricSQL Shape Proxy.
   Security contract:
   - Never trusts client-supplied `table`, `where`, or `columns`.
   - Reads current DB grants and policy_epoch on EVERY request.
   - Cancels in-flight long-polls immediately on revocation.
   - Rechecks policy_epoch BEFORE writing any upstream bytes to the client
     (discarding responses if a grant changed while long-polling)."
  (:require [clojure.string :as str]
            [jsonista.core :as json]
            [rp.core :as core]
            [rp.db :as db])
  (:import [java.net URI URLEncoder]
           [java.net.http HttpClient HttpClient$Version HttpRequest HttpResponse$BodyHandlers]
           [java.nio.charset StandardCharsets]
           [java.time Duration]
           [java.util.concurrent CompletableFuture ConcurrentHashMap CopyOnWriteArraySet]))

(defonce http-client
  (-> (HttpClient/newBuilder)
      (.version HttpClient$Version/HTTP_1_1)
      (.connectTimeout (Duration/ofSeconds 5))
      (.build)))

;; Maps user-id -> CopyOnWriteArraySet of in-flight CompletableFuture<HttpResponse>
(defonce active-polls (ConcurrentHashMap.))

(defn- track-poll! [user-id fut]
  (let [s (.computeIfAbsent active-polls user-id
                            (reify java.util.function.Function
                              (apply [_ _] (CopyOnWriteArraySet.))))]
    (.add s fut)
    s))

(defn cancel-user-polls!
  "Immediately aborts all in-flight ElectricSQL long-poll requests for `user-id`."
  [user-id]
  (when-let [s (.get active-polls user-id)]
    (doseq [f (vec s)]
      (try (.cancel ^CompletableFuture f true) (catch Exception _))
      (.remove s f))))

(defn- encode-param [s]
  (URLEncoder/encode (str s) StandardCharsets/UTF_8))

(defn parse-query [^String raw-query]
  (if (str/blank? raw-query)
    {}
    (reduce (fn [m pair]
              (let [[k v] (str/split pair #"=" 2)]
                (assoc m (java.net.URLDecoder/decode k StandardCharsets/UTF_8)
                         (if v (java.net.URLDecoder/decode v StandardCharsets/UTF_8) ""))))
            {}
            (str/split raw-query #"&"))))

(defn shape-spec
  "Maps an allowlisted logical shape name to server-enforced {:table :columns :where}.
   Returns {:forbidden true} when the user has zero grants covering that shape."
  [shape-name grants]
  (case shape-name
    "org_units"
    {:table "org_units" :columns "unit_id,name,default_currency" :where nil}

    "fx_rates"
    {:table "fx_rates" :columns "currency,rate_micro,updated_at" :where nil}

    "model_state"
    {:table "model_state" :columns "id,version,policy_epoch,last_actor,last_op,updated_at" :where "id = 1"}

    "employees"
    ;; Public roster only: NO salary columns exist on this table.
    {:table "employees"
     :columns "employee_id,first_name,last_name,manager_id,unit_id,job_title,job_track,job_level,status,updated_at"
     :where nil}

    "employee_comp"
    (if-let [w (core/action-where-sql grants "pay")]
      {:table "employee_comp"
       :columns "employee_id,unit_id,job_track,job_level,base_salary,currency,usd_salary,status,updated_at"
       :where w}
      {:forbidden true :reason "missing_pay_grant"})

    "vacancies"
    (if-let [w (core/action-where-sql grants "open")]
      {:table "vacancies"
       :columns "request_id,title,status,reporting_manager,unit_id,job_track,job_level,hire_quarter,created_at,updated_at"
       :where w}
      {:forbidden true :reason "missing_open_grant"})

    "vacancy_comp"
    (if-let [w (core/both-open-and-pay-where-sql grants)]
      {:table "vacancy_comp"
       :columns "request_id,unit_id,job_track,job_level,hire_quarter,base_salary,currency,usd_salary,status,updated_at"
       :where w}
      {:forbidden true :reason "missing_open_and_pay_grant"})

    "dept_budgets"
    (if-let [w (core/budget-where-sql grants)]
      {:table "dept_budgets"
       :columns "unit_id,quarter,currency,budget_local,budget_usd,updated_at"
       :where w}
      {:forbidden true :reason "missing_budget_grant"})

    "planning_headcount"
    ;; Strictly omits payroll_* and vac_budget_* columns!
    {:table "planning_buckets"
     :columns "bucket_key,unit_id,job_track,job_level,currency,quarter,emp_count,vac_count"
     :where nil}

    "planning_payroll"
    ;; Strictly filters rows by the user's pay grants.
    (if-let [w (core/action-where-sql grants "pay")]
      {:table "planning_buckets"
       :columns "bucket_key,unit_id,job_track,job_level,currency,quarter,emp_count,vac_count,payroll_local,payroll_usd,vac_budget_local,vac_budget_usd"
       :where w}
      {:forbidden true :reason "missing_pay_grant"})

    nil))

(def forwarded-query-params
  #{"offset" "handle" "live" "cursor" "live_sse" "replica" "log"})

(def forwarded-response-headers
  #{"content-type" "electric-handle" "electric-offset" "electric-schema"
    "electric-cursor" "electric-up-to-date" "electric-has-data"
    "electric-snapshot" "electric-internal-known-error"})

(defn add-cors-headers! [hdrs]
  (.set hdrs "Access-Control-Allow-Origin" "*")
  (.set hdrs "Access-Control-Allow-Methods" "GET, HEAD, OPTIONS")
  (.set hdrs "Access-Control-Allow-Headers" "Content-Type, X-RP-Token, Authorization")
  (.set hdrs "Access-Control-Expose-Headers"
        "electric-handle,electric-offset,electric-schema,electric-cursor,electric-up-to-date,electric-has-data,electric-snapshot,electric-internal-known-error,x-rp-policy-epoch"))

(defn- send-json! [exchange status obj]
  (let [bytes (.getBytes (json/write-value-as-string obj) StandardCharsets/UTF_8)
        hdrs (.getResponseHeaders exchange)]
    (add-cors-headers! hdrs)
    (.set hdrs "Content-Type" "application/json; charset=utf-8")
    (.set hdrs "Cache-Control" "no-store")
    (.sendResponseHeaders exchange status (count bytes))
    (with-open [os (.getResponseBody exchange)]
      (.write os bytes))))

(defn handle-shape-request!
  "Proxies an ElectricSQL Shape HTTP request after enforcing auth, epoch, and ABAC."
  [exchange db electric-url shape-name user-id]
  (let [params (parse-query (.getRawQuery (.getRequestURI exchange)))
        req-epoch (some-> (get params "epoch") parse-long)
        prof (db/get-user-profile db user-id)]
    (cond
      (nil? prof)
      (send-json! exchange 401 {:error "unknown_user"})

      (and req-epoch (not= req-epoch (:policy_epoch prof)))
      (send-json! exchange 409 {:error "policy_changed" :epoch (:policy_epoch prof)})

      :else
      (let [spec (shape-spec shape-name (:grants prof))]
        (cond
          (nil? spec)
          (send-json! exchange 404 {:error "unknown_shape" :shape shape-name})

          (:forbidden spec)
          (send-json! exchange 403 {:error "forbidden" :reason (:reason spec)
                                    :epoch (:policy_epoch prof) :empty true})

          :else
          (let [initial-epoch (:policy_epoch prof)
                qs (cond-> [["table" (:table spec)]
                            ["columns" (:columns spec)]]
                     (:where spec) (conj ["where" (:where spec)])
                     true (into (for [[k v] params
                                      :when (contains? forwarded-query-params k)]
                                  [k v])))
                url (str (str/replace electric-url #"/+$" "") "/v1/shape?"
                         (str/join "&" (map (fn [[k v]] (str (encode-param k) "=" (encode-param v))) qs)))
                req (-> (HttpRequest/newBuilder (URI/create url))
                        (.GET)
                        (.timeout (Duration/ofSeconds 30))
                        (.build))
                fut (.sendAsync http-client req (HttpResponse$BodyHandlers/ofByteArray))
                poll-set (track-poll! user-id fut)]
            (try
              (let [resp (.get fut)
                    ;; Response-boundary recheck: NEVER emit bytes if grants changed mid-poll!
                    fresh (db/get-user-profile db user-id)]
                (if (or (nil? fresh) (not= initial-epoch (:policy_epoch fresh)))
                  (send-json! exchange 409 {:error "policy_changed"
                                            :epoch (some-> fresh :policy_epoch)})
                  (let [hdrs (.getResponseHeaders exchange)
                        ^bytes body (.body resp)
                        status (.statusCode resp)]
                    (doseq [[k vs] (.map (.headers resp))]
                      (let [lk (str/lower-case k)]
                        (when (contains? forwarded-response-headers lk)
                          (doseq [v vs]
                            (.add hdrs k v)))))
                    (add-cors-headers! hdrs)
                    (.set hdrs "Cache-Control" "no-store")
                    (.set hdrs "X-RP-Policy-Epoch" (str initial-epoch))
                    (.sendResponseHeaders exchange status (if (zero? (alength body)) -1 (alength body)))
                    (when (pos? (alength body))
                      (with-open [os (.getResponseBody exchange)]
                        (.write os body))))))
              (catch java.util.concurrent.CancellationException _
                (let [fresh (db/get-user-profile db user-id)]
                  (send-json! exchange 409 {:error "policy_changed"
                                            :epoch (some-> fresh :policy_epoch)})))
              (catch Exception e
                (let [msg (str (.getMessage e))]
                  (if (re-find #"cancel|interrupt" (str/lower-case msg))
                    (let [fresh (db/get-user-profile db user-id)]
                      (send-json! exchange 409 {:error "policy_changed"
                                                :epoch (some-> fresh :policy_epoch)}))
                    (send-json! exchange 502 {:error "electric_proxy_error" :message msg}))))
              (finally
                (.remove poll-set fut)))))))))
