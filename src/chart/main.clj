(ns chart.main
  (:require [chart.mixed :as mixed] [chart.finance :as finance] [chart.access :as access] [chart.fixture :as fx] [chart.reads :as reads] [chart.bench :as bench]
            [com.rpl.rama :as rama]
            [clojure.java.io :as io] [jsonista.core :as json])
  (:import [com.sun.net.httpserver HttpServer HttpHandler]
           [java.net InetSocketAddress]))

(defn send-response [exchange status type body]
  (let [bytes (.getBytes (str body) "UTF-8")]
    (.set (.getResponseHeaders exchange) "Content-Type" (str type "; charset=utf-8"))
    (.sendResponseHeaders exchange status (count bytes))
    (with-open [stream (.getResponseBody exchange)] (.write stream bytes))))

(defn verify-access! [engines depth]
  (let [trees (update-vals engines #(% depth))]
    (doseq [user access/users]
      (let [views (map #(access/project % user) (vals trees))]
        (when-not (apply = views)
          (throw (ex-info "Access parity failed" {:user (:id user) :depth depth})))))
    (println "Access parity" depth (count access/users) "users")))

(defn measure-access [engines depth user]
  (let [tree ((engines "pg") depth)]
    (doseq [engine ["bounded" "broad"]]
      (when-not (= tree ((engines engine) depth))
        (throw (ex-info "Viewer mismatch" {:engine engine}))))
    (assoc (bench/measure engines depth (str "Runtime ABAC / " (:id user)) tree)
           :viewer (:id user))))

(defn serve [engines mode closed access? financial]
  (let [port (parse-long (or (System/getenv "PORT") "8088"))
        server (HttpServer/create (InetSocketAddress. "127.0.0.1" port) 0)
        latest (atom {:status "idle"})
        done (promise)]
    (.createContext server "/"
      (reify HttpHandler
        (handle [_ x]
          (let [path (.getPath (.getRequestURI x))
                reply #(send-response x 200 "application/json" (json/write-value-as-string %))
                [_ engine d viewer] (re-matches #"/chart/(pg|bounded|broad|pg-live|pg-view|rama-live|rama-view)/([0-4])(?:/([a-z]+))?" path)
                run (re-matches #"/run/([0-4])(?:/([a-z]+))?" path)
                user (access/by-id (or viewer (nth run 2 nil) "staff"))
                readers (cond
                          (and financial (or run (some #{engine} finance/order))) (financial user)
                          access? (access/engines-for engines user)
                          :else engines)]
            (try
              (cond
                (= path "/") (send-response x 200 "text/html" (slurp (io/resource "index.html")))
                (= path "/app.js") (send-response x 200 "application/javascript" (slurp (io/resource "app.js")))
                (= path "/results") (reply @latest)
                (= path "/users") (reply (if access? access/users []))
                (and access? (or engine run) (nil? user)) (send-response x 403 "text/plain" "Unknown viewer")
                (and engine (not (readers engine))) (send-response x 404 "text/plain" "Unknown reader")
                (= path "/finance") (reply (boolean financial))
                engine (let [start (System/nanoTime)
                             tree ((readers engine) (parse-long d))]
                         (reply (assoc tree :ms (/ (- (System/nanoTime) start) 1e6))))
                (and run (= "POST" (.getRequestMethod x))
                     (= "1" (.getFirst (.getRequestHeaders x) "X-Chart-Lab")))
                (do
                  (when-not (= "running" (:status @latest))
                    (reset! latest {:status "running"})
                    (future
                      (try (reset! latest (assoc (let [depth (parse-long (second run))]
                                                  (cond financial (finance/measure readers depth user)
                                                        access? (measure-access readers depth user)
                                                        :else (bench/measure engines depth mode)))
                                                :status "complete"))
                           (catch Throwable e (reset! latest {:status "failed" :message (str e)})))))
                  (reply @latest))
                :else (send-response x 404 "text/plain" "Not found"))
              (catch Exception e (send-response x 500 "text/plain" (.getMessage e))))))))
    (.start server)
    (println (str "Open http://127.0.0.1:" (.getPort (.getAddress server))))
    (do
      (.addShutdownHook (Runtime/getRuntime)
                        (Thread. #(do (deliver done true) (deref closed 10000 nil))))
      (try @done (finally (.stop server 0))))))

(defn -main [& args]
  (let [host (or (System/getenv "RAMA_HOST") "127.0.0.1")
        closed (promise)
        access? (and (not (System/getenv "CHART_SQL_READER"))
                     (not (#{"verify" "bench"} (first args))))
        mode (if (System/getenv "CHART_SQL_READER") "Cluster · SQL adapter" "Cluster · standalone")
        _ (when (and (#{"bench-finance" "bench-three" "bench-mixed" "bench-strict"} (first args)) (not access?))
            (throw (ex-info "Financial benchmark requires standalone SQL" {})))
        rows (if access? (fx/access-data) (fx/data))]
    (try
      (fx/with-fixture rows
        (fn [db]
          (with-open [cm (rama/open-cluster-manager {"conductor.host" host})]
            (let [index (reads/seed! cm rows)
                  engines (reads/engines db index access?)
                  context (when (and access? (not (#{"bench-access" "verify-access"} (first args))))
                              (finance/init! db cm rows (first index) engines))
                  financial (:readers context)]
              (doseq [depth (range 5)]
                (println "Parity at depth" depth (bench/verify! engines depth))
                (when access? (verify-access! engines depth)))
              (case (first args)
                ("verify" "verify-access") nil
                "bench-three" (println (json/write-value-as-string (mixed/three-way context rows)))
                ("bench-mixed" "bench-strict")
                (println (json/write-value-as-string
                           (mixed/measure context rows (= "bench-strict" (first args)))))
                "bench-finance" (let [user (access/by-id "partner")]
                                  (println (json/write-value-as-string
                                            (finance/measure (financial user) 2 user))))
                "bench-access" (let [user (access/by-id "partner")]
                                 (println (json/write-value-as-string
                                           (measure-access (access/engines-for engines user) 2 user))))
                "bench" (println (json/write-value-as-string (bench/measure engines 2 mode)))
                (serve engines mode closed access? financial))))))
      (finally (shutdown-agents) (deliver closed true)))))
