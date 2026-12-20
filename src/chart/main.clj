(ns chart.main
  (:require [chart.fixture :as fx] [chart.reads :as reads] [chart.bench :as bench]
            [com.rpl.rama :as rama]
            [clojure.java.io :as io] [jsonista.core :as json])
  (:import [com.sun.net.httpserver HttpServer HttpHandler]
           [java.net InetSocketAddress]))

(defn send-response [exchange status type body]
  (let [bytes (.getBytes (str body) "UTF-8")]
    (.set (.getResponseHeaders exchange) "Content-Type" (str type "; charset=utf-8"))
    (.sendResponseHeaders exchange status (count bytes))
    (with-open [stream (.getResponseBody exchange)] (.write stream bytes))))

(defn serve [engines mode closed]
  (let [port (parse-long (or (System/getenv "PORT") "8088"))
        server (HttpServer/create (InetSocketAddress. "127.0.0.1" port) 0)
        latest (atom {:status "idle"})
        done (promise)]
    (.createContext server "/"
      (reify HttpHandler
        (handle [_ x]
          (let [path (.getPath (.getRequestURI x))
                reply #(send-response x 200 "application/json" (json/write-value-as-string %))
                [_ engine d] (re-matches #"/chart/(pg|bounded|broad)/([0-4])" path)
                run (re-matches #"/run/([0-4])" path)]
            (try
              (cond
                (= path "/") (send-response x 200 "text/html" (slurp (io/resource "index.html")))
                (= path "/app.js") (send-response x 200 "application/javascript" (slurp (io/resource "app.js")))
                (= path "/results") (reply @latest)
                engine (let [start (System/nanoTime)
                             tree ((engines engine) (parse-long d))]
                         (reply (assoc tree :ms (/ (- (System/nanoTime) start) 1e6))))
                (and run (= "POST" (.getRequestMethod x))
                     (= "1" (.getFirst (.getRequestHeaders x) "X-Chart-Lab")))
                (do
                  (when-not (= "running" (:status @latest))
                    (reset! latest {:status "running"})
                    (future
                      (try (reset! latest (assoc (bench/measure engines (parse-long (second run)) mode)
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
        mode (if (System/getenv "CHART_SQL_READER") "Cluster · SQL adapter" "Cluster · standalone")
        rows (fx/data)]
    (try
      (fx/with-fixture rows
        (fn [db]
          (with-open [cm (rama/open-cluster-manager {"conductor.host" host})]
            (let [engines (reads/engines db (reads/seed! cm rows))]
              (doseq [depth (range 5)]
                (println "Parity at depth" depth (bench/verify! engines depth)))
              (case (first args)
                "verify" nil
                "bench" (println (json/write-value-as-string (bench/measure engines 2 mode)))
                (serve engines mode closed))))))
      (finally (shutdown-agents) (deliver closed true)))))
