(ns cc.main
  "CLI entrypoint for the continuous workforce intelligence experiment."
  (:require [cc.bench :as bench]
            [cc.fixture :as fx]
            [cc.oracle :as oracle]
            [cc.pg :as pg]
            [cc.rama-client :as rc]
            [cc.recovery :as rec]
            [cc.verify :as verify]
            [jsonista.core :as json])
  (:import [com.sun.net.httpserver HttpServer HttpHandler]
           [java.net InetSocketAddress]))

(defn- print-json [data]
  (println (json/write-value-as-string data)))

(defn- run-app!
  "Starts a minimal read-only loopback inspection server displaying live tenant
   intelligence computed by PostgreSQL and Rama."
  []
  (let [port (parse-long (or (System/getenv "CC_APP_PORT") "8099"))
        tenant "demo-t0"
        seed (fx/seed-events tenant 48 12 42)
        muts (fx/mutation-stream tenant 48 12 40 42)
        all-evs (vec (concat seed muts))]
    (pg/with-schema
      (fn [db _]
        (let [client (rc/connect)]
          (try
            (doseq [ev all-evs]
              (pg/apply-event-tx! db ev)
              (rc/append-stream-ack! client ev))
            (let [server (HttpServer/create (InetSocketAddress. "127.0.0.1" (int port)) 0)]
              (.createContext server "/"
                (reify HttpHandler
                  (handle [_ ex]
                    (let [path (.getPath (.getRequestURI ex))
                          body (case path
                                 "/pg" (json/write-value-as-string (pg/read-dashboard db tenant))
                                 "/rama" (json/write-value-as-string (rc/read-dashboard client :stream tenant))
                                 "/oracle" (json/write-value-as-string (oracle/recompute-all all-evs))
                                 (json/write-value-as-string
                                  {:app "continuous-workforce-intelligence"
                                   :tenant tenant
                                   :endpoints ["/pg" "/rama" "/oracle"]}))
                          bytes (.getBytes body "UTF-8")]
                      (.set (.getResponseHeaders ex) "Content-Type" "application/json; charset=utf-8")
                      (.sendResponseHeaders ex 200 (count bytes))
                      (with-open [os (.getResponseBody ex)] (.write os bytes))))))
              (.start server)
              (println (str "Workforce intelligence server listening on http://127.0.0.1:" port))
              (.addShutdownHook (Runtime/getRuntime) (Thread. #(.stop server 0)))
              @(promise))
            (finally (rc/close! client)))))
      :pool-size 4)))

(defn -main [& args]
  (let [cmd (first args)]
    (try
      (case cmd
        "verify-pure" (print-json (verify/verify-pure!))
        "verify-all"  (do (verify/verify-pure!)
                          (print-json (verify/verify-engines! {})))
        "bench"       (print-json (bench/run-suite! (rest args)))
        "bench-pg-isolation" (print-json (bench/run-pg-isolation-rerun!))
        "recovery-pg" (print-json (rec/test-pg-recovery!))
        "recovery-rama-seed"   (print-json (rec/seed-rama-recovery! (second args)))
        "recovery-rama-verify" (print-json (rec/verify-rama-recovery! (second args)))
        "app"         (run-app!)
        (do
          (println "Usage: clojure -M -m cc.main <verify-pure|verify-all|bench|recovery-pg|recovery-rama-seed|recovery-rama-verify|app>")
          (System/exit 1)))
      (finally (shutdown-agents)))))
