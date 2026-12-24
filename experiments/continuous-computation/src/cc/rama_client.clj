(ns cc.rama-client
  "Rama cluster client adapter for WorkforceModule:
   - rama-stream-ack:    *events depot with :ack (strict read-after-write)
   - rama-stream-append: *events depot with :append-ack (durable depot ack, async projection)
   - rama-microbatch:    *mb_events depot with :append-ack (microbatch topology)"
  (:require [cc.module :as m]
            [com.rpl.rama :as r]
            [com.rpl.rama.path :as path]))

(defn connect
  ([] (connect {}))
  ([{:keys [host port]
     :or {host (or (System/getenv "CC_RAMA_HOST") "127.0.0.1")
          port (parse-long (or (System/getenv "CC_RAMA_PORT") "21973"))}}]
   (let [cm (r/open-cluster-manager {"conductor.host" host
                                     "conductor.port" (long port)})
         mod-name (r/get-module-name m/WorkforceModule)]
     {:cm             cm
      :module         mod-name
      :events-depot   (r/foreign-depot cm mod-name "*events")
      :mb-depot       (r/foreign-depot cm mod-name "*mb_events")
      :s-version      (r/foreign-pstate cm mod-name "$$s_version")
      :m-version      (r/foreign-pstate cm mod-name "$$m_version")
      :s-intel        (r/foreign-pstate cm mod-name "$$s_intel")
      :m-intel        (r/foreign-pstate cm mod-name "$$m_intel")
      :s-dashboard-q  (r/foreign-query cm mod-name "stream-dashboard")
      :s-snapshot-q   (r/foreign-query cm mod-name "stream-snapshot")
      :m-dashboard-q  (r/foreign-query cm mod-name "mb-dashboard")
      :m-snapshot-q   (r/foreign-query cm mod-name "mb-snapshot")})))

(defn close! [{:keys [cm]}]
  (.close cm))

(defn append-stream-ack! [{:keys [events-depot]} ev]
  (r/foreign-append! events-depot ev :ack))

(defn append-stream-async! [{:keys [events-depot]} ev]
  (r/foreign-append! events-depot ev :append-ack))

(defn append-microbatch! [{:keys [mb-depot]} ev]
  (r/foreign-append! mb-depot ev :append-ack))

(defn read-version [client mode tenant]
  (let [ps (if (= mode :microbatch) (:m-version client) (:s-version client))]
    (long (or (r/foreign-select-one (path/keypath tenant) ps) 0))))

(defn read-dashboard [client mode tenant]
  (let [q (if (= mode :microbatch) (:m-dashboard-q client) (:s-dashboard-q client))]
    (r/foreign-invoke-query q tenant)))

(defn read-unit-intelligence [client mode tenant unit-id]
  (let [ps (if (= mode :microbatch) (:m-intel client) (:s-intel client))]
    (r/foreign-select-one (path/keypath tenant unit-id) ps)))

(defn read-snapshot [client mode tenant]
  (let [q (if (= mode :microbatch) (:m-snapshot-q client) (:s-snapshot-q client))]
    (r/foreign-invoke-query q tenant)))

(defn wait-version!
  "Polls tenant's PState version until >= expected-ver."
  ([client mode tenant expected-ver] (wait-version! client mode tenant expected-ver 30000))
  ([client mode tenant expected-ver timeout-ms]
   (let [deadline (+ (System/nanoTime) (* (long timeout-ms) 1000000))]
     (loop []
       (let [v (read-version client mode tenant)]
         (cond
           (>= v (long expected-ver)) v
           (> (System/nanoTime) deadline)
           (throw (ex-info "Rama version wait timeout"
                           {:mode mode :tenant tenant :expected expected-ver :actual v}))
           :else (do (Thread/sleep 2) (recur))))))))
