(ns mb.client
  "Rama client adapter for isolated single-topology modules in mb.module,
   plus runtime verification of effective dynamic options from the conductor."
  (:require [com.rpl.rama :as r]
            [mb.module :as mm]
            [rpl.rama.distributed.config :as rc]))

(def module-class-by-kind
  {"mb-13p"      mm/Mb13P
   "mb-cons"     mm/MbCons
   "stream-13p"  mm/Stream13P
   "stream-cons" mm/StreamCons})

(defn connect
  [kind {:keys [host port]
         :or {host (or (System/getenv "CC_RAMA_HOST") "127.0.0.1")
              port (parse-long (or (System/getenv "CC_RAMA_PORT") "21973"))}}]
  (let [mod-class (or (module-class-by-kind kind)
                      (throw (ex-info "Unknown module kind" {:kind kind})))
        cm (r/open-cluster-manager {"conductor.host" host
                                    "conductor.port" (long port)})
        mod-name (r/get-module-name mod-class)]
    {:kind        kind
     :cm          cm
     :module      mod-name
     :depot       (r/foreign-depot cm mod-name "*events")
     :dashboard-q (r/foreign-query cm mod-name "dashboard")
     :snapshot-q  (r/foreign-query cm mod-name "snapshot")
     :applied-q   (r/foreign-query cm mod-name "applied-ids")}))

(defn close! [{:keys [cm]}]
  (.close cm))

(defn append-ack! [{:keys [depot]} ev]
  (r/foreign-append! depot ev :ack))

(defn append-durable! [{:keys [depot]} ev]
  (r/foreign-append! depot ev :append-ack))

(defn read-dashboard [{:keys [dashboard-q]} tenant]
  (r/foreign-invoke-query dashboard-q tenant))

(defn read-snapshot [{:keys [snapshot-q]} tenant]
  (r/foreign-invoke-query snapshot-q tenant))

(defn applied-ids [{:keys [applied-q]} tenant event-ids]
  (r/foreign-invoke-query applied-q tenant (vec event-ids)))

(defn effective-options
  "Queries the running Rama conductor directly for module status, serialized
   effective dynamic options, and (for microbatch) current microbatch stats."
  [kind {:keys [host port]
         :or {host (or (System/getenv "CC_RAMA_HOST") "127.0.0.1")
              port (parse-long (or (System/getenv "CC_RAMA_PORT") "21973"))}}]
  (let [mod-name (r/get-module-name (module-class-by-kind kind))]
    (rc/with-external-conductor-client [client {"conductor.host" host "conductor.port" (long port)}]
      (let [st (.getModuleStatus client mod-name)
            ser-opts (.get_serDynamicOptions st)
            decoded (when ser-opts
                      (try
                        (let [thaw (requiring-resolve 'taoensso.nippy/thaw)]
                          (when thaw (pr-str (thaw ser-opts))))
                        (catch Throwable _
                          (try
                            (with-open [ois (java.io.ObjectInputStream. (java.io.ByteArrayInputStream. ser-opts))]
                              (pr-str (.readObject ois)))
                            (catch Throwable _ (str "bytes:" (alength ser-opts)))))))
            mb-stats (when (.startsWith kind "mb-")
                       (try
                         (let [ms (.getMicrobatchTopologyStats client mod-name "workforce-mb")]
                           {:current_microbatch_id (.get_currentMicrobatchId ms)
                            :raw (str ms)})
                         (catch Throwable t {:error (.getMessage t)})))]
        {:module mod-name
         :state (str (.get_state st))
         :dynamic_options decoded
         :microbatch_stats mb-stats}))))
