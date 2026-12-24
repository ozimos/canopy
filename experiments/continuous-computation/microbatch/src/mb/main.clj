(ns mb.main
  "CLI entrypoint for the dedicated Rama microbatch experiment."
  (:require [cc.fixture :as fx]
            [cc.oracle :as oracle]
            [jsonista.core :as json]
            [mb.client :as mc]
            [mb.harness :as h]))

(defn- parse-kv-args [args]
  (loop [xs args m {}]
    (if (< (count xs) 2)
      m
      (let [k (keyword (subs (first xs) 2))
            v (second xs)]
        (recur (drop 2 xs) (assoc m k v))))))

(defn- verify-module! [kind]
  (let [tag (subs (str (random-uuid)) 0 8)
        evs1 (mapv #(assoc % :tenant (str tag "-t0") :event_id (str tag "-" (:event_id %)))
                   (concat (fx/seed-events "t0" 24 6 42)
                           (fx/mutation-stream "t0" 24 6 40 42)))
        dups (vec (take 10 evs1))
        expected (oracle/recompute-all evs1)
        client (mc/connect kind {})]
    (try
      (doseq [ev (concat evs1 dups)]
        (if (.startsWith kind "mb-")
          (mc/append-durable! client ev)
          (mc/append-ack! client ev)))
      ;; Wait via independent event_id coverage
      (let [all-ids (set (map :event_id evs1))
            deadline (+ (System/nanoTime) (* 30000 1000000))]
        (loop [rem all-ids]
          (when (seq rem)
            (when (> (System/nanoTime) deadline)
              (throw (ex-info "Verify drain timeout" {:kind kind :remaining (count rem)})))
            (let [hits (set (mc/applied-ids client (str tag "-t0") (take 64 rem)))]
              (if (empty? hits)
                (do (Thread/sleep 20) (recur rem))
                (recur (reduce disj rem hits)))))))
      (let [actual (mc/read-snapshot client (str tag "-t0"))
            diff (oracle/diff-snapshots expected actual)]
        (when diff
          (throw (ex-info "Module parity mismatch" {:kind kind :diff diff})))
        (let [dash (mc/read-dashboard client (str tag "-t0"))]
          (assert (= (:version expected) (:version dash)))
          (assert (= (get-in expected [:tenant_summary :headcount])
                     (get-in dash [:tenant_summary :headcount]))))
        {:status "ok" :kind kind :events (count evs1) :duplicates (count dups)
         :version (:version actual) :effective_options (mc/effective-options kind {})})
      (finally (mc/close! client)))))

(defn- recovery-seed! [kind tag]
  (let [t (str "mbrec-" tag)
        evs (mapv #(assoc % :tenant t :event_id (str tag "-" (:event_id %)))
                  (concat (fx/seed-events t 24 6 303)
                          (fx/mutation-stream t 24 6 40 303)))
        exp (oracle/recompute-all evs)
        client (mc/connect kind {})]
    (try
      (doseq [ev evs] (mc/append-durable! client ev))
      (let [all-ids (set (map :event_id evs))
            deadline (+ (System/nanoTime) (* 30000 1000000))]
        (loop [rem all-ids]
          (when (seq rem)
            (when (> (System/nanoTime) deadline)
              (throw (ex-info "Recovery seed timeout" {:remaining (count rem)})))
            (let [hits (set (mc/applied-ids client t (take 64 rem)))]
              (if (empty? hits)
                (do (Thread/sleep 20) (recur rem))
                (recur (reduce disj rem hits)))))))
      (when-let [d (oracle/diff-snapshots exp (mc/read-snapshot client t))]
        (throw (ex-info "Pre-kill mismatch" {:diff d})))
      {:status "seeded" :kind kind :tenant t :version (:version exp)}
      (finally (mc/close! client)))))

(defn- recovery-verify! [kind tag]
  (let [t (str "mbrec-" tag)
        base (vec (concat (fx/seed-events t 24 6 303)
                          (fx/mutation-stream t 24 6 60 303)))
        remap #(assoc % :tenant t :event_id (str tag "-" (:event_id %)))
        before-evs (mapv remap (take 86 base))
        after-evs  (mapv remap base)
        exp-before (oracle/recompute-all before-evs)
        exp-after  (oracle/recompute-all after-evs)
        client (mc/connect kind {})
        t0 (System/nanoTime)]
    (try
      ;; Wait for replacement worker to serve pre-kill state
      (loop [attempt 1]
        (let [ok (try
                   (= (:version exp-before) (:version (mc/read-snapshot client t)))
                   (catch Throwable _ false))]
          (cond
            ok true
            (> attempt 60) (throw (ex-info "Rama recovery timeout" {:tenant t}))
            :else (do (Thread/sleep 1000) (recur (inc attempt))))))
      (let [recover-ms (/ (- (System/nanoTime) t0) 1e6)]
        (when-let [d (oracle/diff-snapshots exp-before (mc/read-snapshot client t))]
          (throw (ex-info "Post-kill survived state mismatch" {:diff d})))
        ;; Replay 10 duplicates + append remaining new events
        (doseq [ev (take 10 (drop 30 before-evs))] (mc/append-durable! client ev))
        (doseq [ev (drop 86 after-evs)] (mc/append-durable! client ev))
        (let [all-ids (set (map :event_id after-evs))
              deadline (+ (System/nanoTime) (* 30000 1000000))]
          (loop [rem all-ids]
            (when (seq rem)
              (when (> (System/nanoTime) deadline)
                (throw (ex-info "Post-restart drain timeout" {:remaining (count rem)})))
              (let [hits (set (mc/applied-ids client t (take 64 rem)))]
                (if (empty? hits)
                  (do (Thread/sleep 20) (recur rem))
                  (recur (reduce disj rem hits)))))))
        (when-let [d (oracle/diff-snapshots exp-after (mc/read-snapshot client t))]
          (throw (ex-info "Post-restart final mismatch" {:diff d})))
        {:status "ok" :kind kind :tenant t
         :recover_poll_ms (/ (Math/round (* recover-ms 100.0)) 100.0)
         :pre_kill_version (:version exp-before)
         :post_restart_version (:version exp-after)
         :duplicate_replay "verified"
         :oracle_exact "verified"})
      (finally (mc/close! client)))))

(defn -main [& args]
  (let [cmd (first args)]
    (try
      (case cmd
        "verify" (println (json/write-value-as-string (verify-module! (second args))))
        "opts"   (println (json/write-value-as-string (mc/effective-options (second args) {})))
        "run"    (let [kv (parse-kv-args (rest args))
                       cfg {:mode (:mode kv)
                            :traffic (or (:traffic kv) "dist-16")
                            :rate (Double/parseDouble (or (:rate kv) "40"))
                            :warmup-s (Long/parseLong (or (:warmup kv) "10"))
                            :steady-s (Long/parseLong (or (:steady kv) "30"))
                            :max-in-flight (Long/parseLong (or (:max-in-flight kv) "256"))
                            :pg-workers (Long/parseLong (or (:pg-workers kv) "1"))
                            :pg-batch-size (Long/parseLong (or (:pg-batch-size kv) "32"))
                            :seed (Long/parseLong (or (:seed kv) "4242"))
                            :run-label (:label kv)}
                       res (h/run-benchmark! cfg)
                       s (json/write-value-as-string res)]
                   (when-let [out (:out kv)] (spit out (str s "\n")))
                   (println s))
        "recovery-seed"   (println (json/write-value-as-string (recovery-seed! (second args) (nth args 2))))
        "recovery-verify" (println (json/write-value-as-string (recovery-verify! (second args) (nth args 2))))
        (do
          (println "Usage: clojure -M -m mb.main <verify|opts|run|recovery-seed|recovery-verify> ...")
          (System/exit 1)))
      (finally (shutdown-agents)))))
