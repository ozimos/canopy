(require '[chart.mixed :as mixed])
(import '[java.util.concurrent LinkedBlockingQueue ExecutionException])

;; No database needed. Hold the drain open and ensure a strict caller cannot
;; advance ahead of it. Original callers can return without any consumer.
(try
  (let [queue (LinkedBlockingQueue.)]
    (mixed/enqueue! queue false)
    (assert (= :drain (.poll queue))))
  (let [queue (LinkedBlockingQueue.)
        started (promise) finish (promise)
        consumer (future (mixed/consume! queue #(do (deliver started true) @finish)))
        writer (future (mixed/enqueue! queue true))]
    (try
      (assert (deref started 5000 false))
      (assert (not (realized? writer)))
      (finally (deliver finish true) (.put queue :stop)))
    (assert (nil? (deref writer 5000 :timeout)))
    @consumer)
  (let [queue (LinkedBlockingQueue.)
        failure (ex-info "projection rolled back" {})
        consumer (future (mixed/consume! queue #(throw failure)))
        writer (future (mixed/enqueue! queue true))]
    (doseq [job [writer consumer]]
      (assert (try (deref job 5000 :timeout) false
                   (catch ExecutionException e (identical? failure (.getCause e)))))))
  (println "Worker receipt checks passed")
  (finally (shutdown-agents)))
