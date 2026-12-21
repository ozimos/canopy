(ns chart.bench
  (:import [java.util.concurrent CountDownLatch]))

(defn verify! [engines depth]
  (let [expected ((engines "pg") depth)
        n (reduce + (take (inc depth) (iterate #(* 4 %) 1)))]
    (when-not (= [8000 2000 n n] [(:employees expected) (:open expected)
                                  (count (:people expected)) (reduce + (map (comp count :roles) (:people expected)))])
      (throw (ex-info "Unexpected fixture counts" {:depth depth})))
    (doseq [k ["bounded" "broad"]]
      (let [actual ((engines k) depth)]
        (when-not (= actual expected)
          (throw (ex-info "Parity failed" {:depth depth :engine k
                                           :keys (filter #(not= (expected %) (actual %)) (keys expected))})))))
    n))

(defn phase [engine read-chart depth clients]
  (let [[warm n] (if (= clients 1) [10 50] [2 10])
        ready (CountDownLatch. clients)
        start (promise)
        tasks (mapv (fn [_]
                      (future
                        (try (dotimes [_ warm] (read-chart depth))
                             (finally (.countDown ready)))
                        @start
                        (mapv (fn [_]
                                (let [t (System/nanoTime)]
                                  (try
                                    (when (seq (:people (read-chart depth)))
                                      (/ (- (System/nanoTime) t) 1e6))
                                    (catch Exception ex (println (.getMessage ex)) nil))))
                              (range n))))
                    (range clients))]
    (.await ready)
    (let [t (System/nanoTime)
          _ (deliver start true)
          raw (vec (mapcat deref tasks))
          elapsed (/ (- (System/nanoTime) t) 1e6)
          xs (vec (sort (keep identity raw)))
          total (count xs)
          pct (fn [p] (when (pos? total) (xs (dec (long (Math/ceil (* total p)))))))]
      {:engine engine :clients clients :samples raw :errors (- (* n clients) total)
       :p50 (pct 0.50) :p95 (pct 0.95) :p99 (pct 0.99) :max (peek xs)
       :elapsed elapsed :ops (/ (* 1000 total) elapsed)})))

(defn measure
  ([engines depth mode]
   (verify! engines depth)
   (measure engines depth mode ((engines "pg") depth)))
  ([engines depth mode tree]
  (let [n (count (:people tree))]
    {:date (str (java.time.Instant/now)) :depth depth :mode mode :people n :roles (reduce + (map (comp count :roles) (:people tree)))
     :results (vec (for [clients [1 4] engine ["pg" "bounded" "broad"]]
                     (phase engine (engines engine) depth clients)))})))
