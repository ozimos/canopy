(ns chart.rollup
  (:require [chart.access :as access]))

;; Each fact is [root-to-owner path, dimension tuple, additive measures].
;; Keep only ancestors that can appear at the five supported display depths.
(def zero [0 0 0 0])

(defn accumulate [groups key delta]
  (let [old (get groups key)
        _ (when (and old (not= (count old) (count delta)))
            (throw (ex-info "Rebuild required for new measure width" {})))
        v (if old (mapv + old delta) delta)]
    (if (every? zero? v) (dissoc groups key) (assoc groups key v))))

(defn fold [totals facts limit sign]
  (reduce (fn [m [path dim values]]
            (let [delta (if (= sign 1) values (mapv - values))]
              (reduce (fn [a id]
                        (update a id #(accumulate (or % {}) dim delta)))
                      m (take-while #(< % limit) path))))
          totals facts))

(defn changes [old page]
  (seq (fold (fold {} (:facts old) Long/MAX_VALUE -1)
             (:facts page) Long/MAX_VALUE 1)))

(defn merge-change [delta current]
  (reduce-kv accumulate (or current {}) delta))

(defn runtime [pages limit]
  (reduce #(fold %1 (:facts %2) limit 1) {} pages))

(defn visible [groups grants]
  (let [parts
        (reduce-kv
         (fn [m [team track grade] [n vacancies payroll budget]]
           (let [attrs {:team team :track track :grade grade}
                 open (access/allowed? grants "open" attrs)
                 pay (access/allowed? grants "pay" attrs)]
             (accumulate m [track grade]
                         [n (if open vacancies 0) (if pay payroll 0)
                          (if (and open pay) budget 0)])))
         {} groups)
        [n jobs pay budget] (reduce #(mapv + %1 %2) zero (vals parts))]
    {:employees n :open jobs :payroll pay :budget budget :cost (+ pay budget)
     :breakdown (mapv (fn [[[track grade] [employees open salary amount]]]
                        {:track track :grade grade :employees employees :open open
                         :payroll salary :budget amount})
                      (sort-by key parts))}))
