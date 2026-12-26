(ns chart.projection
  "Compile a closed, additive projection over Canopy's normalized financial facts."
  (:require [clojure.string :as str]))

(def baseline {:dimensions [:team :track :grade]
               :measures [:n :vacancies :payroll :budget]})
(def banded (update baseline :dimensions conj :band))
(def benefits (update banded :measures conj [:benefits 10]))
(def revised (assoc-in benefits [:measures 4 1] 15))
(def scenarios [[:base baseline] [:band banded] [:benefits benefits] [:revised revised]])

(def dimensions
  {:team ["text" "team" :team]
   :track ["text" "track" :track]
   :grade ["bigint" "grade" :grade]
   :band ["bigint" "(payroll+budget)/10000" #(quot (+ (:payroll %) (:budget %)) 10000)]})

(defn- metric [m]
  (cond
    (contains? #{:n :vacancies :payroll :budget} m) [m (name m) m]
    (and (vector? m) (= 2 (count m)) (= :benefits (first m))
         (integer? (second m)) (<= 0 (second m) 100))
    (let [pct (second m)]
      [:benefits (str "payroll*" pct "/100") #(quot (* (:payroll %) pct) 100)])
    :else (throw (ex-info "Unsupported measure" {:measure m}))))

(defn- csv [xs] (str/join "," xs))

(defn plan [{ds :dimensions ms :measures :as spec}]
  (when-not (and (= #{:dimensions :measures} (set (keys spec)))
                 (vector? ds) (seq ds) (every? dimensions ds) (apply distinct? ds)
                 (vector? ms) (every? (set ms) [:n :vacancies]))
    (throw (ex-info "Expected unique supported dimensions and both population counts" spec)))
  (let [metrics (mapv metric ms)
        ks (mapv first metrics)
        _ (when-not (apply distinct? ks) (throw (ex-info "Duplicate measure" spec)))
        fields (mapv dimensions ds)
        dims (mapv name ds)
        names (mapv name ks)
        key-cols (csv (cons "ancestor_id" dims))
        select (fn [xs cols] (map #(str (second %1) " as " %2) xs cols))
        aggregate (fn [source]
                    (str "select c.ancestor_id," (csv dims) ","
                         (csv (map #(str "sum(" % ")::bigint") names))
                         " from " source " f join reporting_closure c on c.descendant_id=f.owner"
                         " where c.ancestor_id < ? and c.valid_to is null group by " key-cols))]
    {:view (str "create view inputs as select id,owner,"
                (csv (concat (select fields dims) (select metrics names))) " from facts")
     :ddl (str "create table totals (ancestor_id text,"
               (csv (concat (map #(str %1 " " (first %2)) dims fields)
                            (map #(str % " bigint not null") names)))
               ",primary key(" key-cols "))")
     :rebuild (str "insert into totals " (aggregate "inputs"))
     :subtract (str "insert into deltas select id,owner," (csv dims) ","
                    (csv (map #(str "-" %) names)) " from inputs where id=?")
     :merge (str "with batch as (delete from deltas returning *) insert into totals "
                 (aggregate "batch") " on conflict (" key-cols ") do update set "
                 (csv (map #(str % "=totals." % "+excluded." %) names)))
     :decode (fn [row] [(mapv row ds) (mapv row ks)])
     :project (fn [fact] [(mapv #((last %) fact) fields)
                          (mapv #((last %) fact) metrics)])}))

(defn reference [compiled facts limit]
  (reduce (fn [groups fact]
            (let [[k v] ((:project compiled) fact)]
              (reduce (fn [m a] (update-in m [a k] #(if % (mapv + % v) v)))
                      groups (filter #(< % limit) (:path fact)))))
          {} facts))
