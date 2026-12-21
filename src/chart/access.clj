(ns chart.access)

;; One grant must match the entire tuple. "*" is explicit, never implicit.
(def users
  [{:id "staff" :name "Ari · Employee" :grants []}
   {:id "recruiter" :name "Nia · Recruiter"
    :grants [{:action "open" :team "*" :track "IC" :maxLevel 8}]}
   {:id "partner" :name "Mira · Engineering HR"
    :grants [{:action "open" :team "Engineering" :track "IC" :maxLevel 8}
             {:action "pay" :team "Engineering" :track "IC" :maxLevel 5}]}
   {:id "payroll" :name "Sam · Payroll"
    :grants [{:action "pay" :team "*" :track "*" :maxLevel 8}]}
   {:id "director" :name "Lou · People director"
    :grants [{:action "open" :team "*" :track "*" :maxLevel 8}
             {:action "pay" :team "*" :track "*" :maxLevel 8}]}])

(def by-id (into {} (map (juxt :id identity) users)))

(defn allowed? [grants action {:keys [team track grade]}]
  (and team track grade
       (some (fn [g]
               (and (= action (:action g))
                    (contains? #{"*" team} (:team g))
                    (contains? #{"*" track} (:track g))
                    (<= 1 grade (:maxLevel g))))
             grants)))

(defn project [tree user]
  (let [grants (:grants user)
        mask #(if (allowed? grants "pay" %) % (dissoc % :salary))
        roles #(into [] (comp (filter (partial allowed? grants "open")) (map mask)) %)
        people (mapv #(update (mask %) :roles roles) (:people tree))]
    ;; Never forward the unfiltered organization-wide vacancy total.
    {:employees (:employees tree) :people people
     :open (reduce + (map (comp count :roles) people))}))

(defn engines-for [engines user]
  (update-vals engines (fn [read] #(project (read %) user))))
