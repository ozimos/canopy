(ns cc.fixture
  "Deterministic synthetic multi-tenant workforce data and event stream generator."
  (:require [cc.model :as m])
  (:import [java.util Random]))

(defn tenant-id [^long i]
  (format "t-%03d" i))

(defn- pick [^Random rng coll]
  (nth coll (.nextInt rng (count coll))))

(defn seed-events
  "Generates initial setup events for one tenant:
   budgets, default scenarios, managers, initial active employees, and open requests."
  ([tenant] (seed-events tenant 48 12 42))
  ([tenant ^long n-employees ^long n-requests ^long seed]
   (let [rng (Random. (+ seed (Math/abs (long (hash tenant)))))
         seq-atom (atom 0)
         next-ev (fn [m]
                   (let [n (swap! seq-atom inc)]
                     (assoc m :tenant tenant :event_id (format "%s-seed-%05d" tenant n))))
         ;; Root CEO (mgr-000) + 3 division VPs + 9 leaf managers = 13 managers
         managers (mapv (fn [idx udef]
                          (let [eid (format "emp-%04d" idx)
                                parent (cond
                                         (zero? idx) nil
                                         (<= idx 3) "emp-0000"
                                         :else (format "emp-%04d"
                                                       (case (:parent_id udef)
                                                         "u-eng" 1
                                                         "u-gtm" 2
                                                         "u-ops" 3)))]
                            {:eid eid :uid (:unit_id udef) :mgr parent}))
                        (range) m/unit-defs)
         mgr-by-unit (into {} (map (juxt :uid :eid) managers))
         ;; Leaf employees
         ics (for [i (range (count managers) n-employees)]
               (let [uid (nth m/leaf-unit-ids (mod i (count m/leaf-unit-ids)))
                     sal (+ 65000 (* 5000 (.nextInt rng 38)))]
                 (next-ev {:type          :hire
                           :employee_id   (format "emp-%04d" i)
                           :unit_id       uid
                           :manager_id    (mgr-by-unit uid)
                           :base_salary   sal
                           :start_month   0
                           :is_manager    false
                           :hired_in_year false})))
         reqs (for [i (range n-requests)]
                (let [uid (nth m/leaf-unit-ids (mod i (count m/leaf-unit-ids)))
                      sal (+ 85000 (* 5000 (.nextInt rng 28)))
                      sm (.nextInt rng 10)]
                  (next-ev {:type          :open-req
                            :request_id    (format "req-%04d" i)
                            :unit_id       uid
                            :manager_id    (mgr-by-unit uid)
                            :target_salary sal
                            :start_month   sm})))
         ;; Budgets calibrated so some units are close to / crossing budget
         base-per-leaf (quot (* (max 1 (quot n-employees 9)) 160000 122) 100)
         budgets (for [udef m/unit-defs]
                   (let [mult (case (:depth udef) 0 11 1 4 2 1)
                         factor (case (:unit_id udef)
                                  ("u-plat" "u-sale") 92   ;; intentionally tight to trigger alerts
                                  ("u-prod" "u-mktg") 104  ;; close to crossing
                                  118)
                         annual (max 500000 (quot (* base-per-leaf mult factor) 100))]
                     (next-ev {:type           :set-budget
                               :unit_id        (:unit_id udef)
                               :annual_budget  annual
                               :monthly_budget (quot annual 12)})))
         scenarios (for [sid m/scenario-ids]
                     (next-ev (assoc (get m/default-scenarios sid) :type :set-scenario)))
         mgr-events (for [{:keys [eid uid mgr]} managers]
                      (let [sal (cond
                                  (= uid "u-root") 340000
                                  (some #{uid} ["u-eng" "u-gtm" "u-ops"]) 260000
                                  :else (+ 185000 (* 10000 (.nextInt rng 6))))]
                        (next-ev {:type          :hire
                                  :employee_id   eid
                                  :unit_id       uid
                                  :manager_id    mgr
                                  :base_salary   sal
                                  :start_month   0
                                  :is_manager    true
                                  :hired_in_year false})))]
     (vec (concat scenarios budgets mgr-events ics reqs)))))

(defn mutation-stream
  "Generates a deterministic sequence of realistic individual fact mutations
   for a given tenant, tracking valid IDs so every mutation hits real state."
  [tenant n-employees n-requests n-events seed]
  (let [rng (Random. (+ seed 9973 (Math/abs (long (hash tenant)))))
        mgr-ids (mapv #(format "emp-%04d" %) (range (count m/unit-defs)))
        active-ics (atom (vec (map #(format "emp-%04d" %) (range (count m/unit-defs) n-employees))))
        open-reqs (atom (vec (map #(format "req-%04d" %) (range n-requests))))
        next-emp (atom n-employees)
        next-req (atom n-requests)]
    (vec
     (for [i (range n-events)]
       (let [roll (.nextInt rng 100)
             eid-gen #(let [n (swap! next-emp inc)] (format "emp-%04d" n))
             rid-gen #(let [n (swap! next-req inc)] (format "req-%04d" n))
             ev
             (cond
               ;; 30% salary raise
               (< roll 30)
               (let [eid (pick rng (if (seq @active-ics) @active-ics mgr-ids))]
                 {:type        :raise
                  :employee_id eid
                  :base_salary (+ 60000 (* 2500 (.nextInt rng 100)))})

               ;; 15% transfer (unit and/or manager change -> affects spans & ancestor rollups)
               (< roll 45)
               (let [eid (pick rng (if (seq @active-ics) @active-ics [(last mgr-ids)]))
                     new-unit (pick rng m/leaf-unit-ids)
                     new-mgr (pick rng (subvec mgr-ids 4))]
                 {:type        :transfer
                  :employee_id eid
                  :unit_id     new-unit
                  :manager_id  new-mgr})

               ;; 12% new hire
               (< roll 57)
               (let [eid (eid-gen)
                     uid (pick rng m/leaf-unit-ids)
                     mgr (pick rng (subvec mgr-ids 4))]
                 (swap! active-ics conj eid)
                 {:type          :hire
                  :employee_id   eid
                  :unit_id       uid
                  :manager_id    mgr
                  :base_salary   (+ 70000 (* 5000 (.nextInt rng 32)))
                  :start_month   (.nextInt rng 11)
                  :is_manager    false
                  :hired_in_year true})

               ;; 8% termination (only if we keep a healthy pool)
               (and (< roll 65) (> (count @active-ics) 12))
               (let [idx (.nextInt rng (count @active-ics))
                     eid (nth @active-ics idx)]
                 (swap! active-ics #(vec (concat (subvec % 0 idx) (subvec % (inc idx)))))
                 {:type        :terminate
                  :employee_id eid
                  :exit_month  (inc (.nextInt rng 11))})

               ;; 10% open headcount request
               (< roll 75)
               (let [rid (rid-gen)
                     uid (pick rng m/leaf-unit-ids)
                     mgr (pick rng (subvec mgr-ids 4))]
                 (swap! open-reqs conj rid)
                 {:type          :open-req
                  :request_id    rid
                  :unit_id       uid
                  :manager_id    mgr
                  :target_salary (+ 80000 (* 5000 (.nextInt rng 30)))
                  :start_month   (.nextInt rng 10)})

               ;; 8% fill open request
               (and (< roll 83) (seq @open-reqs))
               (let [idx (.nextInt rng (count @open-reqs))
                     rid (nth @open-reqs idx)
                     eid (eid-gen)]
                 (swap! open-reqs #(vec (concat (subvec % 0 idx) (subvec % (inc idx)))))
                 (swap! active-ics conj eid)
                 {:type        :fill-req
                  :request_id  rid
                  :employee_id eid
                  :base_salary (+ 80000 (* 5000 (.nextInt rng 30)))
                  :start_month (.nextInt rng 11)})

               ;; 4% cancel request
               (and (< roll 87) (seq @open-reqs))
               (let [idx (.nextInt rng (count @open-reqs))
                     rid (nth @open-reqs idx)]
                 (swap! open-reqs #(vec (concat (subvec % 0 idx) (subvec % (inc idx)))))
                 {:type       :cancel-req
                  :request_id rid})

               ;; 8% budget change (can trigger / clear budget crossing alerts)
               (< roll 95)
               (let [uid (pick rng m/leaf-unit-ids)
                     annual (+ 400000 (* 100000 (.nextInt rng 18)))]
                 {:type           :set-budget
                  :unit_id        uid
                  :annual_budget  annual
                  :monthly_budget (quot annual 12)})

               ;; 5% tenant-wide scenario tweak (cascades to all 13 units!)
               :else
               (let [sid (pick rng ["growth" "freeze"])]
                 {:type            :set-scenario
                  :scenario_id     sid
                  :merit_bps       (* 100 (.nextInt rng 8))
                  :merit_month     (.nextInt rng 10)
                  :benefits_bps    (+ 1800 (* 100 (.nextInt rng 10)))
                  :hiring_mult_bps (* 1000 (.nextInt rng 15))}))]
         (assoc ev :tenant tenant :event_id (format "%s-ev-%06d" tenant (inc i))))))))

(defn multi-tenant-dataset
  "Returns {:tenants [...] :seeds {tenant [...]} :events {tenant [...]}}."
  [n-tenants n-employees n-requests n-events-per-tenant seed]
  (let [tenants (mapv tenant-id (range n-tenants))
        seeds (into {} (map (fn [t] [t (seed-events t n-employees n-requests seed)]) tenants))
        events (into {} (map (fn [t] [t (mutation-stream t n-employees n-requests n-events-per-tenant seed)]) tenants))]
    {:tenants tenants :seeds seeds :events events}))
