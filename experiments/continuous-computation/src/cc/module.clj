(ns cc.module
  "Native Rama module for continuous workforce intelligence.
   Exposes TWO equivalent topologies over separate depots and subindexed PStates:
   - stream-topology 'workforce' (depot *events): per-event strict (:ack) or async (:append-ack)
   - microbatch-topology 'workforce-mb' (depot *mb_events): fault-tolerant microbatch processing
   Both share exact pure domain logic from cc.model and partition strictly by :tenant."
  (:require [com.rpl.rama :refer :all]
            [com.rpl.rama.path :refer :all]
            [cc.model :as m]))

(defn compute-delta-plan
  "Pure planner for one individual event given minimal prefetched records.
   Returns entity upserts, unit rollup deltas, manager deltas, and affected unit set."
  [ev old-emp old-req]
  (let [etype (:type ev)
        [new-emp new-req new-budget new-scenario unit-deltas mgr-deltas extra-units]
        (case etype
          :hire
          (let [eid (:employee_id ev)
                ne {:employee_id   eid
                    :unit_id       (:unit_id ev)
                    :manager_id    (:manager_id ev)
                    :base_salary   (long (:base_salary ev))
                    :start_month   (long (:start_month ev))
                    :exit_month    nil
                    :status        "active"
                    :is_manager    (boolean (:is_manager ev))
                    :hired_in_year (boolean (:hired_in_year ev))}
                ud (m/delta-by-unit (:unit_id old-emp) (m/employee-rollup old-emp)
                                    (:unit_id ne) (m/employee-rollup ne))
                md (cond-> {}
                     (and old-emp (= "active" (:status old-emp)) (:manager_id old-emp))
                     (update (:manager_id old-emp) (fnil dec 0))
                     (:manager_id ne)
                     (update (:manager_id ne) (fnil inc 0))
                     (:is_manager ne)
                     (update eid (fnil + 0)))]
            [ne nil nil nil ud md #{}])

          :raise
          (if (or (nil? old-emp) (not= "active" (:status old-emp)))
            [nil nil nil nil {} {} #{}]
            (let [ne (assoc old-emp :base_salary (long (:base_salary ev)))
                  ud (m/delta-by-unit (:unit_id old-emp) (m/employee-rollup old-emp)
                                      (:unit_id ne) (m/employee-rollup ne))]
              [ne nil nil nil ud {} #{}]))

          :transfer
          (if (or (nil? old-emp) (not= "active" (:status old-emp)))
            [nil nil nil nil {} {} #{}]
            (let [nu (or (:unit_id ev) (:unit_id old-emp))
                  nm (if (contains? ev :manager_id) (:manager_id ev) (:manager_id old-emp))
                  ne (assoc old-emp :unit_id nu :manager_id nm)
                  ud (m/delta-by-unit (:unit_id old-emp) (m/employee-rollup old-emp)
                                      (:unit_id ne) (m/employee-rollup ne))
                  md (cond-> {}
                       (not= (:manager_id old-emp) nm)
                       (cond->
                         (:manager_id old-emp) (update (:manager_id old-emp) (fnil dec 0))
                         nm (update nm (fnil inc 0)))
                       (and (:is_manager ne) (not= (:unit_id old-emp) nu))
                       (update (:employee_id ne) (fnil + 0)))]
              [ne nil nil nil ud md #{}]))

          :terminate
          (if (or (nil? old-emp) (not= "active" (:status old-emp)))
            [nil nil nil nil {} {} #{}]
            (let [exit-m (max (long (:start_month old-emp)) (long (:exit_month ev)))
                  ne (assoc old-emp :status "terminated" :exit_month exit-m)
                  ud (m/delta-by-unit (:unit_id old-emp) (m/employee-rollup old-emp)
                                      (:unit_id ne) (m/employee-rollup ne))
                  md (cond-> {}
                       (:manager_id old-emp) (update (:manager_id old-emp) (fnil dec 0))
                       (:is_manager old-emp) (update (:employee_id old-emp) (fnil + 0)))]
              [ne nil nil nil ud md #{}]))

          :open-req
          (let [nr {:request_id    (:request_id ev)
                    :unit_id       (:unit_id ev)
                    :manager_id    (:manager_id ev)
                    :target_salary (long (:target_salary ev))
                    :start_month   (long (:start_month ev))
                    :status        "open"}
                ud (m/delta-by-unit (:unit_id old-req) (m/request-rollup old-req)
                                    (:unit_id nr) (m/request-rollup nr))]
            [nil nr nil nil ud {} #{}])

          :fill-req
          (if (or (nil? old-req) (not= "open" (:status old-req)))
            [nil nil nil nil {} {} #{}]
            (let [nr (assoc old-req :status "filled")
                  eid (:employee_id ev)
                  ne {:employee_id   eid
                      :unit_id       (:unit_id old-req)
                      :manager_id    (or (:manager_id ev) (:manager_id old-req))
                      :base_salary   (long (or (:base_salary ev) (:target_salary old-req)))
                      :start_month   (long (or (:start_month ev) (:start_month old-req)))
                      :exit_month    nil
                      :status        "active"
                      :is_manager    (boolean (:is_manager ev))
                      :hired_in_year true}
                  ud1 (m/delta-by-unit (:unit_id old-req) (m/request-rollup old-req)
                                       (:unit_id nr) (m/request-rollup nr))
                  ud2 (m/delta-by-unit (:unit_id old-emp) (m/employee-rollup old-emp)
                                       (:unit_id ne) (m/employee-rollup ne))
                  ud (reduce-kv (fn [a k v] (update a k m/rollup-add v)) ud1 ud2)
                  md (cond-> {}
                       (and old-emp (= "active" (:status old-emp)) (:manager_id old-emp))
                       (update (:manager_id old-emp) (fnil dec 0))
                       (:manager_id ne)
                       (update (:manager_id ne) (fnil inc 0))
                       (:is_manager ne)
                       (update eid (fnil + 0)))]
              [ne nr nil nil ud md #{}]))

          :cancel-req
          (if (or (nil? old-req) (not= "open" (:status old-req)))
            [nil nil nil nil {} {} #{}]
            (let [nr (assoc old-req :status "cancelled")
                  ud (m/delta-by-unit (:unit_id old-req) (m/request-rollup old-req)
                                      (:unit_id nr) (m/request-rollup nr))]
              [nil nr nil nil ud {} #{}]))

          :set-budget
          (let [uid (:unit_id ev)
                nb {:unit_id        uid
                    :annual_budget  (long (:annual_budget ev))
                    :monthly_budget (long (:monthly_budget ev))}]
            [nil nil nb nil {} {} #{uid}])

          :set-scenario
          (let [sid (:scenario_id ev)
                ns {:scenario_id     sid
                    :merit_bps       (long (:merit_bps ev))
                    :merit_month     (long (:merit_month ev))
                    :benefits_bps    (long (:benefits_bps ev))
                    :hiring_mult_bps (long (:hiring_mult_bps ev))}]
            [nil nil nil ns {} {} (set m/all-unit-ids)]))
        anc-deltas (m/expand-ancestors unit-deltas)
        affected-units (vec (sort (into (set (keys anc-deltas)) extra-units)))
        mgr-entries (vec (for [[mid d] mgr-deltas] [mid (long d)]))]
    {:new-emp        new-emp
     :new-req        new-req
     :new-budget     new-budget
     :new-scenario   new-scenario
     :anc-entries    (vec anc-deltas)
     :mgr-entries    mgr-entries
     :affected-units affected-units}))

(defn rollup-term-fn [delta]
  (fn [cur]
    (let [nv (m/rollup-add cur delta)]
      (if (m/zero-rollup? nv) nil nv))))

(defn count-term-fn [^long delta]
  (fn [cur]
    (let [nv (+ (long (or cur 0)) delta)]
      (if (zero? nv) nil nv))))

(defn eval-mgr-state [mid emp cnt]
  (let [c (long (or cnt 0))
        is-mgr? (and emp (= "active" (:status emp)) (boolean (:is_manager emp)))
        unit-id (:unit_id emp)]
    (if (or (pos? c) is-mgr?)
      (let [st (m/span-status c is-mgr?)]
        {:span  {:manager_id mid :unit_id unit-id :direct_reports c :status st}
         :alert (m/restructure-alert-for mid c st unit-id)})
      {:span nil :alert nil})))

(defn eval-unit-intel [uid subtree budget scenarios]
  (let [scens (if (seq scenarios) scenarios m/default-scenarios)
        intel (m/compute-unit-intelligence uid subtree budget scens)]
    {:intel intel
     :alert (m/budget-alert-for intel)}))

(defn build-summary [intel-map ba-cnt ra-cnt]
  (let [imap (into {} (or intel-map {}))
        root (get imap "u-root")
        scen-var (into {}
                       (for [sid m/scenario-ids]
                         [sid (long (get-in root [:scenarios sid :variance_usd] 0))]))
        newly-crossing (into {}
                             (for [sid m/scenario-ids]
                               [sid (count (filter (fn [[_ u]]
                                                     (and (not (:over_budget u))
                                                          (get-in u [:scenarios sid :over_budget])))
                                                   imap))]))]
    {:headcount            (long (or (:headcount root) 0))
     :openings             (long (or (:openings root) 0))
     :base_12m_cost        (long (or (:base_12m_cost root) 0))
     :annual_budget        (long (or (:annual_budget root) 0))
     :hires_12m            (long (or (:hires_12m root) 0))
     :exits_12m            (long (or (:exits_12m root) 0))
     :over_budget_units    (long (or ba-cnt 0))
     :restructure_alerts   (long (or ra-cnt 0))
     :scenario_variance    scen-var
     :newly_crossing_units newly-crossing}))

(defn- inc-long [v] (inc (long (or v 0))))
(defn- get-tenant [ev] (:tenant ev))
(defn- get-event-id [ev] (:event_id ev))
(defn- get-eid [ev] (:employee_id ev))
(defn- get-rid [ev] (:request_id ev))
(defn- get-unit-id [x] (:unit_id x))
(defn- get-scen-id [x] (:scenario_id x))
(defn- merge-scens [existing] (merge m/default-scenarios (into {} (or existing {}))))
(defn- pairs->sorted-map [pairs]
  (reduce (fn [m [k v]] (assoc m k v)) (sorted-map) (or pairs [])))
(defn- pairs->map [pairs]
  (reduce (fn [m [k v]] (assoc m k v)) {} (or pairs [])))

(defn- make-snapshot [ver summary intel-pairs ba-pairs sp-pairs ra-pairs]
  {:version            (long (or ver 0))
   :tenant_summary     summary
   :unit_intelligence  (pairs->sorted-map intel-pairs)
   :budget_alerts      (pairs->sorted-map ba-pairs)
   :manager_spans      (pairs->sorted-map sp-pairs)
   :restructure_alerts (pairs->sorted-map ra-pairs)})

(defn- make-dashboard [ver summary root-intel ba-pairs ra-pairs]
  {:version            (long (or ver 0))
   :tenant_summary     summary
   :budget_alerts      (pairs->sorted-map ba-pairs)
   :restructure_alerts (pairs->sorted-map ra-pairs)
   :root_intelligence  root-intel})

;; Shared dataflow fragment expanded into both stream and microbatch topologies.
;; Uses loop<- (never ops/explode) so every step executes strictly sequentially and
;; $$version increments EXACTLY once per unique event.
(defmacro workforce-step
  [ev seen emps reqs budgets scens subtrees mcnts mspans ralerts intel balerts summary version]
  (let [s (fn [sym] (symbol (name sym)))]
    (clojure.walk/postwalk
     (fn [x]
       (if (and (symbol? x) (clojure.string/starts-with? (name x) "*"))
         (s x)
         x))
     `(<<if true
        (get-tenant ~ev :> *tenant)
        (get-event-id ~ev :> *event-id)
        (local-select> (keypath *tenant *event-id) ~seen :> *already)
        (<<if (nil? *already)
          (local-transform> [(keypath *tenant *event-id) (termval true)] ~seen)
          (get-eid ~ev :> *emp-id)
          (get-rid ~ev :> *req-id)
          (<<if (some? *emp-id)
            (local-select> (keypath *tenant *emp-id) ~emps :> *old-emp)
            (else>)
            (identity nil :> *old-emp))
          (<<if (some? *req-id)
            (local-select> (keypath *tenant *req-id) ~reqs :> *old-req)
            (else>)
            (identity nil :> *old-req))
          (compute-delta-plan ~ev *old-emp *old-req :> *plan)
          (get *plan :new-emp :> *new-emp)
          (<<if (some? *new-emp)
            (get-eid *new-emp :> *neid)
            (local-transform> [(keypath *tenant *neid) (termval *new-emp)] ~emps))
          (get *plan :new-req :> *new-req)
          (<<if (some? *new-req)
            (get-rid *new-req :> *nrid)
            (local-transform> [(keypath *tenant *nrid) (termval *new-req)] ~reqs))
          (get *plan :new-budget :> *new-budget)
          (<<if (some? *new-budget)
            (get-unit-id *new-budget :> *nbuid)
            (local-transform> [(keypath *tenant *nbuid) (termval *new-budget)] ~budgets))
          (get *plan :new-scenario :> *new-scen)
          (<<if (some? *new-scen)
            (get-scen-id *new-scen :> *nsid)
            (local-transform> [(keypath *tenant *nsid) (termval *new-scen)] ~scens))
          (get *plan :anc-entries :> *anc-init)
          (loop<- [*anc-xs *anc-init :> *anc-done]
            (<<if (seq *anc-xs)
              (first *anc-xs :> [*anc-id *delta])
              (rollup-term-fn *delta :> *rtfn)
              (local-transform> [(keypath *tenant *anc-id) (term *rtfn)] ~subtrees)
              (rest *anc-xs :> *anc-rest)
              (continue> *anc-rest)
              (else>)
              (:> true)))
          (get *plan :mgr-entries :> *mgr-init)
          (loop<- [*mgr-xs *mgr-init :> *mgr-done]
            (<<if (seq *mgr-xs)
              (first *mgr-xs :> [*mid *mdelta])
              (<<if (not (zero? *mdelta))
                (count-term-fn *mdelta :> *ctfn)
                (local-transform> [(keypath *tenant *mid) (term *ctfn)] ~mcnts))
              (local-select> (keypath *tenant *mid) ~mcnts :> *mcnt)
              (local-select> (keypath *tenant *mid) ~emps :> *memp)
              (eval-mgr-state *mid *memp *mcnt :> *meval)
              (get *meval :span :> *mspan)
              (get *meval :alert :> *malert)
              (<<if (some? *mspan)
                (local-transform> [(keypath *tenant *mid) (termval *mspan)] ~mspans)
                (else>)
                (local-transform> [(keypath *tenant *mid) NONE>] ~mspans))
              (<<if (some? *malert)
                (local-transform> [(keypath *tenant *mid) (termval *malert)] ~ralerts)
                (else>)
                (local-transform> [(keypath *tenant *mid) NONE>] ~ralerts))
              (rest *mgr-xs :> *mgr-rest)
              (continue> *mgr-rest)
              (else>)
              (:> true)))
          (local-select> (subselect (keypath *tenant) ALL) ~scens :> *scen-pairs)
          (pairs->map *scen-pairs :> *raw-scens)
          (merge-scens *raw-scens :> *tenant-scens)
          (local-select> (keypath *tenant) ~version :> *cur-ver)
          (<<if (nil? *cur-ver)
            (identity m/all-unit-ids :> *u-init)
            (else>)
            (get *plan :affected-units :> *u-init))
          (loop<- [*u-xs *u-init :> *u-done]
            (<<if (seq *u-xs)
              (first *u-xs :> *uid)
              (local-select> (keypath *tenant *uid) ~subtrees :> *sub)
              (local-select> (keypath *tenant *uid) ~budgets :> *bud)
              (eval-unit-intel *uid *sub *bud *tenant-scens :> *ueval)
              (get *ueval :intel :> *uintel)
              (get *ueval :alert :> *ualert)
              (local-transform> [(keypath *tenant *uid) (termval *uintel)] ~intel)
              (<<if (some? *ualert)
                (local-transform> [(keypath *tenant *uid) (termval *ualert)] ~balerts)
                (else>)
                (local-transform> [(keypath *tenant *uid) NONE>] ~balerts))
              (rest *u-xs :> *u-rest)
              (continue> *u-rest)
              (else>)
              (:> true)))
          (local-select> (subselect (keypath *tenant) ALL) ~intel :> *all-intel-pairs)
          (local-select> (subselect (keypath *tenant) ALL) ~balerts :> *all-ba-pairs)
          (local-select> (subselect (keypath *tenant) ALL) ~ralerts :> *all-ra-pairs)
          (pairs->map *all-intel-pairs :> *all-intel)
          (count *all-ba-pairs :> *ba-cnt)
          (count *all-ra-pairs :> *ra-cnt)
          (build-summary *all-intel *ba-cnt *ra-cnt :> *new-sum)
          (local-transform> [(keypath *tenant) (termval *new-sum)] ~summary)
          (local-transform> [(keypath *tenant) (term inc-long)] ~version))))))

(defmodule WorkforceModule [setup topologies]
  (declare-depot setup *events (hash-by :tenant))
  (declare-depot setup *mb_events (hash-by :tenant))

  ;; 1. Stream topology: strict (:ack) or async (:append-ack)
  (let [s (stream-topology topologies "workforce")]
    (declare-pstate s $$s_seen     {String (map-schema String Boolean {:subindex? true})})
    (declare-pstate s $$s_emps     {String (map-schema String Object {:subindex? true})})
    (declare-pstate s $$s_reqs     {String (map-schema String Object {:subindex? true})})
    (declare-pstate s $$s_budgets  {String (map-schema String Object {:subindex? true})})
    (declare-pstate s $$s_scens    {String (map-schema String Object {:subindex? true})})
    (declare-pstate s $$s_subtrees {String (map-schema String Object {:subindex? true})})
    (declare-pstate s $$s_mcnts    {String (map-schema String Long   {:subindex? true})})
    (declare-pstate s $$s_mspans   {String (map-schema String Object {:subindex? true})})
    (declare-pstate s $$s_ralerts  {String (map-schema String Object {:subindex? true})})
    (declare-pstate s $$s_intel    {String (map-schema String Object {:subindex? true})})
    (declare-pstate s $$s_balerts  {String (map-schema String Object {:subindex? true})})
    (declare-pstate s $$s_summary  {String Object})
    (declare-pstate s $$s_version  {String Long})

    (<<sources s
      (source> *events :> *ev)
      (workforce-step *ev $$s_seen $$s_emps $$s_reqs $$s_budgets $$s_scens $$s_subtrees
                      $$s_mcnts $$s_mspans $$s_ralerts $$s_intel $$s_balerts $$s_summary $$s_version)))

  ;; Co-located query topologies for stream PStates
  (<<query-topology topologies "stream-dashboard" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$s_version :> *ver)
    (local-select> (keypath *tenant) $$s_summary :> *sum)
    (local-select> (keypath *tenant "u-root") $$s_intel :> *root)
    (local-select> (subselect (keypath *tenant) ALL) $$s_balerts :> *ba)
    (local-select> (subselect (keypath *tenant) ALL) $$s_ralerts :> *ra)
    (make-dashboard *ver *sum *root *ba *ra :> *res)
    (|origin))

  (<<query-topology topologies "stream-snapshot" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$s_version :> *ver)
    (local-select> (keypath *tenant) $$s_summary :> *sum)
    (local-select> (subselect (keypath *tenant) ALL) $$s_intel :> *intel)
    (local-select> (subselect (keypath *tenant) ALL) $$s_balerts :> *ba)
    (local-select> (subselect (keypath *tenant) ALL) $$s_mspans :> *sp)
    (local-select> (subselect (keypath *tenant) ALL) $$s_ralerts :> *ra)
    (make-snapshot *ver *sum *intel *ba *sp *ra :> *res)
    (|origin))

  ;; 2. Microbatch topology: fault-tolerant microbatch processing
  (let [mb (microbatch-topology topologies "workforce-mb")]
    (declare-pstate mb $$m_seen     {String (map-schema String Boolean {:subindex? true})})
    (declare-pstate mb $$m_emps     {String (map-schema String Object {:subindex? true})})
    (declare-pstate mb $$m_reqs     {String (map-schema String Object {:subindex? true})})
    (declare-pstate mb $$m_budgets  {String (map-schema String Object {:subindex? true})})
    (declare-pstate mb $$m_scens    {String (map-schema String Object {:subindex? true})})
    (declare-pstate mb $$m_subtrees {String (map-schema String Object {:subindex? true})})
    (declare-pstate mb $$m_mcnts    {String (map-schema String Long   {:subindex? true})})
    (declare-pstate mb $$m_mspans   {String (map-schema String Object {:subindex? true})})
    (declare-pstate mb $$m_ralerts  {String (map-schema String Object {:subindex? true})})
    (declare-pstate mb $$m_intel    {String (map-schema String Object {:subindex? true})})
    (declare-pstate mb $$m_balerts  {String (map-schema String Object {:subindex? true})})
    (declare-pstate mb $$m_summary  {String Object})
    (declare-pstate mb $$m_version  {String Long})

    (<<sources mb
      (source> *mb_events :> %microbatch)
      (%microbatch :> *ev)
      (workforce-step *ev $$m_seen $$m_emps $$m_reqs $$m_budgets $$m_scens $$m_subtrees
                      $$m_mcnts $$m_mspans $$m_ralerts $$m_intel $$m_balerts $$m_summary $$m_version)))

  ;; Co-located query topologies for microbatch PStates
  (<<query-topology topologies "mb-dashboard" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$m_version :> *ver)
    (local-select> (keypath *tenant) $$m_summary :> *sum)
    (local-select> (keypath *tenant "u-root") $$m_intel :> *root)
    (local-select> (subselect (keypath *tenant) ALL) $$m_balerts :> *ba)
    (local-select> (subselect (keypath *tenant) ALL) $$m_ralerts :> *ra)
    (make-dashboard *ver *sum *root *ba *ra :> *res)
    (|origin))

  (<<query-topology topologies "mb-snapshot" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$m_version :> *ver)
    (local-select> (keypath *tenant) $$m_summary :> *sum)
    (local-select> (subselect (keypath *tenant) ALL) $$m_intel :> *intel)
    (local-select> (subselect (keypath *tenant) ALL) $$m_balerts :> *ba)
    (local-select> (subselect (keypath *tenant) ALL) $$m_mspans :> *sp)
    (local-select> (subselect (keypath *tenant) ALL) $$m_ralerts :> *ra)
    (make-snapshot *ver *sum *intel *ba *sp *ra :> *res)
    (|origin)))
