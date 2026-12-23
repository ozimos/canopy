(ns mb.module
  "Isolated single-topology Rama 1.10.0 modules for the microbatch experiment.
   Each module contains EXACTLY ONE processing topology so unused topologies'
   RocksDB instances do not confound latency, compaction, or memory measurements:
     - mb.module/Mb13P      : microbatch-topology, 13 subindexed PStates (reuses cc.module/workforce-step)
     - mb.module/MbCons     : microbatch-topology, 2 PStates ($$c_seen + $$c_state composite tenant map)
     - mb.module/Stream13P  : stream-topology, 13 subindexed PStates (reuses cc.module/workforce-step)
     - mb.module/StreamCons : stream-topology, 2 PStates ($$c_seen + $$c_state composite tenant map)
   Every module exposes co-located query topologies:
     - dashboard    [tenant :> map]
     - snapshot     [tenant :> map]
     - applied-ids  [tenant event-ids :> vector-of-applied-ids]  (independent event_id coverage)"
  (:require [com.rpl.rama :refer :all]
            [com.rpl.rama.path :refer :all]
            [cc.model :as m]
            [cc.module :as cmod]))

(defn- get-tenant [ev] (:tenant ev))
(defn- get-event-id [ev] (:event_id ev))
(defn- get-eid [ev] (:employee_id ev))
(defn- get-rid [ev] (:request_id ev))
(defn- get-unit-id [x] (:unit_id x))
(defn- get-scen-id [x] (:scenario_id x))
(defn- inc-long [v] (inc (long (or v 0))))
(defn- merge-scens [existing] (merge m/default-scenarios (into {} (or existing {}))))
(defn- pairs->map [pairs] (reduce (fn [acc [k v]] (assoc acc k v)) {} (or pairs [])))

(defmacro workforce-13p-step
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
          (cmod/compute-delta-plan ~ev *old-emp *old-req :> *plan)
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
              (cmod/rollup-term-fn *delta :> *rtfn)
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
                (cmod/count-term-fn *mdelta :> *ctfn)
                (local-transform> [(keypath *tenant *mid) (term *ctfn)] ~mcnts))
              (local-select> (keypath *tenant *mid) ~mcnts :> *mcnt)
              (local-select> (keypath *tenant *mid) ~emps :> *memp)
              (cmod/eval-mgr-state *mid *memp *mcnt :> *meval)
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
              (cmod/eval-unit-intel *uid *sub *bud *tenant-scens :> *ueval)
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
          (cmod/build-summary *all-intel *ba-cnt *ra-cnt :> *new-sum)
          (local-transform> [(keypath *tenant) (termval *new-sum)] ~summary)
          (local-transform> [(keypath *tenant) (term inc-long)] ~version))))))

(defn- cons-apply-ev [cur-state ev]
  (m/transition-event (or cur-state (m/empty-tenant-state)) ev))

(defn- cons-dashboard [st]
  (let [s (or st (m/empty-tenant-state))]
    {:version            (long (:version s))
     :tenant_summary     (:tenant_summary s)
     :budget_alerts      (into (sorted-map) (:budget_alerts s))
     :restructure_alerts (into (sorted-map) (:restructure_alerts s))
     :root_intelligence  (get-in s [:unit_intelligence "u-root"])}))

(defn- cons-snapshot [st]
  (m/comparable-snapshot (or st (m/empty-tenant-state))))

(defn- cons-snapshot-or-nil [st]
  (if (nil? st)
    {:version            0
     :tenant_summary     nil
     :unit_intelligence  (sorted-map)
     :budget_alerts      (sorted-map)
     :manager_spans      (sorted-map)
     :restructure_alerts (sorted-map)}
    (m/comparable-snapshot st)))

(defn- cons-dashboard-or-nil [st]
  (if (nil? st)
    {:version            0
     :tenant_summary     nil
     :budget_alerts      (sorted-map)
     :restructure_alerts (sorted-map)
     :root_intelligence  nil}
    (cons-dashboard st)))

(defn- pairs->sorted-map [pairs]
  (reduce (fn [acc [k v]] (assoc acc k v)) (sorted-map) (or pairs [])))

(defn- make-13p-dashboard [ver summary root-intel ba-pairs ra-pairs]
  {:version            (long (or ver 0))
   :tenant_summary     summary
   :budget_alerts      (pairs->sorted-map ba-pairs)
   :restructure_alerts (pairs->sorted-map ra-pairs)
   :root_intelligence  root-intel})

(defn- make-13p-snapshot [ver summary intel-pairs ba-pairs sp-pairs ra-pairs]
  {:version            (long (or ver 0))
   :tenant_summary     summary
   :unit_intelligence  (pairs->sorted-map intel-pairs)
   :budget_alerts      (pairs->sorted-map ba-pairs)
   :manager_spans      (pairs->sorted-map sp-pairs)
   :restructure_alerts (pairs->sorted-map ra-pairs)})

(defn- filter-applied-ids [seen-map candidate-ids]
  (if (or (nil? seen-map) (empty? candidate-ids))
    []
    (let [s (into {} seen-map)]
      (vec (filter #(true? (get s %)) candidate-ids)))))

(defn- check-ids-step [seen-var tenant candidate-ids]
  ;; Note: expanded directly inside query topologies below
  nil)

(defmacro emit-applied-ids-query
  [seen]
  (let [s (fn [sym] (symbol (name sym)))]
    (clojure.walk/postwalk
     (fn [x]
       (if (and (symbol? x) (clojure.string/starts-with? (name x) "*"))
         (s x)
         x))
     `(<<query-topology ~'topologies "applied-ids" [*tenant *event-ids :> *applied]
        (|hash *tenant)
        (loop<- [*xs *event-ids
                 *acc []
                 :> *res]
          (<<if (seq *xs)
            (first *xs :> *eid)
            (local-select> (keypath *tenant *eid) ~seen :> *hit)
            (rest *xs :> *xs-rest)
            (<<if (true? *hit)
              (continue> *xs-rest (conj *acc *eid))
              (else>)
              (continue> *xs-rest *acc))
            (else>)
            (:> *acc)))
        (identity *res :> *applied)
        (|origin)))))

;; 1. Microbatch, 13 subindexed PStates (original normalized layout)
(defmodule Mb13P [setup topologies]
  (declare-depot setup *events (hash-by :tenant))
  (let [mb (microbatch-topology topologies "workforce-mb")]
    (declare-pstate mb $$m_seen     {String (map-schema String Boolean {:subindex? true})})
    (declare-pstate mb $$m_emps     {String (map-schema String Object  {:subindex? true})})
    (declare-pstate mb $$m_reqs     {String (map-schema String Object  {:subindex? true})})
    (declare-pstate mb $$m_budgets  {String (map-schema String Object  {:subindex? true})})
    (declare-pstate mb $$m_scens    {String (map-schema String Object  {:subindex? true})})
    (declare-pstate mb $$m_subtrees {String (map-schema String Object  {:subindex? true})})
    (declare-pstate mb $$m_mcnts    {String (map-schema String Long    {:subindex? true})})
    (declare-pstate mb $$m_mspans   {String (map-schema String Object  {:subindex? true})})
    (declare-pstate mb $$m_ralerts  {String (map-schema String Object  {:subindex? true})})
    (declare-pstate mb $$m_intel    {String (map-schema String Object  {:subindex? true})})
    (declare-pstate mb $$m_balerts  {String (map-schema String Object  {:subindex? true})})
    (declare-pstate mb $$m_summary  {String Object})
    (declare-pstate mb $$m_version  {String Long})
    (<<sources mb
      (source> *events :> %microbatch)
      (%microbatch :> *ev)
      (workforce-13p-step *ev $$m_seen $$m_emps $$m_reqs $$m_budgets $$m_scens $$m_subtrees
                          $$m_mcnts $$m_mspans $$m_ralerts $$m_intel $$m_balerts $$m_summary $$m_version)))
  (<<query-topology topologies "dashboard" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$m_version :> *ver)
    (local-select> (keypath *tenant) $$m_summary :> *sum)
    (local-select> (keypath *tenant "u-root") $$m_intel :> *root)
    (local-select> (subselect (keypath *tenant) ALL) $$m_balerts :> *ba)
    (local-select> (subselect (keypath *tenant) ALL) $$m_ralerts :> *ra)
    (make-13p-dashboard *ver *sum *root *ba *ra :> *res)
    (|origin))
  (<<query-topology topologies "snapshot" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$m_version :> *ver)
    (local-select> (keypath *tenant) $$m_summary :> *sum)
    (local-select> (subselect (keypath *tenant) ALL) $$m_intel :> *intel)
    (local-select> (subselect (keypath *tenant) ALL) $$m_balerts :> *ba)
    (local-select> (subselect (keypath *tenant) ALL) $$m_mspans :> *sp)
    (local-select> (subselect (keypath *tenant) ALL) $$m_ralerts :> *ra)
    (make-13p-snapshot *ver *sum *intel *ba *sp *ra :> *res)
    (|origin))
  (emit-applied-ids-query $$m_seen))

;; 2. Microbatch, consolidated 2-PState layout ($$c_seen + $$c_state)
(defmodule MbCons [setup topologies]
  (declare-depot setup *events (hash-by :tenant))
  (let [mb (microbatch-topology topologies "workforce-mb")]
    (declare-pstate mb $$c_seen  {String (map-schema String Boolean {:subindex? true})})
    (declare-pstate mb $$c_state {String Object})
    (<<sources mb
      (source> *events :> %microbatch)
      (%microbatch :> *ev)
      (get-tenant *ev :> *tenant)
      (get-event-id *ev :> *event-id)
      (local-select> (keypath *tenant *event-id) $$c_seen :> *already)
      (<<if (nil? *already)
        (local-transform> [(keypath *tenant *event-id) (termval true)] $$c_seen)
        (local-select> (keypath *tenant) $$c_state :> *cur)
        (cons-apply-ev *cur *ev :> *nxt)
        (local-transform> [(keypath *tenant) (termval *nxt)] $$c_state))))
  (<<query-topology topologies "dashboard" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$c_state :> *st)
    (cons-dashboard-or-nil *st :> *res)
    (|origin))
  (<<query-topology topologies "snapshot" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$c_state :> *st)
    (cons-snapshot-or-nil *st :> *res)
    (|origin))
  (emit-applied-ids-query $$c_seen))

;; 3. Stream, 13 subindexed PStates (control)
(defmodule Stream13P [setup topologies]
  (declare-depot setup *events (hash-by :tenant))
  (let [s (stream-topology topologies "workforce")]
    (declare-pstate s $$s_seen     {String (map-schema String Boolean {:subindex? true})})
    (declare-pstate s $$s_emps     {String (map-schema String Object  {:subindex? true})})
    (declare-pstate s $$s_reqs     {String (map-schema String Object  {:subindex? true})})
    (declare-pstate s $$s_budgets  {String (map-schema String Object  {:subindex? true})})
    (declare-pstate s $$s_scens    {String (map-schema String Object  {:subindex? true})})
    (declare-pstate s $$s_subtrees {String (map-schema String Object  {:subindex? true})})
    (declare-pstate s $$s_mcnts    {String (map-schema String Long    {:subindex? true})})
    (declare-pstate s $$s_mspans   {String (map-schema String Object  {:subindex? true})})
    (declare-pstate s $$s_ralerts  {String (map-schema String Object  {:subindex? true})})
    (declare-pstate s $$s_intel    {String (map-schema String Object  {:subindex? true})})
    (declare-pstate s $$s_balerts  {String (map-schema String Object  {:subindex? true})})
    (declare-pstate s $$s_summary  {String Object})
    (declare-pstate s $$s_version  {String Long})
    (<<sources s
      (source> *events :> *ev)
      (workforce-13p-step *ev $$s_seen $$s_emps $$s_reqs $$s_budgets $$s_scens $$s_subtrees
                          $$s_mcnts $$s_mspans $$s_ralerts $$s_intel $$s_balerts $$s_summary $$s_version)))
  (<<query-topology topologies "dashboard" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$s_version :> *ver)
    (local-select> (keypath *tenant) $$s_summary :> *sum)
    (local-select> (keypath *tenant "u-root") $$s_intel :> *root)
    (local-select> (subselect (keypath *tenant) ALL) $$s_balerts :> *ba)
    (local-select> (subselect (keypath *tenant) ALL) $$s_ralerts :> *ra)
    (make-13p-dashboard *ver *sum *root *ba *ra :> *res)
    (|origin))
  (<<query-topology topologies "snapshot" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$s_version :> *ver)
    (local-select> (keypath *tenant) $$s_summary :> *sum)
    (local-select> (subselect (keypath *tenant) ALL) $$s_intel :> *intel)
    (local-select> (subselect (keypath *tenant) ALL) $$s_balerts :> *ba)
    (local-select> (subselect (keypath *tenant) ALL) $$s_mspans :> *sp)
    (local-select> (subselect (keypath *tenant) ALL) $$s_ralerts :> *ra)
    (make-13p-snapshot *ver *sum *intel *ba *sp *ra :> *res)
    (|origin))
  (emit-applied-ids-query $$s_seen))

;; 4. Stream, consolidated 2-PState layout (control)
(defmodule StreamCons [setup topologies]
  (declare-depot setup *events (hash-by :tenant))
  (let [s (stream-topology topologies "workforce")]
    (declare-pstate s $$c_seen  {String (map-schema String Boolean {:subindex? true})})
    (declare-pstate s $$c_state {String Object})
    (<<sources s
      (source> *events :> *ev)
      (get-tenant *ev :> *tenant)
      (get-event-id *ev :> *event-id)
      (local-select> (keypath *tenant *event-id) $$c_seen :> *already)
      (<<if (nil? *already)
        (local-transform> [(keypath *tenant *event-id) (termval true)] $$c_seen)
        (local-select> (keypath *tenant) $$c_state :> *cur)
        (cons-apply-ev *cur *ev :> *nxt)
        (local-transform> [(keypath *tenant) (termval *nxt)] $$c_state))))
  (<<query-topology topologies "dashboard" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$c_state :> *st)
    (cons-dashboard-or-nil *st :> *res)
    (|origin))
  (<<query-topology topologies "snapshot" [*tenant :> *res]
    (|hash *tenant)
    (local-select> (keypath *tenant) $$c_state :> *st)
    (cons-snapshot-or-nil *st :> *res)
    (|origin))
  (emit-applied-ids-query $$c_seen))
