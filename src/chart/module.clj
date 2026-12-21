(ns chart.module
  (:require [com.rpl.rama :refer :all]
            [chart.rollup :as roll]
            [com.rpl.rama.ops :as ops]
            [com.rpl.rama.path :refer :all]))

(defmodule Chart [setup topologies]
  (declare-depot setup *pages (hash-by :org))
  (declare-depot setup *finance (hash-by :org))
  (let [s (stream-topology topologies "index")]
    (declare-pstate s $$levels {String (map-schema Long Object {:subindex? true})})
    (<<sources s
      (source> *pages :> *page)
      (get *page :org :> *org)
      (get *page :key :> *key)
      (local-transform> [(keypath *org *key) (termval *page)] $$levels)))
  (let [s (stream-topology topologies "finance")]
    (declare-pstate s $$facts {String (map-schema Long Object {:subindex? true})})
    (declare-pstate s $$buckets {String (map-schema Long Object {:subindex? true})})
    (<<sources s
      (source> *finance :> *page)
      (get *page :org :> *org)
      (get *page :key :> *key)
      (local-select> (keypath *org *key) $$facts :> *old)
      (local-transform> [(keypath *org *key) (termval *page)] $$facts)
      (roll/changes *old *page :> *changes)
      (ops/explode *changes :> [*id *delta])
      (local-transform> [(keypath *org *id) (term (partial roll/merge-change *delta))] $$buckets)))
  (<<query-topology topologies "runtime" [*org *limit :> *answer]
    (|hash *org)
    (local-select> (subselect (keypath *org) MAP-VALS) $$facts :> *pages)
    (roll/runtime *pages *limit :> *answer)
    (|origin))
  (<<query-topology topologies "projected" [*org *limit :> *answer]
    (|hash *org)
    (local-select> [(keypath *org) (sorted-map-range 0 *limit)] $$buckets :> *answer)
    (|origin)))
