(ns chart.module
  (:require [com.rpl.rama :refer :all]
            [com.rpl.rama.path :refer :all]))

(defmodule Chart [setup topologies]
  (declare-depot setup *pages (hash-by :org))
  (let [s (stream-topology topologies "index")]
    (declare-pstate s $$levels {String (map-schema Long Object {:subindex? true})})
    (<<sources s
      (source> *pages :> *page)
      (get *page :org :> *org)
      (get *page :key :> *key)
      (local-transform> [(keypath *org *key) (termval *page)] $$levels))))
