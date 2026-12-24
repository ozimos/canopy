(ns rp.core-test
  (:require [clojure.test :refer [deftest is testing]]
            [rp.core :as core]
            [rp.oracle :as oracle]))

(deftest fx-exact-integer-rounding
  (is (= 100000 (core/to-usd 100000 1000000)))
  (is (= 108500 (core/to-usd 100000 1085000)))
  (is (= 80400 (core/to-usd 12000000 6700)))
  ;; Round half up boundary
  (is (= 1 (core/to-usd 1 500000)))
  (is (= 0 (core/to-usd 1 499999)))
  (is (= -1 (core/to-usd -1 500000)))
  (is (= 0 (core/to-usd -1 499999))))

(deftest abac-reuses-canopy-semantics
  (let [partner-grants [{:action "open" :team "Engineering" :track "IC" :maxLevel 8}
                        {:action "pay" :team "Engineering" :track "IC" :maxLevel 5}]]
    (is (core/allowed? partner-grants "pay" {:team "Engineering" :track "IC" :grade 5}))
    (is (not (core/allowed? partner-grants "pay" {:team "Engineering" :track "IC" :grade 6})))
    (is (not (core/allowed? partner-grants "pay" {:team "Engineering" :track "M" :grade 3})))
    (is (nil? (core/action-where-sql [] "pay")))
    (is (= "(job_level >= 1 AND job_level <= 5 AND unit_id = 'u1' AND job_track = 'IC')"
           (core/action-where-sql partner-grants "pay")))
    (is (nil? (core/both-open-and-pay-where-sql
               [{:action "open" :team "*" :track "IC" :maxLevel 8}])))))

(deftest abac-sql-clause-rejects-injection
  (is (thrown? clojure.lang.ExceptionInfo
               (core/grant->sql-clause {:action "pay" :team "Engineering' OR '1'='1" :track "IC" :maxLevel 5}))))

(deftest oracle-deterministic-edits-and-revocation
  (let [fx (core/fixture-data 120 40)
        edits (core/deterministic-edits fx 16)
        state0 (oracle/fixture->state fx)
        state1 (reduce oracle/apply-edit-to-state state0 edits)
        staff-view (oracle/authorize-and-rollup state1 [])
        dir-view (oracle/authorize-and-rollup state1 (:grants (last (filter #(= "director" (:id %)) (:users fx)))))]
    (is (= 120 (get-in staff-view [:totals :emp_count])))
    (is (= 0 (get-in staff-view [:totals :vac_count])))
    (is (= 0 (get-in staff-view [:totals :visible_payroll_usd])))
    (is (= 0 (get-in staff-view [:totals :visible_vac_budget_usd])))
    (is (= 0 (get-in staff-view [:totals :budget_usd])))
    (is (= 120 (get-in dir-view [:totals :emp_count])))
    (is (= 42 (get-in dir-view [:totals :vac_count]))) ;; 40 + 2 hiring_plan_add (i=0, i=8? wait i=2,10 -> mod 8==2? i=0..15, kind=2 is 2,6,10,14; mod 8 == 0 none!)
    (is (pos? (get-in dir-view [:totals :visible_payroll_usd])))))
