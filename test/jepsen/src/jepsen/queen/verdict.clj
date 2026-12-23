(ns jepsen.queen.verdict
  "Composes checkers so that each one ends in a verdict: :valid? is true, false
  or :unknown.

  jepsen.checker/compose throws when one of its checkers answers anything
  else, and the exception takes the place of the whole result. Until
  2026-12-23 one checker that answered nil hid what all the others had found
  (mv-home-dlq-move, whose final reads never ran). An Error in a checker (out
  of memory, a stack too deep) did the same: jepsen.checker/check-safe
  catches exceptions only."
  (:require [clojure.datafy :refer [datafy]]
            [clojure.tools.logging :refer [warn]]
            [jepsen.checker :as checker]))

(defn with-verdict
  "Checker `c`, named `k` in its composition. Its answer is kept as it is when
  it has a verdict. Else it counts as :unknown: with the :error it ended in,
  or with what is wrong with its answer under :no-verdict."
  [k c]
  (reify checker/Checker
    (check [this test history opts]
      (let [r (try (checker/check c test history opts)
                   (catch Throwable t
                     (warn t "The checker" k "ended in an error, it counts as unknown")
                     {:valid? :unknown, :error (datafy t)}))]
        (if (contains? checker/valid-priorities (:valid? r))
          r
          (let [why (str "its :valid? is " (pr-str (:valid? r))
                         ", not true, false or :unknown")]
            (warn "The checker" k "gave no verdict, it counts as unknown:" why)
            (assoc (if (map? r) r {:answer r})
                   :valid? :unknown, :no-verdict why)))))))

(defn compose
  "jepsen.checker/compose, every checker with a verdict: `checkers` maps names
  to checkers, the result maps the same names to their answers."
  [checkers]
  (checker/compose (into {} (map (fn [[k c]] [k (with-verdict k c)])) checkers)))
