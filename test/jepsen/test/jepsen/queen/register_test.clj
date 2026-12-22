(ns jepsen.queen.register-test
  "How many operations of unknown outcome one key of W3 can leave to its
  checker. No cluster."
  (:require [clojure.test :refer :all]
            [jepsen [generator :as gen]
                    [independent :as independent]]
            [jepsen.generator.test :as gt]
            [jepsen.queen.workload.register :as register]))

(def threads
  "Clients on one key at a time, as the workload runs them."
  5)

(defn ops-of-one-key
  "The invocations of W3's first key, in a test whose every operation ends as
  `outcome`."
  [outcome]
  (let [gen (gen/clients (:generator (register/register-workload {})))]
    (->> (gt/invocations
           (gt/simulate (gt/n+nemesis-context threads)
                        (gen/limit 1000 gen)
                        (fn [_ctx op]
                          (-> op
                              (assoc :type outcome)
                              (update :time + gt/perfect-latency)))))
         (group-by (comp first :value))
         (sort-by key)
         first
         val)))

(deftest a-key-leaves-few-operations-open
  (testing "when nothing fails, a key gets all its operations"
    (is (= 200 (count (ops-of-one-key :ok)))))
  (testing "when every client crashes, the key ends with its clients"
    ; The last clients of a key may each have one more open.
    (let [ops (ops-of-one-key :info)]
      (is (<= (count (set (map :process ops))) register/clients-per-key))
      (is (<= (count ops) register/clients-per-key)))))
