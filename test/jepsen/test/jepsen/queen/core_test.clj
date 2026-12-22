(ns jepsen.queen.core-test
  "When a test's final polls start. No cluster."
  (:require [clojure.test :refer :all]
            [jepsen.generator :as gen]
            [jepsen.generator.test :as gt]
            [jepsen.queen [core :as core]
                          [http :as qh]]))

(defn polls-after
  "Seconds from the last op of the main phase to the first final poll, in a
  simulated test of a workload with these keys: a sleep takes its time, every
  other op 10 ns."
  [workload]
  (let [ops (gt/simulate
              (core/phases {:rate 10, :time-limit 5, :recovery-time 10, :final-time-limit 120}
                           (merge {:generator       (repeat {:f :push})
                                   :final-generator (gen/each-thread (gen/once {:f :poll}))}
                                  workload)
                           {:final-generator {:type :info, :f :heal}})
              (fn [_ctx op]
                (if (= :sleep (:type op))
                  (update op :time + (long (* 1e9 (:value op))))
                  (-> op (assoc :type :ok) (update :time + gt/perfect-latency)))))
        at  (fn [f] (->> ops (filter #(= f (:f %))) (map :time)))]
    (/ (- (reduce min (at :poll)) (reduce max (at :push))) 1e9)))

(deftest the-final-polls-wait-until-nothing-can-still-commit
  (testing "a workload that needs a quiet cluster"
    (is (<= qh/settle-s (polls-after {:settle-s qh/settle-s}))))
  (testing "one that does not waits the recovery time only"
    (is (< 9.9 (polls-after {}) 11))))

(deftest every-workload-that-compares-the-nodes-settles-first
  (doseq [w [:txnelle :txnmix :reading :link :feedstream :streams :dlq]]
    (testing w
      (is (= qh/settle-s (:settle-s ((get core/workloads w) {}))))))
  (testing "failover, whose logs may end earlier on one node, but not its counters"
    (is (= qh/settle-s (:settle-s ((:failover core/workloads) {:w12-kv true}))))
    (is (nil? (:settle-s ((:failover core/workloads) {}))))))
