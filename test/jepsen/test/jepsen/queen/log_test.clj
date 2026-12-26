(ns jepsen.queen.log-test
  "W1 (Queen as a log): what a poll makes of the broker's answer to a fetch.
  No cluster."
  (:require [clojure.test :refer :all]
            [jepsen.queen.http :as qh]
            [jepsen.queen.workload.log :as log]))

(def ^:private a-test
  {:queue-names ["q0" "q1"], :client-timeout-ms 5000})

(defn- entry
  "The answer's entry of key k: records at `offsets`, below the high
  watermark h."
  [k offsets h]
  {:queue         (log/queue-name a-test k)
   :partition     (log/partition-name k)
   :highWatermark h
   :records       (mapv (fn [o] {:offset o, :payload o, :transactionId (log/txn-id k o)})
                        offsets)})

(defn- holes-of
  "The keys a poll from offset 0 calls a hole, when the broker answers
  `entries` after `ms`."
  [ms entries]
  (let [positions (into (sorted-map) (map (fn [k] [k 0])) (range (count entries)))]
    (with-redefs [qh/request! (fn [& _]
                                (Thread/sleep (long ms))
                                {:status 200, :body {:entries entries}})]
      (->> (#'log/poll! {:base ""} a-test positions 0)
           :anomalies
           (filter #(= :empty-below-hwm (:type %)))
           (map :key)
           set))))

(deftest a-partition-the-fetch-did-not-get-to-is-no-hole
  ; The broker reads for 500 ms once it has a record to answer, and answers the
  ; partitions it did not get to with their high watermark only. Three of the
  ; 366 tests of 2026-12-26, each on a slow disk, were called invalid for it:
  ; 60 answers, 826 ms and longer, every partition read by the polls after them.
  (testing "a slow answer: the partitions after the last one that was read"
    (is (= #{} (holes-of 510 [(entry 0 [0 1] 2) (entry 1 [0] 1)
                              (entry 2 [] 4) (entry 3 [] 1)]))))
  (testing "a quick answer read every partition"
    (is (= #{2 3} (holes-of 0 [(entry 0 [0 1] 2) (entry 1 [0] 1)
                               (entry 2 [] 4) (entry 3 [] 1)]))))
  (testing "a slow answer that went on after it: key 0's queue is read up to key 2,
            and nothing was read before key 1"
    (is (= #{0 1} (holes-of 510 [(entry 0 [] 2) (entry 1 [] 1)
                                 (entry 2 [0 1] 4) (entry 3 [] 1)]))))
  (testing "a slow answer that left out one partition in the middle"
    (is (= #{2} (holes-of 510 [(entry 0 [0 1] 2) (entry 1 [0] 1) (entry 2 [] 4)
                               (entry 3 [] 1) (entry 4 [0] 1)]))))
  (testing "a slow answer without a record: the broker reads on until it has one"
    (is (= #{0 1} (holes-of 510 [(entry 0 [] 2) (entry 1 [] 1)]))))
  (testing "a partition read to its end"
    (is (= #{} (holes-of 0 [(entry 0 [0 1] 2) (entry 1 [] 0)])))))
