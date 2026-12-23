(ns jepsen.queen.dlq-test
  "W7 (dead letters): the checker on crafted histories. No cluster.

  v mod 8 says what a consumer does with v: 0 and 1 are acked `failed`, 2 is
  acked `dlq`, 4 to 7 are acked `completed`."
  (:require [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]]
            [jepsen.queen.workload.dlq :as dlq]))

(defn- at [seconds] (long (* seconds 1000000000)))

(defn enq
  "A push of v at second t, acknowledged."
  [t v]
  [{:process 0, :type :invoke, :f :enqueue, :value v, :time (at t)}
   {:process 0, :type :ok, :f :enqueue, :value v, :time (at (+ t 0.01))}])

(defn m
  "The delivery of v from offset `offset`, acked as `sent`, the ack answered
  `ack`; `error`: why it was refused."
  [v offset sent ack & [error]]
  (cond-> {:v v, :txn (str "d" v), :pid "1", :offset offset, :lease "l", :attempt 1
           :sent sent, :ack ack, :dlq-flag (and (= "dlq" sent) (= :acked ack))}
    (= :rejected ack) (assoc :ack-error (or error "invalid or expired lease"))))

(defn deq
  "A pop by process p at second t of the messages `ms`, and their ack, both
  done `took` seconds later. :drain? true is a pop of the final drain."
  [p t ms & {:keys [drain? took] :or {took 0.01}}]
  (let [op (cond-> {:process p, :f :dequeue, :value nil} drain? (assoc :drain? true))]
    [(assoc op :type :invoke, :time (at t))
     (assoc op :type :ok, :time (at (+ t took)), :msgs (vec ms))]))

(defn drained
  "The end of process p's drain from second t: 8 empty pops of a second."
  [p t]
  (for [i (range 8)] (deq p (+ t (* 1.1 i)) [] :drain? true, :took 1)))

(defn read-dlq
  "The DLQ as node `node` answers it at second t: the values vs."
  [p t node & vs]
  [{:process p, :type :invoke, :f :read-dlq, :value nil, :time (at t)}
   {:process p, :type :ok, :f :read-dlq, :time (at (+ t 0.01)), :node node
    :value   (vec vs)
    :entries (mapv (fn [v] {:v v, :txn (str "d" v), :offset 0, :pid "1", :retry 0}) vs)}])

(defn run
  [& ops]
  (checker/check (dlq/dlq-checker) {:nodes ["n1" "n2"]}
                 (h/history (vec (sort-by :time (flatten ops))))
                 {}))

(def settled
  "Three pushes that ended: 2 in the DLQ, 4 and 5 completed."
  [(enq 0 2) (enq 1 4) (enq 2 5)
   (deq 1 3 [(m 2 0 "dlq" :acked) (m 4 1 "completed" :acked) (m 5 2 "completed" :acked)])])

(deftest a-run-that-ends-well
  (let [r (run settled (drained 1 60) (read-dlq 1 80 "n1" 2) (read-dlq 2 80 "n2" 2))]
    (is (true? (:valid? r)) (pr-str r))
    (is (= [] (:not-judged r)))
    (is (= 1 (:dead-lettered r)))))

;; mv-home-dlq-move, 2026-12-23: once the tenant's home had moved, every ack of
;; a namespace left behind was refused ("no partition ..."). The final drain
;; got the same messages every 3 s until its time was up, and the DLQ was
;; never read. :valid? was nil: jepsen threw on it, and the test had no result.
(deftest a-drain-whose-every-ack-is-refused
  (doseq [error ["no partition 1" "invalid or expired lease"]]
    (testing error
      (let [again (for [i (range 5)]
                    (deq 1 (+ 60 (* 3 i)) [(m 2 0 "dlq" :rejected error)
                                           (m 4 1 "completed" :rejected error)]
                         :drain? true))
            r     (run (enq 0 2) (enq 1 4) (enq 2 5) again)]
        (is (false? (:valid? r)) (pr-str r))
        (is (= [{:v 2, :pid "1", :offset 0, :ack-error error, :times 5}
                {:v 4, :pid "1", :offset 1, :ack-error error, :times 5}]
               (:refused-for-good r)))
        (is (= {:rejected 10} (:acks r)))
        (is (= 2 (count (:not-judged r))) "neither the dead letters nor what is lost")
        (is (= [] (:lost r)) "5 waits behind them, it is not lost")
        (is (= 3 (:not-ended-count r)))))))

;; In that record every ack was refused for 21 s, then for 27 s, and taken again
;; each time, before the refusals that lasted to its end. A test that is over
;; after the first ones has no other rule to reject it.
(deftest an-ack-refused-for-a-partition-the-broker-had-just-delivered-from
  (let [r (run settled (enq 4 12)
               (deq 1 10 [(m 12 3 "completed" :rejected "no partition 1")])
               (deq 1 14 [(m 12 3 "completed" :acked)])
               (drained 1 60) (read-dlq 1 80 "n1" 2))]
    (is (false? (:valid? r)))
    (is (= 1 (:ack-no-partition-count r)))
    (is (= [12] (map :v (:ack-no-partition r))))
    (is (= [] (:refused-for-good r)) "no other rule rejects it")))

;; Until 2026-12-23 :valid? was nil in the first two of these, and in the third
;; what the drain had left in the queue counted as lost.
(deftest what-a-history-cannot-say-is-unknown
  (testing "no read of the DLQ, after a drain that ended"
    (let [r (run settled (drained 1 60))]
      (is (= :unknown (:valid? r)) (pr-str r))
      (is (= 1 (count (:not-judged r))))
      (is (= [] (:flagged-not-in-dlq r)) "the DLQ is not known to lack it")))
  (testing "no read of the DLQ, after a drain that still got messages when its time was up"
    (let [r (run settled (enq 4 12) (enq 5 13)
                 (deq 1 60 [(m 12 3 "completed" :acked)] :drain? true))]
      (is (= :unknown (:valid? r)) (pr-str r))
      (is (= 2 (count (:not-judged r))))
      (is (= [] (:lost r)))
      (is (= 1 (:not-ended-count r)))))
  (testing "a read of the DLQ, after a drain that still got messages when its time was up"
    (let [r (run settled (enq 4 12) (enq 5 13)
                 (deq 1 60 [(m 12 3 "completed" :acked)] :drain? true)
                 (read-dlq 1 80 "n1" 2))]
      (is (= :unknown (:valid? r)) (pr-str r))
      (is (= [] (:lost r)))
      (is (= 1 (:not-ended-count r))))))

(deftest a-refused-ack-can-be-right
  (testing "refused twice, then accepted"
    (let [r (run settled (enq 4 12)
                 (deq 1 60 [(m 12 3 "completed" :rejected)] :drain? true)
                 (deq 1 63 [(m 12 3 "completed" :rejected)] :drain? true)
                 (deq 1 66 [(m 12 3 "completed" :acked)] :drain? true)
                 (drained 1 67) (read-dlq 1 80 "n1" 2))]
      (is (true? (:valid? r)) (pr-str r))))
  (testing "refused after the lease had run out, however often"
    (let [r (run settled (enq 4 12)
                 (for [i (range 4)]
                   (deq 1 (+ 60 (* 5 i)) [(m 12 3 "completed" :rejected)] :drain? true, :took 4)))]
      (is (= [] (:refused-for-good r)))
      (is (= :unknown (:valid? r)) (pr-str r)))))

(deftest what-the-dlq-must-hold
  (testing "an acknowledged push that ended nowhere"
    (let [r (run settled (enq 4 12) (drained 1 60) (read-dlq 1 80 "n1" 2))]
      (is (false? (:valid? r)))
      (is (= [12] (:lost r)))))
  (testing "a message that an ack said is in the DLQ, and is not"
    (let [r (run settled (drained 1 60) (read-dlq 1 80 "n1"))]
      (is (false? (:valid? r)))
      (is (= [2] (:flagged-not-in-dlq r)))))
  (testing "a message completed and dead"
    (let [r (run settled (drained 1 60) (read-dlq 1 80 "n1" 2 4))]
      (is (false? (:valid? r)))
      (is (= [4] (:completed-and-dead r) (:normal-dead r)))))
  (testing "two nodes with two answers"
    (let [r (run settled (drained 1 60) (read-dlq 1 80 "n1" 2) (read-dlq 2 80 "n2" 2 10))]
      (is (false? (:valid? r)))
      (is (:nodes-disagree? r)))))
