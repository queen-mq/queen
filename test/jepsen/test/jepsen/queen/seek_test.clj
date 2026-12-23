(ns jepsen.queen.seek-test
  "W26 (seek to the end, seek back in time): the rules on crafted histories.
  No cluster."
  (:require [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [generator :as gen]
                    [history :as h]
                    [util :as util]]
            [jepsen.generator.context :as gctx]
            [jepsen.queen.workload.seek :as w]))

(def s 1000000000)

(defn tm [faults] {:name "seek", :start-time (util/local-time), :nodes ["n1"], :faults faults})

(defn enq [v t] [{:process 0, :type :invoke, :f :enqueue, :value v, :time t}
                 {:process 0, :type :ok, :f :enqueue, :value v, :time (+ t 1000), :partition 0, :offset v}])

(defn deq [t vs]
  [{:process 1, :type :invoke, :f :dequeue, :value nil, :time t}
   {:process 1, :type :ok, :f :dequeue, :value vs, :time (+ t 1000), :lease-s 3
    :msgs (mapv (fn [v] {:v v, :txn (str "w" v), :pid "1", :partition "w0", :offset v
                         :lease (str "l" t), :attempt 1, :ack :acked}) vs)}])

(defn refused
  "A pop at t whose every ack was refused, answered `took` later; `error` is
  why. W2's client records it as :fail, with what the pop delivered. :drain?
  true is a pop of the final drain."
  [t vs & {:keys [took drain? error] :or {took 1000, error "invalid or expired lease"}}]
  (let [op (cond-> {:process 1, :f :dequeue, :value nil} drain? (assoc :drain? true))]
    [(assoc op :type :invoke, :time t)
     (assoc op :type :fail, :value [], :time (+ t took), :lease-s 3
            :msgs (mapv (fn [v] {:v v, :txn (str "w" v), :pid "1", :partition "w0", :offset v
                                 :lease (str "l" t), :attempt 1
                                 :ack :rejected, :ack-error error}) vs))]))

(defn drain-pop
  "A pop of the final drain at t that got nothing: :ok when the queue was
  empty, :fail when the broker did not serve it."
  [t type]
  [{:process 1, :type :invoke, :f :dequeue, :value nil, :drain? true, :time t}
   {:process 1, :type type, :f :dequeue, :value [], :msgs [], :drain? true, :time (+ t 1000)}])

(defn seek-op [v t & {:keys [point type] :or {type :ok}}]
  [{:process 2, :type :invoke, :f :seek, :value v, :time t}
   {:process 2, :type type, :f :seek, :value v, :time (+ t 1000), :point point}])

;; 0 and 1 before the seek to the end (t=10 s); 2 and 3 after; the seek back
;; at t=30 s points at t=25 s: 3 (pushed at 26 s) must come again.
(def base
  [(enq 0 0) (enq 1 s)
   (seek-op :end (* 10 s))
   (enq 2 (* 12 s)) (enq 3 (* 26 s))
   (deq (* 27 s) [2 3])
   (seek-op :time (* 30 s) :point (* 25 s))])

(defn run [faults & extra] (checker/check (w/checker) (tm faults) (h/history (vec (apply concat (concat base extra)))) {}))

(deftest seek
  (testing "clean: after the seek back, 3 comes again"
    (is (:valid? (run #{} (deq (* 31 s) [3])))))
  (testing "a message older than the seek to the end, delivered after it"
    (let [r (run #{} (deq (* 15 s) [0]) (deq (* 31 s) [3]))]
      (is (= 1 (:not-skipped-count r)))))
  (testing "a message after the seek back's point never read again"
    (let [r (run #{})]
      (is (= [3] (:not-read-again r)))))
  (testing "a message pushed after the seek to the end, never delivered"
    (let [r (checker/check (w/checker) (tm #{})
                           (h/history (vec (apply concat [(enq 0 0) (seek-op :end (* 10 s)) (enq 5 (* 12 s))])))
                           {})]
      (is (= [5] (:lost-after-seek-to-end r)))))
  (testing "under clock faults the seek rules are counted, not judged"
    (is (:valid? (run #{:clock}))))
  ;; seek-pause 2026-11-14: a pop sent while the seek was in flight re-read 12267.
  (testing "a pop in flight while the seek applied brings back an acked message: read again"
    (is (:valid? (run #{} (deq (+ (* 30 s) 500) [3])))))
  (testing "a pop in flight while the seek applied, first delivery: no proof, must come again"
    (let [r (run #{} (enq 4 (+ (* 26 s) (quot s 2))) (deq (+ (* 30 s) 500) [3 4]))]
      (is (= [4] (:not-read-again r))))))

(defn check
  "The checker's answer to a history of these ops alone, in the order of their
  times."
  [faults & ops]
  (checker/check (w/checker) (tm faults) (h/history (vec (sort-by :time (flatten ops)))) {}))

(def to-end (seek-op :end (* 10 s)))
(def to-25 (seek-op :time (* 30 s) :point (* 25 s)))

;; mv-home-seek-move, 2026-12-23: the group was 39 s behind when it was sent to
;; the point 5 s back, and skipped 938 messages. They counted as lost.
(deftest the-seek-back-skips-what-the-group-had-not-read-yet
  (let [behind [to-end (enq 5 (* 12 s)) (enq 6 (* 13 s)) (enq 7 (* 27 s))]
        read-7 (deq (* 31 s) [7])]
    (testing "a backlog from before its point"
      (let [r (check #{} behind to-25 read-7)]
        (is (true? (:valid? r)) (pr-str r))
        (is (= [] (:lost-after-seek-to-end r)))
        (is (= [5 6] (:skipped-by-seek-back r)))
        (is (= 2 (:skipped-by-seek-back-count r)))))
    (testing "popped before it, and not acked"
      (let [r (check #{} behind (refused (* 29 s) [5 6]) to-25 read-7)]
        (is (true? (:valid? r)) (pr-str r))
        (is (= [5 6] (:skipped-by-seek-back r)))))
    (testing "a seek back without an answer may have applied"
      (let [r (check #{} behind (seek-op :time (* 30 s) :point (* 25 s) :type :info) read-7)]
        (is (true? (:valid? r)) (pr-str r))
        (is (= [5 6] (:skipped-by-seek-back r)))))
    (testing "with clock faults, all that was pushed before its answer"
      (let [r (check #{:clock} behind to-25)]
        (is (true? (:valid? r)) (pr-str r))
        (is (= [5 6 7] (:skipped-by-seek-back r)))))))

(deftest a-seek-back-does-not-excuse-a-lost-message
  (testing "the group had gone past it before"
    (let [r (check #{} to-end (enq 5 (* 12 s)) (enq 6 (* 13 s)) (deq (* 14 s) [6]) to-25)]
      (is (false? (:valid? r)))
      (is (= [5] (:lost-after-seek-to-end r)))
      (is (= [] (:skipped-by-seek-back r)))))
  (testing "it came after the seek back, its ack was refused, and it never came again"
    (let [r (check #{} to-end (enq 5 (* 12 s)) to-25 (refused (* 31 s) [5]))]
      (is (false? (:valid? r)))
      (is (= [5] (:lost-after-seek-to-end r)))))
  (testing "it was pushed after the point"
    (let [r (check #{} to-end (enq 5 (* 28 s)) to-25)]
      (is (false? (:valid? r)))
      (is (= [5] (:lost-after-seek-to-end r)))))
  (testing "with clock faults, it was pushed after the seek back was answered"
    (let [r (check #{:clock} to-end to-25 (enq 5 (* 31 s)))]
      (is (false? (:valid? r)))
      (is (= [5] (:lost-after-seek-to-end r))))))

;; A message whose ack was refused must come again, also when the pop's other
;; acks succeeded. Until 2026-12-23 such a pop counted as the end of all it
;; had delivered.
(deftest a-message-whose-only-ack-was-refused-has-not-ended
  (let [[sent done] (deq (* 14 s) [5 6])
        r (check #{} to-end (enq 5 (* 12 s)) (enq 6 (* 13 s))
                 [sent (assoc-in done [:msgs 0 :ack] :rejected)])]
    (is (false? (:valid? r)))
    (is (= [5] (:lost-after-seek-to-end r)))))

;; mv-home-seek-move, 2026-12-23: while the tenant's home was in the other
;; sub-cluster, every ack was refused ("no partition ..."), up to 16 times in a
;; row for one message, and no rule said so.
(deftest an-ack-refused-again-and-again
  (let [start [to-end (enq 5 (* 12 s))]
        times (fn [n from & opts]
                (for [i (range n)] (apply refused (* s (+ from (* 3 i))) [5] opts)))]
    (testing "three times in a row, then accepted"
      (let [r (check #{} start (times 3 13) (deq (* 23 s) [5]))]
        (is (false? (:valid? r)))
        (is (= [{:v 5, :partition "w0", :offset 5, :pid "1", :times 3
                 :ack-error "invalid or expired lease"}]
               (:ack-refused-in-a-row r)))
        (is (= 1 (:ack-refused-in-a-row-count r)))
        (is (= [] (:lost-after-seek-to-end r)))))
    (testing "twice, then accepted, before the seek back and after it"
      (let [r (check #{} start (times 2 13) (deq (* 19 s) [5])
                     (seek-op :time (* 20 s) :point (* 11 s))
                     (times 2 21) (deq (* 27 s) [5]))]
        (is (true? (:valid? r)) (pr-str r))
        (is (= [] (:ack-refused-in-a-row r)))))
    (testing "after the lease ran out, however often"
      (let [r (check #{} start
                     (for [i (range 4)] (refused (* s (+ 13 (* 5 i))) [5] :took (* 4 s)))
                     (deq (* 40 s) [5]))]
        (is (true? (:valid? r)) (pr-str r))))
    (testing "with clock faults, which end leases early: judged in the final drain only"
      (is (true? (:valid? (check #{:clock} start (times 3 13) (deq (* 23 s) [5])))))
      (is (false? (:valid? (check #{:clock} start (times 3 40 :drain? true))))))))

;; What those refusals said is wrong by itself: the broker had just delivered
;; the message from that partition. One is enough, with clock faults too.
(deftest an-ack-refused-for-a-partition-the-broker-had-just-delivered-from
  (doseq [faults [#{} #{:clock}]]
    (testing (str "faults " faults)
      (let [r (check faults to-end (enq 5 (* 12 s))
                     (refused (* 13 s) [5] :error "no partition 1")
                     (deq (* 17 s) [5]))]
        (is (false? (:valid? r)))
        (is (= 1 (:ack-no-partition-count r)))
        (is (= [5] (map :v (:ack-no-partition r))))
        (is (= [] (:ack-refused-in-a-row r)) "no other rule rejects it")))))

(deftest a-drain-that-did-not-reach-the-end-loses-nothing
  (let [start [to-end (enq 5 (* 12 s)) (enq 6 (* 13 s))]]
    (testing "every ack refused: 6 waits behind 5"
      (let [r (check #{} start (for [i (range 4)] (refused (* s (+ 40 (* 3 i))) [5] :drain? true)))]
        (is (false? (:valid? r)))
        (is (= [4] (map :times (:ack-refused-in-a-row r))))
        (is (= [] (:lost-after-seek-to-end r)))
        (is (= 2 (:not-ended-count r)))
        (is (= 1 (count (:not-judged r))))))
    (testing "no pop served: what is in the queue is not known"
      (let [r (check #{} start (for [i (range 8)] (drain-pop (* s (+ 40 i)) :fail)))]
        (is (= :unknown (:valid? r)) (pr-str r))
        (is (= [] (:lost-after-seek-to-end r)))))
    (testing "the end reached: they are lost"
      (let [r (check #{} start (for [i (range 8)] (drain-pop (* s (+ 40 i)) :ok)))]
        (is (false? (:valid? r)))
        (is (= [] (:not-judged r)))
        (is (= [5 6] (:lost-after-seek-to-end r)))))))

(deftest a-seek-that-fails-for-sure-is-sent-again-until-one-is-answered
  ; Campaign 4, seek-kill (2026-11-16): the test's only two seeks met killed
  ; nodes and failed, so it tested nothing about seek.
  (let [test    {:concurrency 1, :nodes ["n1"]}
        ctx     (gctx/context test)
        [o1 g1] (gen/op (w/seek-until-ok :end) test ctx)]
    (is (= [:seek :end] ((juxt :f :value) o1)))
    (is (= :pending (first (gen/op g1 test ctx))) "one at a time: nothing while it is in flight")
    (let [failed  (+ (:time o1) 1000)
          g2      (gen/update g1 test ctx (assoc o1 :type :fail, :time failed))
          [o2 g3] (gen/op g2 test ctx)]
      (is (= [:seek :end] ((juxt :f :value) o2)) "sent again")
      (is (<= (+ failed (* w/retry-s s)) (:time o2)) "retry-s after the failure")
      (let [g4 (gen/update g3 test ctx (assoc o2 :type :ok, :time (+ (:time o2) 1000)))]
        (is (nil? (gen/op g4 test ctx)) "answered: no more seeks")))
    (testing "an answer that may have applied (:info) is the last seek"
      (is (nil? (gen/op (gen/update g1 test ctx (assoc o1 :type :info)) test ctx))))
    (testing "another seek's answer changes nothing"
      (let [other (assoc o1 :value :time, :type :fail)]
        (is (= :pending (first (gen/op (gen/update g1 test ctx other) test ctx))))))))
