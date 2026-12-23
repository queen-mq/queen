(ns jepsen.queen.queue-variants-test
  "W2's options (queue mode, --w2-groups fan-out, --w2-extend renewals): the
  rules they add, and W2's rule for refused acks, on crafted histories. No
  cluster."
  (:require [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]
                    [util :as util]]
            [jepsen.queen.workload.queue :as q]))

(def s 1000000000)

(defn hist
  "Ops at explicit times (nanoseconds)."
  [ops]
  (h/history (vec ops)))

(defn enq [t v]
  [{:process 0, :type :invoke, :f :enqueue, :value v, :time t}
   {:process 0, :type :ok, :f :enqueue, :value v, :time (inc t), :partition 0, :offset (dec v)}])

(defn deq
  "A pop invoked at t0, completed at t1, of v (partition w0, offset v - 1),
  acked as `ack`, by group g; `ext` a renewal, `error` why the ack was refused."
  [p t0 t1 v & {:keys [ack g ext error] :or {ack :acked, g "g1"}}]
  [{:process p, :type :invoke, :f :dequeue, :value nil, :time t0, :group g}
   (cond-> {:process p, :type :ok, :f :dequeue, :time t1, :group g, :lease-s 3
            :value (if (= :acked ack) [v] [])
            :msgs [{:v v, :txn (str "w" v), :pid "1", :partition "w0", :offset (dec v)
                    :lease (str "l" p "-" v), :attempt 1, :ack ack, :ack-error error}]}
     ext (assoc :extend ext))])

(defn qc [test ops] (checker/check (q/queue-checker) test (hist (apply concat ops)) {}))

(def test-map {:name "w2-variants", :start-time (util/local-time), :nodes ["n1"]})

(deftest renewal-windows
  (let [renewed {:renewed true, :seconds 6, :invoked-ns (* 2 s), :pop-inv-nano 0}]
    (testing "without a renewal, a second delivery after the lease is fine"
      (is (:valid? (qc test-map [(enq 0 1) (deq 1 s (+ s 1000) 1 :ack :rejected)
                                 (deq 2 (* 5 s) (+ (* 5 s) 1000) 1)]))))
    (testing "a renewal answered success holds the message: a second delivery
              inside it is an overlap of two live leases"
      (let [r (qc test-map [(enq 0 1) (deq 1 s (+ s 1000) 1 :ack :rejected :ext renewed)
                            (deq 2 (* 5 s) (+ (* 5 s) 1000) 1)])]
        (is (not (:valid? r)))
        (is (= 1 (:lease-overlap-count r)))))
    (testing "an ack refused although its lease had just been renewed"
      (let [r (qc test-map [(enq 0 1) (deq 1 s (+ s 1000) 1 :ack :rejected :ext renewed)])]
        (is (not (:valid? r)))
        (is (seq (:ack-refused-under-renewal r)))))
    (testing "an ack answered after the renewal ran out may have landed after
              it: refused rightly, not judged (campaign 3, w2-extend-*)"
      (let [r (qc test-map [(enq 0 1) (deq 1 s (* 10 s) 1 :ack :rejected :ext renewed)])]
        (is (:valid? r))
        (is (empty? (:ack-refused-under-renewal r)))
        (is (= 1 (:ack-refused-after-renewal r)))))
    (testing "a renewal the broker refused extends nothing"
      (let [r (qc test-map [(enq 0 1) (deq 1 s (+ s 1000) 1 :ack :rejected
                                           :ext (assoc renewed :renewed false))
                            (deq 2 (* 5 s) (+ (* 5 s) 1000) 1)])]
        (is (:valid? r))))))

;; mv-home-seek-move, 2026-12-23: once the tenant's home had moved, every ack of
;; a namespace that stayed behind was refused with "no partition ...", for 40 s.
;; Its messages came again and were acked in the end, so W2's rules, which
;; counted refused acks and did not read why, called such a history valid.
(deftest an-ack-refused-for-a-partition-the-broker-had-just-delivered-from
  (let [twice (fn [error]
                ; Popped and refused twice, under one lease after the other,
                ; then popped and acked.
                [(enq 0 1)
                 (deq 1 s (+ s 1000) 1 :ack :rejected :error error)
                 (deq 2 (* 5 s) (+ (* 5 s) 1000) 1 :ack :rejected :error error)
                 (deq 1 (* 9 s) (+ (* 9 s) 1000) 1)])]
    (testing "the partition is said not to exist"
      (let [r (qc test-map (twice "no partition 1"))]
        (is (false? (:valid? r)))
        (is (= 2 (:ack-no-partition-count r)))
        (is (= [{:v 1, :pid "1", :partition "w0", :offset 0, :op-index 3}
                {:v 1, :pid "1", :partition "w0", :offset 0, :op-index 5}]
               (:ack-no-partition r)))))
    (testing "the first 16 are shown, all are counted"
      (let [r (qc test-map (mapcat (fn [i]
                                     [(enq (* 2 i) (inc i))
                                      (deq 1 (* i s) (+ (* i s) 1000) (inc i)
                                           :ack :rejected :error "no partition 1")])
                                   (range 20)))]
        (is (= 20 (:ack-no-partition-count r)))
        (is (= (range 1 17) (map :v (:ack-no-partition r))))))
    (testing "a lease that is refused can be over: counted as refused, not judged"
      (let [r (qc test-map (twice "invalid or expired lease"))]
        (is (true? (:valid? r)) (pr-str r))
        (is (= 2 (:ack-rejected r)))
        (is (= 0 (:ack-no-partition-count r)))))
    (testing "the queue was deleted between the pop and its ack: counted, not judged"
      (let [[pop acked] (deq 1 s (* 3 s) 1 :ack :rejected :error "no partition 1")
            recreate    [{:process 2, :type :invoke, :f :recreate, :value nil, :time (* 2 s)}
                         {:process 2, :type :ok, :f :recreate, :value nil, :time (+ (* 2 s) 1000)}]
            r           (qc test-map [(enq 0 1) [pop] recreate [acked]])]
        (is (true? (:valid? r)) (pr-str r))
        (is (= 1 (:ack-no-partition-count r)))))))

(deftest fan-out
  (let [test (assoc test-map :w2-groups 2)
        run  (fn [ops] (checker/check (q/per-group-checker) test (hist (apply concat ops)) {}))]
    (testing "every group got every message"
      (is (:valid? (run [(enq 0 1) (deq 1 s (+ s 10) 1 :g "g1") (deq 2 (* 2 s) (+ (* 2 s) 10) 1 :g "g2")]))))
    (testing "a group that never got a message"
      (let [r (run [(enq 0 1) (enq 100 2)
                    (deq 1 s (+ s 10) 1 :g "g1") (deq 1 (* 2 s) (+ (* 2 s) 10) 2 :g "g1")
                    (deq 2 (* 3 s) (+ (* 3 s) 10) 1 :g "g2")])]
        (is (not (:valid? r)))
        (is (get-in r [:groups "g1" :valid?]))
        (is (not (get-in r [:groups "g2" :valid?])))))))

(deftest groups-option
  (is (= ["g1"] (q/groups {})))
  (is (= [nil] (q/groups {:w2-group "none"})))
  (is (= ["g1" "g2" "g3"] (q/groups {:w2-groups 3}))))
