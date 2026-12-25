(ns jepsen.queen.synthetic-test
  "Synthetic histories for the checkers of W3-W6, W11, W12 and W13: one clean history
  each, and one per anomaly the checker must flag. Run with `lein test` (no
  cluster)."
  (:require [clojure.test :refer :all]
            [clojure.java.shell :as shell]
            [jepsen [checker :as checker]
                    [generator :as gen]
                    [history :as h]
                    [independent :as independent]
                    [nemesis :as n]
                    [util :as util]]
            [jepsen.queen [membership :as qm]
                          [nemesis :as qn]]
            [jepsen.generator.context :as gctx]
            [jepsen.generator.test :as gt]
            [jepsen.queen [db :as qdb]]
            [jepsen.queen.workload [dedup :as dedup]
                                   [elle :as elle]
                                   [failover :as failover]
                                   [feed :as feed]
                                   [locks :as locks]
                                   [pipeline :as pipeline]
                                   [register :as register]]))

(def test-map
  {:name       "synthetic"
   :start-time (util/local-time)
   :nodes      ["n1" "n2" "n3" "n4" "n5"]})

(defn hist
  "A history from op maps; :time is the position (so order = real time)."
  [ops]
  (h/history (map-indexed (fn [i op] (assoc op :time (* 1000 i))) ops)))

(defn run
  [c ops]
  (let [r (checker/check c test-map (hist ops) {})]
    (println (pr-str (dissoc r :reads)))
    r))

(defn- with [m kvs] (if (seq kvs) (apply assoc m kvs) m))
(defn inv [p f v & kvs] (with {:process p, :type :invoke, :f f, :value v} kvs))
(defn ok  [p f v & kvs] (with {:process p, :type :ok, :f f, :value v} kvs))
(defn fail [p f v & kvs] (with {:process p, :type :fail, :f f, :value v} kvs))
(defn info [p f v & kvs] (with {:process p, :type :info, :f f, :value v} kvs))

;; ---------------------------------------------------------------------------
;; W3: Knossos cas-register per key

(def t independent/tuple)

(defn w3-checker [] (:checker (register/register-workload {})))

(def w3-clean
  [(inv 0 :write (t 0 1))      (ok 0 :write (t 0 1))
   (inv 1 :read  (t 0 nil))    (ok 1 :read  (t 0 1))
   (inv 2 :cas   (t 0 [1 2]))  (ok 2 :cas   (t 0 [1 2]))
   (inv 3 :cas   (t 0 [1 4]))  (fail 3 :cas (t 0 [1 4]) :error [:cas-mismatch 2])
   (inv 4 :write (t 0 3))      (info 4 :write (t 0 3))
   (inv 0 :read  (t 0 nil))    (ok 0 :read  (t 0 2))
   (inv 1 :read  (t 1 nil))    (ok 1 :read  (t 1 -1))])

(deftest w3-register
  (testing "clean"
    (is (true? (:valid? (run (w3-checker) w3-clean)))))
  (testing "stale read: 1 after the write of 3 completed"
    (is (false? (:valid? (run (w3-checker)
                              [(inv 0 :write (t 0 1)) (ok 0 :write (t 0 1))
                               (inv 1 :write (t 0 3)) (ok 1 :write (t 0 3))
                               (inv 2 :read (t 0 nil)) (ok 2 :read (t 0 1))])))))
  (testing "a cas that won against a value that was not there"
    (is (false? (:valid? (run (w3-checker)
                              [(inv 0 :write (t 0 1)) (ok 0 :write (t 0 1))
                               (inv 1 :cas (t 0 [4 2])) (ok 1 :cas (t 0 [4 2]))])))))
  (testing "absent after a completed write"
    (is (false? (:valid? (run (w3-checker)
                              [(inv 0 :write (t 7 1)) (ok 0 :write (t 7 1))
                               (inv 1 :read (t 7 nil)) (ok 1 :read (t 7 register/absent))]))))))

;; ---------------------------------------------------------------------------
;; W3b: jepsen.checker/counter

(defn w3b-checker [] (:checker (register/counter-workload {})))

(deftest w3b-counter
  (testing "clean, with a read concurrent with an add and a failed add"
    (is (true? (:valid? (run (w3b-checker)
                             [(inv 0 :add 1) (ok 0 :add 1)
                              (inv 1 :read nil) (ok 1 :read 1)
                              (inv 0 :add 1) (inv 1 :read nil) (ok 1 :read 1) (ok 0 :add 1)
                              (inv 2 :add 1) (fail 2 :add 1)
                              (inv 3 :add 1) (info 3 :add 1)
                              (inv 1 :read nil) (ok 1 :read 3)])))))
  (testing "above the upper bound (a failed add counted)"
    (is (false? (:valid? (run (w3b-checker)
                              [(inv 0 :add 1) (ok 0 :add 1)
                               (inv 2 :add 1) (fail 2 :add 1)
                               (inv 1 :read nil) (ok 1 :read 2)])))))
  (testing "below the lower bound (an acknowledged add lost)"
    (is (false? (:valid? (run (w3b-checker)
                              [(inv 0 :add 1) (ok 0 :add 1)
                               (inv 0 :add 1) (ok 0 :add 1)
                               (inv 1 :read nil) (ok 1 :read 1)]))))))

;; ---------------------------------------------------------------------------
;; W3c: putIfAbsent claims

(defn w3c [ops] (run (register/claim-checker) ops))

(def w3c-clean
  [(inv 0 :claim (t 0 nil)) (inv 1 :claim (t 0 nil)) (inv 2 :claim (t 0 nil))
   (ok 0 :claim (t 0 "A"))
   (fail 1 :claim (t 0 "B") :error [:not-applied "exists"] :current "A")
   (info 2 :claim (t 0 "C"))
   (inv 0 :read (t 0 nil)) (ok 0 :read (t 0 "A"))
   (inv 1 :read (t 0 nil)) (ok 1 :read (t 0 "A"))
   ; key 1: nobody known to have won, an unknown claim did
   (inv 3 :claim (t 1 nil)) (info 3 :claim (t 1 "D"))
   (inv 4 :read (t 1 nil)) (ok 4 :read (t 1 "D"))])

(deftest w3c-claim
  (testing "clean"
    (is (true? (:valid? (w3c w3c-clean)))))
  (testing "two winners"
    (is (false? (:valid? (w3c [(inv 0 :claim (t 0 nil)) (inv 1 :claim (t 0 nil))
                               (ok 0 :claim (t 0 "A")) (ok 1 :claim (t 0 "B"))])))))
  (testing "a read names an unknown claim, not the winner"
    (is (false? (:valid? (w3c [(inv 0 :claim (t 0 nil)) (inv 2 :claim (t 0 nil))
                               (ok 0 :claim (t 0 "A")) (info 2 :claim (t 0 "C"))
                               (inv 1 :read (t 0 nil)) (ok 1 :read (t 0 "C"))])))))
  (testing "a loser reports a current value that is not the winner"
    (is (false? (:valid? (w3c [(inv 0 :claim (t 0 nil)) (inv 1 :claim (t 0 nil))
                               (ok 0 :claim (t 0 "A"))
                               (fail 1 :claim (t 0 "B") :error [:not-applied "exists"]
                                     :current "B")])))))
  (testing "a value no claim wrote"
    (is (false? (:valid? (w3c [(inv 0 :claim (t 0 nil)) (fail 0 :claim (t 0 "A") :error [:txn 429])
                               (inv 1 :read (t 0 nil)) (ok 1 :read (t 0 "Z"))])))))
  (testing "absent after the winning claim completed"
    (is (false? (:valid? (w3c [(inv 0 :claim (t 0 nil)) (ok 0 :claim (t 0 "A"))
                               (inv 1 :read (t 0 nil)) (ok 1 :read (t 0 nil))]))))))

;; ---------------------------------------------------------------------------
;; W4: Elle rw-register, strict serializable

(defn w4 [ops] (run (:checker (elle/workload {})) ops))

(deftest w4-elle
  (testing "normalize: reads first, last write per key, no read of a written key"
    (is (= [[:r 2 nil] [:w 3 1] [:w 1 4]]
           (elle/normalize [[:w 1 3] [:r 2 nil] [:r 1 nil] [:w 3 1] [:w 1 4] [:r 2 nil]]))))
  (testing "clean"
    (is (true? (:valid? (w4 [(inv 0 :txn [[:w 0 1]]) (ok 0 :txn [[:w 0 1]])
                             (inv 1 :txn [[:r 0 nil] [:w 1 1]]) (ok 1 :txn [[:r 0 1] [:w 1 1]])
                             (inv 2 :txn [[:r 1 nil] [:r 0 nil]]) (ok 2 :txn [[:r 1 1] [:r 0 1]])
                             (inv 3 :txn [[:w 0 2]]) (info 3 :txn [[:w 0 2]])
                             (inv 4 :txn [[:r 0 nil]]) (ok 4 :txn [[:r 0 2]])])))))
  (testing "G-single: a read sees half of another transaction"
    (let [r (w4 [(inv 0 :txn [[:w 0 1] [:w 1 1]]) (inv 1 :txn [[:r 0 nil] [:r 1 nil]])
                 (ok 0 :txn [[:w 0 1] [:w 1 1]]) (ok 1 :txn [[:r 0 1] [:r 1 nil]])])]
      (is (false? (:valid? r)))
      (is (some #{:G-single :G-single-realtime :G-single-item :G-single-item-realtime}
                (:anomaly-types r)))))
  (testing "stale read after the write completed (realtime)"
    (let [r (w4 [(inv 0 :txn [[:w 0 1]]) (ok 0 :txn [[:w 0 1]])
                 (inv 1 :txn [[:r 0 nil]]) (ok 1 :txn [[:r 0 nil]])])]
      (is (false? (:valid? r)))))
  (testing "G1c: two transactions read each other's writes"
    (let [r (w4 [(inv 0 :txn [[:r 0 nil] [:w 1 1]]) (inv 1 :txn [[:r 1 nil] [:w 0 1]])
                 (ok 0 :txn [[:r 0 1] [:w 1 1]]) (ok 1 :txn [[:r 1 1] [:w 0 1]])])]
      (is (false? (:valid? r)))
      (is (some #{:G1c :G1c-realtime} (:anomaly-types r))))))

;; ---------------------------------------------------------------------------
;; W5: pipeline

(defn w5 [ops] (run (pipeline/checker) ops))

(defn proc [p m k id type & kvs]
  [(inv p :process nil)
   (with {:process p, :type type, :f :process, :value {:m m, :k k, :id id}} kvs)])

(defn w5-history
  "enqueue 0 1; a processes 0 (ok); a counter read; b (info, did not commit)
  and c (ok) process 1; the final read. Options replace parts."
  [{:keys [extra-enq extra-procs out counters read]}]
  (concat
    [(inv 0 :enqueue 0) (ok 0 :enqueue 0)
     (inv 0 :enqueue 1) (ok 0 :enqueue 1)]
    (map (fn [m] [(inv 0 :enqueue m) (ok 0 :enqueue m)]) extra-enq)
    (proc 1 0 0 "a" :ok)
    [(inv 2 :read-counters nil) (ok 2 :read-counters (or read {0 1, 1 0}))]
    (proc 1 1 1 "b" :info :error [:txn :timeout])
    (proc 3 1 1 "c" :ok)
    (apply concat extra-procs)
    [(inv 2 :final-read nil)
     (ok 2 :final-read {:out      (or out [{:m 0, :k 0, :id "a"} {:m 1, :k 1, :id "c"}])
                        :counters (or counters {0 1, 1 1})})]))

(defn flat [ops] (vec (mapcat #(if (map? %) [%] %) ops)))

(deftest w5-pipeline
  (testing "clean"
    (is (true? (:valid? (w5 (flat (w5-history {})))))))
  (testing "lost input"
    (let [r (w5 (flat (w5-history {:extra-enq [2]})))]
      (is (false? (:valid? r)))
      (is (= [2] (:lost r)))))
  (testing "input committed twice (the info transaction did commit, and c too)"
    (let [r (w5 (flat (w5-history {:out [{:m 0, :k 0, :id "a"} {:m 1, :k 1, :id "b"}
                                         {:m 1, :k 1, :id "c"}]
                                   :counters {0 1, 1 2}})))]
      (is (false? (:valid? r)))
      (is (= 1 (:twice-count r)))))
  (testing "phantom: the record of a rolled-back transaction"
    (let [r (w5 (flat (w5-history {:extra-enq [2]
                                   :extra-procs [(proc 4 2 0 "f" :fail :error [:rolled-back {}])
                                                 (proc 5 2 0 "g" :ok)]
                                   :out [{:m 0, :k 0, :id "a"} {:m 1, :k 1, :id "c"}
                                         {:m 2, :k 0, :id "f"}]
                                   :counters {0 2, 1 1}})))]
      (is (false? (:valid? r)))
      (is (= 1 (:phantom-count r)))
      (is (= [{:m 2, :k 0, :id "g"}] (:ok-txn-missing r)))))
  (testing "under clock faults, a rejected_ack rollback whose record exists is counted, not judged"
    ; Campaign 4, long-pipeline (2026-11-16): a new leader 202 s ahead retired
    ; the answer of a relayed retry; it ran again and was refused.
    (let [h     (flat (w5-history {:extra-enq [2]
                                   :extra-procs [(proc 4 2 0 "f" :fail :error
                                                       [:rolled-back {:reason "rejected_ack"}])]
                                   :out [{:m 0, :k 0, :id "a"} {:m 1, :k 1, :id "c"}
                                         {:m 2, :k 0, :id "f"}]
                                   :counters {0 2, 1 1}}))
          clock (checker/check (pipeline/checker) (assoc test-map :faults #{:clock :kill}) (hist h) {})
          none  (checker/check (pipeline/checker) (assoc test-map :faults #{:kill}) (hist h) {})]
      (is (true? (:valid? clock)))
      (is (= 0 (:phantom-count clock)))
      (is (= 1 (:count (:phantom-after-clock-jump clock))))
      (is (false? (:valid? none)) "without clock faults it is judged")
      (is (= 1 (:phantom-count none)))))
  (testing "a counter read may see what such a transaction added, and no more"
    ; Campaign 16, long-pipeline (2026-12-25): one of them, and 417 reads of
    ; its counter after it.
    (let [r (fn [counted]
              (checker/check
                (pipeline/checker) (assoc test-map :faults #{:clock})
                (hist (flat (w5-history
                              {:extra-enq   [2]
                               :extra-procs [(proc 4 2 0 "f" :fail :error
                                                   [:rolled-back {:reason "rejected_ack"}])
                                             [(inv 2 :read-counters nil)
                                              (ok 2 :read-counters {0 counted, 1 1})]]
                               :out         [{:m 0, :k 0, :id "a"} {:m 1, :k 1, :id "c"}
                                             {:m 2, :k 0, :id "f"}]
                               :counters    {0 2, 1 1}})))
                {}))]
      (is (= [true 0] ((juxt :valid? :bound-violation-count) (r 2))))
      (is (= [false 1] ((juxt :valid? :bound-violation-count) (r 3))))))
  (testing "under clock faults, a phantom of another refusal is still judged"
    (let [h (flat (w5-history {:extra-enq [2]
                               :extra-procs [(proc 4 2 0 "f" :fail :error
                                                   [:rolled-back {:reason "lock_lost"}])]
                               :out [{:m 0, :k 0, :id "a"} {:m 1, :k 1, :id "c"}
                                     {:m 2, :k 0, :id "f"}]
                               :counters {0 2, 1 1}}))
          r (checker/check (pipeline/checker) (assoc test-map :faults #{:clock}) (hist h) {})]
      (is (false? (:valid? r)))
      (is (= 1 (:phantom-count r)))))
  (testing "a transaction rolled back for the partition its input had just come from"
    ; The input is processed by the next one: no other rule is broken.
    (let [res (fn [why]
                (w5 (flat (w5-history
                            {:extra-enq   [2]
                             :extra-procs [(proc 4 2 0 "f" :fail :error
                                                 [:rolled-back
                                                  {:reason "rejected_ack"
                                                   :error  (str "QTXN " why "; the transaction rolled back")}])
                                           (proc 5 2 0 "g" :ok)]
                             :out         [{:m 0, :k 0, :id "a"} {:m 1, :k 1, :id "c"}
                                           {:m 2, :k 0, :id "g"}]
                             :counters    {0 2, 1 1}}))))
          bad (res "no partition 1")]
      (is (false? (:valid? bad)))
      (is (= 1 (:ack-no-partition-count bad)))
      (is (true? (:valid? (res "invalid or expired lease"))))))
  (testing "phantom: a record no transaction wrote"
    (let [r (w5 (flat (w5-history {:out [{:m 0, :k 0, :id "zzz"} {:m 1, :k 1, :id "c"}]})))]
      (is (false? (:valid? r)))
      (is (= 1 (:phantom-count r)))))
  (testing "a final counter that disagrees with the records"
    (let [r (w5 (flat (w5-history {:counters {0 2, 1 1}})))]
      (is (false? (:valid? r)))
      (is (= [{:k 0, :counter 2, :out-records 1}] (:counter-mismatch r)))))
  (testing "a counter read above its upper bound"
    (let [r (w5 (flat (w5-history {:read {0 1, 1 1}})))]
      (is (false? (:valid? r)))
      (is (= 1 (:bound-violation-count r)))))
  (testing "a counter read below its lower bound"
    (let [r (w5 (flat (w5-history {:read {0 0, 1 0}})))]
      (is (false? (:valid? r)))
      (is (= 1 (:bound-violation-count r))))))

;; ---------------------------------------------------------------------------
;; W6: dedup

(defn w6 [ops] (run (dedup/checker) ops))

(defn send-op [p v type & kvs]
  [(inv p :send v)
   (with {:process p, :type type, :f :send, :value v} kvs)])

(def w6-recs
  [{:partition 0, :offset 0, :id "d0-1", :n 0}
   {:partition 1, :offset 0, :id "d1-2", :n 2}
   {:partition 1, :offset 1, :id "d1-3", :n 3}])

(defn w6-history
  [{:keys [recs second-status second-offset]}]
  (flat
    [(send-op 0 [0 "d0-1" 0] :ok :status "queued" :offset 0)
     (send-op 1 [0 "d0-1" 1] :ok :status (or second-status "duplicate")
              :offset (or second-offset 0))
     (send-op 2 [1 "d1-2" 2] :ok :status "queued" :offset 0)
     (send-op 3 [1 "d1-3" 3] :info :error [:timeout "x"])
     (inv 0 :final-read nil)
     (ok 0 :final-read (or recs w6-recs))]))

(deftest w6-dedup
  (testing "clean"
    (is (true? (:valid? (w6 (w6-history {}))))))
  (testing "two records for one transactionId"
    (let [r (w6 (w6-history {:recs (conj w6-recs {:partition 0, :offset 1, :id "d0-1", :n 1})}))]
      (is (false? (:valid? r)))
      (is (= 1 (:duplicate-record-count r)))))
  (testing "a duplicate answer at an offset that holds another record"
    (let [r (w6 (w6-history {:second-offset 5}))]
      (is (false? (:valid? r)))
      (is (= 1 (:wrong-offset-count r)))))
  (testing "an acknowledged id with no record"
    (let [r (w6 (w6-history {:recs (vec (remove #(= "d1-2" (:id %)) w6-recs))}))]
      (is (false? (:valid? r)))
      (is (= [[1 "d1-2"]] (:lost-ids r)))))
  (testing "two sends of one id both answered queued"
    (let [r (w6 (w6-history {:second-status "queued"}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:two-queued r))))))
  (testing "the stored record is not the queued send's"
    (let [r (w6 (w6-history {:recs (assoc-in w6-recs [0 :n] 1)}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:stored-n-not-queued r)))))))

;; ---------------------------------------------------------------------------
;; W11: locks and semaphores

(defn w11
  "Runs the locks checker. One second between ops, because check 6 compares
  completion times with lifetimes in seconds."
  ([ops] (w11 1 {} ops))
  ([limit test ops]
   (let [r (checker/check (locks/checker limit) (merge test-map test)
                          (h/history (map-indexed (fn [i op] (assoc op :time (* 1000000000 i)))
                                                  ops))
                          {})]
     (println (pr-str r))
     r)))

(defn acq
  "An acquire of lock l by owner o (process p), answered with `token`."
  [p l o token & kvs]
  [(inv p :acquire l)
   (with {:process p, :type :ok, :f :acquire, :value l, :owner o, :ttl 2
          :token token, :slot 0, :already? false}
         kvs)])

(defn step
  [p l o token id type & kvs]
  [(inv p :step l)
   (with {:process p, :type type, :f :step, :value l, :owner o, :token token, :slot 0, :id id}
         kvs)])

(defn renew
  [p l o from token & kvs]
  [(inv p :renew l)
   (with {:process p, :type :ok, :f :renew, :value l, :owner o, :from from, :token token
          :slot 0, :ttl 2}
         kvs)])

(defn release
  [p l o token type]
  [(inv p :release l)
   {:process p, :type type, :f :release, :value l, :owner o, :token token, :slot 0}])

(defn rec [l token o id offset & kvs]
  (with {:l l, :slot 0, :token token, :owner o, :id id, :offset offset} kvs))

(def w11-records
  {0 [(rec 0 10 "A" "s1" 0) (rec 0 11 "A" "s2" 1) (rec 0 20 "B" "s3" 2)]
   1 [(rec 1 30 "D" "s5" 0)]})

(defn w11-history
  "A holds lock 0 (token 10), steps, renews (11), steps, releases; B is
  refused while A holds, then takes it (20) and steps; C's step with a token
  that is no longer the lock's rolls back; a get shows B; on lock 1, D's
  acquire is unknown and its retry is answered `already`. Options replace
  parts."
  [{:keys [b-token get-token records extra]}]
  (flat
    [(acq 0 0 "A" 10)
     (step 0 0 "A" 10 "s1" :ok)
     (renew 0 0 "A" 10 11)
     (step 0 0 "A" 11 "s2" :ok)
     [(inv 1 :acquire 0)
      {:process 1, :type :fail, :f :acquire, :value 0, :owner "B", :ttl 2
       :error [:not-acquired "held"]}]
     (release 0 0 "A" 11 :ok)
     (acq 1 0 "B" (or b-token 20))
     (step 1 0 "B" (or b-token 20) "s3" :ok)
     (step 2 0 "C" 11 "s4" :fail :error [:rolled-back "kv_precondition" "version" 20])
     [(inv 2 :step 0) {:process 2, :type :fail, :f :step, :value 0, :error [:not-held]}]
     [(inv 3 :get 0)
      {:process 3, :type :ok, :f :get, :value 0
       :holders [{:slot 0, :owner "B", :token (or get-token b-token 20)}]}]
     [(inv 4 :acquire 1)
      {:process 4, :type :info, :f :acquire, :value 1, :owner "D", :ttl 2
       :error [:acquire :timeout nil]}]
     (acq 4 1 "D" 30 :already? true)
     (step 4 1 "D" 30 "s5" :ok)
     (or extra [])
     [(inv 0 :final-read nil) (ok 0 :final-read (or records w11-records))]]))

(deftest w11-locks
  (testing "clean"
    (let [r (w11 (w11-history {}))]
      (is (true? (:valid? r)))
      (is (= 1 (:takeovers r)))
      (is (= 1 (:steps-fenced r)))
      (is (= 4 (:records r)))
      (is (true? (:early-judged? r)))))
  (testing "fencing: a replaced holder's record lands after the new holder's"
    (let [r (w11 (w11-history {:records (assoc w11-records 0
                                               [(rec 0 10 "A" "s1" 0) (rec 0 20 "B" "s3" 1)
                                                (rec 0 11 "A" "s2" 2)])}))]
      (is (false? (:valid? r)))
      (is (= 1 (:token-went-back-count r)))))
  (testing "one token, two owners"
    (let [r (w11 (w11-history {:records (assoc w11-records 0
                                               [(rec 0 10 "A" "s1" 0) (rec 0 10 "B" "s2" 1)
                                                (rec 0 20 "B" "s3" 2)])}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:two-owners r))))))
  (testing "a record carries a token its owner was never answered"
    (let [r (w11 (w11-history {:records (assoc-in w11-records [0 2 :token] 99)}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:token-from-nowhere r))))))
  (testing "phantom: the record of a step whose guard lost"
    (let [r (w11 (w11-history {:records (update w11-records 0 conj (rec 0 11 "C" "s4" 3))}))]
      (is (false? (:valid? r)))
      (is (= 1 (:phantom-count r)))))
  (testing "under clock faults, a `duplicate` rollback whose record exists is counted, not
            judged (campaign 4, x-lock-all: a leader 155 s ahead ran a relayed retry again)"
    (let [h     (w11-history {:extra   (step 1 0 "B" 20 "s6" :fail
                                             :error [:rolled-back "duplicate" nil nil])
                              :records (update w11-records 0 conj (rec 0 20 "B" "s6" 3))})
          clock (w11 1 {:faults #{:clock :kill}} h)
          none  (w11 h)]
      (is (true? (:valid? clock)) (pr-str clock))
      (is (= 0 (:phantom-count clock)))
      (is (= 1 (:count (:phantom-after-clock-jump clock))))
      (is (false? (:valid? none)) "without clock faults it is judged")
      (is (= 1 (:phantom-count none)))))
  (testing "under clock faults, the record of a step the guard refused is still judged"
    (let [r (w11 1 {:faults #{:clock}}
                 (w11-history {:extra   (step 1 0 "B" 20 "s6" :fail
                                              :error [:rolled-back "kv_precondition" "version" 21])
                               :records (update w11-records 0 conj (rec 0 20 "B" "s6" 3))}))]
      (is (false? (:valid? r)))
      (is (= 1 (:phantom-count r)))
      (is (= 0 (:count (:phantom-after-clock-jump r))))))
  (testing "phantom: a record no step wrote"
    (let [r (w11 (w11-history {:records (assoc-in w11-records [0 2 :id] "zzz")}))]
      (is (false? (:valid? r)))
      (is (= 1 (:phantom-count r)))
      (is (= ["s3"] (map :id (:ok-step-missing r))))))
  (testing "a later grant with a lower token"
    (let [r (w11 (w11-history {:b-token 9
                               :records (assoc-in w11-records [0 2 :token] 9)}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:token-not-rising r))))))
  (testing "one token granted twice"
    (let [r (w11 (w11-history {:b-token 11
                               :records (assoc-in w11-records [0 2 :token] 11)}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:token-granted-twice r))))))
  (testing "`already` for an owner that never had the permit"
    (let [r (w11 (w11-history {:extra (acq 5 1 "E" 30 :already? true)}))]
      (is (false? (:valid? r)))
      (is (= ["E"] (map :owner (:already-from-nowhere r))))
      (is (true? (:already-judged? r)))))
  (testing "the same under clock faults: reported, not judged (rerun of campaign 3:
            a node with its clock ahead answered a renew that held `lost`)"
    (let [r (w11 1 {:faults #{:clock}} (w11-history {:extra (acq 5 1 "E" 30 :already? true)}))]
      (is (true? (:valid? r)) (pr-str r))
      (is (= ["E"] (map :owner (:already-from-nowhere r))))
      (is (false? (:already-judged? r)))))
  (testing "a get shows a token older than one already granted"
    (let [r (w11 (w11-history {:get-token 11}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:stale-gets r))))))
  (testing "a lock answers a slot it does not have"
    (let [r (w11 (w11-history {:extra (acq 5 2 "E" 40 :slot 1)}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:slot-out-of-range r))))))
  (testing "nothing committed under a guard shows nothing"
    (is (= :unknown (:valid? (w11 [(inv 0 :final-read nil) (ok 0 :final-read {0 [], 1 []})]))))
    (is (= :unknown (:valid? (w11 (flat (acq 0 0 "A" 10))))))))

(defn w11-takeover
  "A takes lock 0 for `ttl` seconds; `between` happens; B takes it and steps.
  One second per op, so B's acquire completes a few seconds after A's began."
  [ttl between]
  (flat
    [(acq 0 0 "A" 10 :ttl ttl)
     between
     (acq 1 0 "B" 20)
     (step 1 0 "B" 20 "s1" :ok)
     [(inv 1 :final-read nil) (ok 1 :final-read {0 [(rec 0 20 "B" "s1" 0)]})]]))

(deftest w11-exclusive-leases
  (testing "taken over after the lease ended"
    (is (true? (:valid? (w11 (w11-takeover 2 []))))))
  (testing "taken over while the lease cannot have ended"
    (let [r (w11 (w11-takeover 30 []))]
      (is (false? (:valid? r)))
      (is (= 1 (:taken-early-count r)))
      (is (= {:holder "A", :taken-by "B"}
             (select-keys (first (:taken-early r)) [:holder :taken-by])))))
  (testing "the holder released first"
    (is (true? (:valid? (w11 (w11-takeover 30 (release 0 0 "A" 10 :ok))))))
    (is (true? (:valid? (w11 (w11-takeover 30 (release 0 0 "A" 10 :info)))))))
  (testing "a release that was refused released nothing"
    (is (false? (:valid? (w11 (w11-takeover 30 (release 0 0 "A" 10 :fail)))))))
  (testing "the holder's state is unknown: a renew that may have shortened the lease"
    (is (true? (:valid? (w11 (w11-takeover
                               30
                               [(inv 0 :renew 0)
                                {:process 0, :type :info, :f :renew, :value 0, :owner "A"
                                 :from 10, :slot 0, :ttl 2}]))))))
  (testing "not judged under clock faults"
    (let [r (w11 1 {:faults #{:clock}} (w11-takeover 30 []))]
      (is (true? (:valid? r)))
      (is (false? (:early-judged? r))))))

(deftest w11b-semaphore
  (let [history (fn [records]
                  (flat
                    [(acq 0 0 "A" 10)
                     (acq 1 0 "B" 12 :slot 1)
                     (step 0 0 "A" 10 "s1" :ok)
                     (step 1 0 "B" 12 "s2" :ok :slot 1)
                     (step 0 0 "A" 10 "s3" :ok)
                     [(inv 2 :get 0)
                      {:process 2, :type :ok, :f :get, :value 0
                       :holders [{:slot 0, :owner "A", :token 10}
                                 {:slot 1, :owner "B", :token 12}]}]
                     [(inv 0 :final-read nil) (ok 0 :final-read {0 records})]]))
        clean   [(rec 0 10 "A" "s1" 0) (rec 0 12 "B" "s2" 1 :slot 1) (rec 0 10 "A" "s3" 2)]]
    (testing "clean: two slots interleave on one resource, each with its own tokens"
      (let [r (w11 2 {} (history clean))]
        (is (true? (:valid? r)))
        (is (= 0 (:gets-with-an-owner-in-two-slots r)))))
    (testing "the same records on a lock are a slot it does not have"
      (is (false? (:valid? (w11 1 {} (history clean))))))
    (testing "fencing is per slot"
      (let [r (w11 2 {} (history (conj clean (rec 0 11 "B" "s2" 3 :slot 1))))]
        (is (false? (:valid? r)))
        (is (= 1 (:token-went-back-count r)))))))

;; ---------------------------------------------------------------------------
;; W12: a standby is promoted

(defn w12
  ([ops] (w12 {} ops))
  ([test ops]
   (let [r (checker/check (failover/checker)
                          (merge test-map {:w12-partitions 2, :failover :crash} test)
                          (hist ops) {})]
     (println (pr-str r))
     r)))

(defn snd
  "A send of `pairs` by process p, a thread of `cluster`, answered `type`."
  [p cluster pairs type & kvs]
  [(inv p :send pairs)
   (with {:process p, :type type, :f :send, :value pairs, :cluster cluster
          :node (name cluster)}
         kvs)])

(defn nem
  "A nemesis op and its answer."
  [f answer]
  [{:process :nemesis, :type :info, :f f, :value nil}
   {:process :nemesis, :type :info, :f f, :value answer}])

(defn fin
  [p cluster logs]
  [(inv p :final-read nil)
   {:process p, :type :ok, :f :final-read, :value logs, :cluster cluster
    :node (name cluster), :gaps {}}])

(defn w12-history
  "The source takes 1, 3 and 4 on partition 0 and 2 on partition 1; a standby
  node refuses 100 and reads the source's first record; the source dies with
  4 not yet read; the promoted cluster takes 101 and 102. `over` replaces
  steps by name."
  [over]
  (let [steps (merge
                {:s1      (snd 0 :source [[0 1]] :ok :offsets {1 0})
                 :s2      (snd 0 :source [[1 2]] :ok :offsets {2 0})
                 :probe   (snd 1 :standby [[0 100]] :fail :error [:standby])
                 :read    [(inv 1 :read nil)
                           {:process 1, :type :ok, :f :read, :value {0 [[0 1]]}
                            :cluster :standby, :node "standby"}]
                 :s3      (snd 0 :source [[0 3]] :ok :offsets {3 1})
                 :s4      (snd 0 :source [[0 4]] :ok :offsets {4 2})
                 :stop    (nem :stop-source {:killed {}})
                 :promote (nem :promote {:promoted? true, :position 7})
                 :o1      (snd 1 :standby [[0 101]] :ok :offsets {101 2})
                 :o2      (snd 1 :standby [[1 102]] :ok :offsets {102 1})
                 :p       (fin 1 :standby {0 [1 3 101], 1 [2 102]})
                 :s       (fin 0 :source {0 [1 3 4], 1 [2]})}
                over)]
    (flat (map steps [:s1 :s2 :probe :read :s3 :s4 :stop :promote :o1 :o2 :p :s]))))

(deftest w12-failover
  (testing "clean: a prefix of the source, then the promoted cluster's own writes"
    (let [r (w12 (w12-history {}))]
      (is (true? (:valid? r)))
      (is (= 1 (:lost-count r)))
      (is (= 3 (:replayed r)))
      (is (= {0 2, 1 1} (:replayed-per-partition r)))
      (is (= 2 (:own-acked r)))
      (is (= 1 (:standby-refusals r)))
      (is (= 0 (:standby-refusals-after-promote r)))))
  (testing "a standby that answers a send before its promotion"
    (let [r (w12 (w12-history {:probe (snd 1 :standby [[0 100]] :ok :offsets {100 9})}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:standby-wrote-early r))))))
  (testing "the promoted cluster has the source's records in another order"
    (let [r (w12 (w12-history {:p (fin 1 :standby {0 [3 1 101], 1 [2 102]})}))]
      (is (false? (:valid? r)))
      (is (= 2 (:diverged-count r)))))
  (testing "a record the source never had"
    (let [r (w12 (w12-history {:p (fin 1 :standby {0 [1 3 101 999], 1 [2 102]})}))]
      (is (false? (:valid? r)))
      (is (= :never-sent (:why (first (:phantom r)))))))
  (testing "a record twice"
    (let [r (w12 (w12-history {:p (fin 1 :standby {0 [1 3 101 101], 1 [2 102]})}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:duplicate r))))))
  (testing "an acknowledged send is missing while a send invoked after it is there"
    ; 2 was answered before 3 was sent, and 3 is in the promoted cluster.
    (let [r (w12 (w12-history {:p (fin 1 :standby {0 [1 3 101], 1 [102]})
                               :o2 (snd 1 :standby [[1 102]] :ok :offsets {102 0})}))]
      (is (false? (:valid? r)))
      (is (= [2] (map :value (:lost-before-a-survivor r))))))
  (testing "the last moment may be lost: nothing sent after 4 survived"
    (is (empty? (:lost-before-a-survivor (w12 (w12-history {}))))))
  (testing "a refused send that is there"
    (let [r (w12 (w12-history {:p (fin 1 :standby {0 [1 3 100 101], 1 [2 102]})
                               :o1 (snd 1 :standby [[0 101]] :ok :offsets {101 3})}))]
      (is (false? (:valid? r)))
      (is (= [100] (map :v (:refused-but-present r))))))
  (testing "a send the promoted cluster acknowledged and does not hold"
    (let [r (w12 (w12-history {:p (fin 1 :standby {0 [1 3 101], 1 [2]})}))]
      (is (false? (:valid? r)))
      (is (= [102] (map :v (:own-lost r))))))
  (testing "a send acknowledged at another offset than it has"
    (let [r (w12 (w12-history {:o1 (snd 1 :standby [[0 101]] :ok :offsets {101 5})}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:ack-offset-mismatch r))))))
  (testing "a standby's read before the promotion that the source does not confirm"
    (let [r (w12 (w12-history {:read [(inv 1 :read nil)
                                      {:process 1, :type :ok, :f :read, :value {0 [[0 3]]}
                                       :cluster :standby, :node "standby"}]}))]
      (is (false? (:valid? r)))
      (is (= 1 (count (:standby-read-diverged r))))))
  (testing "a transaction of the source that arrived in part"
    (let [txn (snd 0 :source [[0 3] [1 5]] :ok)
          r   (w12 (w12-history {:s3 txn
                                 :s  (fin 0 :source {0 [1 3 4], 1 [2 5]})}))]
      (is (false? (:valid? r)))
      (is (= [3] (:present (first (:torn-transaction r)))))))
  (testing "a whole transaction is fine"
    (let [txn (snd 0 :source [[0 3] [1 5]] :ok)
          r   (w12 (w12-history {:s3 txn
                                 :o2 (snd 1 :standby [[1 102]] :ok :offsets {102 2})
                                 :p  (fin 1 :standby {0 [1 3 101], 1 [2 5 102]})
                                 :s  (fin 0 :source {0 [1 3 4], 1 [2 5]})}))]
      (is (true? (:valid? r)))))
  (testing "planned: nothing may be lost"
    (let [planned {:failover :planned}
          await   (nem :await-standby {:caught-up? true})
          lossy   (w12 planned (w12-history {:stop (into await (nem :stop-source {}))}))
          whole   (w12 planned (w12-history {:stop (into await (nem :stop-source {}))
                                             :o1 (snd 1 :standby [[0 101]] :ok :offsets {101 3})
                                             :p  (fin 1 :standby {0 [1 3 4 101], 1 [2 102]})}))
          behind  (w12 planned (w12-history {:stop (into (nem :await-standby {:caught-up? false})
                                                         (nem :stop-source {}))}))]
      (is (false? (:valid? lossy)))
      (is (= 1 (:planned-lost-count lossy)))
      (is (true? (:valid? whole)))
      (is (= 0 (:lost-count whole)))
      ; The standby never caught up: the switch was not the planned one.
      (is (= :unknown (:valid? behind)))))
  (testing "a node of the promoted cluster that is behind is fine; one that differs is not"
    (let [behind (w12 (w12-history {:p (into (fin 1 :standby {0 [1 3 101], 1 [2 102]})
                                             (fin 2 :standby {0 [1 3], 1 [2 102]}))}))
          split  (w12 (w12-history {:p (into (fin 1 :standby {0 [1 3 101], 1 [2 102]})
                                             (fin 2 :standby {0 [1 101], 1 [2 102]}))}))]
      (is (true? (:valid? behind)))
      (is (false? (:valid? split)))
      (is (= 1 (:first-difference (first (:nodes-of-one-cluster-disagree split)))))))
  (testing "nothing to judge"
    (is (= :unknown (:valid? (w12 (w12-history {:promote (nem :promote {:promoted? false})})))))
    (is (= :unknown (:valid? (w12 (w12-history {:s []})))))
    (is (= :unknown (:valid? (w12 (w12-history {:p []})))))))

(deftest w12-offline
  (testing "the last nodes are the standby, each cluster with ids from 1"
    (let [test {:nodes ["n1" "n2" "n3" "n4" "n5"], :standby-nodes 2}]
      (is (= ["n1" "n2" "n3"] (qdb/source-nodes test)))
      (is (= ["n4" "n5"] (qdb/standby-nodes test)))
      (is (= [1 2 3 1 2] (map #(qdb/node-id test %) (:nodes test))))
      (is (qdb/standby? test "n5"))
      (is (not (qdb/standby? test "n3")))))
  (testing "without a standby every node is in the one cluster"
    (let [test {:nodes ["n1" "n2" "n3"]}]
      (is (= ["n1" "n2" "n3"] (qdb/source-nodes test)))
      (is (empty? (qdb/standby-nodes test)))
      (is (= [1 2 3] (map #(qdb/node-id test %) (:nodes test))))))
  (testing "the failover's steps, the first at its own time"
    (let [steps (fn [mode] (:generator (failover/package (atom {}) {:mode mode, :at 150})))]
      (is (= [:stop-source :heal-standby :promote] (map :f (steps :crash))))
      (is (= [:cut-link :stop-source :heal-standby :promote] (map :f (steps :crash-behind))))
      (is (= [:heal-all :quiesce :await-standby :stop-source :promote]
             (map :f (steps :planned))))
      (is (= 150000000000 (:time (first (steps :crash)))))
      (is (every? nil? (map :time (rest (steps :planned)))))))
  (testing "the first step is held until its time, and other faults go first until then"
    (let [test  {:concurrency 2, :nodes ["n1" "n2"]}
          ctx   (gctx/context test)
          steps (:generator (failover/package (atom {}) {:mode :crash, :at 150}))
          both  (gen/nemesis (gen/any (repeat {:type :info, :f :kill, :value :one}) steps))
          [alone _]  (gen/op (gen/nemesis steps) test ctx)
          [before _] (gen/op both test ctx)
          [after _]  (gen/op both test (assoc ctx :time 151000000000))]
      (is (= [:stop-source 150000000000 :nemesis] ((juxt :f :time :process) alone)))
      (is (= [:kill 0] ((juxt :f :time) before)))
      (is (= [:stop-source 150000000000] ((juxt :f :time) after)))))
  (testing "the failover nemesis offers its ops"
    (is (= #{:seed-standby :grow-standby :heal-all :heal-standby :cut-link :quiesce
             :await-standby :stop-source :promote :start-source}
           (n/fs (failover/nemesis (atom {})))))))

;; ---------------------------------------------------------------------------
;; Nemeses that need no cluster to check

(deftest nemeses-offline
  (testing "the membership nemesis offers its three ops, and is off unless asked for"
    (is (= #{:member-cycle :member-double :member-heal}
           (n/fs (qn/membership-nemesis))))
    (is (nil? (:generator (qn/membership-package {:faults #{:kill}, :interval 10}))))
    (is (some? (:generator (qn/membership-package {:faults #{:membership}, :interval 10})))))
  (testing "a membership answer is recorded compactly"
    (is (= {:leader 2, :term 7, :voters [1 2 3 5], :learners [4], :in-flight true}
           (qm/summary {:leader 2, :term 7, :voters [5 3 2 1], :learners [4]
                        :changeInFlight true, :members [{:nodeId 1}]}))))
  (testing "the restart nemesis offers its three ops"
    (is (= #{:restart :rolling-restart :restart-heal}
           (n/fs (qn/graceful-restart-nemesis)))))
  (testing "the restart package is off unless asked for"
    (is (nil? (:generator (qn/graceful-restart-package {:faults #{:kill}, :interval 10}))))
    (is (some? (:generator (qn/graceful-restart-package {:faults #{:restart}, :interval 10})))))
  (testing "the corrupt package draws from the classes asked for"
    (let [g (:generator (qn/corrupt-package {:faults #{:corrupt}, :interval 1
                                             :corrupt-classes [:store]}))]
      (is (some? g))))
  (testing "fault outcomes are counted"
    (let [r (checker/check
              (qn/fault-summary-checker) test-map
              (hist [{:process :nemesis, :type :info, :f :corrupt-file, :value {:class :store}}
                     {:process :nemesis, :type :info, :f :corrupt-file
                      :value {:class :store, :outcome :refused, :remedy :restore
                              :restored-up? true}}
                     {:process :nemesis, :type :info, :f :corrupt-file, :value nil}
                     {:process :nemesis, :type :info, :f :corrupt-file
                      :value {:class :store, :outcome :runtime-exit, :remedy :rejoin
                              :rejoin {:rejoined false}}}
                     {:process :nemesis, :type :info, :f :member-cycle, :value nil}
                     {:process :nemesis, :type :info, :f :member-cycle
                      :value {:removals [{:status 200, :removed true}]
                              :rejoins  [{:rejoined true}]}}
                     {:process :nemesis, :type :info, :f :member-double, :value nil}
                     {:process :nemesis, :type :info, :f :member-double
                      :value {:removals [{:status 200, :removed true}
                                         {:status 409, :code "no_quorum"}]
                              :rejoins  [{:rejoined true}]}}
                     {:process :nemesis, :type :info, :f :member-heal, :value nil}
                     {:process :nemesis, :type :info, :f :member-heal
                      :value {:healed [], :after {:voters [1 2 3 4 5]}}}
                     {:process :nemesis, :type :info, :f :corrupt-heal, :value nil}
                     {:process :nemesis, :type :info, :f :corrupt-heal
                      :value {:node "n3", :late-exit {:why "FATAL: raft store: CORRUPT"
                                                      :rejoin {:rejoined true}}}}])
              {})]
      (println (pr-str r))
      (is (true? (:valid? r)))
      (is (= 2 (:corrupt-trials r)))
      (is (= {[:store :refused :restore] 1, [:store :runtime-exit :rejoin] 1}
             (into {} (:corrupt-outcomes r))))
      (is (= 1 (count (:corrupt-not-back r))))
      (is (= {[200 nil] 2, [409 "no_quorum"] 1} (:member-removals r)))
      (is (= {true 2} (:member-rejoins r)))
      (is (= {:voters [1 2 3 4 5]} (:member-final r)))
      (is (= [{:why "FATAL: raft store: CORRUPT"}] (:corrupt-late-exits r)))
      (is (= {true 1} (:corrupt-late-rejoined r))))))

;; ---------------------------------------------------------------------------
;; The disk-full nemesis

(deftest disk-full-offline
  (testing "once the fills are removed: who is restarted, and why"
    ; The gate of 2026-11-14: three nodes stopped one after another and no
    ; test restarted them, so the majority never came back.
    (is (= :stopped (qn/disk-full-restart {:recent? true, :ever? true, :running? true, :role "stopped"})))
    (is (= :stopped (qn/disk-full-restart {:recent? false, :ever? true, :running? true, :role "stopped"}))
        "a stop that shows after an earlier fill")
    (is (= :dead (qn/disk-full-restart {:recent? true, :ever? true, :running? false, :role nil})))
    (is (nil? (qn/disk-full-restart {:recent? true, :ever? true, :running? true, :role "follower"})))
    (is (nil? (qn/disk-full-restart {:recent? true, :ever? true, :running? true, :role nil}))
        "a node that does not answer /health is left alone")
    (is (nil? (qn/disk-full-restart {:recent? false, :ever? true, :running? false, :role nil}))
        "a process down since before the last fill is another fault's")
    (is (nil? (qn/disk-full-restart {:recent? false, :ever? false, :running? true, :role "stopped"}))
        "a node this nemesis never filled"))
  (testing "the stop of a full disk is no panic, in a disk-full test only"
    (let [stop  (str "2026-11-14T21:53:27.406333627Z ERROR rsm: raft log writer poisoned; node stops "
                     "why=raft log write failed: No space left on device (os error 28)")
          lock  "2026-11-14T21:53:27.4Z ERROR panic: poisoned lock: aborting (shared state left mid-update): PoisonError"
          panic (str "thread 'main' panicked at src/x.rs:1:1: raft log writer poisoned; node stops "
                     "why=raft log write failed: No space left on device")
          other "ERROR rsm: raft log writer poisoned; node stops why=raft log write failed: Input/output error (os error 5)"]
      (is (true? (qn/full-disk-stop-line? #{:disk-full} stop)))
      (is (true? (qn/full-disk-stop-line? [:disk-full :kill] stop)))
      ; The same stop, from the other writes a full disk fails: the vote and
      ; state file (campaign 3, 2026-11-15: diskfull-log failed on it), the
      ; log's fsync and a truncation.
      (doseq [why ["raft state write failed" "raft log fsync failed" "raft log truncation failed"]]
        (is (true? (qn/full-disk-stop-line?
                     #{:disk-full}
                     (str "2026-11-15T16:53:31.117686452Z ERROR rsm: raft log writer poisoned; node stops "
                          "why=" why ": No space left on device (os error 28)")))
            why))
      (is (false? (qn/full-disk-stop-line? #{:kill} stop)) "not in a test that fills no disk")
      (is (false? (qn/full-disk-stop-line? #{:disk-full} lock)) "a poisoned lock stays a finding")
      (is (false? (qn/full-disk-stop-line? #{:disk-full} panic)) "a panic stays a finding")
      (is (false? (qn/full-disk-stop-line? #{:disk-full} other)) "a write that failed for another reason")
      ; The same stop, cut short by the full disk it reports, the next line's
      ; timestamp glued on (campaign 3, diskfull-pipeline-fix): until
      ; 2026-11-16 the word "poisoned" in it was a finding.
      (let [cut (str "2026-11-15T17:59:59.990000000Z ERROR rsm: raft log writer poisoned; node stops "
                     "why=raft log write faile2026-11-15T18:00:00.020016484Z  WARN rsm: raft storage "
                     "pressure changed")]
        (is (true? (qn/full-disk-stop-line? #{:disk-full} cut)) "the line the full disk cut short")
        (is (true? (qn/full-disk-stop-line? #{:disk-full} (subs cut 0 (+ 14 (.indexOf cut "why=raft")))))
            "cut at the end of the file")
        (is (false? (qn/full-disk-stop-line? #{:kill} cut)) "not in a test that fills no disk")
        (is (false? (qn/full-disk-stop-line? #{:disk-full} (.replace cut "write faile" "write failed: Input/outp")))
            "cut, and another reason")
        (is (false? (qn/full-disk-stop-line? #{:disk-full} (str cut " thread 'x' panicked at src/y.rs:1:1")))
            "a panic glued on stays a finding"))
      ; Cut before it came to the reason (campaign 16, diskfull-pipeline, on two
      ; nodes, 2026-12-25).
      (doseq [left ["raft log writer poisoned; no" "raft log writer poisoned; node stops"]
              :let [cut (str "2026-12-25T09:13:05.103117001Z ERROR rsm: " left
                             "2026-12-25T09:13:26.511320243Z  INFO boot: the data directory has room "
                             "again: the node starts dir=/opt/queen/data waited_s=21")]]
        (is (true? (qn/full-disk-stop-line? #{:disk-full} cut)) left)
        (is (false? (qn/full-disk-stop-line? #{:kill} cut)) "not in a test that fills no disk")
        (is (false? (qn/full-disk-stop-line? #{:disk-full} (.replace cut left (str left " and more"))))
            "words that are not the stop line's"))))
  (testing "the restarts are counted, by why"
    (let [r (checker/check
              (qn/fault-summary-checker) test-map
              (hist [{:process :nemesis, :type :info, :f :fill-disk, :value :one}
                     {:process :nemesis, :type :info, :f :fill-disk, :value {"n4" {:filled-bytes 1}}}
                     {:process :nemesis, :type :info, :f :free-disk, :value nil}
                     {:process :nemesis, :type :info, :f :free-disk
                      :value {"n1" :freed
                              "n2" {:freed true, :restarted :dead}
                              "n4" {:freed true, :restarted :stopped}}}
                     {:process :nemesis, :type :info, :f :free-disk, :value nil}
                     {:process :nemesis, :type :info, :f :free-disk
                      :value {"n1" :freed, "n4" {:freed true, :restarted :stopped}}}])
              {})]
      (is (= {:stopped 2, :dead 1} (:disk-full-restarts r)))
      (is (= 1 (:disk-fills r))))))

;; ---------------------------------------------------------------------------
;; W13: the tenant feed

(defn w13-checker [] (feed/feed-checker))

(def w13-fence
  "The fence at position 5: one message per fence partition."
  (vec (map-indexed (fn [i [p v]] [5 v p (+ 5000 i)]) feed/fence-values)))

(def w13-log
  "The committed feed: [position value partition stamp-us]."
  (into [[1 1 "k0" 1000]
         [2 2 "k1" 2000] [2 3 "k2" 2001]
         [3 4 "k3" 3000]
         [4 6 "k5" 4000] [4 7 "k5" 4001]]
        w13-fence))

(defn- w13-send
  [p mode type kvs]
  [(inv p :send kvs :mode mode)
   ((case type :ok ok :fail fail :info info) p :send kvs :mode mode)])

(defn- w13-writes
  "v1 a push; v2 and v3 one transaction; v4 a push of unknown outcome; v5 a
  push that failed; v6 and v7 one batch."
  [& {:keys [txn] :or {txn :ok}}]
  (concat (w13-send 0 :push :ok [[0 1]])
          (w13-send 1 :txn txn [[1 2] [2 3]])
          (w13-send 2 :push :info [[3 4]])
          (w13-send 3 :push :fail [[4 5]])
          (w13-send 4 :batch :ok [[5 6] [5 7]])))

(defn- w13-fence-ops
  [type]
  (let [vs (vec (vals feed/fence-values))]
    [(inv 0 :fence vs) ((case type :ok ok :fail fail) 0 :fence vs)]))

(defn w13-pages
  "A reader's honest answers over `log`: its selection, `per` positions an
  answer, `next` one past an answer's last position (past the log on the
  last one), and a resolvedTs below every later stamp."
  [log shard per]
  (let [sel    (filter (fn [[_ _ part]] (feed/selects? shard part)) log)
        groups (vec (partition-all per (partition-by first sel)))
        top    (inc (reduce max (map first log)))
        below  (fn [n] (dec (reduce min Long/MAX_VALUE
                                    (keep (fn [[p _ _ ts]] (when (>= p n) ts)) log))))]
    (loop [i 0, from nil, out []]
      (if (= i (count groups))
        out
        (let [es    (vec (apply concat (nth groups i)))
              last? (= i (dec (count groups)))
              nxt   (if last? top (inc (first (peek es))))
              res   (if last? (+ 10 (reduce max (map peek log))) (below nxt))]
          (recur (inc i) nxt
                 (conj out {:from from, :next nxt, :value es, :resolved res
                            :caught-up? last?})))))))

(defn- w13-reader-ops
  "Process p's ops for reader r's answers; a page's :before ops come before
  it, its other keys override the answer's."
  [p r node shard pages]
  (let [n (count pages)]
    (mapcat (fn [i pg]
              (concat
                (:before pg)
                [(inv p :feed nil)
                 (apply ok p :feed (:value pg)
                        (apply concat
                               (merge {:reader r, :seq i, :node node, :shard shard
                                       :from (:from pg), :next (:next pg)
                                       :resolved (:resolved pg), :caught-up? (:caught-up? pg)}
                                      (when (= i (dec n)) {:done? true})
                                      (dissoc pg :before :from :next :value :resolved
                                              :caught-up?))))]))
            (range) pages)))

(def w13-readers
  "[process reader node shard positions-an-answer]"
  [[5 0 "n1" nil 1] [6 1 "n2" nil 2]
   [7 5 "n3" [2 0] 1] [8 6 "n4" [2 1] 3]
   [9 7 "n5" [3 0] 1] [10 8 "n1" [3 1] 2] [11 9 "n2" [3 2] 1]])

(defn w13
  "A W13 history: the writes, the fence, and every reader's answers over its
  log; (change reader pages) alters one reader's answers."
  [& {:keys [log log-of writes fence change]
      :or   {log w13-log, fence :ok, change (fn [_ pages] pages)}}]
  (let [log-of (or log-of (constantly log))]
    (concat (or writes (w13-writes))
            (w13-fence-ops fence)
            (mapcat (fn [[p r node shard per]]
                      (w13-reader-ops p r node shard (change r (w13-pages (log-of r) shard per))))
                    w13-readers))))

(defn- w13-without [v] (vec (remove #(= v (second %)) w13-log)))

(defn- w13-only [r f] (fn [r' pages] (if (= r r') (f pages) pages)))

(defn- anomaly-types [res] (set (map :type (:answer-anomalies res))))

(deftest w13-feed
  (testing "clean"
    (is (true? (:valid? (run (w13-checker) (w13))))))
  (testing "the fence partitions cover every shard"
    (is (every? (fn [[n ix]] (some #(= ix (feed/shard-of % n)) feed/fence-partitions))
                feed/shard-specs))
    (is (= 0xbf9cf968 (feed/fnv1a32 "foobar"))))
  (testing "an acknowledged push no reader read"
    (let [r (run (w13-checker) (w13 :log (w13-without 6)))]
      (is (false? (:valid? r)))
      (is (= [6] (map :value (:lost r))))))
  (testing "a message read twice in one answer"
    (let [r (run (w13-checker)
                 (w13 :change (w13-only 0 #(update-in % [0 :value] (fn [es] (into es es))))))]
      (is (false? (:valid? r)))
      (is (seq (:read-twice r)))))
  (testing "a push that failed, read"
    (let [r (run (w13-checker) (w13 :log (vec (sort-by first (conj w13-log [3 5 "k4" 3001])))))]
      (is (false? (:valid? r)))
      (is (= [5] (:failed-but-read r)))))
  (testing "a message no push sent"
    (let [r (run (w13-checker) (w13 :log (vec (sort-by first (conj w13-log [3 99 "k9" 3001])))))]
      (is (false? (:valid? r)))
      (is (= [99] (:never-sent r)))))
  (testing "part of a position in one answer"
    (let [r (run (w13-checker) (w13 :log-of #(if (= 1 %) (w13-without 3) w13-log)))]
      (is (false? (:valid? r)))
      (is (seq (:split-positions r)))))
  (testing "a hole: one reader skips a message the others read"
    (let [r (run (w13-checker) (w13 :log-of #(if (= 1 %) (w13-without 4) w13-log)))]
      (is (false? (:valid? r)))
      (is (= [[1 4 :hole]] (map (juxt :reader :value :type) (:holes r))))
      (is (empty? (:lost r)))))
  (testing "half a transaction of unknown outcome"
    (let [r (run (w13-checker) (w13 :writes (w13-writes :txn :info) :log (w13-without 3)))]
      (is (false? (:valid? r)))
      (is (contains? (set (map :type (:holes r))) :partial-transaction))))
  (testing "a late stamp: resolvedTs at a later message's stamp"
    (let [r (run (w13-checker) (w13 :change (w13-only 0 #(assoc-in % [0 :resolved] 2000))))]
      (is (false? (:valid? r)))
      (is (= [[0 2 2000]] (map (juxt :reader :next :resolved) (:resolved-unsafe r))))))
  (testing "stamps going back with position"
    (let [r (run (w13-checker) (w13 :log (assoc-in w13-log [3 3] 1500)))]
      (is (false? (:valid? r)))
      (is (= [2] (map :position (:stamps-not-rising r))))))
  (testing "a shard reader reading another shard"
    (let [r (run (w13-checker)
                 (w13 :change (w13-only 5 (fn [_] (w13-pages w13-log nil 1)))))]
      (is (false? (:valid? r)))
      (is (contains? (anomaly-types r) :wrong-shard))))
  (testing "an entry at or past its answer's next"
    (let [r (run (w13-checker) (w13 :change (w13-only 0 #(assoc-in % [0 :next] 1))))]
      (is (false? (:valid? r)))
      (is (contains? (anomaly-types r) :entry-out-of-range))))
  (testing "a reader whose answers do not chain"
    (let [r (run (w13-checker)
                 (w13 :change (w13-only 0 #(vec (concat (take 1 %) (drop 2 %))))))]
      (is (false? (:valid? r)))
      (is (seq (:chain-anomalies r)))))
  (testing "a message at two positions"
    (let [r (run (w13-checker)
                 (w13 :log-of #(if (= 1 %)
                                 (vec (sort-by first (conj (w13-without 4) [4 4 "k3" 3000])))
                                 w13-log)))]
      (is (false? (:valid? r)))
      (is (= [4] (map :value (:moved r))))))
  (testing "a push acknowledged first, at the later position"
    (let [r (run (w13-checker)
                 (w13 :log (into [[1 2 "k1" 1000] [1 3 "k2" 1001] [2 1 "k0" 2000]]
                                 (drop 3 w13-log))))]
      (is (false? (:valid? r)))
      (is (seq (:realtime-order r)))))
  (testing "resolvedTs back between two answers of one node"
    (let [back #(-> % (assoc-in [0 :resolved] 1500) (assoc-in [1 :resolved] 1200))
          r    (run (w13-checker) (w13 :change (w13-only 0 back)))]
      (is (false? (:valid? r)))
      (is (= 1 (:resolved-back-count r)))))
  (testing "resolvedTs back across a kill is listed, not judged"
    (let [kill [{:process :nemesis, :type :info, :f :kill, :value ["n1"]}
                {:process :nemesis, :type :info, :f :kill, :value ["n1"]}]
          back #(-> % (assoc-in [0 :resolved] 1500) (assoc-in [1 :resolved] 1200)
                    (assoc-in [1 :before] kill))
          r    (run (w13-checker) (w13 :change (w13-only 0 back)))]
      (is (true? (:valid? r)))
      (is (= 1 (:resolved-back-listed r)))))
  (testing "with --feed-relay: a clean history is valid"
    (let [r (run (w13-checker) (w13 :change (fn [_ pages] (mapv #(assoc % :relay? true) pages))))]
      (is (true? (:valid? r)))
      (is (= 0 (:resolved-back-relayed r)))))
  (testing "with --feed-relay: resolvedTs back between two answers of one node is listed, not judged"
    (let [back #(-> % (assoc-in [0 :resolved] 1500) (assoc-in [1 :resolved] 1200)
                    (assoc-in [0 :relay?] true) (assoc-in [1 :relay?] true))
          r    (run (w13-checker) (w13 :change (w13-only 0 back)))]
      (is (true? (:valid? r)))
      (is (= 0 (:resolved-back-count r)))
      (is (= 1 (:resolved-back-listed r)))
      (is (= 1 (:resolved-back-relayed r)))
      (is (= [0 [1500 1200]] ((juxt :reader :resolved) (first (:resolved-back-relayed-sample r)))))))
  (testing "with --feed-relay: a lost push and an unsafe resolvedTs are still violations"
    (let [relay (fn [r pages]
                  (cond-> (mapv #(assoc % :relay? true) pages)
                    (= r 0) (assoc-in [0 :resolved] 2000)))
          r     (run (w13-checker) (w13 :log (w13-without 6) :change relay))]
      (is (false? (:valid? r)))
      (is (= [6] (map :value (:lost r))))
      (is (= [[0 2 2000]] (map (juxt :reader :next :resolved) (:resolved-unsafe r))))))
  (testing "a reader that never reached the fence"
    (let [r (run (w13-checker)
                 (w13 :change (w13-only 1 #(assoc-in % [(dec (count %)) :done?] false))))]
      (is (false? (:valid? r)))
      (is (= [1] (:unfinished r)))))
  (testing "no fence: unknown"
    (let [r (run (w13-checker)
                 (w13 :fence :fail
                      :log (vec (remove #(neg? (second %)) w13-log))
                      :change (fn [_ pages]
                                (if (seq pages)
                                  (assoc-in pages [(dec (count pages)) :done?] false)
                                  pages))))]
      (is (= :unknown (:valid? r))))))

(deftest w5-drain-outlasts-a-lease
  ; Campaign 3, bin-pipeline-part: each thread's drain ended after eight empty
  ; pops (about 2.6 s), before the 3 s lease of a pop whose answer was lost
  ; ran out, and the 186 messages behind it counted as lost. A thread now
  ; reads the end state only once it has also been quiet for `quiet-ns`.
  (let [quiet 1000
        ops   (gt/perfect (gen/clients (gen/each-thread
                                         (pipeline/->ProcessUntilEmpty 2 quiet 0 nil false 0))))
        by-p  (group-by :process ops)]
    (is (= 2 (count by-p)) "one drain a client thread")
    (doseq [[p os] by-p]
      (let [[procs [fin & more]] (split-with #(= :process (:f %)) os)]
        (is (= :final-read (:f fin)) (str "thread " p))
        (is (empty? more) "one final read, then nothing")
        (is (<= quiet (- (:time fin) (:time (first procs))))
            (str "thread " p " read the end state after "
                 (- (:time fin) (:time (first procs))) " ns of quiet"))))
    (testing "with no quiet time, `need` empty pops end it, as before"
      (let [ops (gt/perfect (gen/clients (gen/each-thread
                                           (pipeline/->ProcessUntilEmpty 2 0 0 nil false 0))))]
        (is (every? #(= [:process :process :final-read] (map :f %))
                    (vals (group-by :process ops))))))))

(deftest a-fired-s3-crash-point-restarts-the-node-once-without-it
  ; Campaign 3, s3sink-crash-before_commit: QUEEN_S3_CRASH_AT aborts the broker
  ; every time the sink reaches the point, on every node, so with
  ; `before_commit` nothing was ever committed (28 aborts). The wrapper starts
  ; the node again at once without the point, and keeps it off.
  (let [d    (str (java.nio.file.Files/createTempDirectory
                    "queen-wrapper" (make-array java.nio.file.attribute.FileAttribute 0)))
        p    #(str d "/" %)
        fake (p "fake-queen.sh")
        log  (p "queen.log")
        run  (p "run.sh")]
    (spit fake (str "#!/usr/bin/env bash\n"
                    "if [ ! -e " (p "ran") " ]; then\n"
                    "  touch " (p "ran") "\n"
                    "  echo \"ERROR queen-s3: QUEEN_S3_CRASH_AT fired: aborting at=$QUEEN_S3_CRASH_AT\"\n"
                    "  kill -ABRT $$\n"
                    "fi\n"
                    "echo \"started again, crash point: ${QUEEN_S3_CRASH_AT:-none}\"\n"))
    (.setExecutable (java.io.File. ^String fake) true)
    (spit run (str "#!/usr/bin/env bash\nexport QUEEN_S3_CRASH_AT=before_commit\n"
                   (qdb/wrapper-loop {:bin fake, :log log, :fired (p "data/s3-crash-fired")
                                      :pid (p "queen.pid"), :wrapper-pid (p "wrapper.pid")})))
    (let [r   (shell/sh "bash" "-c" (str "bash " run " >> " log " 2>&1"))
          out (slurp log)]
      (is (zero? (:exit r)) out)
      (is (re-find #"queen exited rc=134" out) out)
      (is (re-find #"restarting without it" out) out)
      (is (re-find #"started again, crash point: none" out) out)
      (is (.exists (java.io.File. ^String (p "data/s3-crash-fired")))))))

(deftest a-fired-test-fault-restarts-the-node-once-without-it
  ; --crash-points arms QUEEN_TEST_FAULTS (rsm/faults.rs), which self-SIGKILLs
  ; (rc=137) before the entry commits. Without disarming on restart, log replay
  ; would hit the same point again forever; external kill -9 still stays down.
  (let [d    (str (java.nio.file.Files/createTempDirectory
                    "queen-fault-wrapper" (make-array java.nio.file.attribute.FileAttribute 0)))
        p    #(str d "/" %)
        fake (p "fake-queen.sh")
        log  (p "queen.log")
        run  (p "run.sh")]
    (spit fake (str "#!/usr/bin/env bash\n"
                    "if [ ! -e " (p "ran") " ]; then\n"
                    "  touch " (p "ran") "\n"
                    "  echo \"fault: crash point move.apply_frozen fired — killing this process now (test only)\" >&2\n"
                    "  kill -KILL $$\n"
                    "fi\n"
                    "echo \"started again, faults: ${QUEEN_TEST_FAULTS:-none}\"\n"))
    (.setExecutable (java.io.File. ^String fake) true)
    (spit run (str "#!/usr/bin/env bash\nexport QUEEN_TEST_FAULTS=move.apply_frozen\n"
                   (qdb/wrapper-loop {:bin fake, :log log
                                      :fired (p "data/s3-crash-fired")
                                      :fault-fired (p "data/test-faults-fired")
                                      :pid (p "queen.pid"), :wrapper-pid (p "wrapper.pid")})))
    (let [r   (shell/sh "bash" "-c" (str "bash " run " >> " log " 2>&1"))
          out (slurp log)]
      (is (zero? (:exit r)) out)
      (is (re-find #"queen exited rc=137" out) out)
      (is (re-find #"QUEEN_TEST_FAULTS point fired; restarting without it" out) out)
      (is (re-find #"started again, faults: none" out) out)
      (is (.exists (java.io.File. ^String (p "data/test-faults-fired")))))))

