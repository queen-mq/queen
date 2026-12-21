(ns jepsen.queen.ephemeral-test
  "W20 (ephemeral queues): the checker on crafted histories. No cluster."
  (:require [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]
                    [util :as util]]
            [jepsen.queen.workload.ephemeral :as w]))

(defn test-map [faults]
  {:name "eph-synthetic", :start-time (util/local-time), :nodes ["n1"], :faults faults})

(defn hist [ops]
  (h/history (map-indexed (fn [i op] (assoc op :time (* 1000000 i))) ops)))

(defn push [v p]
  [{:process 0, :type :invoke, :f :push, :value v}
   {:process 0, :type :ok, :f :push, :value v, :partition p}])

(defn pop-op [g p vs]
  [{:process 1, :type :invoke, :f :pop, :value nil, :group g, :partition p}
   {:process 1, :type :ok, :f :pop, :value nil, :group g, :partition p
    :msgs (mapv (fn [v] {:id (str "e:x:" p ":" v), :v v, :partition p, :attempts 1}) vs)}])

(def clean
  (concat (push 0 "e0") (push 1 "e0") (push 2 "e1")
          (pop-op "gl" "e0" [0 1]) (pop-op "gc" "e0" [0 1])
          (pop-op "gl" "e1" [2]) (pop-op "gc" "e1" [2])))

(defn run
  ([ops] (run #{} ops))
  ([faults ops] (checker/check (w/checker) (test-map faults) (hist ops) {})))

(deftest w20-ephemeral
  (testing "clean"
    (is (:valid? (run clean))))
  (testing "a delivered message nobody pushed"
    (let [res (run (concat clean (pop-op "gl" "e1" [9])))]
      (is (= [9] (:invented res)))))
  (testing "a commitOnDelivery message delivered twice"
    (let [res (run (concat clean (pop-op "gc" "e0" [1])))]
      (is (= [1] (:cod-delivered-twice res)))))
  (testing "two messages of a partition in one answer, against real time"
    (let [res (run (concat (push 0 "e0") (push 1 "e0")
                           (pop-op "gl" "e0" [1 0]) (pop-op "gc" "e0" [0 1])))]
      (is (seq (:out-of-order res)))))
  (testing "an acknowledged push a group never got: judged without kills"
    (let [res (run (concat clean (push 3 "e2") (pop-op "gl" "e2" [3])))]
      (is (not (:valid? res)))
      (is (= 1 (get-in res [:missing "gc" :count])))))
  (testing "the same loss under kills: by design, counted only"
    (let [res (run #{:kill} (concat clean (push 3 "e2") (pop-op "gl" "e2" [3])))]
      (is (:valid? res))
      (is (false? (:loss-judged? res))))))

(deftest reordered-at-a-handover
  ; Every campaign: eph-restart, -kill, -part, -pause failed on pairs pushed
  ; across a hand-over, which ephemeral queues do not keep in order.
  (let [nem (fn [f] [{:process :nemesis, :type :info, :f f, :value nil}])]
    (testing "an inversion across a restart: counted, not judged"
      (let [res (run #{:restart} (concat (push 0 "e0") (nem :restart) (push 1 "e0")
                                          (pop-op "gl" "e0" [1 0]) (pop-op "gc" "e0" [0 1])))]
        (is (:valid? res) (pr-str res))
        (is (empty? (:out-of-order res)))
        (is (= 1 (get-in res [:reordered-at-handover :count])))))
    (testing "and across a partition, from its start to its heal"
      (let [res (run #{:partition} (concat (nem :start-partition) (push 0 "e0") (push 1 "e0")
                                            (nem :stop-partition)
                                            (pop-op "gl" "e0" [1 0]) (pop-op "gc" "e0" [0 1])))]
        (is (:valid? res) (pr-str res))))
    (testing "an inversion with no fault near it is still judged"
      (let [at  (fn [t op] (assoc op :time (* 1000000000 t)))
            ops (concat [(at 0 {:process :nemesis, :type :info, :f :restart, :value nil})]
                        (map at [30 31 32 33] (concat (push 0 "e0") (push 1 "e0")))
                        (map at [34 35 36 37] (concat (pop-op "gl" "e0" [1 0]) (pop-op "gc" "e0" [0 1]))))
            res (checker/check (w/checker) (test-map #{:restart}) (h/history ops) {})]
        (is (not (:valid? res)) (pr-str res))
        (is (seq (:out-of-order res)))))))

(deftest reordered-across-a-move-step-fault-or-an-undo
  ; Campaign 12, mv-eph-step (2026-12-21): a :poll-move paused n5 (its
  ; value's :fired), the next poll saw the move end and started its undo
  ; (:undo), the undo ran 33 s, then :heal-move resumed n5, which handed
  ; its rings over: a pair pushed 54 s in came out of order (pop 20249,
  ; e5). No window covered it: handover-windows skipped the moves
  ; nemesis's ops, and move-windows took moves from :start-move only.
  (let [at   (fn [t op] (assoc op :time (long (* t 1e9))))
        nem  (fn [t f v] [(at t {:process :nemesis, :type :info, :f f, :value nil})
                          (at (+ t 0.01) {:process :nemesis, :type :info, :f f, :value v})])
        ; b acknowledged at t+0.1, a sent at t+0.2, one answer gives a first.
        swap (fn [t a b]
               (map at [t (+ t 0.1) (+ t 0.2) (+ t 0.3) (+ t 0.5) (+ t 0.6)]
                    (concat (push b "e0") (push a "e0") (pop-op "gl" "e0" [a b]))))
        mv   (fn [id step ended? & {:as more}]
               (merge {:id id, :ns "jns1", :step step, :ended? ended?, :from 1, :to 0} more))
        judge (fn [ops]
                (let [res (checker/check (w/checker) (test-map #{:move-step})
                                         (h/history (sort-by :time ops)) {})]
                  [(map (juxt :first :then) (:out-of-order res))
                   (get-in res [:reordered-at-handover :count])]))]
    (testing "a kill or pause a poll fired: excused from that poll to its heal and 10 s
              after, though the move ended long before; outside, still judged"
      ; The move's own window: 0 to its end (1 s) + 10 s. The pause's: the
      ; firing poll (0.1 s) to the heal's completion (40 s) + 10 s.
      (is (= [[[61 60]] 1]
             (judge (concat (nem 0 :start-move {:id "m1", :ns "jns1", :from 1, :to 0, :via :post
                                                :plan {:fault {:step "registered", :role :source
                                                               :how :pause}}})
                            (nem 0.1 :poll-move (mv "m1" "registered" false
                                                    :fired {:step "registered", :role :source
                                                            :how :pause, :node "n5"
                                                            :seen "registered", :late false}))
                            (nem 1 :poll-move (mv "m1" "keeping" true))
                            (nem 40 :heal-move :healed)
                            (swap 30 31 30)
                            (swap 60 61 60))))))
    (testing "an undo a poll started: a move, from that poll until a poll sees it end, and
              10 s after; outside, still judged"
      ; m1's window: 0 to 1 s + 10 s. Its undo m2's: the poll at 1 s to the
      ; poll that sees it end (30 s) + 10 s.
      (is (= [[[61 60]] 1]
             (judge (concat (nem 0 :start-move {:id "m1", :ns "jns1", :from 1, :to 0, :via :post
                                                :plan {:undo? true}})
                            (nem 1 :poll-move (mv "m1" "keeping" true
                                                  :undo {:status 201, :id "m2", :ns "jns1"
                                                         :from 0, :to 1}))
                            (nem 2 :poll-move (mv "m2" "copyingMessages" false :from 0 :to 1))
                            (nem 30 :poll-move (mv "m2" "keeping" true :from 0 :to 1))
                            (nem 30.1 :heal-move :healed)
                            (swap 20 21 20)
                            (swap 60 61 60))))))
    (testing "an undo the broker refused (no id) opens nothing"
      (is (= [[[21 20]] 0]
             (judge (concat (nem 0 :start-move {:id "m1", :ns "jns1", :from 1, :to 0, :via :post
                                                :plan {:undo? true}})
                            (nem 1 :poll-move (mv "m1" "keeping" true
                                                  :undo {:status 409, :id nil, :ns "jns1"
                                                         :from 0, :to 1}))
                            (nem 1.1 :heal-move :healed)
                            (swap 20 21 20))))))
    (testing "a fault with no heal in the history lasts to its end"
      (is (= [[] 1]
             (judge (concat (nem 0 :start-move {:id "m1", :ns "jns1", :from 1, :to 0, :via :post})
                            (nem 0.1 :poll-move (mv "m1" "keeping" true
                                                    :fired {:how :kill, :node "n4", :late true}))
                            (swap 300 301 300))))))))
