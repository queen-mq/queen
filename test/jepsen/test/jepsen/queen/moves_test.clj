(ns jepsen.queen.moves-test
  "Moves between sub-clusters: the owners a namespace can have over time,
  and the owner check on crafted histories, a clean one, then one per
  planted fault. No cluster."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]
                    [nemesis :as nemesis]
                    [store :as store]
                    [util :as util]]
            [jepsen.queen.core :as core]
            [jepsen.queen.http :as qh]
            [jepsen.queen.moves :as m]
            [jepsen.queen.namespaces :as nsm]))

(def inf Long/MAX_VALUE)

(def sc-test
  "Two sub-clusters: jns1 starts in sub-cluster 1, jns2 in sub-cluster 0."
  {:name "moves-synthetic", :start-time (util/local-time)
   :nodes ["n1" "n2" "n3" "n4" "n5" "n6"], :sub-clusters [3 3], :move-namespaces 2})

(deftest owners-over-time
  (testing "a move that took the namespace: the source, then either, then the target"
    (let [segs (m/segments 1 [{:from 1, :to 0, :start 10, :end 20, :took? true}])]
      (is (= [[0 10 #{1}] [10 20 #{0 1}] [20 inf #{0}]] segs))
      (is (= #{1} (m/possible-owners segs 0 5)))
      (is (= #{0 1} (m/possible-owners segs 5 12)))
      (is (= #{0} (m/possible-owners segs 25 30)))))
  (testing "a move called off: the source before and after it"
    (let [segs (m/segments 1 [{:from 1, :to 0, :start 10, :end 20, :took? false}])]
      (is (= #{1} (m/possible-owners segs 25 30)))))
  (testing "a move never seen ending: either from its start on"
    (let [segs (m/segments 1 [{:from 1, :to 0, :start 10}])]
      (is (= #{0 1} (m/possible-owners segs 50 60)))))
  (testing "a move back: the owner follows both"
    (let [segs (m/segments 1 [{:from 1, :to 0, :start 10, :end 20, :took? true}
                              {:from 0, :to 1, :start 30, :end 40, :took? true}])]
      (is (= #{0} (m/possible-owners segs 22 28)))
      (is (= #{1} (m/possible-owners segs 45 50))))))

(defn hist
  "ops as [time op]: the history with those times."
  [timed]
  (h/history (map (fn [[t op]] (assoc op :time t)) timed)))

(defn nem
  "A nemesis op: its invocation at t (value nil), its value at t+1."
  [t f v]
  [[t {:process :nemesis, :type :info, :f f, :value nil}]
   [(inc t) {:process :nemesis, :type :info, :f f, :value v}]])

(defn put-op
  "A client write of ns at [t0, t1], answered by sub-cluster `served`."
  [p t0 t1 ns served]
  [[t0 {:process p, :type :invoke, :f :write, :value [1 2]}]
   [t1 {:process p, :type :ok, :f :write, :value [1 2], :ns ns, :served served}]])

(defn a-move
  "jns1 moved from sub-cluster 1 to 0: started at 10, polled at 14, seen
  ended (`step`) at 30."
  [step]
  (concat (nem 10 :start-move {:id "m1", :ns "jns1", :from 1, :to 0})
          (nem 14 :poll-move {:id "m1", :ns "jns1", :step "copyingMessages", :ended? false
                              :from 1, :to 0})
          (nem 30 :poll-move {:id "m1", :ns "jns1", :step step, :ended? true, :from 1, :to 0})))

(defn owners
  [timed]
  (m/check-owners sc-test (hist (sort-by first timed))))

(deftest owner-check
  (testing "clean: the source before, either during, the target after"
    (let [r (owners (concat (a-move "keeping")
                            (put-op 0 5 6 "jns1" 1)
                            (put-op 1 12 13 "jns1" 1)
                            (put-op 2 16 17 "jns1" 0)
                            (put-op 3 35 36 "jns1" 0)
                            (put-op 4 40 41 "jns2" 0)
                            (put-op 0 42 43 "jepsen" 0)))]
      (is (true? (:valid? r)) (pr-str r))
      (is (= 6 (:ops-checked r)))
      (is (= [1 1 0 0] ((juxt :moves :moves-took :moves-called-off :moves-unended) r)))))
  (testing "the old owner answers after the move was seen taking the namespace"
    (let [r (owners (concat (a-move "keeping") (put-op 3 35 36 "jns1" 1)))]
      (is (false? (:valid? r)))
      (is (= [{:served 1, :could-be #{0}}]
             (map #(select-keys % [:served :could-be]) (:wrong-owner r))))))
  (testing "the target answers before the move started"
    (is (false? (:valid? (owners (concat (a-move "keeping") (put-op 3 5 8 "jns1" 0)))))))
  (testing "the target answers after a move that was called off"
    (is (false? (:valid? (owners (concat (a-move "calledOff") (put-op 3 35 36 "jns1" 0)))))))
  (testing "an op that spans the move may be answered by either"
    (is (true? (:valid? (owners (concat (a-move "keeping") (put-op 3 5 35 "jns1" 0)))))))
  (testing "a namespace that never moves keeps its owner: jns2 in sub-cluster 0, the default in 0"
    (is (false? (:valid? (owners (put-op 3 5 6 "jns2" 1)))))
    (is (false? (:valid? (owners (put-op 3 5 6 "jepsen" 1)))))))

(deftest a-copy-that-is-wrong-fails-the-test
  (let [off (fn [poll error]
              (concat (nem 10 :start-move {:id "m1", :ns "jns1", :from 1, :to 0})
                      (nem 30 poll {:id "m1", :ns "jns1", :step "calledOff", :ended? true
                                    :from 1, :to 0, :error error})))]
    (testing "whether a poll saw it or the wait at the end"
      (doseq [poll [:poll-move :end-moves]
              error [{:code "copy_differs", :message "the copy differs from the source: 7 against 8"}
                     {:code    "namespace_has_data"
                      :message "this group holds rows of the namespace though it does not own it"}]
              :let [r (owners (off poll error))]]
        (is (false? (:valid? r)) (pr-str r))
        (is (= [{:id "m1", :ns "jns1", :from 1, :to 0, :error error}] (:copy-faults r)))))
    (testing "a move that a fault calls off is no fault of the copy"
      (doseq [error [nil
                     "no move ended in time"
                     {:code "driver_stopped", :message "the node that ran it stopped"}
                     {:code "move_not_here", :message "the namespace is not frozen for this move any more"}
                     {:code    "namespace_has_data"
                      :message "sub-cluster 0 has timers of queue \"q\", which is not there any more"}]
              :let [r (owners (off :poll-move error))]]
        (is (true? (:valid? r)) (pr-str r))
        (is (= 1 (:moves-called-off r)))))))

(deftest owner-check-of-a-home-move
  (testing "the names no row places go with the tenant's home; the placed ones stay"
    (let [moved (concat (nem 10 :start-move {:id "m1", :ns m/home, :from 0, :to 1})
                        (nem 30 :poll-move {:id "m1", :ns m/home, :step "keeping", :ended? true
                                            :from 0, :to 1}))]
      (is (true? (:valid? (owners (concat moved
                                          (put-op 0 5 6 "jepsen" 0)
                                          (put-op 1 12 13 nil 1)
                                          (put-op 2 35 36 "jepsen" 1)
                                          (put-op 3 37 38 nil 1)
                                          (put-op 4 40 41 "jns1" 1)
                                          (put-op 0 42 43 "jns2" 0))))))
      (is (= 1 (:homes-took (owners moved))))
      (is (false? (:valid? (owners (concat moved (put-op 3 35 36 "jepsen" 0))))))
      (is (false? (:valid? (owners (concat moved (put-op 3 35 36 "jns2" 1))))))))
  (testing "a Kafka bucket goes with the home until a move of its own takes it"
    (let [move  (fn [t id ns from to step]
                  (concat (nem t :start-move {:id id, :ns ns, :from from, :to to})
                          (nem (+ t 5) :poll-move {:id id, :ns ns, :step step, :ended? true
                                                   :from from, :to to})))
          moves (concat (move 10 "m1" m/home 0 1 "keeping")
                        (move 20 "m2" "kafka-7" 1 0 "calledOff")
                        (move 30 "m3" m/home 1 0 "keeping")
                        (move 40 "m4" "kafka-7" 0 1 "keeping")
                        (move 50 "m5" m/home 0 1 "keeping")
                        (move 60 "m6" m/home 1 0 "keeping"))
          at    (fn [t served] (put-op 0 t (inc t) "kafka-7" served))]
      (is (true? (:valid? (owners (concat moves (at 5 0) (at 17 1) (at 27 1) (at 37 0)
                                          (at 47 1) (at 70 1))))))
      (is (false? (:valid? (owners (concat moves (at 37 1))))))
      (is (false? (:valid? (owners (concat moves (at 70 0)))))))))

(deftest owner-check-without-moves
  (testing "namespace groups: jns<g> answered by group g, the default namespace by group 0"
    (let [t {:namespace-groups 2}]
      (is (true? (:valid? (m/check-owners t (hist (concat (put-op 0 1 2 "jns1" 1)
                                                         (put-op 1 3 4 "jns2" 2)
                                                         (put-op 2 5 6 "jepsen" 0)))))))
      (is (false? (:valid? (m/check-owners t (hist (put-op 0 1 2 "jns2" 1)))))))))

(deftest an-undo-that-is-refused-is-no-move
  ; Campaign 16, mv-home-kvttl-move-c3 (2026-12-25): the refusal named the move
  ; in its way. The checker had an undo that nobody made, with that one's end,
  ; and called every answer after it one of the wrong sub-cluster.
  (let [undo (fn [answer]
               (let [state (atom {:current {:id "m-1", :ns "jns1", :plan {:undo? true}
                                            :started (System/nanoTime)}})
                     row   {:id "m-1", :step "keeping", :from 1, :to 0, :canUndo true}]
                 (with-redefs [qh/client       (constantly nil)
                               ; No node's name is looked up: whether one is
                               ; found depends on the network.
                               qh/broker-url   identity
                               nsm/move-status (constantly {:status 200, :body row})
                               qh/request!     (constantly answer)]
                   (let [op (nemesis/invoke! (m/move-nemesis nil state) sc-test
                                             {:process :nemesis, :type :info, :f :poll-move})]
                     {:in-flight (:id (:current @state))
                      :undone    (map :id (m/moves-of (hist (nem 5 :poll-move (:value op)))))}))))]
    (is (= {:in-flight nil, :undone []}
           (undo {:status 409, :body {:code "move_running", :move "m-2"}})))
    (is (= {:in-flight "m-3", :undone ["m-3"]}
           (undo {:status 202, :body {:id "m-3"}}))
        "one that started is the move in flight, and one of the owner check's")))

(deftest steps
  (testing "a step reached at or past it; an ended move past every step it passed"
    (is (m/reached? "frozen" "frozen"))
    (is (m/reached? "keeping" "frozen"))
    (is (not (m/reached? "copyingRows" "frozen")))
    (is (not (m/reached? "calledOff" "registered")))))

(deftest sub-cluster-layout
  (testing "3,3: n1-n3 are sub-cluster 0, n4-n6 sub-cluster 1"
    (is (= [["n1" "n2" "n3"] ["n4" "n5" "n6"]] (nsm/sub-clusters sc-test)))
    (is (= 1 (nsm/sub-cluster-of sc-test "n5")))
    (is (= {0 ["n1" "n2" "n3"], 1 ["n4" "n5" "n6"]} (nsm/group-nodes sc-test (:nodes sc-test)))))
  (testing "raft node ids count from 1 in each sub-cluster"
    (let [node-of (nsm/node-of sc-test (:nodes sc-test))]
      (is (= "n2" (node-of 0 2)))
      (is (= "n5" (node-of 1 2)))
      (is (nil? (node-of 1 4)))))
  (testing "jns1 starts in sub-cluster 1, jns2 in 0; both move"
    (is (= [1 0] (map #(nsm/home-of sc-test %) [1 2])))
    (is (= ["jns1" "jns2"] (nsm/movable sc-test)))))

(deftest the-panic-checker-sees-a-node-the-apply-backstop-stopped
  ; 2026-12-19, local moves rig: I18 stopped all three nodes of a
  ; sub-cluster, and the register run that hit it came back valid. The
  ; checker looked only for panics, poisoned locks and NA-QLOG-I1, and a
  ; refused entry logs none of them. The lines are n1's, as logged.
  (let [d      (str (java.nio.file.Files/createTempDirectory
                      "queen-panic-checker" (make-array java.nio.file.attribute.FileAttribute 0)))
        test   {:name "t", :start-time "s", :nodes ["n1" "n2" "n3"], :faults #{:kill}}
        write! (fn [node & lines]
                 (let [f (io/file d "t" "s" node "queen.log")]
                   (io/make-parents f)
                   (spit f (str (str/join "\n" lines) "\n"))))
        check  #(with-redefs [store/base-dir d]
                  (checker/check (core/panic-checker) test [] {}))
        gate   (str "2026-12-19T12:35:24.910888Z ERROR rsm: apply refused at the gate: this node "
                    "stops here (§12.1 Fatal) error=apply: I18: the entry's kv version base is 386, "
                    "meta says 815 applied=373 durable=347")
        failed (str "2026-12-19T12:35:24.914819Z ERROR rsm: APPLY FAILED at entry 374 (term 7), a "
                    "DETERMINISTIC refusal: every node that applies this entry stops on it, and a "
                    "restart replays it and stops again. To step over it without a code change, set "
                    "QUEEN_RAFT_APPLY_SKIP=374:1335d737d02ac096")
        local  (str "2026-12-19T12:35:24.914819Z ERROR rsm: APPLY FAILED at entry 374 (term 7), a "
                    "NODE-LOCAL failure (I/O, space, or this node's own files): the other nodes "
                    "apply this entry. Do NOT set QUEEN_RAFT_APPLY_SKIP for it")]
    (write! "n1" "2026-12-19T12:35:20.000000Z  INFO rsm: leader elected")
    (is (true? (:valid? (check))) "a clean log")
    (write! "n2" gate)
    (is (false? (:valid? (check))) "a gate refusal (I5, I16, I18) stops the node")
    (write! "n2" failed)
    (is (false? (:valid? (check))) "a deterministic refusal stops every node that applies it")
    (write! "n2" gate failed)
    (is (= 2 (:count (check))) "each line is listed")
    (write! "n2" local)
    (is (true? (:valid? (check)))
        "a node-local failure (a full disk, I/O) is the fault's, judged as before")))
