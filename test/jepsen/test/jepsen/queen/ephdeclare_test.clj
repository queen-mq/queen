(ns jepsen.queen.ephdeclare-test
  "W36 (ephemeral queues declared under load): the checker on crafted
  histories. No cluster."
  (:require [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]
                    [util :as util]]
            [jepsen.queen.workload.ephdeclare :as w]))

(defn- pair [s m type extra]
  (let [t (long (* s 1e9))]
    [(assoc m :type :invoke, :time t)
     (merge (assoc m :type type, :time (+ t 1000000)) extra)]))

(defn declared [s k] (pair s {:process 0, :f :declare, :value k} :ok {:node "n1"}))
(defn push [s k v] (pair s {:process 1, :f :push, :value v, :k k} :ok {:node "n5", :partition "e0"}))
(defn popped [s k vs]
  (pair s {:process 2, :f :pop, :value nil, :k k} :ok {:partition "e0", :msgs (mapv #(hash-map :v %) vs)}))
(defn nemesis [s f] [{:process :nemesis, :type :info, :f f, :value nil, :time (long (* s 1e9))}])

(defn- alone
  "Each op (its invocation and its completion) by a process of its own."
  [ops]
  (map-indexed (fn [i op] (map #(cond-> % (not= :nemesis (:process %)) (assoc :process i)) op)) ops))

(defn run [& ops]
  (checker/check (w/ephdeclare-checker)
                 {:name "ephdeclare-synthetic", :start-time (util/local-time), :nodes ["n1"], :faults #{}}
                 (h/history (map-indexed (fn [i op] (assoc op :index i))
                                         (sort-by :time (apply concat (alone ops)))))
                 {}))

(deftest w36-ephdeclare
  (testing "clean"
    (let [res (run (declared 1 0) (push 2 0 7) (popped 3 0 [7]))]
      (is (true? (:valid? res)))
      (is (= 1 (:pushes-judged res)))))
  (testing "acknowledged, and read by nobody"
    (let [res (run (declared 1 0) (push 2 0 7) (push 2.5 0 8) (popped 3 0 [8]))]
      (is (false? (:valid? res)))
      (is (= {0 1} (:lost-by-queue res)))
      (is (= 7 (:value (first (:lost res)))))))
  (testing "the same number delivered from another queue does not count"
    (let [res (run (declared 1 0) (declared 1 1) (push 2 0 7) (popped 3 1 [7]))]
      (is (= 1 (:lost-count res)))
      (is (= [[1 7]] (:invented res)))))
  (testing "a push from before the declaration was answered is not judged"
    (is (= :unknown (:valid? (run (push 0.5 0 7) (declared 1 0))))))
  (testing "a fault while the queue lived: counted, not judged"
    (let [res (run (declared 1 0) (push 2 0 7) (nemesis 4 :kill) (nemesis 5 :start)
                   (declared 40 1) (push 41 1 9) (popped 42 1 [9]))]
      (is (true? (:valid? res)))
      (is (= 1 (:queues-judged res)))
      (is (= 1 (:lost-elsewhere-count res)))))
  (testing "a rolling restart is over once it is answered"
    (let [res (run (nemesis 1 :rolling-restart)
                   [(assoc (first (nemesis 4 :rolling-restart)) :value [{:node "n1"}])]
                   (declared 13 0) (push 13.5 0 7) (popped 13.6 0 [7])
                   (declared 20 1) (push 21 1 9) (popped 22 1 [9]))]
      (is (= 1 (:queues-judged res)))
      (is (true? (:valid? res)))))
  (testing "a queue declared in the ten seconds after a fault is not judged"
    (is (= :unknown (:valid? (run (nemesis 4 :kill) (nemesis 5 :start)
                                  (declared 12 0) (push 13 0 7)))))))
