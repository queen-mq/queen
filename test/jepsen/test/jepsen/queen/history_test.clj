(ns jepsen.queen.history-test
  "W35 (completed retention under readers of history): the checker on a clean
  crafted history, then one history per planted bug. No cluster."
  (:require [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]
                    [util :as util]]
            [jepsen.queen.workload.history :as w]
            [jepsen.queen.workload.routing :as r]))

(def test-map
  {:name "history-synthetic", :start-time (util/local-time), :nodes ["n1"], :faults #{}})

(defn at
  "Op m, sent at second s and answered a tenth of a second later."
  [s m type extra]
  (let [t (long (* s 1e9))]
    [(assoc m :type :invoke, :time t)
     (merge (assoc m :type type, :time (+ t 100000000)) extra)]))

(def pushed {"jep-ha" [0 1 2 3], "jep-hb" [10 11 12 13], "jep-hc" [20 21]})

(defn delivery [v offset]
  {:v v, :txn (r/txn-id v), :pid "p", :partition "w0", :offset offset, :lease (str "l" v)
   :attempt 1, :ack :acked, :headers (r/headers v), :data (r/payload v)})

(defn takes [c] (filter (:matches? c) (pushed (:source c))))

(defn delivered-by
  "Consumer c delivers vs at second s, all acked."
  [s c vs]
  (at s {:process 1, :f :dequeue, :value nil, :reader (:reader c)} :ok
      {:value (vec vs), :lease-s 3, :status 200
       :msgs  (vec (map-indexed (fn [i v] (delivery v i)) vs))}))

(defn- alone
  "Each op (its invocation and its completion) by a process of its own."
  [ops]
  (map-indexed (fn [i op] (map #(cond-> % (not= :nemesis (:process %)) (assoc :process i)) op)) ops))

(defn run
  "The clean history: pushed at 10 s, the readers made at 12 s and consumed at
  40 s, the links made at 17 s. `gets` changes what a consumer delivers,
  `made-at` when the readers are made, `moved` the log starts at the end."
  [& {:keys [gets made-at linked-at moved] :or {gets identity, made-at 12, linked-at 17, moved 1}}]
  (let [ops (concat
              (for [[q vs] pushed, v vs]
                (at 10 {:process 0, :f :enqueue, :value v, :queue q} :ok {:partition "w0"}))
              (for [c w/readers]
                (at made-at {:process 2, :f :make, :value nil, :reader (:reader c)} :ok {:msgs []}))
              [(at linked-at {:process 3, :f :forward, :value nil} :ok
                   {:msgs [{:v 20, :partition "w0"} {:v 21, :partition "w0"}]})]
              (for [c w/all-readers] (delivered-by 40 c (get (gets {}) (:reader c) (takes c))))
              [(at 80 {:process 0, :f :watermarks, :value nil} :ok
                   {:value (into {} (for [q w/sources] [q {"w0" {:log-start moved, :hwm 4}}]))})])]
    (checker/check (w/history-checker) test-map
                   (h/history (map-indexed (fn [i op] (assoc op :index i))
                                           (sort-by :time (apply concat (alone ops)))))
                   {})))

(deftest w35-history
  (testing "clean"
    (let [res (run)]
      (is (true? (:valid? res)) (pr-str res))
      ; jep-hr0 and 3 take four, 1 and 2 two; the groups two each.
      (is (= (+ 4 2 2 4 (* 4 2)) (:history-due res)))
      (is (= 2 (:linked-when-old res)))))
  (testing "a reading queue that never delivers what was there when it was made"
    (let [res (run :gets #(assoc % "hr0" [2 3]))]
      (is (false? (:valid? res)))
      (is (= 2 (:history-lost res)))
      (is (= [0 1] (get-in res [:readers "hr0" :lost])))))
  (testing "a filtered group that misses one"
    (let [res (run :gets #(assoc % "hf1" [10]))]
      (is (false? (:valid? res)))
      (is (= [12] (get-in res [:readers "hf1" :lost])))))
  (testing "a linked message whose target never delivered it"
    (let [res (run :gets #(assoc % "links" [21]))]
      (is (false? (:valid? res)))
      (is (= [20] (get-in res [:readers "links" :lost])))))
  (testing "a message the ordinary group never got"
    (is (false? (:valid? (run :gets #(assoc % "all-a" [0 1 2]))))))
  (testing "a delivery the where does not take, and one nobody pushed"
    (is (= 1 (get-in (run :gets #(assoc % "hf0" [10 12 11])) [:readers "hf0" :foreign-count])))
    (is (= 1 (get-in (run :gets #(assoc % "hr0" [0 1 2 3 99])) [:readers "hr0" :foreign-count]))))
  (testing "one message at two offsets"
    (is (= [20] (get-in (run :gets #(assoc % "links" [20 21 20])) [:readers "links" :two-messages]))))
  (testing "messages old enough to be gone before the reader was made are not asked of it"
    (let [res (run :made-at 30 :gets #(assoc % "hr0" []))]
      (is (= 0 (get-in res [:readers "hr0" :lost-count])))
      ; And then the test showed nothing.
      (is (= :unknown (:valid? res)))))
  (testing "no link of a message that could have been removed"
    (is (= :unknown (:valid? (run :linked-at 12)))))
  (testing "retention removed nothing"
    (is (false? (:valid? (run :moved 0))))))
