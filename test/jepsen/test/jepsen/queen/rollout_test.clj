(ns jepsen.queen.rollout-test
  "Tests that change the cluster while it runs, --nemesis upgrade and switch:
  that a test map is known as one, and the rollout check on crafted
  histories, a clean one, then one per planted fault. No cluster."
  (:require [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]]
            [jepsen.queen.core :as core]
            [jepsen.queen.db :as qdb]
            [jepsen.queen.nemesis :as qn]))

(def nodes ["n1" "n2" "n3"])

(def opts
  "What the command line gives core/queen-test, as little as it takes."
  {:workload :log, :nodes nodes, :nemesis #{}, :concurrency 6, :rate 10
   :queues 1, :key-count 2, :max-writes-per-key 10, :lanes 16, :offload true
   :kv-lift true, :env {}, :server-timeout-ms 5000, :time-limit 5
   :recovery-time 1, :final-time-limit 5, :nemesis-interval 10
   :partition-targets [:one], :db-targets [:one]})

(deftest a-test-map-says-that-its-nodes-are-upgraded
  ; Until 2026-12-29 the answer was no: :nemesis is the nemesis itself there.
  (is (qdb/upgrade-test? (core/queen-test (assoc opts :nemesis #{:upgrade}))))
  (is (not (qdb/upgrade-test? (core/queen-test (assoc opts :nemesis #{:kill}))))))

(deftest a-switch-starts-from-one-plain-cluster
  (is (core/queen-test (assoc opts :nemesis #{:switch :kill})))
  (doseq [more [{:sub-clusters [2 1]} {:nemesis #{:switch :upgrade}}
                {:nemesis #{:switch :membership}}]]
    (is (thrown? clojure.lang.ExceptionInfo
                 (core/queen-test (merge opts {:nemesis #{:switch}} more))))))

(defn- check
  "The rollout check of a test with these faults: `answers` as [s process],
  `steps` as [s f value]."
  [faults answers steps]
  (let [at #(long (* 1e9 %))]
    (checker/check
      (qn/rollout-checker)
      {:nodes nodes, :concurrency 6, :faults faults}
      (->> (concat (for [[s p] answers]
                     {:type :ok, :f :send, :process p, :value 1, :time (at s)})
                   (mapcat (fn [[s f v]]
                             [{:type :info, :f f, :process :nemesis, :value nil, :time (at s)}
                              {:type :info, :f f, :process :nemesis, :value v, :time (at (+ s 1))}])
                           steps))
           (sort-by :time)
           h/history)
      {})))

(def answers
  "A client of each node answered every 5 s for 100 s. Process 7 is process 1
  after a crash: the same thread, so the same node."
  (for [s (range 0 100 5), p [0 7 2]] [s p]))

(def catalog
  (zipmap nodes (repeat {:sub-clusters 1, :nodes nodes})))

(defn- switched
  [node]
  {:node node, :switched true})

(def switch-steps
  [[20 :switch-node (switched "n2")]
   [40 :switch-node (switched "n1")]
   [60 :switch-node (switched "n3")]
   [80 :switch-node :all-switched]
   [100 :switch-all {:steps [], :catalog catalog}]])

(deftest every-node-switched-while-all-of-them-served
  (let [r (check #{:switch} answers switch-steps)]
    (is (:valid? r) (pr-str r))
    (is (= ["n2" "n1" "n3"] (:switched-order r)))
    (is (= {"n1" 5.0, "n2" 5.0, "n3" 5.0} (:longest-gap-s r)))))

(deftest a-node-that-refused-until-the-last-one-had-switched
  (let [silent (remove (fn [[s p]] (and (= 7 p) (< 20 s 60))) answers)
        r      (check #{:switch} silent switch-steps)]
    (is (false? (:valid? r)))
    (is (= 40.0 (get-in r [:longest-gap-s "n2"])))
    ; With another fault that can be the fault's.
    (is (:valid? (check #{:switch :kill} silent switch-steps)))))

(deftest a-switch-that-did-not-happen
  (testing "a node that stayed plain"
    (let [r (check #{:switch :kill} answers (remove #(= 60 (first %)) switch-steps))]
      (is (false? (:valid? r)))
      (is (= ["n3"] (:not-switched r)))))
  (testing "a node that does not know the whole sub-cluster at the end"
    (is (false? (:valid? (check #{:switch :kill} answers
                                (assoc-in switch-steps [4 2 :catalog "n1" :nodes] ["n1"]))))))
  (testing "no final step"
    (is (false? (:valid? (check #{:switch :kill} answers (pop switch-steps)))))))

(deftest an-upgrade-that-did-not-happen
  (let [up (fn [node] {:node node, :from :old, :to :new, :rc 0})]
    (is (:valid? (check #{:upgrade} answers [[20 :upgrade-node (up "n2")]
                                             [100 :upgrade-all [(up "n1") (up "n3")]]])))
    (let [r (check #{:upgrade} answers [[20 :upgrade-node :all-new] [100 :upgrade-all []]])]
      (is (false? (:valid? r)))
      (is (= nodes (:not-upgraded r))))))

(deftest other-tests-are-not-judged
  (is (= {:valid? true} (check #{:kill} answers []))))
