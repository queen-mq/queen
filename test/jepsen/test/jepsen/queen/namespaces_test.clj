(ns jepsen.queen.namespaces-test
  "--namespace-groups: the layout of the groups on the nodes, the nodes' env,
  and where test queues and KV keys live. No cluster."
  (:require [clojure.string :as str]
            [clojure.test :refer :all]
            [clojure.tools.cli :as cli]
            [jepsen.queen.core :as core]
            [jepsen.queen.kv :as kv]
            [jepsen.queen.namespaces :as nsm]
            [jepsen.queen.workload.register]))

(def five ["n1" "n2" "n3" "n4" "n5"])

(deftest layout
  (testing "the ring: group g on the three node ids from 2g+1 on, wrapping"
    (is (= "0=1,2,3;1=3,4,5;2=5,1,2" (nsm/ring-members 5 3)))
    (is (= "0=1,2,3;1=3,4,5" (nsm/ring-members 5 2)))
    (is (= "0=1,2,3;1=3,1,2" (nsm/ring-members 3 2))))
  (testing "every node is in a group with three groups on five nodes"
    (is (= (set five)
           (set (mapcat val (nsm/group-nodes {:namespace-groups 2} five))))))
  (testing "parse: the broker's syntax back into node ids"
    (is (= {0 [1 2 3], 1 [3 4 5], 2 [5 1 2]}
           (nsm/parse-members "0=1,2,3;1=3,4,5;2=5,1,2"))))
  (testing "group-nodes: ids to node names"
    (is (= {0 ["n1" "n2" "n3"], 1 ["n3" "n4" "n5"], 2 ["n5" "n1" "n2"]}
           (nsm/group-nodes {:namespace-groups 2} five))))
  (testing "--group-members wins over the ring"
    (is (= {0 ["n1" "n2" "n3" "n4" "n5"], 1 ["n1" "n2" "n3"]}
           (nsm/group-nodes {:namespace-groups 1, :group-members "0=1,2,3,4,5;1=1,2,3"} five))))
  (testing "groups count the tenant groups first"
    (is (= [1 2] (nsm/namespace-group-ids {:namespace-groups 2})))
    (is (= [2 3] (nsm/namespace-group-ids {:namespace-groups 2, :raft-groups 2})))
    (is (= 4 (nsm/total-groups {:namespace-groups 2, :raft-groups 2})))))

(deftest node-env
  (testing "the groups and their members"
    (is (= {"QUEEN_NAMESPACE_GROUPS" "2"
            "QUEEN_GROUP_MEMBERS"    "0=1,2,3;1=3,4,5;2=5,1,2"}
           (nsm/db-env {:namespace-groups 2} 5))))
  (testing "--raft-one-port: every group on the base raft port"
    (is (= "0" (get (nsm/db-env {:namespace-groups 2, :raft-one-port true} 5)
                    "QUEEN_RAFT_GROUP_PORTS")))))

;; `--env` as the command line parses it: a map sorted by its (string) keys.
;; Every Kafka test of campaign 13 that set one failed each of its operations
;; on a keyword looked up in it (2026-12-22).
(deftest kafka-buckets
  (let [env   (fn [s] (:env (:options (cli/parse-opts ["--env" s] core/cli-opts))))
        other (env "QUEEN_STORE_REPACK_EVERY_S=30")
        subs  [["n1" "n2" "n3"] ["n4" "n5" "n6"]]]
    (testing "--env without the bucket setting: the facade's default"
      (is (= 0 (nsm/kafka-buckets {:env other, :extra-env other})))
      (is (= 32 (nsm/kafka-buckets {:env other, :extra-env other, :sub-clusters subs}))))
    (testing "--env with it"
      (doseq [k ["QUEEN_KAFKA_BUCKETS" "KAFKA_BUCKETS"]]
        (is (= 8 (nsm/kafka-buckets {:env (env (str "A=1," k "=8")), :sub-clusters subs})))))
    (testing "no --env"
      (is (= 0 (nsm/kafka-buckets {})))
      (is (= 0 (nsm/kafka-buckets {:env {}, :extra-env nil}))))))

(deftest placement
  (let [t {:namespace-groups 2, :queue-names ["jepsen-0" "jepsen-1" "jepsen-2" "jepsen-3"]}]
    (testing "test queue i in namespace (i+1) mod (N+1): the first queue in jns1, the third in the default namespace"
      (is (= ["jns1" "jns2" nil "jns1"] (mapv #(nsm/queue-namespace t %) (range 4))))
      (is (= "jns2" (nsm/queue-namespace-of t "jepsen-1")))
      (is (nil? (nsm/queue-namespace-of t "another-queue"))))
    (testing "off: every queue in the default namespace"
      (is (every? nil? (map #(nsm/queue-namespace {:queue-names ["a" "b"]} %) (range 2)))))
    (testing "KV keys: the same name always in the same namespace, spread over all three"
      (let [keys (map #(str "e" %) (range 64))
            nss  (map #(kv/ns-of t %) keys)]
        (is (= nss (map #(kv/ns-of t %) keys)))
        (is (= #{"jepsen" "jns1" "jns2"} (set nss)))
        (is (< 8 (count (filter #{"jepsen"} nss))))))
    (testing "off: every key in the workload's namespace"
      (is (= #{"jepsen"} (set (map #(kv/ns-of {} (str "e" %)) (range 64))))))
    (testing "a batch through /api/v1/kv stays in one group: the first namespace group's"
      (is (= "jns1" (kv/batch-ns t)))
      (is (= "jepsen" (kv/batch-ns {}))))
    (testing "W3b: the counter's incr and its GET name the same namespace"
      (let [incr (atom nil)]
        (with-redefs [jepsen.queen.http/request! (fn [_ _ _ body _] (reset! incr body)
                                                   {:status 200, :body {:results [{:applied true, :value 1}]}})]
          (#'jepsen.queen.workload.register/invoke-counter
            t {:http nil, :base "http://n1:6632"} {:f :add, :value 1}))
        (is (= (kv/ns-of t "counter") (:ns (first (:operations @incr)))))))))
