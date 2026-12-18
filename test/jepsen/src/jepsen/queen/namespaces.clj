(ns jepsen.queen.namespaces
  "--namespace-groups N: the cluster runs N raft groups for namespaces besides
  its default group (QUEEN_NAMESPACE_GROUPS), each on three of the nodes
  (QUEEN_GROUP_MEMBERS), and the test's data lives in all of them:

    namespace jns<g>   placed in group g at setup (PUT /api/v1/namespaces/jns<g>)
    test queue i       configured into namespace (i+1) mod (N+1), where 0 is
                       the default namespace in the default group 0: the
                       first test queue, the only one most workloads use,
                       lives in jns1
    KV key k           in the KV namespace its name hashes to, the same way
                       (kv/ns-of): the workload's own namespace for 0, jns<g>
                       for g

  So a single-key operation lands in one group, and a transaction whose keys
  and queues live in several groups is a step across namespaces: prepare in
  each group, one decision, finish in each (PLAN_NAMESPACES.md, phase 3).

  Groups sit on the nodes as a ring by default: group g on the three nodes
  from id 2g+1 on, wrapping (five nodes, three groups: 0 = 1,2,3; 1 = 3,4,5;
  2 = 5,1,2), so every node is in a group, some in two, and one kill or
  pause often hits two groups at once. --group-members gives the layout
  instead (QUEEN_GROUP_MEMBERS's own syntax). --raft-one-port sets
  QUEEN_RAFT_GROUP_PORTS=0: every group on the node's base raft port, in
  place of group g on the base port + g.

  The helpers here answer from the cluster's routing map (GET
  /api/v1/namespaces): each group's members and leader, for the faults that
  aim at one group."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [util :as util]]
            [jepsen.queen.http :as qh]))

(defn on?
  "Is the test in namespace mode?"
  [test]
  (pos? (long (:namespace-groups test 0))))

(defn tenant-groups
  "The raft groups before the namespace groups (QUEEN_RAFT_GROUPS)."
  [test]
  (long (:raft-groups test 1)))

(defn total-groups
  "Every raft group of the cluster: the tenant groups, then the namespace
  groups."
  [test]
  (+ (tenant-groups test) (long (:namespace-groups test 0))))

(defn namespace-group-ids
  "The namespace groups' numbers."
  [test]
  (vec (range (tenant-groups test) (total-groups test))))

(defn group-namespace
  "The namespace placed in group g."
  [g]
  (str "jns" g))

(defn names
  "Every namespace of the test, by its place in the spread: nil (the default
  namespace, in the default group), then jns<g> for each namespace group."
  [test]
  (into [nil] (map group-namespace) (namespace-group-ids test)))

(defn spread-index
  "Where a name falls in the spread: 0 to N."
  [test s]
  (mod (Math/abs (long (hash (str s)))) (count (names test))))

(defn ring-members
  "The default layout: group g on the three node ids from 2g+1 on, wrapping
  over n nodes (every node in at least one group when there are enough
  groups)."
  [n groups]
  (->> (range groups)
       (map (fn [g]
              (str g "="
                   (->> (range 3)
                        (map #(inc (mod (+ (* 2 g) %) n)))
                        distinct
                        (str/join ",")))))
       (str/join ";")))

(defn members-spec
  "QUEEN_GROUP_MEMBERS for the test: --group-members, else the ring over
  `node-count` nodes."
  [test node-count]
  (or (:group-members test)
      (ring-members node-count (total-groups test))))

(defn parse-members
  "{group [node-id ...]} from a QUEEN_GROUP_MEMBERS spec."
  [spec]
  (into (sorted-map)
        (for [part (str/split (str spec) #";")
              :let [part (str/trim part)]
              :when (seq part)
              :let [[g ids] (str/split part #"=" 2)]]
          [(parse-long (str/trim g))
           (mapv (comp parse-long str/trim) (remove str/blank? (str/split ids #",")))])))

(defn db-env
  "The nodes' environment in namespace mode."
  [test node-count]
  (cond-> {"QUEEN_NAMESPACE_GROUPS" (str (:namespace-groups test))
           "QUEEN_GROUP_MEMBERS"    (members-spec test node-count)}
    (:raft-one-port test) (assoc "QUEEN_RAFT_GROUP_PORTS" "0")))

(defn group-nodes
  "{group [node ...]}: the members of each group as Jepsen node names, by
  their position in `nodes` (raft node ids are 1-based positions)."
  [test nodes]
  (into (sorted-map)
        (map (fn [[g ids]] [g (mapv #(nth nodes (dec (long %))) ids)]))
        (parse-members (members-spec test (count nodes)))))

(defn queue-namespace
  "The namespace test queue number i is configured into: (i+1) mod (N+1) in
  `names`, so queue 0 is in jns1 (most workloads use only the first test
  queue); nil for the default namespace."
  [test i]
  (when (on? test)
    (nth (names test) (mod (inc (long i)) (count (names test))))))

(defn queue-namespace-of
  "The namespace of the test queue named q (nil: default, or not a test
  queue)."
  [test q]
  (let [i (.indexOf ^java.util.List (vec (:queue-names test)) q)]
    (when-not (neg? i)
      (queue-namespace test i))))

(defn kv-namespace
  "The KV namespace of key k: `own` (the workload's namespace, in the default
  group) when namespace mode is off or the key hashes to 0, else jns<g>."
  [test own k]
  (if-not (on? test)
    own
    (or (nth (names test) (spread-index test k)) own)))

(defn first-namespace
  "The first namespace group's namespace, for calls that must stay in ONE
  group whatever their keys (a KV batch through POST /api/v1/kv: the broker
  refuses one that names namespaces of several groups)."
  [test own]
  (if (on? test) (group-namespace (first (namespace-group-ids test))) own))

;; ---------------------------------------------------------------------------
;; Setup and the routing map

(defn place!
  "PUT /api/v1/namespaces/jns<g> {group g} for every namespace group, via
  `node`, each retried until it answers 2xx (or 409: placed already)."
  [test node]
  (let [http (qh/client)]
    (doseq [g (namespace-group-ids test)]
      (util/await-fn
        (fn []
          (let [r (qh/request! http :put
                               (str (qh/broker-url node) "/api/v1/namespaces/" (group-namespace g))
                               {:group g} 10000)]
            (when-not (or (<= 200 (:status r) 299) (= 409 (:status r)))
              (throw (ex-info "place failed" r)))
            (info "placed" (group-namespace g) "in group" g (:status r) (:body r))
            r))
        {:timeout 60000, :retry-interval 1000, :log-interval 10000
         :log-message (str "placing " (group-namespace g))}))))

(defn routing-map
  "GET /api/v1/namespaces of one node: the parsed body on 200, else nil."
  [http node timeout-ms]
  (try (let [r (qh/request! http :get (str (qh/broker-url node) "/api/v1/namespaces")
                            nil timeout-ms)]
         (when (and (= 200 (:status r)) (map? (:body r)))
           (:body r)))
       (catch clojure.lang.ExceptionInfo _ nil)))

(defn leaders
  "{group node}: each group's leader as the routing map of the first node in
  `ask` that answers names it (all asked at once; a group with no known
  leader is left out). `nodes` maps raft node ids to node names."
  [http nodes ask timeout-ms]
  (let [m (->> ask
               (util/real-pmap #(routing-map http % timeout-ms))
               (some identity))]
    (into (sorted-map)
          (for [r (:routes m)
                :let [id (:leader r)]
                :when (and (integer? id) (<= 1 id (count nodes)))]
            [(:group r) (nth nodes (dec (long id)))]))))
