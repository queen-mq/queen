(ns jepsen.queen.namespaces
  "Two ways to run a test over several raft groups, and the test's data in
  all of them.

  --namespace-groups N: one cluster runs N raft groups for namespaces
  besides its default group (QUEEN_NAMESPACE_GROUPS), each on three of the
  nodes (QUEEN_GROUP_MEMBERS). Groups sit on the nodes as a ring by default:
  group g on the three nodes from id 2g+1 on, wrapping (five nodes, three
  groups: 0 = 1,2,3; 1 = 3,4,5; 2 = 5,1,2), so every node is in a group,
  some in two, and one kill or pause often hits two groups at once.
  --group-members gives the layout instead (QUEEN_GROUP_MEMBERS's own
  syntax). --raft-one-port sets QUEEN_RAFT_GROUP_PORTS=0: every group on the
  node's base raft port, in place of group g on the base port + g.

  --sub-clusters 3,3: a cluster made of sub-clusters (PLAN_GROUPS_AND_MOVES.md,
  parts 1 and 2): the nodes in order, cut into sub-clusters of these sizes.
  Each is a raft cluster of its own (node ids from 1, its own
  QUEEN_RAFT_PEERS), all on one raft token; sub-cluster 0's nodes also run
  the catalog (QUEEN_CATALOG_PEERS names them on every node). Namespaces
  move between sub-clusters (jepsen.queen.nemesis/move-package).

  In both, the data:

    namespace jns<g>   placed at setup: in group g (namespace groups), or
                       in sub-cluster g mod S (sub-clusters; --move-namespaces
                       of them, 2 by default, so with two sub-clusters jns1
                       starts in sub-cluster 1 and jns2 in sub-cluster 0)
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

  The helpers here answer from the cluster's routing map (GET
  /api/v1/namespaces): each group's members and leader, for the faults that
  aim at one group, and drive moves (POST /api/v1/cluster/moves)."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [util :as util]]
            [jepsen.queen.http :as qh]))

;; ---------------------------------------------------------------------------
;; Sub-clusters

(defn sub-clusters
  "The nodes of each sub-cluster, in order, or nil without --sub-clusters."
  [test]
  (when-let [sizes (seq (:sub-clusters test))]
    (loop [nodes (:nodes test), sizes sizes, out []]
      (if-let [n (first sizes)]
        (recur (drop n nodes) (rest sizes) (conj out (vec (take n nodes))))
        out))))

(defn sub-cluster-mode?
  [test]
  (boolean (seq (:sub-clusters test))))

(defn sub-cluster-of
  "The number of node's sub-cluster, or nil."
  [test node]
  (first (keep-indexed (fn [i ns] (when (some #{node} ns) i)) (sub-clusters test))))

;; ---------------------------------------------------------------------------
;; Groups and namespaces

(defn on?
  "Does the test spread its data over several groups (either mode)?"
  [test]
  (or (pos? (long (:namespace-groups test 0)))
      (sub-cluster-mode? test)))

(defn tenant-groups
  "The raft groups before the namespace groups (QUEEN_RAFT_GROUPS)."
  [test]
  (long (:raft-groups test 1)))

(defn total-groups
  "Every raft group of the cluster: the tenant groups, then the namespace
  groups (namespace mode), or one per sub-cluster."
  [test]
  (if (sub-cluster-mode? test)
    (count (:sub-clusters test))
    (+ (tenant-groups test) (long (:namespace-groups test 0)))))

(defn namespace-group-ids
  "The numbers g of the test's namespaces jns<g>: the namespace groups, or
  1..--move-namespaces with sub-clusters."
  [test]
  (if (sub-cluster-mode? test)
    (vec (range 1 (inc (long (:move-namespaces test 2)))))
    (vec (range (tenant-groups test) (total-groups test)))))

(defn group-namespace
  "The namespace numbered g."
  [g]
  (str "jns" g))

(defn movable
  "The namespaces a move takes (sub-clusters): every jns<g>."
  [test]
  (mapv group-namespace (namespace-group-ids test)))

(defn kafka-bucket
  "The bucket (0..n-1) the Kafka facade hash-places a new topic in, and so
  its namespace kafka-<bucket> (queen-kafka topics.rs bucket_of: FNV-1a over
  the name's bytes, then SplitMix64's finalizer, unsigned modulo)."
  [^String topic n]
  (if (<= (long n) 1)
    0
    (let [h (reduce (fn [h b]
                      (unchecked-multiply (bit-xor h (bit-and (long b) 0xff)) 0x100000001b3))
                    (unchecked-long 0xcbf29ce484222325N)
                    (.getBytes topic "UTF-8"))
          h (bit-xor h (unsigned-bit-shift-right h 30))
          h (unchecked-multiply h (unchecked-long 0xbf58476d1ce4e5b9N))
          h (bit-xor h (unsigned-bit-shift-right h 27))
          h (unchecked-multiply h (unchecked-long 0x94d049bb133111ebN))
          h (bit-xor h (unsigned-bit-shift-right h 31))]
      (Long/remainderUnsigned h (long n)))))

(defn kafka-buckets
  "QUEEN_KAFKA_BUCKETS as the nodes have it: --env's, else the facade's
  default, 32 under --sub-clusters and 0 (no buckets) without."
  [test]
  ; The keys are strings, and --env's map is sorted by them: looking a
  ; keyword up in it throws.
  (let [env (merge (:env test) (:extra-env test))
        v   (or (get env "QUEEN_KAFKA_BUCKETS") (get env "KAFKA_BUCKETS"))]
    (cond v                         (parse-long (str v))
          (sub-cluster-mode? test)  32
          :else                     0)))

(defonce ^:private movable-extra
  ; test start time -> the namespaces the clients made movable
  (atom {}))

(defn note-movable!
  "Namespace `ns` holds the test's data and may be moved: a Kafka topic's
  bucket, once a client made the topic. The moves nemesis takes it too."
  [test ns]
  (swap! movable-extra update (:start-time test) (fnil conj #{}) ns))

(defn movable-now
  "What a move takes now: the namespaces the clients made movable (the
  Kafka buckets of the test's topics), else every jns<g>."
  [test]
  (if-let [extra (seq (get @movable-extra (:start-time test)))]
    (vec (sort extra))
    (movable test)))

(defn home-of
  "Where jns<g> is placed at setup: group g, or sub-cluster g mod S."
  [test g]
  (if (sub-cluster-mode? test)
    (mod (long g) (count (:sub-clusters test)))
    g))

(defn names
  "Every namespace of the test, by its place in the spread: nil (the default
  namespace, in the default group), then jns<g>."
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
  "The nodes' environment in namespace mode (namespace groups only: a
  sub-cluster's env is per node, jepsen.queen.db/env)."
  [test node-count]
  (cond-> {"QUEEN_NAMESPACE_GROUPS" (str (:namespace-groups test))
           "QUEEN_GROUP_MEMBERS"    (members-spec test node-count)}
    (:raft-one-port test) (assoc "QUEEN_RAFT_GROUP_PORTS" "0")))

(defn group-nodes
  "{group [node ...]}: the members of each group as Jepsen node names: by
  their position in `nodes` (raft node ids are 1-based positions), or each
  sub-cluster's own nodes."
  [test nodes]
  (if (sub-cluster-mode? test)
    (into (sorted-map) (map-indexed vector (sub-clusters test)))
    (into (sorted-map)
          (map (fn [[g ids]] [g (mapv #(nth nodes (dec (long %))) ids)]))
          (parse-members (members-spec test (count nodes))))))

(defn node-of
  "A fn of a group and a raft node id to the Jepsen node it names: ids are
  positions in `nodes` with namespace groups, in the group's own
  sub-cluster with sub-clusters (each numbers its nodes from 1). nil for an
  id it does not know."
  [test nodes]
  (let [scs (sub-clusters test)]
    (fn [g id]
      (let [ns (if scs (get scs g) nodes)]
        (when (and (integer? id) (<= 1 id (count ns)))
          (nth ns (dec (long id))))))))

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
;; Moves (sub-clusters)

(def move-ended-steps
  "The steps after which a move does nothing more for clients: it gave the
  namespace away and the target took it (keeping, cleaning, done), or it
  was called off (calledOff, failed)."
  #{"keeping" "cleaning" "done" "calledOff" "failed"})

(def move-took-steps
  "The ended steps of a move that took the namespace."
  #{"keeping" "cleaning" "done"})

(defn move!
  "POST /api/v1/cluster/moves {namespaces [ns], to[, skipConsumed]} via node:
  the answer."
  ([http node ns to timeout-ms]
   (move! http node ns to timeout-ms false))
  ([http node ns to timeout-ms skip-consumed?]
   (qh/request! http :post (str (qh/broker-url node) "/api/v1/cluster/moves")
                (cond-> {:namespaces [ns], :to to}
                  skip-consumed? (assoc :skipConsumed true))
                timeout-ms)))

(defn move-home!
  "POST /api/v1/cluster/homes/move {to[, skipConsumed]} via node, for the
  request's own tenant: the answer."
  [http node to timeout-ms skip-consumed?]
  (qh/request! http :post (str (qh/broker-url node) "/api/v1/cluster/homes/move")
               (cond-> {:to to}
                 skip-consumed? (assoc :skipConsumed true))
               timeout-ms))

(defn home-sub-cluster
  "The sub-cluster of the test's one tenant's home, as the catalog says it
  through node (GET /api/v1/cluster/homes), or nil."
  [http node timeout-ms]
  (try (let [r (qh/request! http :get (str (qh/broker-url node) "/api/v1/cluster/homes")
                            nil timeout-ms)]
         (when (= 200 (:status r))
           (get-in r [:body :homes 0 :subCluster])))
       (catch clojure.lang.ExceptionInfo _ nil)))

(defn move-status
  "GET /api/v1/cluster/moves/<id> via node: the answer."
  [http node id timeout-ms]
  (qh/request! http :get (str (qh/broker-url node) "/api/v1/cluster/moves/" id)
               nil timeout-ms))

(defn namespace-group
  "Where ns lives as node's router says (GET /api/v1/namespaces/<ns>), or nil."
  [http node ns timeout-ms]
  (try (let [r (qh/request! http :get (str (qh/broker-url node) "/api/v1/namespaces/" ns)
                            nil timeout-ms)]
         (when (= 200 (:status r))
           (get-in r [:body :group])))
       (catch clojure.lang.ExceptionInfo _ nil)))

(defn await-move!
  "Polls move id via any of `nodes` until it ends; the last answer's body.
  Throws after timeout-ms."
  [http nodes id timeout-ms]
  (util/await-fn
    (fn []
      (let [b (some (fn [n]
                      (try (let [r (move-status http n id 5000)]
                             (when (= 200 (:status r)) (:body r)))
                           (catch clojure.lang.ExceptionInfo _ nil)))
                    nodes)]
        (when-not (move-ended-steps (:step b))
          (throw (ex-info "move still running" {:id id, :step (:step b)})))
        b))
    {:timeout timeout-ms, :retry-interval 500, :log-interval 10000
     :log-message (str "waiting for move " id)}))

;; ---------------------------------------------------------------------------
;; Setup and the routing map

(defn- place-in-group!
  "Namespace groups: PUT {group g}; 2xx or 409 (placed already)."
  [http test node g]
  (let [r (qh/request! http :put
                       (str (qh/broker-url node) "/api/v1/namespaces/" (group-namespace g))
                       {:group g} 10000)]
    (when-not (or (<= 200 (:status r) 299) (= 409 (:status r)))
      (throw (ex-info "place failed" r)))
    r))

(defn- place-in-sub-cluster!
  "Sub-clusters: PUT {subCluster s}. 200 when it lives there already; 202
  when the placement is a move (the namespace is new, so it is a move of
  nothing), waited for until it took the namespace."
  [http test node g]
  (let [s (home-of test g)
        r (qh/request! http :put
                       (str (qh/broker-url node) "/api/v1/namespaces/" (group-namespace g))
                       {:subCluster s} 10000)]
    (case (long (:status r))
      200 r
      202 (let [b (await-move! http (:nodes test) (get-in r [:body :move]) 120000)]
            (when-not (move-took-steps (:step b))
              (throw (ex-info "the placing move did not take the namespace" b)))
            (assoc r :move b))
      (throw (ex-info "place failed" r)))))

(defn place!
  "Places every jns<g> (in group g, or sub-cluster g mod S), via `node`,
  each retried until the cluster takes it."
  [test node]
  (let [http (qh/client)]
    (doseq [g (namespace-group-ids test)]
      (util/await-fn
        (fn []
          (let [r (if (sub-cluster-mode? test)
                    (place-in-sub-cluster! http test node g)
                    (place-in-group! http test node g))]
            (info "placed" (group-namespace g) "in" (if (sub-cluster-mode? test) "sub-cluster" "group")
                  (home-of test g) (:status r) (:body r))
            r))
        {:timeout 180000, :retry-interval 1000, :log-interval 10000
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
  leader is left out). `node-of` maps a group and a raft node id to a node
  name (jepsen.queen.namespaces/node-of)."
  [http node-of ask timeout-ms]
  (let [m (->> ask
               (util/real-pmap #(routing-map http % timeout-ms))
               (some identity))]
    (into (sorted-map)
          (for [r (:routes m)
                :let [n (node-of (:group r) (:leader r))]
                :when n]
            [(:group r) n]))))
