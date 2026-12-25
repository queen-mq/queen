(ns jepsen.queen.workload.streams
  "W9: streams, exactly once. One query reads source queue jepsen-src and
  writes sink queue jepsen-sink; its state is, per source partition, one cell
  agg and the windows that are open.

    :enqueue v   one push of v to a random source partition s<p>
    :process     pop a batch (pinned to a random s<p>, a short lease, group
                 gs), read the partition's state (POST /streams/v1/state/get,
                 linearizable), then ONE POST /streams/v1/cycle that acks the
                 batch (positional, under the lease), pushes one sink record
                 {p, values} to partition o<p>, and upserts the state cell
                 agg = old + the batch: {count, sum, sq}. The sink record's
                 transactionId is unique per attempt, so a cycle committed
                 twice cannot hide behind push dedup. As a stream's windows
                 come and go, the n-th cycle of a partition also opens window
                 w<n>, a row of its own, and closes the one before (delete);
                 agg has n in :window.

    :flush       close a quiet partition's windows the way a runner does
                 (issue #153): POST /streams/v1/claim leases the partition with
                 an EMPTY batch (only when nobody holds it and the group has
                 read all of it), then ONE cycle under the claim's lease acks
                 count 0, pushes a marker {p, values [], flush true} to o<p>
                 and adds 1 to the state cell's :flushes. It opens and closes
                 a window as every cycle does.

  A cycle is one transaction: the planner refuses it whole when the ack's lease
  is gone (bad_lease), so a processor whose lease expired writes nothing, and
  its batch is processed again by whoever holds it next. A flush whose claim
  lease is gone is refused the same way.

  Final phase: processors drain the source; then every thread reads the whole
  sink (POST /api/v1/fetch, every o<p> from offset 0) and every state cell
  from its own node.

  Checker:
    - every acknowledged push is in exactly one sink record (no loss, no
      double processing); nothing in the sink was never pushed;
    - each partition's state cell equals the sum of its sink records (count,
      sum, sum of squares): the ack, the sink push and the state move together;
    - each partition's :flushes equals its flush markers in the sink: a flush
      cycle commits at most once, and never interleaves with a processor on
      the same partition (a lost or doubled update shows here);
    - each partition has the window of its last cycle open, and no other: a
      closed one that is back came from an old copy of the state. Until
      2026-12-25 the state was the one cell, and a sub-cluster that kept the
      windows of a stream that had left it went unseen;
    - a sink record's values all come from its own partition; every node reads
      the same sink.

  With --sub-clusters (the moves tests) there is a stream in each namespace of
  the test (`streams`): jepsen in the default one, jepsen-jns1 in jns1 and so
  on, each with its source and its sink there. So every sub-cluster starts with
  some, and a move of a namespace takes a whole stream with its state. Every op
  is for one of them, picked at random, and names its namespace in :ns (\"\" is
  the default one). What else is different:

    any node     one call in four of a producer or a runner goes through a node
                 picked at random: a batch is popped through one sub-cluster,
                 and its cycle sent through another.
    :register    a runner starts again: it registers its stream, which must
                 give the query that is there and not a new one.
    :list        at the end, GET /streams/v1/queries of every node: no list has a
                 stream twice, whatever copies the moves left behind.

  The checker judges each stream as above: a message that a move lost, or
  brought back to be counted a second time, or that reached another stream's
  sink, fails the test. So does a call about a stream that is answered as if
  the stream did not exist (404), or as if its two queues lived apart
  (cross_namespace): neither is true at any time (`wrongly-refused?`)."
  (:require [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]
                    [util :as util]]
            [jepsen.queen.db :as db]
            [jepsen.queen.http :as qh]
            [jepsen.queen.namespaces :as nsm]
            [jepsen.queen.workload.log :as log])
  (:import (java.net URLEncoder)))

(def source "jepsen-src")
(def sink "jepsen-sink")
(def group "gs")
(def partitions 6)

(defn streams
  "The test's streams: the name of each one's query, its two queues and, with
  --sub-clusters, the namespace :ns they live in (\"\": the default one). One
  stream without --sub-clusters, and one in each namespace with them."
  [test]
  (if (nsm/sub-cluster-mode? test)
    (mapv (fn [ns]
            (let [named (fn [s] (if ns (str s "-" ns) s))]
              {:ns     (or ns "")
               :name   (named "jepsen")
               :source (named source)
               :sink   (named sink)}))
          (nsm/names test))
    [{:name "jepsen", :source source, :sink sink}]))

(defn- stream-of
  "The stream an op is for."
  [test op]
  (first (filter #(= (:ns op) (:ns %)) (streams test))))

(defn- enc [s] (URLEncoder/encode (str s) "UTF-8"))

(defn- call
  [client method url body timeout-ms]
  (try (qh/request! (:http client) method url body timeout-ms)
       (catch clojure.lang.ExceptionInfo e
         (if (#{::qh/refused ::qh/timeout ::qh/io} (:type (ex-data e)))
           {:exception (ex-data e)}
           (throw e)))))

(defn- unknown?
  "A response that may or may not have been applied."
  [r]
  (and (:exception r) (not= ::qh/refused (:type (:exception r)))))

(defn- served
  "op with the sub-cluster that answered r, for the moves checker
  (jepsen.queen.moves/check-owners). Only an op that names its namespace is
  judged there."
  [op r]
  (cond-> op
    (and (:ns op) (:served r)) (assoc :served (:served r))))

;; ---------------------------------------------------------------------------
;; Client

(defn- base-of
  "The node one call of a producer or a runner goes through: the client's own
  and, with --sub-clusters, any node for one call in four."
  [client]
  (if (and (seq (:bases client)) (zero? (rand/long 4)))
    (rand/nth (:bases client))
    (:base client)))

(defn- configure!
  [client ns q]
  (util/await-fn
    (fn []
      (let [r (qh/request! (:http client) :post (str (:base client) "/api/v1/configure")
                           (cond-> {:queue q, :options db/queue-options}
                             (seq ns) (assoc :namespace ns))
                           10000)]
        (when-not (= 200 (:status r)) (throw (ex-info "configure failed" r)))
        r))
    {:timeout 60000, :retry-interval 1000, :log-message (str "configuring " q)}))

(defn- registration
  "What a runner of stream s sends to POST /streams/v1/queries."
  [s]
  {:name         (:name s)
   :source_queue (:source s)
   :sink_queue   (:sink s)
   :config_hash  "w9"})

(defn- register!
  "The query id of stream s, registered once for the whole test (every client
  shares it)."
  [client s]
  (let [shared (:shared client)]
    (locking shared
      (or (get-in @shared [:query-ids (:ns s)])
          (let [r (util/await-fn
                    (fn []
                      (let [r (qh/request! (:http client) :post
                                           (str (:base client) "/streams/v1/queries")
                                           (registration s)
                                           10000)]
                        (when-not (and (= 200 (:status r)) (:success (:body r)))
                          (throw (ex-info "register failed" r)))
                        r))
                    {:timeout 60000, :retry-interval 1000, :log-message "registering the query"})
                id (:query_id (:body r))]
            (info "streams query" (:name s) id)
            (swap! shared assoc-in [:query-ids (:ns s)] id)
            id)))))

(defn- start-again!
  "A runner of the stream starts again: it registers through any node. The
  query is there, so the answer must be its id, with `fresh` false."
  [client test op]
  (let [s     (stream-of test op)
        known (register! client s)
        r     (call client :post (str (base-of client) "/streams/v1/queries") (registration s)
                    (:client-timeout-ms test))
        b     (:body r)]
    (cond
      (:exception r)
      (assoc op :type :fail, :error [:register (:type (:exception r))])

      (not (and (= 200 (:status r)) (:success b)))
      (assoc op :type :fail, :error [:register (:status r) b])

      :else
      (served (assoc op :type :ok, :query-id (:query_id b), :fresh (:fresh b), :known known) r))))

(defn- enqueue!
  [client test op]
  (let [s (stream-of test op)
        v (:value op)
        p (rand/long partitions)
        r (qh/request! (:http client) :post (str (base-of client) "/api/v1/push")
                       {:items [{:queue (:source s), :partition (str "s" p), :payload v
                                 :transactionId (str "s" v)}]}
                       (:client-timeout-ms test))]
    (if (= 201 (:status r))
      (let [item (first (:body r))]
        (if (#{"queued" "duplicate"} (:status item))
          (served (assoc op :type :ok, :partition p) r)
          (assoc op :type :fail, :error [:item-error item])))
      (assoc op :type (log/push-failure test (:status r) (:body r))
             :error [(:status r) (:body r)]))))

(defn- state-of
  "All the state of a partition, read through the node at `base`: the cell agg,
  with the keys of the other rows in :windows. nil when the read failed. And why
  it failed: the status, or what broke."
  [client base test qid pid]
  (let [r (call client :post (str base "/streams/v1/state/get")
                {:query_id qid, :partition_id (str pid)}
                (:client-timeout-ms test))]
    [(when (and (= 200 (:status r)) (:success (:body r)))
       (let [rows (into (sorted-map) (map (juxt :key :value)) (:rows (:body r)))]
         (assoc (get rows "agg") :windows (vec (keys (dissoc rows "agg"))))))
     (or (:status r) (:type (:exception r)))]))

(defn- open-windows
  "The windows that are open after the cycle that wrote `agg`."
  [{n :window}]
  (if n [(str "w" n)] []))

(defn- state-ops
  "What the cycle that writes `agg` does to the state: it opens a window of its
  own, and closes the one that the cycle before it opened."
  [{n :window, :as agg}]
  (cond-> [{:key "agg", :type "upsert", :value agg}
           {:key (str "w" n), :type "upsert", :value n}]
    (< 1 n) (conj {:key (str "w" (dec n)), :type "delete"})))

(defn- process!
  [client test op]
  (let [s    (stream-of test op)
        qid  (register! client s)
        p    (or (:p op) (rand/long partitions))
        wait (if (:drain? op) 1000 (rand/nth [nil 500]))
        r    (call client :get
                   (str (base-of client) "/api/v1/pop/queue/" (enc (:source s))
                        "/partition/" (enc (str "s" p))
                        "?consumerGroup=" group "&batch=" (inc (rand/long 4))
                        "&leaseSeconds=3&subscriptionMode=all"
                        (if wait (str "&wait=true&timeout=" wait) "&wait=false"))
                   nil (+ (or wait 0) (:client-timeout-ms test)))
        msgs (when (= 200 (:status r)) (:messages (:body r)))]
    (cond
      (:exception r)        (assoc op :type :fail, :p p, :error [:pop (:type (:exception r))])
      (= 204 (:status r))   (served (assoc op :type :ok, :p p, :values []) r)
      (not= 200 (:status r)) (assoc op :type :fail, :p p, :error [:pop (:status r) (:body r)])
      (empty? msgs)         (served (assoc op :type :ok, :p p, :values []) r)
      :else
      (let [pid    (:partitionId (first msgs))
            vs     (mapv :data msgs)
            _      (swap! (:shared client) assoc-in [:pids (:ns s) p] pid)
            [state why] (state-of client (base-of client) test qid pid)]
        (if (nil? state)
          ; Nothing committed: the lease runs out and the batch comes back.
          (assoc op :type :fail, :p p, :values vs, :error [:state-read why])
          (let [agg  {:count   (+ (:count state 0) (count vs))
                      :sum     (+ (:sum state 0) (reduce + vs))
                      :sq      (+ (:sq state 0) (reduce + (map #(* % %) vs)))
                      :flushes (:flushes state 0)
                      :window  (inc (:window state 0))}
                body {:query_id       qid
                      :partition_id   (str pid)
                      :consumer_group group
                      :push_items     [{:queue         (:sink s)
                                        :partition     (str "o" p)
                                        :payload       {:p p, :values vs}
                                        :transactionId (str "o" p "-" (random-uuid))}]
                      :ack            {:status  "completed"
                                       :leaseId (:leaseId (first msgs))
                                       :count   (count vs)}
                      :state_ops      (state-ops agg)}
                cr   (call client :post (str (base-of client) "/streams/v1/cycle") body
                           (:client-timeout-ms test))]
            (cond
              (unknown? cr)            (assoc op :type :info, :p p, :values vs, :agg agg
                                              :error [:cycle (:type (:exception cr))])
              (:exception cr)          (assoc op :type :fail, :p p, :values vs
                                              :error [:cycle (:type (:exception cr))])
              (not= 200 (:status cr))  (assoc op :type (log/push-failure test (:status cr) (:body cr))
                                              :p p, :values vs, :error [:cycle (:status cr) (:body cr)])
              (:success (:body cr))    (served (assoc op :type :ok, :p p, :values vs, :agg agg) cr)
              :else                    (assoc op :type :fail, :p p, :values vs
                                              :error [:cycle (:reason (:body cr)) (:error (:body cr))]))))))))

(defn- flush!
  "Close a quiet partition the way a stream runner does: claim it (an empty
  batch under a lease), then one cycle under the claim's lease that acks
  count 0, pushes a flush marker and counts the flush in the state cell."
  [client test op]
  (let [s   (stream-of test op)
        qid (register! client s)
        p   (or (:p op) (rand/long partitions))
        pid (get-in @(:shared client) [:pids (:ns s) p])]
    (if (nil? pid)
      ; Not popped yet: its partition id is not known here.
      (assoc op :type :fail, :p p, :error :unknown-partition)
      (let [r (call client :post (str (base-of client) "/streams/v1/claim")
                    {:query_id qid, :partition_ids [(str pid)], :consumer_group group
                     :lease_seconds 3}
                    (:client-timeout-ms test))]
        (cond
          ; A claim only leases: whatever happened to it, nothing is written,
          ; and a lease nobody uses runs out.
          (:exception r)         (assoc op :type :fail, :p p, :error [:claim (:type (:exception r))])
          (not= 200 (:status r)) (assoc op :type :fail, :p p, :error [:claim (:status r) (:body r)])
          :else
          (let [part (first (filter #(= (str pid) (str (:partition_id %))) (:partitions (:body r))))]
            (if-not (= "claimed" (:status part))
              (served (assoc op :type :ok, :p p, :values [], :claim (:status part)) r)
              (let [[state why] (state-of client (base-of client) test qid pid)]
                (if (nil? state)
                  (assoc op :type :fail, :p p, :error [:state-read why])
                  (let [agg  {:count   (:count state 0)
                              :sum     (:sum state 0)
                              :sq      (:sq state 0)
                              :flushes (inc (:flushes state 0))
                              :window  (inc (:window state 0))}
                        body {:query_id       qid
                              :partition_id   (str pid)
                              :consumer_group group
                              :push_items     [{:queue         (:sink s)
                                                :partition     (str "o" p)
                                                :payload       {:p p, :values [], :flush true}
                                                :transactionId (str "f" p "-" (random-uuid))}]
                              :ack            {:status  "completed"
                                               :leaseId (:lease_id (:body r))
                                               :count   0}
                              :state_ops      (state-ops agg)}
                        cr   (call client :post (str (base-of client) "/streams/v1/cycle") body
                                   (:client-timeout-ms test))]
                    (cond
                      (unknown? cr)           (assoc op :type :info, :p p, :values [], :agg agg
                                                     :error [:flush-cycle (:type (:exception cr))])
                      (:exception cr)         (assoc op :type :fail, :p p, :values []
                                                     :error [:flush-cycle (:type (:exception cr))])
                      (not= 200 (:status cr)) (assoc op :type (log/push-failure test (:status cr) (:body cr))
                                                     :p p, :values [], :error [:flush-cycle (:status cr) (:body cr)])
                      (:success (:body cr))   (served (assoc op :type :ok, :p p, :values [], :agg agg
                                                             :flushed true)
                                                      cr)
                      :else                   (assoc op :type :fail, :p p, :values []
                                                     :error [:flush-cycle (:reason (:body cr)) (:error (:body cr))]))))))))))))

(defn- read-sink!
  [client test op]
  (let [q       (:sink (stream-of test op))
        records (for [p (range partitions)]
                  (loop [offset 0, out []]
                    (let [r (qh/request! (:http client) :post (str (:base client) "/api/v1/fetch")
                                         {:entries [{:queue q, :partition (str "o" p), :offset offset}]
                                          :maxWaitMs 0}
                                         (:client-timeout-ms test))
                          e (first (:entries (:body r)))]
                      (cond
                        (not= 200 (:status r))
                        (throw (ex-info "sink read failed" {:status (:status r), :body (:body r)}))

                        (= "UNKNOWN_TOPIC_OR_PARTITION" (:error e)) out

                        (:error e)
                        (throw (ex-info "sink read failed" {:entry e}))

                        :else
                        (let [recs (:records e)
                              out  (into out (map (fn [rec] {:partition p, :offset (:offset rec)
                                                             :txn (:transactionId rec)
                                                             :payload (:payload rec)}))
                                         recs)]
                          (if (and (seq recs) (< (inc (:offset (last recs))) (:highWatermark e 0)))
                            (recur (long (inc (:offset (last recs)))) out)
                            out))))))]
    (assoc op :type :ok, :node (:node client), :value (vec (apply concat records)))))

(defn- read-state!
  [client test op]
  (let [s    (stream-of test op)
        qid  (register! client s)
        pids (get-in @(:shared client) [:pids (:ns s)])
        vals (into (sorted-map)
                   (for [[p pid] pids
                         :let [[state why] (state-of client (:base client) test qid pid)]]
                     [p (or state
                            (throw (ex-info "state read failed" {:p p, :pid pid, :why why})))]))]
    (assoc op :type :ok, :node (:node client), :value vals)))

(defn- list!
  "The streams the client's node lists: {name [query id, ...]}. And the id the
  test works with for each: {name query id}."
  [client test op]
  (let [r (qh/request! (:http client) :get (str (:base client) "/streams/v1/queries") nil
                       (:client-timeout-ms test))]
    (if (and (= 200 (:status r)) (:success (:body r)))
      (assoc op :type :ok, :node (:node client)
             :value (update-vals (group-by :name (:queries (:body r))) #(mapv :query_id %))
             :known (into {} (map (juxt :name #(register! client %))) (streams test)))
      (assoc op :type :fail, :error [:list (:status r) (:body r)]))))

(defrecord Client [shared node base bases http]
  client/Client
  (open! [this test node]
    (assoc this :node node, :base (qh/base-url node), :http (qh/client)
           ; Every node of the sub-clusters; empty without --sub-clusters.
           :bases (mapv qh/base-url (apply concat (nsm/sub-clusters test)))))

  (setup! [this test]
    (doseq [s (streams test)]
      (configure! this (:ns s) (:source s))
      (configure! this (:ns s) (:sink s))
      (register! this s)))

  (invoke! [this test op]
    (try
      (case (:f op)
        :enqueue    (enqueue! this test op)
        :process    (process! this test op)
        :flush      (flush! this test op)
        :register   (start-again! this test op)
        :read-sink  (read-sink! this test op)
        :read-state (read-state! this test op)
        :list       (list! this test op))
      (catch clojure.lang.ExceptionInfo e
        (let [{:keys [type msg]} (ex-data e)]
          (if (#{::qh/refused ::qh/timeout ::qh/io} type)
            (assoc op :type (if (and (= :enqueue (:f op)) (not= ::qh/refused type)) :info :fail)
                   :error [(keyword (name type)) msg])
            (if (#{:read-sink :read-state} (:f op))
              (assoc op :type :fail, :error [:read (ex-data e)])
              (throw e)))))))

  (teardown! [this test])

  (close! [this test])

  client/Reusable
  (reusable? [this test] true))

(defn turns
  "Every partition of every stream, as the part of an op that names it."
  [test]
  (vec (for [s (streams test), p (range partitions)]
         (assoc (select-keys s [:ns]) :p p))))

(defrecord DrainUntilEmpty [turns n empties]
  ; One thread's final drain: pop the partitions in turn until two whole
  ; rounds in a row came back empty (a random pick could miss the one partition
  ; left).
  gen/Generator
  (op [this test ctx]
    (when (< empties (* 2 (count turns)))
      (let [op (gen/fill-in-op (merge {:f :process, :value nil, :drain? true}
                                      (nth turns (mod n (count turns))))
                               ctx)]
        (if (= :pending op) [:pending this] [op (DrainUntilEmpty. turns (inc n) empties)]))))
  (update [this test ctx event]
    (if (and (= :process (:f event)) (:drain? event) (not= :invoke (:type event)))
      (if (and (= :ok (:type event)) (empty? (:values event)))
        (DrainUntilEmpty. turns n (inc empties))
        (DrainUntilEmpty. turns n 0))
      this)))

;; ---------------------------------------------------------------------------
;; Checker

(defn- agg-of
  [values]
  {:count (count values)
   :sum   (reduce + 0 values)
   :sq    (reduce + 0 (map #(* % %) values))})

(defn- one-stream-checker
  "The checker of one stream, on the ops of that stream alone."
  []
  (reify checker/Checker
    (check [this test history opts]
      (let [ops     (h/client-ops history)
            pushed  (->> ops (h/filter #(and (= :enqueue (:f %)) (= :ok (:type %))))
                         (map (juxt :value :partition)) (into {}))
            maybe   (->> ops (h/filter #(and (= :enqueue (:f %)) (= :info (:type %))))
                         (map :value) set)
            sinks   (->> ops (h/filter #(and (= :read-sink (:f %)) (= :ok (:type %)))) vec)
            states  (->> ops (h/filter #(and (= :read-state (:f %)) (= :ok (:type %)))) vec)
            recs    (:value (first sinks))
            views   (distinct (map (comp set #(map (juxt :partition :offset :txn) %) :value) sinks))
            in-sink (frequencies (mapcat (comp :values :payload) recs))
            dup     (sort (keep (fn [[v c]] (when (< 1 c) v)) in-sink))
            lost    (sort (remove in-sink (keys pushed)))
            unexp   (sort (remove #(or (pushed %) (maybe %)) (keys in-sink)))
            foreign (->> recs
                         (mapcat (fn [r] (for [v (:values (:payload r))
                                               :let [p (pushed v)]
                                               :when (and p (not= p (:partition r)))]
                                           {:v v, :pushed-to p, :sink-partition (:partition r)})))
                         (take 16) vec)
            by-p    (group-by :partition recs)
            want    (into (sorted-map)
                          (map (fn [[p rs]]
                                 [p (assoc (agg-of (mapcat (comp :values :payload) rs))
                                           :flushes (count (filter (comp :flush :payload) rs)))])
                               by-p))
            bad-state (->> states
                           (mapcat (fn [op]
                                     (for [[p got] (:value op)
                                           :let [w (get want p (assoc (agg-of []) :flushes 0))
                                                 got (select-keys got [:count :sum :sq :flushes])]
                                           :when (not= w (merge (assoc (agg-of []) :flushes 0) got))]
                                       {:node (:node op), :partition p, :state got, :sink w})))
                           (take 16) vec)
            ; A recording from before 2026-12-25 has no windows.
            bad-windows (->> states
                             (mapcat (fn [op]
                                       (for [[p {:keys [windows] :as got}] (:value op)
                                             :when (and windows (not= windows (open-windows got)))]
                                         {:node (:node op), :partition p, :last (:window got)
                                          :open-count (count windows), :open (take 16 windows)})))
                             (take 16) vec)]
        ; Without a read of the sink nothing below was seen: every push would
        ; count as lost. Without one of the state, the state was not.
        {:valid?          (cond (empty? sinks) :unknown
                                (not (and (empty? dup) (empty? lost) (empty? unexp) (empty? foreign)
                                          (empty? bad-state) (empty? bad-windows)
                                          (<= (count views) 1)))
                                false
                                (empty? states) :unknown
                                :else           true)
         :pushed          (count pushed)
         :in-sink         (count in-sink)
         :sink-records    (count recs)
         :cycles-ok       (count (h/filter #(and (= :process (:f %)) (= :ok (:type %))
                                                 (seq (:values %)))
                                           ops))
         :cycles-unknown  (count (h/filter #(and (= :process (:f %)) (= :info (:type %))) ops))
         :flushes-ok      (count (h/filter #(and (= :flush (:f %)) (= :ok (:type %)) (:flushed %)) ops))
         :flush-markers   (count (filter (comp :flush :payload) recs))
         :processed-twice (take 16 dup)
         :processed-twice-count (count dup)
         :lost            (take 16 lost)
         :lost-count      (count lost)
         :unexpected      (take 16 unexp)
         :wrong-partition foreign
         :state-vs-sink   bad-state
         :wrong-windows   bad-windows
         :nodes-disagree? (< 1 (count views))}))))

(defn- wrongly-refused?
  "Was a call about a stream answered that there is no such stream (404), or
  that its source and its sink live in two sub-clusters (cross_namespace)?
  Every stream is registered before the test begins and has both its queues in
  one namespace, so neither is ever true, whatever moves. A runner that is told
  so gives up; the released SDKs also stop claiming for good on a claim's 404."
  [op]
  (let [error (:error op)
        [_ status body] (when (sequential? error) error)]
    (or (= 404 status)
        (= "cross_namespace" status)
        (and (map? body) (= "cross_namespace" (:code body))))))

(defn- judged
  "The verdict on ops of which `wrong` are wrong: without any, nothing was seen."
  [ops wrong]
  (cond (seq wrong) false
        (empty? ops) :unknown
        :else        true))

(defn- check-streams
  "The verdict with --sub-clusters: on each stream alone, on what the runners
  that started again were given, on the lists of the nodes, and on the
  refusals. See the namespace doc."
  [test history opts]
  (let [ops       (h/client-ops history)
        one       (one-stream-checker)
        each      (into (sorted-map)
                        (for [s (streams test)]
                          [(:name s)
                           (checker/check one test (h/filter #(= (:ns s) (:ns %)) ops) opts)]))
        ok        (fn [f] (->> ops (h/filter #(and (= f (:f %)) (= :ok (:type %)))) vec))
        again     (ok :register)
        new-query (->> again
                       (remove #(and (false? (:fresh %)) (= (:known %) (:query-id %))))
                       (mapv #(select-keys % [:index :ns :known :query-id :fresh])))
        lists     (ok :list)
        ; A list has the streams of the sub-clusters that answered the node: one
        ; may lack a stream, but not every one of them.
        mislisted (vec (concat
                         (for [op lists, [stream id] (:known op)
                               :let [listed (get (:value op) stream)]
                               :when (not (contains? #{nil [id]} listed))]
                           {:node (:node op), :stream stream, :known id, :listed listed})
                         (for [s (streams test)
                               :when (and (seq lists)
                                          (not-any? #(get (:value %) (:name s)) lists))]
                           {:stream (:name s), :listed :nowhere})))
        refused   (->> ops (h/filter wrongly-refused?)
                       (mapv #(select-keys % [:index :f :ns :p :error])))]
    {:valid?          (checker/merge-valid (concat (map :valid? (vals each))
                                                   [(judged again new-query)
                                                    (judged lists mislisted)
                                                    (empty? refused)]))
     :streams         each
     :registered-again {:count (count again), :wrong-count (count new-query)
                        :wrong (take 16 new-query)}
     :lists           {:count (count lists), :wrong (take 16 mislisted)}
     :wrongly-refused {:count (count refused), :first (take 16 refused)}}))

(defn streams-checker
  "See the namespace doc."
  []
  (reify checker/Checker
    (check [this test history opts]
      (if (nsm/sub-cluster-mode? test)
        (check-streams test history opts)
        (checker/check (one-stream-checker) test history opts)))))

;; ---------------------------------------------------------------------------
;; Workload

(defn- main-ops
  "Values pushed, batches processed, quiet partitions flushed. With
  --sub-clusters each op is for a stream picked at random, and in place of one
  batch in ten a runner starts again."
  [opts]
  (let [enqueue (map (fn [v] {:f :enqueue, :value v}) (range))
        process (repeat {:f :process, :value nil})
        flush   (repeat {:f :flush, :value nil})]
    (if-not (nsm/sub-cluster-mode? opts)
      (gen/mix [enqueue process flush])
      (let [nss     (mapv :ns (streams opts))
            process (fn [] {:f (if (zero? (rand/long 10)) :register :process), :value nil})]
        (gen/map (fn [op] (assoc op :ns (rand/nth nss)))
                 (gen/mix [enqueue process flush]))))))

(defn workload
  [opts]
  (let [turns  (turns opts)
        ; One op of each stream.
        each   (fn [f] (mapv #(assoc (select-keys % [:ns]) :f f, :value nil) (streams opts)))]
    {:client          (map->Client {:shared (atom {})})
     :checker         (streams-checker)
     :generator       (main-ops opts)
     :settle-s        qh/settle-s
     :final-generator (gen/phases
                        (gen/each-thread (->DrainUntilEmpty turns 0 0))
                        (gen/sleep 4)
                        ; Every partition is drained: a claim can lease it now.
                        (map #(merge {:f :flush, :value nil} %) turns)
                        (gen/sleep 3))
     :final-reads     (gen/phases
                        (gen/each-thread (each :read-sink))
                        (gen/each-thread (each :read-state))
                        (when (nsm/sub-cluster-mode? opts)
                          (gen/each-thread {:f :list, :value nil})))}))
