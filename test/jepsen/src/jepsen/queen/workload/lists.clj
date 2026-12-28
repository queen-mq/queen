(ns jepsen.queen.workload.lists
  "W34 --workload lists: a list of what lives in several sub-clusters (or
  namespace groups) says when it lacks a part. Before the faults every test
  queue gets one message, and the group `lists` takes it: from then on each
  list has every queue. The clients only read, on every node:

    :queues     GET /api/v1/resources/queues, the console's list
    :cached     the same with ?stats=cached, which programs act on
    :group      GET /api/v1/consumer-groups/lists, keyed by queue
    :positions  POST /api/v1/consumer-groups/positions without entries

  The checker rejects:
    - a 200 that lacks a queue and does not say `x-queen-incomplete: true`;
    - a list that has a queue twice;
    - a 200 marked incomplete from :cached or :positions: to a program a queue
      that is not there is gone, so these two are whole or a 503;
    - a mark that the header and the body do not agree on;
    - a node that, after the faults, does not give each list whole.

  :marked and :refused count the answers that did say a part was missing: 0 in
  a test with faults means that it proved nothing about the mark."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [util :as util]]
            [jepsen.queen.http :as qh])
  (:import (java.net URLEncoder)))

(def group "lists")
(def kinds [:queues :cached :group :positions])
(def whole-or-nothing #{:cached :positions})
(def timeout-ms
  "The broker answers a list within QUEEN_LIST_READ_TIMEOUT_MS, 20 s."
  25000)

(defn- enc [x] (URLEncoder/encode (str x) "UTF-8"))

(defn- ask [client kind]
  (let [url #(str (:base client) "/api/v1/" %)]
    (case kind
      :queues    (qh/request! (:http client) :get (url "resources/queues") nil timeout-ms)
      :cached    (qh/request! (:http client) :get (url "resources/queues?stats=cached") nil timeout-ms)
      :group     (qh/request! (:http client) :get (url (str "consumer-groups/" group)) nil timeout-ms)
      :positions (qh/request! (:http client) :post (url "consumer-groups/positions")
                              {:consumerGroup group} timeout-ms))))

(defn queues-in
  "The names of the queues in a list's body, as often as they are there."
  [kind body]
  (case kind
    (:queues :cached) (mapv :name (:queues body))
    :group            (mapv name (keys body))
    :positions        (mapv :queue (:entries body))))

(defn completion
  "The completion of a :list op from its answer. A final read of a list that
  lacks a part fails, so that it is sent again."
  [op {:keys [status body incomplete?]}]
  (let [kind (:kind op)
        op   (assoc op :incomplete? (boolean incomplete?))]
    (cond
      (not= 200 status)               (assoc op :type :fail, :error [status (:code body)])
      (and (:final? op) incomplete?)  (assoc op :type :fail, :error [200 :incomplete])
      :else (cond-> (assoc op :type :ok, :value (queues-in kind body))
              ; An answer keyed by the queues' names has no field of its own.
              (not= :group kind) (assoc :body-incomplete? (true? (:incomplete body)))))))

(defn- prepare!
  "One message in queue q, taken and acknowledged by the group."
  [client q]
  (let [url #(str (:base client) "/api/v1/" %)
        ok! (fn [what status r]
              (when-not (= status (:status r)) (throw (ex-info (str what " failed") {:queue q, :answer r})))
              r)]
    (ok! "push" 201 (qh/request! (:http client) :post (url "push")
                                 {:items [{:queue q, :partition "p0", :payload 1, :transactionId "lists-1"}]} 10000))
    (let [p (qh/request! (:http client) :get
                         (url (str "pop/queue/" (enc q) "?consumerGroup=" group
                                   "&batch=1&subscriptionMode=all&wait=true&timeout=3000")) nil 15000)]
      (if (= 204 (:status p))
        ; Taken in an earlier try: the position is there, or the lease ends soon.
        (let [pos (ok! "positions" 200 (ask client :positions))]
          (when-not (some #(and (= q (:queue %)) (some? (:offset %))) (:entries (:body pos)))
            (throw (ex-info "not taken yet" {:queue q}))))
        (let [m (first (:messages (:body (ok! "pop" 200 p))))
              a (ok! "ack" 200 (qh/request! (:http client) :post (url "ack/batch")
                                            {:consumerGroup group
                                             :acknowledgments [{:transactionId (:transactionId m), :partitionId (:partitionId m)
                                                                :leaseId (:leaseId m), :status "completed"}]} 10000))]
          (when-not (:success (first (:body a))) (throw (ex-info "ack refused" {:queue q, :answer a}))))))))

(defrecord Client [node base http]
  client/Client
  (open! [this test node]
    (assoc this :node node, :base (qh/base-url node), :http (qh/client)))
  (setup! [this test]
    (when (= node (first (:nodes test)))
      (doseq [q (:queue-names test)]
        (util/await-fn #(prepare! this q)
                       {:timeout 60000, :retry-interval 1000, :log-message (str "a message and a position in " q)}))))
  (invoke! [this _ op]
    (let [op (assoc op :node node)]
      (try (completion op (ask this (:kind op)))
           (catch clojure.lang.ExceptionInfo e
             (if (#{::qh/refused ::qh/timeout ::qh/io} (:type (ex-data e)))
               (assoc op :type :fail, :error [(:type (ex-data e))])
               (throw e))))))
  (teardown! [_ _])
  (close! [_ _])
  client/Reusable
  (reusable? [_ _] true))

(defn checker []
  (reify checker/Checker
    (check [_ test history _]
      (let [want    (set (:queue-names test))
            done    (->> (h/client-ops history) (h/filter #(and (= :list (:f %)) (not= :invoke (:type %)))) vec)
            oks     (filterv #(= :ok (:type %)) done)
            brief   #(select-keys % [:index :node :kind :value :incomplete? :body-incomplete?])
            silent  (filterv #(and (not (:incomplete? %)) (seq (remove (set (:value %)) want))) oks)
            twice   (filterv #(and (seq (:value %)) (not (apply distinct? (:value %)))) oks)
            partial (filterv #(and (:incomplete? %) (whole-or-nothing (:kind %))) oks)
            unlike  (filterv #(and (contains? % :body-incomplete?) (not= (:incomplete? %) (:body-incomplete? %))) oks)
            whole   (into #{} (comp (filter :final?) (map (juxt :node :kind))) oks)
            never   (vec (for [n (:nodes test), k kinds :when (not (whole [n k]))] [n k]))]
        {:valid?          (every? empty? [silent twice partial unlike never])
         :lists           (count oks)
         :marked          (count (filter :incomplete? oks))
         :refused         (count (filter #(= [503 "list_incomplete"] (:error %)) done))
         :failed          (frequencies (keep :error done))
         :lacks-a-part-silently (mapv brief (take 16 silent))
         :silently        (count silent)
         :queue-twice     (mapv brief (take 16 twice))
         :partial-to-a-program (mapv brief (take 16 partial))
         :mark-differs    (mapv brief (take 16 unlike))
         :never-whole-after-the-faults never}))))

(defn workload [_]
  {:client          (map->Client {})
   :checker         (checker)
   :generator       (gen/mix (mapv (fn [k] (repeat {:f :list, :kind k, :value nil})) kinds))
   :final-generator nil
   :final-reads     (gen/each-thread
                      (mapv (fn [k] (gen/until-ok (gen/delay 1 (repeat {:f :list, :kind k, :value nil, :final? true})))) kinds))})
