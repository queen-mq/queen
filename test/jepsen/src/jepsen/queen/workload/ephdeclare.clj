(ns jepsen.queen.workload.ephdeclare
  "W36 --workload ephdeclare: ephemeral queues declared in a namespace of
  another sub-cluster while clients work (needs three --sub-clusters).

  A node keeps a copy of the catalog for up to ten seconds, and a queue it
  does not know is the tenant's home's. A node of the home, and one of the
  queue's own sub-cluster, know better at once, so only a node of a third
  sub-cluster is wrong for long. Until 2026-12-31 the home then took a push for
  a queue that had just been declared elsewhere as one for an undeclared inbox
  of its own: it answered 201, and nobody could read the message (efc51481c). W20 declares its one queue before the first push, so
  every node knew it.

  Every `round-s` seconds a new queue jep-ed-<k> is declared in namespace jns1,
  whose home is sub-cluster 1, through a node picked at random. From the moment
  the declaration is answered the clients of all nodes push to it, for `push-s`
  seconds, and one group (gl, leased pops and acks) consumes it. One group
  only: a group that comes later misses what the others have passed, by design.

  The checker rejects
    - an acknowledged push, sent after the declaration was answered, that was
      never delivered, in a queue that lived without a fault: ephemeral queues
      are in memory, and a crash or a partition loses what they hold. A queue
      is judged when no fault, nor the ten seconds after one, touches the time
      from its declaration until `judge-s` after it. Its messages were all
      consumed long before that, or were never there to consume.
    - a delivered message that nobody pushed to that queue.
  After the last fault the clients go on for `after-s` seconds, so every test
  has queues to judge.
  A test with no such queue is :unknown."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]]
            [jepsen.queen [http :as qh]
                          [namespaces :as nsm]]
            [jepsen.queen.workload.ephemeral :as eph])
  (:import (java.net URLEncoder)))

(def round-s 6)
(def push-s 4)
(def judge-s "How long a queue has to live without a fault to be judged." 12)
(def after-s "How long it goes on once the faults have ended." 40)
(def parts 3)
(def group "gl")

(defn queue-name [k] (str "jep-ed-" k))

(defn- enc [s] (URLEncoder/encode (str s) "UTF-8"))

(defn- request
  [client method url body timeout]
  (try (qh/request! (:http client) method url body timeout)
       (catch clojure.lang.ExceptionInfo e
         (if (#{::qh/refused ::qh/timeout ::qh/io} (:type (ex-data e)))
           {:exception (ex-data e)}
           (throw e)))))

(defn- declare!
  [client test op]
  (swap! (:asked client) conj (:value op))
  (let [r (request client :post (str (:base client) "/api/v1/ephemeral/configure")
                   {:queue     (queue-name (:value op))
                    :namespace (nsm/group-namespace 1)
                    :options   {:leaseSeconds 3, :retryLimit 100, :ttlSeconds 3600
                                :maxLength 10000000, :policy "reject"}}
                   (:client-timeout-ms test))]
    (if (#{200 201} (:status r))
      (do (swap! (:declared client) assoc (:value op) (System/nanoTime))
          (assoc op :type :ok, :node (:node client)))
      ; Not asked again: the next round has another queue.
      (assoc op :type :info, :node (:node client)
             :error [:declare (or (:type (:exception r)) (:status r)) (:body r)]))))

(defn- push!
  [client test op]
  (let [p  (eph/pname (rand/long parts))
        r  (request client :post (str (:base client) "/api/v1/ephemeral/push")
                    {:queue (queue-name (:k op)), :partition p, :messages [{:payload {:v (:value op)}}]}
                    (:client-timeout-ms test))
        op (assoc op :partition p, :node (:node client))]
    (cond
      (:exception r)      (assoc op :type (if (= ::qh/refused (:type (:exception r))) :fail :info)
                                 :error [:push (:type (:exception r))])
      (= 201 (:status r)) (assoc op :type :ok)
      :else               (assoc op :type (eph/push-type (:status r) (:body r))
                                 :error [:push (:status r) (:body r)]))))

(defn- pop!
  [client test op]
  (let [p    (or (:partition op) (eph/pname (rand/long parts)))
        wait (if (:drain? op) 200 (rand/nth [0 100]))
        r    (request client :get
                      (str (:base client) "/api/v1/ephemeral/pop?queue=" (enc (queue-name (:k op)))
                           "&partition=" (enc p) "&group=" group "&batch=10"
                           (if (pos? wait) (str "&wait=true&timeout=" wait) "&wait=false"))
                      nil (+ wait (:client-timeout-ms test)))
        op   (assoc op :partition p, :node (:node client))]
    (cond
      (:exception r)         (assoc op :type :fail, :msgs [], :error [:pop (:type (:exception r))])
      (= 204 (:status r))    (assoc op :type :ok, :msgs [])
      (not= 200 (:status r)) (assoc op :type :fail, :msgs [], :error [:pop (:status r) (:body r)])
      :else
      (let [ms (mapv (fn [m] {:id (:id m), :v (some-> m :payload :v)}) (:messages (:body r)))]
        (when (seq ms)
          (request client :post (str (:base client) "/api/v1/ephemeral/ack")
                   {:queue (queue-name (:k op)), :group group
                    :acks  (mapv (fn [m] {:id (:id m), :status "completed"}) ms)}
                   (:client-timeout-ms test)))
        (assoc op :type :ok, :msgs ms)))))

(defrecord Client [node base http declared asked]
  client/Client
  (open! [this test node]
    (assoc this :node node, :base (qh/base-url node), :http (qh/client)))
  (setup! [this test]
    (when (< (count (nsm/sub-clusters test)) 3)
      (throw (ex-info "--workload ephdeclare needs three --sub-clusters" {}))))
  (invoke! [this test op]
    (case (:f op)
      :declare (declare! this test op)
      :push    (push! this test op)
      :pop     (pop! this test op)))
  (teardown! [this test])
  (close! [this test])
  client/Reusable
  (reusable? [this test] true))

(defn- s->ns [s] (* 1000000000 (long s)))

(defn ephdeclare-checker
  []
  (reify checker/Checker
    (check [this test history opts]
      (let [hist     (h/client-ops history)
            windows  (into (eph/handover-windows history) (eph/move-windows history eph/handover-settle-ns))
            declares (->> hist (h/filter #(and (= :declare (:f %)) (not= :invoke (:type %)))) vec)
            declared (into {} (for [op declares :when (= :ok (:type op))]
                                [(:value op) {:inv  (:time (h/invocation hist op)), :comp (:time op)
                                              :node (:node op)}]))
            quiet    (set (for [[k {:keys [inv comp]}] declared
                                :let [end (+ comp (s->ns judge-s))]
                                :when (not-any? (fn [[from to]] (and (<= inv to) (<= from end))) windows)]
                            k))
            pushes   (->> hist (h/filter #(and (= :push (:f %)) (#{:ok :info} (:type %))))
                          (mapv #(assoc (select-keys % [:type :value :k :node :partition])
                                        :inv (:time (h/invocation hist %)))))
            sent     (set (map (juxt :k :value) pushes))
            got      (->> hist (h/filter #(and (= :pop (:f %)) (= :ok (:type %))))
                          (mapcat (fn [op] (map #(vector (:k op) (:v %)) (:msgs op)))) set)
            judged   (filter #(and (= :ok (:type %)) (quiet (:k %))
                                   (< (:comp (declared (:k %))) (:inv %)))
                             pushes)
            lost     (remove #(got [(:k %) (:value %)]) judged)
            invented (->> got (remove sent) sort vec)
            after-ms (fn [p] (quot (- (:inv p) (:comp (declared (:k p)))) 1000000))]
        {:valid?          (cond (or (seq lost) (seq invented)) false
                                (empty? judged)                :unknown
                                :else                          true)
         :declares        (frequencies (map :type declares))
         :declare-errors  (->> declares (keep :error) (map #(vec (take 2 %))) frequencies)
         :queues-judged   (count quiet)
         :pushes          (frequencies (map :type pushes))
         :pushes-judged   (count judged)
         :lost-count      (count lost)
         :lost-by-queue   (into (sorted-map) (frequencies (map :k lost)))
         :lost            (->> lost (take 16) (mapv #(assoc (select-keys % [:k :value :node :partition])
                                                            :ms-after-declare (after-ms %))))
         :invented        (take 16 invented)
         :lost-elsewhere-count (->> pushes (filter #(and (= :ok (:type %)) (not (quiet (:k %)))))
                                    (remove #(got [(:k %) (:value %)])) count)
         :push-errors     (->> hist (h/filter #(and (= :push (:f %)) (:error %)))
                               (map #(vec (take 2 (:error %)))) frequencies)}))))

(defrecord Drain [targets need empties]
  ; Every queue and partition in turn, until each came back empty `need` times
  ; in a row.
  gen/Generator
  (op [this test ctx]
    (let [targets (if (fn? targets) (targets) targets)
          left    (remove #(<= need (get empties % 0)) targets)]
      (when (seq left)
        (let [[k p] (first left)
              op    (gen/fill-in-op {:f :pop, :value nil, :k k, :partition p, :drain? true} ctx)]
          (if (= :pending op)
            [:pending (Drain. targets need empties)]
            [op (Drain. (vec (concat (rest targets) [(first targets)])) need empties)])))))
  (update [this test ctx event]
    (if (and (= :pop (:f event)) (:drain? event) (not= :invoke (:type event)))
      (let [t [(:k event) (:partition event)]]
        (Drain. targets need (if (and (= :ok (:type event)) (empty? (:msgs event)))
                               (update empties t (fnil inc 0))
                               (assoc empties t 0))))
      this)))

(defn workload
  [opts]
  (let [declared (atom {})
        asked    (atom #{})
        t0       (atom nil)
        young    (fn [s] (let [now (System/nanoTime)]
                           (vec (for [[k at] @declared :when (< (- now at) (s->ns s))] k))))
        pop-op   (fn [] {:f :pop, :value nil, :k (rand/nth (or (seq (young judge-s)) [0]))})
        ; The interpreter throws ops away and asks again, so these only read.
        other    (fn []
                   (let [now (System/nanoTime)
                         _   (compare-and-set! t0 nil now)
                         k   (quot (- now (long @t0)) (s->ns round-s))]
                     (if (@asked k) (pop-op) {:f :declare, :value k})))
        pushes   (fn [from]
                   (map (fn [v] (gen/once (fn [] (if-let [ks (seq (young push-s))]
                                                   {:f :push, :value v, :k (reduce max ks)}
                                                   (pop-op)))))
                        (iterate inc from)))]
    {:client          (map->Client {:declared declared, :asked asked})
     :checker         (ephdeclare-checker)
     :generator       (gen/mix [(pushes 0) other])
     :final-generator (gen/phases
                        ; The same without a fault: the nodes' copies of the
                        ; catalog are as the faults left them.
                        (->> (gen/mix [(pushes 1000000) other])
                             (gen/stagger (/ (:rate opts 200)))
                             (gen/time-limit after-s))
                        (gen/each-thread
                          (->Drain (fn [] (vec (shuffle (for [k (keys @declared), p (range parts)]
                                                          [k (eph/pname p)]))))
                                   2 {})))}))
