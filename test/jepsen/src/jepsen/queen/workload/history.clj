(ns jepsen.queen.workload.history
  "W35 --workload history: completed retention on queues that others read
  from their beginning, under load.

  completedRetentionSeconds removes a message once every group consumed it and
  it is old enough, and a queue that still has to deliver it through a link
  counts as a group. Until 2026-12-31 the broker took the age of the link for
  the age of the message, so what a reader of history had linked and nobody
  had consumed yet was removed under it (710b00516). No test had both: W8
  (retention) has no such reader, W15 to W17 keep every message.

  Three sources, each with its own reader of old messages:

    jep-ha   read by reading queues jep-hr0..3 (from jep-ha, start all), made
             one after the other during the test
    jep-hb   read by filtered groups hf0..3 (subscriptionMode all, a where)
    jep-hc   its messages wait `quiet-s` and more, then the group fw acks them
             and links them into jep-hd in one transaction

  jep-ha and jep-hb are consumed at once by an ordinary group (all), so only
  their readers keep a message from being removed. Nobody consumes a reader
  for `rest-s` after it was made: longer than its history may still live, so
  a broker that does not hold the history for it has removed all of it by
  then.

  What a reader must deliver needs no knowledge of what the broker removed: a
  message is kept at least completedRetentionSeconds, so every matching push
  sent at most that long (less `slack-s`) before the reader answered that it
  exists was there for it, and from then on it is held for it. The checker
  rejects
    - such a push that the reader never delivered (:lost), a push the
      ordinary group never got, a push to jep-hc that jep-hd never delivered,
      or delivered as two messages
    - a delivery nothing pushed, or that the where does not take, or with
      another payload or other headers
    - W2's consumer rules, per consumer
    - a source whose log start never moved: retention did nothing, and the
      test showed nothing.
  A test in which no reader had any history left to deliver, or no message
  was linked when it was old enough to be removed, is :unknown."
  (:require [clojure.tools.logging :refer [info]]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [random :as rand]
                    [util :as util]]
            [jepsen.queen.db :as db]
            [jepsen.queen.http :as qh]
            [jepsen.queen.workload.log :as log]
            [jepsen.queen.workload.queue :as queue]
            [jepsen.queen.workload.retention :as retention]
            [jepsen.queen.workload.routing :as r])
  (:import (java.net URLEncoder)))

(def kept-s
  "completedRetentionSeconds of the queues that readers of history read."
  15)

(def link-kept-s
  "The same of the queue whose messages are linked by a transaction."
  5)

(def slack-s
  "A push is judged as history when it was sent this much later than the
  oldest one the broker still had to keep: the clocks of two leaders differ a
  little."
  3)

(def rest-s
  "How long nobody consumes a new reader."
  (+ kept-s 6))

(def cycle-s "One round of the links." 24)
(def quiet-s "In a round: nobody forwards." 12)
(def busy-s "In a round: from here on jep-hd is consumed again." 17)

(def sources ["jep-ha" "jep-hb" "jep-hc"])
(def link-target "jep-hd")
(def link-group "fw")

(def readers
  "The readers of history. :due is the part of the time limit after which it
  is made."
  (vec (mapcat (fn [i due where matches?]
                 [{:reader (str "hr" i), :kind :queue, :source "jep-ha", :group "g"
                   :due due, :where where, :matches? matches?
                   ; What routing/make-reader! reads.
                   :queue (str "jep-hr" i), :from ["jep-ha"], :start "all"
                   :partition-by (if (even? i) "same" "data.cust")}
                  {:reader (str "hf" i), :kind :group, :source "jep-hb", :queue "jep-hb"
                   :group (str "hf" i), :due due
                   :where "headers.region = 'x'", :matches? even?}])
               (range)
               [0.15 0.35 0.55 0.75]
               [nil "headers.region = 'x'" "headers.region = 'y'" nil]
               [(constantly true) even? odd? (constantly true)])))

(def consumers
  "The groups that consume from the start of the test."
  [{:reader "all-a", :source "jep-ha", :queue "jep-ha", :group "all", :matches? (constantly true)}
   {:reader "all-b", :source "jep-hb", :queue "jep-hb", :group "all", :matches? (constantly true)}
   {:reader "links", :source "jep-hc", :queue link-target, :group "g", :matches? (constantly true)
    :linked? true}])

(def all-readers (concat consumers readers))

(defn- named [n] (some #(when (= n (:reader %)) %) all-readers))

(defn- enc [s] (URLEncoder/encode (str s) "UTF-8"))

(defn queue-options
  [q]
  (merge db/queue-options
         {:retentionEnabled          true
          :retentionSeconds          0
          ; jep-hd lets go of a link soon after its delivery: while it keeps
          ; one, jep-hc keeps everything.
          :completedRetentionSeconds (cond (= link-target q) 1
                                           (= "jep-hc" q)    link-kept-s
                                           :else             kept-s)
          :dedupWindowSeconds        5}))

;; ---------------------------------------------------------------------------
;; Client

(defn- request
  [client method url body timeout-ms]
  (try (qh/request! (:http client) method url body timeout-ms)
       (catch clojure.lang.ExceptionInfo e
         (if (#{::qh/refused ::qh/timeout ::qh/io} (:type (ex-data e)))
           {:exception (ex-data e)}
           (throw e)))))

(defn- failed
  [r]
  (if (= ::qh/refused (:type (:exception r))) :fail :info))

(defn- pop!
  [client test op]
  (let [c (named (:reader op))]
    (r/pop-and-ack! client test op (:queue c) (:group c) (when (= :group (:kind c)) (:where c)))))

(defn- make!
  "Makes a reader: a reading queue by /configure, a filtered group by its
  first pop. Its completion's time is when the reader is known to exist."
  [client test op]
  (let [c (named (:reader op))
        ; Several threads can hold this op before the first of them runs it.
        [before _] (swap-vals! (:asked client) conj (:reader op))
        taken?     (and (= :make (:f op)) (contains? before (:reader op)))
        res (cond
              taken?               (assoc op :type :fail, :error [:asked-already])
              (= :queue (:kind c)) (r/make-reader! client test op c)
              :else                (pop! client test op))]
    (cond
      taken? nil

      (= :ok (:type res))
      (swap! (:made client) assoc (:reader op) (System/nanoTime))

      ; Asked again a second later.
      :else
      (do (swap! (:again client) assoc (:reader op) (+ (System/nanoTime) 1000000000))
          (swap! (:asked client) disj (:reader op))))
    res))

(defn- finish!
  "The reader is made, if no fault let it be until now, and has read all of
  its history."
  [client test op]
  (loop [i 0]
    (let [res (make! client test op)]
      (cond
        (and (= :ok (:type res)) (not (:catching-up res))) (assoc res :tries (inc i))
        (< i 12) (do (Thread/sleep 500) (recur (inc i)))
        :else    (assoc res :type :fail, :error [:not-finished (:error res)])))))

(defn- forward!
  "Pops up to ten messages of jep-hc and, in one transaction, acks each and
  links it into the same partition of jep-hd."
  [client test op]
  (let [url (str (:base client) "/api/v1/pop/queue/jep-hc?consumerGroup=" link-group
                 "&batch=10&leaseSeconds=" (:w2-lease test 3)
                 "&subscriptionMode=all&wait=true&timeout=" (if (:drain? op) 1000 20))
        a   (request client :get url nil (+ 1000 (:client-timeout-ms test)))]
    (cond
      (:exception a)          (assoc op :type :fail, :msgs [], :error [:pop (:type (:exception a))])
      (= 204 (:status a))     (assoc op :type :ok, :msgs [])
      (not= 200 (:status a))  (assoc op :type :fail, :msgs [], :error [:pop (:status a) (:body a)])
      (empty? (:messages (:body a))) (assoc op :type :ok, :msgs [])
      :else
      (let [ms (mapv r/msg->delivery (:messages (:body a)))
            op (assoc op :msgs (mapv #(select-keys % [:v :txn :partition :offset]) ms))
            t  (request client :post (str (:base client) "/api/v1/transaction")
                        {:operations
                         (vec (mapcat (fn [m]
                                        [{:type          "ack"
                                          :transactionId (:txn m)
                                          :partitionId   (:pid m)
                                          :leaseId       (:lease m)
                                          :consumerGroup link-group}
                                         {:type      "link"
                                          :queue     link-target
                                          :partition (:partition m)
                                          :from      {:partitionId   (:pid m)
                                                      :offset        (:offset m)
                                                      :transactionId (:txn m)
                                                      :consumerGroup link-group}}])
                                      ms))}
                        (:client-timeout-ms test))]
        (cond
          (:exception t) (assoc op :type (failed t), :error [:txn (:type (:exception t))])
          (and (= 200 (:status t)) (true? (:success (:body t)))) (assoc op :type :ok)
          (= 200 (:status t)) (assoc op :type :fail
                                     :error [:rolled-back (select-keys (:body t) [:reason :error])])
          :else (assoc op :type (log/push-failure test (:status t) (:body t))
                       :error [:txn (:status t) (:body t)]))))))

(defn- watermarks!
  "{queue {partition {:log-start :hwm}}} of the sources, from this node."
  [client test op]
  (let [ps (mapv r/partition-name (range r/partitions))
        a  (request client :post (str (:base client) "/api/v1/fetch")
                    {:entries   (vec (for [q sources, p ps] {:queue q, :partition p, :offset 0}))
                     :maxWaitMs 0}
                    (:client-timeout-ms test))]
    (if (= 200 (:status a))
      (assoc op :type :ok, :node (:node client)
             :value (reduce (fn [m e]
                              (if (= "UNKNOWN_TOPIC_OR_PARTITION" (:error e))
                                m
                                (assoc-in m [(:queue e) (:partition e)]
                                          {:log-start (:logStartOffset e), :hwm (:highWatermark e)})))
                            {} (:entries (:body a))))
      (assoc op :type :fail, :error [(or (:type (:exception a)) (:status a))]))))

(defn- invoke!
  [client test op]
  (case (:f op)
    :enqueue    (let [p (r/partition-name (rand/long r/partitions))]
                  (merge (assoc op :partition p)
                         (r/push! client test (:queue op) p (:value op))))
    :dequeue    (pop! client test op)
    :make       (make! client test op)
    :finish     (finish! client test op)
    :forward    (forward! client test op)
    :watermarks (watermarks! client test op)))

(defn- setup!
  [client test]
  (when (= (:node client) (first (:nodes test)))
    (r/cluster-version-8! test)
    (doseq [q (conj sources link-target)]
      (util/await-fn
        (fn [] (info "configured" q (r/configure! client test q (queue-options q))))
        {:timeout 60000, :retry-interval 1000, :log-interval 10000
         :log-message (str "configuring " q)}))))

;; ---------------------------------------------------------------------------
;; Checker

(defn- s->ns [s] (* 1000000000 (long s)))

(defn- check-reader
  [test hist opts pushes {:keys [reader source matches? due where linked?]}]
  (let [; The op that says it exists: a group's by its first answered pop, an
        ; ordinary group's from the start.
        made      (when due
                    (->> hist
                         (h/filter #(and (#{:make :finish} (:f %)) (= reader (:reader %)) (= :ok (:type %))))
                         first))
        asked-at  (when made (:time (h/invocation hist made)))
        from      (cond (not due) 0
                        made      (- (:time made) (s->ns (- kept-s slack-s))))
        ; Its deliveries: also those of the pop that made a group.
        ops       (h/filter #(and (#{:dequeue :make :finish} (:f %)) (= reader (:reader %))) hist)
        msgs      (->> ops (h/filter #(not= :invoke (:type %))) (mapcat :msgs) vec)
        got       (set (map :v msgs))
        mine      (filter #(and (= source (:queue %)) (matches? (:value %))) pushes)
        must      (when from (filter #(and (= :ok (:type %)) (<= from (:inv %))) mine))
        history   (when made (filter #(< (:comp %) asked-at) must))
        lost      (->> must (map :value) (remove got) sort vec)
        lost?     (set lost)
        maybe     (set (map :value mine))
        foreign   (->> msgs (remove #(maybe (:v %))) (mapv #(select-keys % [:v :txn :partition :offset])))
        known     (filter #(maybe (:v %)) msgs)
        hdrs      (r/header-mismatches r/headers known)
        pays      (r/payload-mismatches known)
        places    (->> known (map (juxt :v :partition :offset)) distinct (map first) frequencies)
        twice     (->> places (filter #(< 1 (val %))) (map key) sort vec)
        rules     (checker/check (queue/queue-checker) test
                                 (h/map #(assoc % :f :dequeue) ops) opts)]
    {:valid?           (boolean (and (or made (not due)) (empty? lost) (empty? foreign) (empty? hdrs)
                                     (empty? pays) (empty? twice) (:valid? rules)))
     :made?            (boolean (or made (not due)))
     :where            where
     :due              (count must)
     :history-due      (count history)
     :history-lost     (count (filter #(lost? (:value %)) history))
     :lost-count       (count lost)
     :lost             (take 16 lost)
     :foreign-count    (count foreign)
     :foreign          (take 16 foreign)
     :two-messages     (take 16 twice)
     :header-mismatch  (take 8 hdrs)
     :payload-mismatch (take 8 pays)
     :linked?          (boolean linked?)
     :consumer         (select-keys rules [:valid? :acked-twice-count :redelivered-after-ack-count
                                           :lease-overlap-count :pop-skip-count :ack-no-partition-count
                                           :deliveries :acked])}))

(defn history-checker
  []
  (reify checker/Checker
    (check [this test history opts]
      (let [hist    (h/client-ops history)
            pushes  (->> hist
                         (h/filter #(and (= :enqueue (:f %)) (#{:ok :info} (:type %))))
                         (mapv #(assoc (select-keys % [:type :value :queue])
                                       :comp (:time %), :inv (:time (h/invocation hist %)))))
            per     (into (sorted-map)
                          (for [c all-readers] [(:reader c) (check-reader test hist opts pushes c)]))
            pushed  (into {} (map (juxt :value :comp) pushes))
            old     (->> hist
                         (h/filter #(and (= :forward (:f %)) (= :ok (:type %))))
                         (mapcat (fn [op] (filter #(when-let [t (pushed (:v %))]
                                                     (< (s->ns link-kept-s) (- (:time op) t)))
                                                  (:msgs op))))
                         count)
            marks   (->> hist (h/filter #(and (= :watermarks (:f %)) (= :ok (:type %)))) (mapv :value))
            moved   (into {} (for [q sources]
                               [q (->> marks (mapcat #(vals (get % q)))
                                       (filter #(some-> (:log-start %) pos?)) count)]))
            kept    (into {} (for [q sources]
                               [q (->> (vals (get (last marks) q))
                                       (keep #(when (:hwm %) (- (:hwm %) (:log-start % 0))))
                                       (reduce + 0))]))
            sum     (fn [k ks] (reduce + 0 (map #(get-in per [(:reader %) k]) ks)))
            by-kind (group-by :kind readers)
            shown?  (and (pos? (sum :history-due (:queue by-kind)))
                         (pos? (sum :history-due (:group by-kind)))
                         (pos? old))
            ok?     (every? :valid? (vals per))]
        {:valid?              (cond (not ok?)                           false
                                    (empty? marks)                      :unknown
                                    (not (every? pos? (vals moved)))    false
                                    (not shown?)                        :unknown
                                    :else                               true)
         :history-due         (sum :history-due readers)
         :history-lost        (sum :history-lost readers)
         :linked-when-old     old
         :log-starts-moved    moved
         :kept-at-the-end     kept
         :forwards            (->> hist (h/filter #(= :forward (:f %))) (map :type) frequencies)
         :forward-errors      (->> hist (h/filter #(and (= :forward (:f %)) (:error %)))
                                   (map #(vec (take 2 (:error %)))) frequencies)
         :readers             per}))))

;; ---------------------------------------------------------------------------
;; Generator

(defn- pick
  "The next op that is not a push, `t` seconds into the test: a reader that is
  due, else a pop of one of the consumers that may be consumed now, or a
  forward. It only reads: the interpreter throws ops away and asks again."
  [{:keys [made asked again]} limit t]
  (let [now   (System/nanoTime)
        due   (some #(when (and (<= (* limit (:due %)) t)
                                (not (@asked (:reader %)))
                                (<= (get @again (:reader %) 0) now))
                       %)
                    readers)
        phase (mod t cycle-s)]
    (if due
      {:f :make, :value nil, :reader (:reader due)}
      (let [rested (for [[n at] @made :when (< (s->ns rest-s) (- now at))] n)
            pops   (concat ["all-a" "all-a" "all-b" "all-b"] rested
                           (when (<= busy-s phase) ["links" "links"]))
            all    (vec (concat pops (when (<= quiet-s phase) [:forward :forward])))
            c      (rand/nth all)]
        (if (= :forward c)
          {:f :forward, :value nil}
          {:f :dequeue, :value nil, :reader c, :waits [nil 20]})))))

(defn workload
  [opts]
  (reset! r/pad-bytes (long (:pad-bytes opts 0)))
  (let [limit (:time-limit opts 300)
        state {:made (atom {}), :asked (atom #{}), :again (atom {})}
        t0    (atom nil)
        other (fn []
                (let [now (System/nanoTime)]
                  (compare-and-set! t0 nil now)
                  (pick state limit (/ (- now (long @t0)) 1e9))))]
    {:client          (r/map->Client (merge state {:invoke-fn invoke!, :setup-fn setup!}))
     :db-env          retention/db-env
     :checker         (history-checker)
     :generator       (gen/mix [(r/enqueue-gen sources) other other other])
     :settle-s        qh/settle-s
     :final-generator (gen/phases
                        (map (fn [c] {:f :finish, :value nil, :reader (:reader c)}) readers)
                        (gen/each-thread (r/->DrainForward 4 0))
                        (gen/each-thread
                          (r/->DrainEach (mapv #(hash-map :reader (:reader %)) all-readers) 4 {})))
     :final-reads     (gen/phases
                        (gen/sleep (+ 10 kept-s))
                        (gen/each-thread {:f :watermarks, :value nil}))}))
