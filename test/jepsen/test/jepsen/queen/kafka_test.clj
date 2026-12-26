(ns jepsen.queen.kafka-test
  "W14 (the Kafka facade): the outcome table of the client and the verdict on
  crafted histories, through jepsen.tests.kafka's own analysis. No cluster."
  (:require [clojure.test :refer :all]
            [jepsen [client :as client]
                    [generator :as gen]
                    [history :as h]]
            [jepsen.generator.context :as gctx]
            [jepsen.tests.kafka :as kafka]
            [jepsen.queen.workload.kafka :as w])
  (:import (java.time Duration)
           (java.util Properties)
           (java.util.concurrent ExecutionException)
           (org.apache.kafka.clients.consumer ConsumerRecord KafkaConsumer
                                              MockConsumer OffsetResetStrategy)
           (org.apache.kafka.clients.producer MockProducer)
           (org.apache.kafka.common KafkaException)
           (org.apache.kafka.common.serialization StringDeserializer
                                                  StringSerializer)
           (org.apache.kafka.common.errors NotLeaderOrFollowerException
                                           ProducerFencedException
                                           RecordTooLargeException
                                           TimeoutException
                                           TopicAuthorizationException
                                           UnknownTopicOrPartitionException)))

;; ---------------------------------------------------------------------------
;; Keys and topics

(deftest key-mapping
  (testing "a key is one topic-partition, both ways"
    (doseq [k [0 1 7 8 9 63 64 1000]]
      (let [tp (w/tp-of k)]
        (is (= k (w/k-of (.topic tp) (.partition tp)))))))
  (testing "eight keys a topic"
    (is (= "jepsen-t0" (w/topic-of 7)))
    (is (= "jepsen-t1" (w/topic-of 8))))
  (testing "a topic that is not ours has no key"
    (is (nil? (w/k-of "orders" 0)))))

;; ---------------------------------------------------------------------------
;; The outcome table

(defn- wrapped
  "An exception as a send's future throws it."
  [t]
  (ExecutionException. t))

(deftest send-outcomes
  (testing "producer.send itself threw: nothing left the client"
    (is (= :fail (w/send-outcome (TimeoutException. "metadata") true))))
  (testing "refusals the broker answered: definite"
    (is (= :fail (w/send-outcome (wrapped (RecordTooLargeException. "big")) false)))
    (is (= :fail (w/send-outcome (wrapped (TopicAuthorizationException. "no")) false))))
  (testing "anything else may have been written"
    (is (= :info (w/send-outcome (wrapped (TimeoutException. "expired")) false)))
    (is (= :info (w/send-outcome (wrapped (NotLeaderOrFollowerException. "moved")) false)))
    (is (= :info (w/send-outcome (wrapped (UnknownTopicOrPartitionException. "?")) false))))
  (testing "the root cause decides, through every wrapper"
    (is (= "RecordTooLargeException"
           (w/error-name (wrapped (KafkaException. (RecordTooLargeException. "big"))))))))

(deftest txn-outcomes
  (testing "an abort the facade answered: definite"
    (is (= :fail (:type (w/txn-outcome "TimeoutException" true)))))
  (testing "an abort that did not answer: unknown"
    (is (= :info (:type (w/txn-outcome "TimeoutException" false)))))
  (testing "a fenced producer: unknown, whatever the abort did"
    (is (= :info (:type (w/txn-outcome "ProducerFencedException" nil))))
    (is (= :info (:type (w/txn-outcome "ProducerFencedException" true)))))
  (testing "the error says which path it took"
    (is (= [:txn "TimeoutException" :aborted] (:error (w/txn-outcome "TimeoutException" true))))
    (is (= [:txn "ProducerFencedException" :fatal] (:error (w/txn-outcome "ProducerFencedException" true))))))

;; ---------------------------------------------------------------------------
;; Crafted histories through jepsen.tests.kafka's analysis

(defn hist
  [ops]
  (h/history (map-indexed (fn [i op] (assoc op :time (* 1000000 i))) ops)))

(defn- op [p type f v] {:process p, :type type, :f f, :value v})

(defn send-ok
  "An :ok send of v to k at offset o, with its invocation."
  [p k o v]
  [(op p :invoke :send [[:send k v]]) (op p :ok :send [[:send k [o v]]])])

(defn poll-ok
  [p reads]
  [(op p :invoke :poll [[:poll]]) (op p :ok :poll [[:poll reads]])])

(defn assign-ok
  [p ks]
  [(op p :invoke :assign ks) (op p :ok :assign ks)])

(defn judge
  "The W14 verdict on a crafted history."
  ([ops] (judge {} ops))
  ([test-opts ops]
   (let [test (merge {:sub-via #{:assign}, :ww-deps true} test-opts)
         {:keys [errors]} (kafka/analysis (hist (apply concat ops))
                                          {:ww-deps (:ww-deps test)})]
     (w/verdict test errors))))

(def clean
  [(assign-ok 1 [0 1])
   (send-ok 0 0 0 1)
   (send-ok 0 0 1 2)
   (send-ok 0 1 0 3)
   (poll-ok 1 {0 [[0 1] [1 2]], 1 [[0 3]]})])

(deftest w14-clean
  (let [v (judge clean)]
    (is (:valid? v) (pr-str v))
    (is (:kafka-model-valid? v))))

(deftest w14-lost-write
  (testing "an acknowledged send below the highest read offset, never read"
    (let [v (judge [(assign-ok 1 [0])
                    (send-ok 0 0 0 1)
                    (send-ok 0 0 1 2)
                    (send-ok 0 0 2 3)
                    (poll-ok 1 {0 [[0 1] [2 3]]})])]
      (is (not (:valid? v)))
      (is (some #{:lost-write} (:bad-error-types v)) (pr-str v)))))

(deftest w14-aborted-read
  (testing "a value whose send definitely failed is read"
    (let [v (judge [(assign-ok 1 [0])
                    (send-ok 0 0 0 1)
                    [(op 0 :invoke :send [[:send 0 9]])
                     (op 0 :fail :send [[:send 0 9]])]
                    (poll-ok 1 {0 [[0 1] [1 9]]})])]
      (is (not (:valid? v)))
      (is (some #{:G1a} (:bad-error-types v)) (pr-str v)))))

(deftest w14-duplicate
  (testing "one value at two offsets"
    (let [v (judge [(assign-ok 1 [0])
                    (send-ok 0 0 0 1)
                    (send-ok 0 0 1 2)
                    (poll-ok 1 {0 [[0 1] [1 2] [2 1]]})])]
      (is (not (:valid? v)))
      (is (some #{:duplicate} (:bad-error-types v)) (pr-str v)))))

(deftest w14-inconsistent-offsets
  (testing "a poll and a send disagree on the value at an offset"
    (let [v (judge [(assign-ok 1 [0])
                    (send-ok 0 0 0 1)
                    (poll-ok 1 {0 [[0 5]]})
                    (send-ok 0 0 1 5)])]
      (is (not (:valid? v)))
      (is (some #{:inconsistent-offsets} (:bad-error-types v)) (pr-str v)))))

(def skip
  [(assign-ok 1 [0])
   (send-ok 0 0 0 1)
   (send-ok 0 0 1 2)
   (send-ok 0 0 2 3)
   (poll-ok 1 {0 [[0 1]]})
   (poll-ok 1 {0 [[2 3]]})
   (poll-ok 2 {0 [[0 1] [1 2] [2 3]]})])

(deftest w14-poll-skip
  (testing "assigned: one consumer's next poll skips a record"
    (let [v (judge skip)]
      (is (not (:valid? v)))
      (is (some #{:poll-skip} (:bad-error-types v)) (pr-str v))))
  (testing "subscribed: a rebalance between two polls may skip; allowed, as
            Jepsen allows it for Kafka"
    (let [v (judge {:sub-via #{:subscribe}} skip)]
      (is (:valid? v) (pr-str v)))))

(deftest w14-write-cycle
  (testing "two transactions whose writes interleave in opposite orders on two
            keys (G0): Kafka's model allows it, a facade commit (one raft entry)
            must not"
    (let [v (judge [(assign-ok 2 [0 1])
                    [(op 0 :invoke :txn [[:send 0 1] [:send 1 2]])
                     (op 0 :ok :txn [[:send 0 [0 1]] [:send 1 [1 2]]])]
                    [(op 1 :invoke :txn [[:send 0 3] [:send 1 4]])
                     (op 1 :ok :txn [[:send 0 [1 3]] [:send 1 [0 4]]])]
                    (poll-ok 2 {0 [[0 1] [1 3]], 1 [[0 4] [1 2]]})])]
      (is (not (:valid? v)) (pr-str v))
      (is (some #{:G0} (:bad-error-types v)) (pr-str v))
      (is (:kafka-model-valid? v) (pr-str v)))))

(deftest w14-interleaved-transaction
  (testing "a transaction's two sends to one key with another write between
            them (int-send-skip): Kafka allows it, one raft entry must not"
    (let [v (judge [(assign-ok 2 [0])
                    [(op 0 :invoke :txn [[:send 0 1] [:send 0 2]])
                     (op 0 :ok :txn [[:send 0 [0 1]] [:send 0 [2 2]]])]
                    (send-ok 1 0 1 3)
                    (poll-ok 2 {0 [[0 1] [1 3] [2 2]]})])]
      (is (not (:valid? v)) (pr-str v))
      (is (some #{:int-send-skip} (:bad-error-types v)) (pr-str v))
      (is (:kafka-model-valid? v) (pr-str v)))))

;; ---------------------------------------------------------------------------
;; Final polls and tracking

(deftest final-polls-done
  (let [ctx (gctx/context {:concurrency 1})
        fp  (w/->FinalPolls {0 3, 1 -1, 2 -1} nil)
        ev  (fn [reads hwm] {:type :ok, :f :poll, :process 0
                             :value [[:poll reads]], :hwm hwm})]
    (testing "a key is done once a poll reads up to its target"
      (is (= {1 -1, 2 -1}
             (:target-offsets (gen/update fp {} ctx (ev {0 [[2 7] [3 8]]} nil))))))
    (testing "a key of unknown offsets is done once a poll reads up to its
              high watermark, or the partition is empty"
      (is (= {0 3}
             (:target-offsets (gen/update fp {} ctx (ev {1 [[0 5] [1 6]]} {1 1, 2 -1}))))))
    (testing "not done while the read stops below the high watermark"
      (is (= {0 3, 1 -1}
             (:target-offsets (gen/update fp {} ctx (ev {1 [[0 5]]} {1 1, 2 -1}))))))
    (testing "a key read past its target is not done while the read stops below
              the high watermark the same poll reports: a transactional send
              names no offset, so the target can sit below the acknowledged
              records (campaign 6, k-assign-txn-member: key 88, target 74, read
              to 83 of 96 by a poll cut at max.poll.records, 13 records unseen)"
      (is (= {0 3, 1 -1, 2 -1}
             (:target-offsets (gen/update fp {} ctx (ev {0 [[3 8] [4 9]]} {0 6})))))
      (is (= {1 -1, 2 -1}
             (:target-offsets (gen/update fp {} ctx (ev {0 [[5 10] [6 11]]} {0 6}))))))))

(deftest track-committed
  (let [ctx (gctx/context {:concurrency 1})
        a   (atom {})
        tc  (w/->TrackCommitted nil a)]
    (testing "every key an :ok or :info transaction wrote joins the final polls"
      (gen/update tc {} ctx {:type :ok, :f :txn, :process 0
                             :value [[:send 4 [nil 1]] [:poll {}] [:send 5 [nil 2]]]})
      (gen/update tc {} ctx {:type :info, :f :send, :process 0 :value [[:send 6 9]]})
      (gen/update tc {} ctx {:type :fail, :f :send, :process 0 :value [[:send 7 9]]})
      (is (= {4 -1, 5 -1, 6 -1} @a)))))

;; ---------------------------------------------------------------------------
;; A consumer with nothing assigned (campaign 12, mv-k-sub-txn-move)

(defn- idle-consumer
  "A real consumer that connects nowhere: its bootstrap is port 1 of this
  host, and nothing below makes it fetch. Nothing assigned or subscribed."
  ^KafkaConsumer []
  (KafkaConsumer. (doto (Properties.)
                    (.put "bootstrap.servers" "127.0.0.1:1")
                    (.put "key.deserializer" (.getName StringDeserializer))
                    (.put "value.deserializer" (.getName StringDeserializer)))))

(defn- idle-client
  "A client around consumer c. Its producer and admin are stand-ins: a path
  that used either would throw."
  [c]
  (w/->Client "n1" 0 (atom {:consumer c, :producer ::producer, :admin ::admin, :rebalances []})))

(deftest txn-poll-on-an-unassigned-consumer
  ; A fresh client has no partitions until an :assign or :subscribe reaches
  ; its process (1 op in 64), and KafkaConsumer.poll refuses it with an
  ; IllegalStateException. Taken for a producer error, such an op was :info
  ; and its client replaced, by another unassigned one: 2811 times.
  (let [c      (idle-consumer)
        client (idle-client c)
        txn    (fn [mops] (w/txn-op! client {:txn? true}
                                     {:process 0, :type :invoke, :f :txn, :value mops}))]
    (try
      (testing "a transaction that polls fails before it begins: nothing sent, the
                client and its producer kept"
        (doseq [mops [[[:poll]] [[:send 1 7] [:poll]]]]
          (let [res (txn mops)]
            (is (= [:fail [:poll :not-assigned]] [(:type res) (:error res)]) (pr-str res))
            (is (= ::producer (:producer @(:state client)))))))
      (testing "a transaction that only sends needs no consumer: not refused"
        (is (not= [:poll :not-assigned] (:error (txn [[:send 1 7]])))))
      (finally (.close c (Duration/ofSeconds 1))))))

;; ---------------------------------------------------------------------------
;; A failed op leaves no trace

(defn- reader-of-0-and-1
  "A consumer that stands at offset 2 of key 0, a record waiting there, and
  that was just assigned key 1: no node tells it where it stands in that one.
  Its offsets cannot be committed either."
  []
  (let [[tp0 tp1] (map w/tp-of [0 1])
        no-answer #(throw (TimeoutException. "no node answers"))
        c (proxy [MockConsumer] [OffsetResetStrategy/EARLIEST]
            (position
              ([tp] (if (= tp1 tp) (no-answer) (proxy-super position tp)))
              ([tp _] (if (= tp1 tp) (no-answer) (proxy-super position tp))))
            (commitSync [& _] (no-answer)))]
    (doto ^MockConsumer c
      (.assign [tp0 tp1])
      (.updateBeginningOffsets {tp0 (Long/valueOf 0), tp1 (Long/valueOf 0)})
      (.seek tp0 2)
      (.addRecord (ConsumerRecord. (.topic tp0) (.partition tp0) 2 nil "7")))))

(deftest a-failed-op-puts-the-reader-back
  ; k-assign-txn-kill, 2026-12-26: the nodes were killed just after an :assign,
  ; the next transaction read offset 214 and failed, and the reader went on at
  ; 215: the test called message 218 skipped. It had asked for all its positions
  ; first, got no answer for the new partition, and so put none back.
  (let [position (fn [c] (.position ^MockConsumer c (w/tp-of 0)))]
    (testing "a transaction whose offsets did not go in"
      (let [c   (reader-of-0-and-1)
            p   (MockProducer. true (StringSerializer.) (StringSerializer.))
            _   (.initTransactions p)
            _   (set! (.sendOffsetsToTransactionException p) (TimeoutException. "no node answers"))
            res (w/txn-op! (w/->Client "n1" 0 (atom {:consumer c, :producer p, :admin ::admin}))
                           {:txn? true}
                           {:process 0, :type :invoke, :f :txn, :value [[:poll]]})]
        (is (= [:fail [:txn "TimeoutException" :aborted]] [(:type res) (:error res)]))
        (is (= 2 (position c)))))
    (testing "a poll whose offsets could not be committed"
      (let [c   (reader-of-0-and-1)
            res (w/plain-op! (w/->Client "n1" 0 (atom {:consumer c, :mode :subscribe}))
                             {}
                             {:process 0, :type :invoke, :f :poll, :value [[:poll]]})]
        (is (= [:fail [:poll "TimeoutException"]] [(:type res) (:error res)]))
        (is (= 2 (position c)))))))

;; ---------------------------------------------------------------------------
;; The final reads

(defn- run-one-thread
  "The ops gen hands one client thread over `secs` seconds of a fake clock,
  as jepsen.generator.interpreter would: each answered at once by (answer
  op); a crashed (:info) op gives the thread a new process."
  [gen answer secs]
  (let [test {:concurrency 1, :nodes ["n1"]}
        end  (long (* secs 1e9))]
    (loop [ctx (gen/context test), g gen, out []]
      (let [[op g'] (gen/op g test ctx)]
        (if (or (nil? op) (= :pending op) (< end (:time op)))
          out
          (let [t      (:time op)
                thread (gen/process->thread ctx (:process op))
                ctx    (gctx/busy-thread (assoc ctx :time t) t thread)
                g'     (gen/update g' test ctx op)
                done   (assoc (answer op) :time t)
                ctx    (gctx/free-thread ctx t thread)
                g'     (gen/update g' test ctx done)
                ctx    (cond-> ctx (= :info (:type done)) (gctx/with-next-process thread))]
            (recur ctx g' (conj out op))))))))

(defn- final-ops
  "35 s of one thread's final reads, for a key never read to its target:
  every poll answers nothing."
  []
  (gen/init!)
  (run-one-thread (gen/clients (gen/each-thread (w/final-polls (atom {0 3}))))
                  (fn [op] (case (:f op)
                             :crash (assoc op :type :info)
                             :poll  (assoc op :type :ok, :value [[:poll {}]])
                             (assoc op :type :ok)))
                  35))

(deftest final-reads-start-over-every-10-s
  ; gen/time-limit takes seconds: with 10000 (as jepsen.tests.kafka's own
  ; final-polls) a thread whose client was reopened, or whose :assign
  ; failed, was never assigned again; campaign 12's final reads stopped
  ; after 3 polls per thread.
  (let [ops     (final-ops)
        crashes (->> ops (filter #(= :crash (:f %))) (map #(/ (:time %) 1e9)))]
    (testing "a fresh client, assigned from the start, every 10 s"
      (is (<= 3 (count crashes)) (pr-str crashes))
      (is (every? #(<= 9 % 11) (map - (rest crashes) crashes)) (pr-str crashes))
      (is (= (count crashes) (count (filter #(= :assign (:f %)) ops)))))
    (testing "every final read is marked as one"
      (is (seq (filter #(= :poll (:f %)) ops)))
      (is (every? :final? (filter #(= :poll (:f %)) ops))))))

(defn- log-reader
  "Answers final reads as a consumer of a log would: an :assign puts its keys
  at offset 0, a poll returns the next 500 records (max.poll.records), key
  after key, with the high watermark of every assigned key, a :crash forgets
  the consumer. Every key holds `len` records; `ends` collects the keys a poll
  read to their end."
  [len ends]
  (let [at (atom (sorted-map))]
    (fn [op]
      (case (:f op)
        :crash  (do (reset! at (sorted-map))
                    (assoc op :type :info))
        :assign (do (reset! at (into (sorted-map) (map (fn [k] [k 0])) (:value op)))
                    (assoc op :type :ok))
        :poll   (let [reads (loop [left 500, ks (seq @at), reads (sorted-map)]
                              (if (or (nil? ks) (zero? left))
                                reads
                                (let [[k o] (first ks)
                                      m     (min left (- len o))]
                                  (recur (- left m)
                                         (next ks)
                                         (cond-> reads
                                           (pos? m) (assoc k (mapv (fn [i] [i i])
                                                                   (range o (+ o m)))))))))]
                  (swap! at #(reduce-kv (fn [a k rs] (assoc a k (inc (first (peek rs))))) % reads))
                  (swap! ends into (for [[k rs] reads :when (= (dec len) (first (peek rs)))] k))
                  (assoc op
                         :type  :ok
                         :value [[:poll reads]]
                         :hwm   (into {} (map (fn [k] [k (dec len)])) (keys @at))))
        (assoc op :type :ok)))))

(deftest final-reads-reach-every-end
  ; A 10 s cycle reads less than the whole log (campaign 13: ~9,500 records
  ; of 27,000 to 36,000). While every cycle was assigned every key from its
  ; start again, each read the same first keys and none the last ones: six
  ; tests called acknowledged messages unseen.
  (gen/init!)
  (let [n    100
        ends (atom #{})
        ops  (run-one-thread
               (gen/clients (gen/each-thread (w/final-polls (atom (zipmap (range n) (repeat -1))))))
               (log-reader 1000 ends)
               120)
        assigned (->> ops (filter #(= :assign (:f %))) (map (comp count :value)))]
    (testing "the log takes more than one cycle"
      (is (< 1 (count assigned)) (pr-str assigned)))
    (testing "every key is read to its end within the final time limit"
      (is (= (set (range n)) @ends)))
    (testing "and the thread stops there"
      (is (< (/ (:time (last ops)) 1e9) 100)))
    (testing "a cycle is assigned only the keys not read to their end yet"
      (is (apply > assigned) (pr-str assigned)))))

(deftest final-reads-are-plain-polls
  ; Under --txn a final read was a transaction: 12 threads committed one
  ; group's offsets on ~190 partitions at once, and the commits hung 30 s.
  ; A final read commits nothing.
  (let [c      (idle-consumer)
        client (idle-client c)
        op     (-> (filter #(= :poll (:f %)) (final-ops)) first (assoc :process 0))]
    (try
      (testing "under --txn a final read is a plain poll, outside any transaction"
        ; KafkaConsumer.poll itself refused the unassigned consumer: the
        ; plain path (the transaction path refuses first, :not-assigned).
        (let [res (client/invoke! client {:txn? true} op)]
          (is (= [:fail [:poll "IllegalStateException"]] [(:type res) (:error res)]) (pr-str res))
          (is (= ::producer (:producer @(:state client))))))
      (finally (.close c (Duration/ofSeconds 1))))))
