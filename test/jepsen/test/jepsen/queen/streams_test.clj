(ns jepsen.queen.streams-test
  "W9 (streams): the streams a test has and its ops, the client against a
  broker in memory, and the checker on crafted histories. No cluster."
  (:require [clojure.string :as str]
            [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]]
            [jepsen.generator.test :as gt]
            [jepsen.queen [core :as core]
                          [http :as qh]
                          [moves :as moves]
                          [namespaces :as nsm]]
            [jepsen.queen.workload.streams :as w]))

(def one-cluster
  {:nodes ["n1" "n2" "n3" "n4" "n5"], :client-timeout-ms 10000})

(def two-sub-clusters
  "n1 to n3 are sub-cluster 0, n4 to n6 are 1. jns1 starts in 1, jns2 in 0."
  {:nodes ["n1" "n2" "n3" "n4" "n5" "n6"], :sub-clusters [3 3], :move-namespaces 2
   :client-timeout-ms 10000})

;; ---------------------------------------------------------------------------
;; The streams and the ops

(deftest one-stream-and-with-sub-clusters-one-in-each-namespace
  (testing "without sub-clusters: the one there always was, with no namespace named"
    (is (= [{:name "jepsen", :source "jepsen-src", :sink "jepsen-sink"}]
           (w/streams one-cluster))))
  (testing "with them: the name, the source and the sink of each are its own"
    (is (= [{:ns "", :name "jepsen", :source "jepsen-src", :sink "jepsen-sink"}
            {:ns "jns1", :name "jepsen-jns1", :source "jepsen-src-jns1", :sink "jepsen-sink-jns1"}
            {:ns "jns2", :name "jepsen-jns2", :source "jepsen-src-jns2", :sink "jepsen-sink-jns2"}]
           (w/streams two-sub-clusters))))
  (testing "every sub-cluster starts with a stream"
    (doseq [sizes [[3 3] [3 3 3]]
            :let [t (assoc two-sub-clusters :sub-clusters sizes)]]
      (is (= (set (range (count sizes)))
             (set (map #(moves/owner-of-namespace t (:ns %)) (w/streams t))))))))

(deftest the-ops-of-the-main-phase
  (let [ops-of (fn [test] (gt/quick (gen/limit 2000 (:generator (w/workload test)))))
        pushed (fn [ops] (map :value (filter #(= :enqueue (:f %)) ops)))]
    (testing "without sub-clusters no op names a namespace"
      (let [ops (ops-of one-cluster)]
        (is (= #{:enqueue :process :flush} (set (map :f ops))))
        (is (not-any? #(contains? % :ns) ops))
        (is (= (range (count (pushed ops))) (pushed ops)))))
    (testing "with them every op is for one of the streams, and runners start again"
      (let [ops (ops-of two-sub-clusters)]
        (doseq [f [:enqueue :process :flush :register]]
          (is (= #{"" "jns1" "jns2"} (set (map :ns (filter #(= f (:f %)) ops)))) f))
        (testing "a value is pushed to one stream only"
          (is (= (range (count (pushed ops))) (pushed ops))))))))

(defn- final-ops
  "What is asked after the heal, in a simulated test of two threads: a pop of
  the drain takes a second and gets `got`, a sleep takes its time, any other op
  10 ns."
  [test got]
  (->> (gt/simulate
         (core/phases {:rate 10, :time-limit 1, :recovery-time 10, :final-time-limit 120}
                      (w/workload test)
                      {:final-generator {:type :info, :f :heal}})
         (fn [_ctx op]
           (cond (= :sleep (:type op)) (update op :time + (long (* 1e9 (:value op))))
                 (:drain? op)          (-> op
                                           (assoc :type :ok, :values got)
                                           (update :time + 1000000000))
                 :else                 (-> op
                                           (assoc :type :ok)
                                           (update :time + gt/perfect-latency)))))
       (drop-while #(not= :heal (:f %)))
       (filter #(= :invoke (:type %)))))

(defn- phase-sizes
  [ops]
  (map (juxt (comp :f first) count) (partition-by :f ops)))

(deftest the-final-phase
  (testing "without sub-clusters: two rounds of pops for each thread, a flush of each partition,
            then the reads"
    (let [ops (final-ops one-cluster [])]
      (is (= [[:process 24] [:flush 6] [:read-sink 2] [:read-state 2]] (phase-sizes ops)))
      (is (= (range 6) (map :p (filter #(= :flush (:f %)) ops))))
      (is (not-any? #(contains? % :ns) ops))))
  (testing "with them: the same for every partition of every stream, and the lists"
    (let [ops   (final-ops two-sub-clusters [])
          turns (for [ns ["" "jns1" "jns2"], p (range 6)] [ns p])]
      (is (= [[:process 72] [:flush 18] [:read-sink 6] [:read-state 6] [:list 2]]
             (phase-sizes ops)))
      (doseq [[_ drained] (group-by :process (filter :drain? ops))]
        (is (= (concat turns turns) (map (juxt :ns :p) drained))))
      (is (= turns (map (juxt :ns :p) (filter #(= :flush (:f %)) ops))))
      (doseq [f [:read-sink :read-state]]
        (is (= {"" 2, "jns1" 2, "jns2" 2}
               (frequencies (map :ns (filter #(= f (:f %)) ops))))))))
  (testing "the reads run although the drain finds messages for ever"
    (let [asked (set (map :f (final-ops two-sub-clusters [1])))]
      (is (every? asked [:read-sink :read-state :list])))))

;; ---------------------------------------------------------------------------
;; The client

(defn- lives-in
  "The sub-cluster of a queue or a query, by its name."
  [named]
  (if (str/ends-with? named "-jns1") 1 0))

(defn- broker
  "In place of `qh/request!`: a broker in memory, as much of one as the client
  needs. A query's id is q: and its name, a partition's its queue, a slash and
  its name; a pop gets every message that waits, a fetch at most two records.
  Each call is added to `calls`. One that `forgets-deletes` keeps a row of the
  state for good."
  [calls forgets-deletes]
  (let [state  (atom {:log {}, :acked {}, :cells {}, :queries []})
        answer (fn [served status body] {:status status, :served (lives-in served), :body body})
        append (fn [s {:keys [queue partition payload transactionId]}]
                 (update-in s [:log [queue partition]] (fnil conj [])
                            {:payload payload, :transactionId transactionId}))
        behind (fn [at] (drop (get-in @state [:acked at] 0) (get-in @state [:log at])))]
    (fn [_http method url body _timeout-ms]
      (let [[_ node path] (re-matches #"http://([^/]+)(/[^?]*).*" url)
            [_ q p]       (re-matches #"/api/v1/pop/queue/([^/]+)/partition/([^/]+)" path)]
        (swap! calls conj {:node node, :method method, :path path, :body body})
        (cond
          q
          (if-let [msgs (seq (behind [q p]))]
            (answer q 200 {:messages (mapv (fn [m] {:data        (:payload m)
                                                    :partitionId (str q "/" p)
                                                    :leaseId     "popped"})
                                           msgs)})
            (answer q 204 nil))

          (= [:get "/streams/v1/queries"] [method path])
          {:status 200
           :body   {:success true
                    :queries (mapv (fn [n] {:name n, :query_id (str "q:" n)}) (:queries @state))}}

          :else
          (case path
            "/api/v1/configure"
            (answer (:queue body) 200 {})

            "/streams/v1/queries"
            (let [n     (:name body)
                  fresh (not-any? #{n} (:queries @state))]
              (when fresh (swap! state update :queries conj n))
              (answer n 200 {:success true, :query_id (str "q:" n), :fresh fresh}))

            "/api/v1/push"
            (do (swap! state #(reduce append % (:items body)))
                (answer (:queue (first (:items body))) 201
                        (mapv (constantly {:status "queued"}) (:items body))))

            "/streams/v1/state/get"
            (let [cells (get-in @state [:cells [(:query_id body) (:partition_id body)]])]
              (answer (:query_id body) 200
                      {:success true, :rows (mapv (fn [[k v]] {:key k, :value v}) cells)}))

            "/streams/v1/claim"
            (let [pid (first (:partition_ids body))]
              (answer (:query_id body) 200
                      {:success    true
                       :lease_id   "claimed"
                       :partitions [{:partition_id pid
                                     :status (if (seq (behind (str/split pid #"/")))
                                               "backlog"
                                               "claimed")}]}))

            "/streams/v1/cycle"
            (let [{:keys [query_id partition_id push_items ack state_ops]} body]
              (swap! state
                     (fn [s]
                       (-> (reduce append s push_items)
                           (update-in [:acked (str/split partition_id #"/")]
                                      (fnil + 0) (:count ack))
                           (update-in [:cells [query_id partition_id]]
                                      (partial reduce
                                               (fn [cells {:keys [key type value]}]
                                                 (case type
                                                   "upsert" (assoc cells key value)
                                                   "delete" (if forgets-deletes
                                                              cells
                                                              (dissoc cells key)))))
                                      state_ops))))
              (answer query_id 200 {:success true}))

            "/api/v1/fetch"
            (let [{:keys [queue partition offset]} (first (:entries body))
                  log (get-in @state [:log [queue partition]])]
              (answer queue 200
                      {:entries [(if log
                                   {:highWatermark (count log)
                                    :records (->> log
                                                  (map-indexed (fn [i r] (assoc r :offset i)))
                                                  (drop offset)
                                                  (take 2)
                                                  vec)}
                                   {:error "UNKNOWN_TOPIC_OR_PARTITION"})]}))))))))

(defn- whole-test
  "Values pushed and processed, twice, then every partition flushed and the
  final reads, by one client of n1 against a broker in memory. The `:setup`
  calls, the other `:calls` and the :history."
  [test & {:keys [forgets-deletes]}]
  (let [subs?   (nsm/sub-cluster-mode? test)
        streams (map #(select-keys % [:ns]) (w/streams test))
        all     (fn [f named] (map #(assoc % :f f, :value nil) named))
        push    (fn [values] (map #(assoc %2 :f :enqueue, :value %1) values (cycle streams)))
        ops     (concat (push (range 30)) (all :process (w/turns test))
                        (push (range 30 60)) (all :process (w/turns test))
                        (all :flush (w/turns test))
                        (when subs? (all :register streams))
                        (all :read-sink streams)
                        (all :read-state streams)
                        (when subs? [{:f :list, :value nil}]))
        calls   (atom [])]
    (with-redefs [qh/request! (broker calls forgets-deletes)
                  qh/base-url (fn [node] (str "http://" node))
                  qh/client   (fn [] nil)]
      (let [c     (client/open! (:client (w/workload test)) test "n1")
            _     (client/setup! c test)
            setup @calls
            _     (reset! calls [])
            ; Eager: the broker in memory is there only within with-redefs.
            ran   (into [] (mapcat (fn [op]
                                     (let [op (assoc op :process 0, :type :invoke)]
                                       [op (client/invoke! c test op)])))
                        ops)]
        {:setup   setup
         :calls   @calls
         :history (h/history (map-indexed (fn [i op] (assoc op :time i)) ran))}))))

(defn- configured
  "{queue namespace} of the configure calls among these."
  [calls]
  (into {} (for [{:keys [path body]} calls
                 :when (= "/api/v1/configure" path)]
             [(:queue body) (:namespace body)])))

(deftest the-client-without-sub-clusters
  (let [{:keys [setup calls history]} (whole-test one-cluster)
        r (checker/check (w/streams-checker) one-cluster history {})]
    (is (= {"jepsen-src" nil, "jepsen-sink" nil} (configured setup)))
    (is (= #{"n1"} (set (map :node calls))) "a client keeps to its node")
    (is (not-any? :served history))
    (is (true? (:valid? r)) (pr-str r))
    (is (= [60 60] ((juxt :pushed :in-sink) r)))
    (testing "every cycle left one window open, its own"
      (let [states (:value (first (filter #(and (= :read-state (:f %)) (= :ok (:type %)))
                                          history)))]
        (is (= (range 6) (keys states)))
        (doseq [[_ {:keys [window windows]}] states]
          (is (< 1 window))
          (is (= [(str "w" window)] windows)))))))

(deftest a-window-that-stays-after-its-close-is-seen
  (doseq [test [one-cluster two-sub-clusters]
          :let [r    (checker/check (w/streams-checker) test
                                    (:history (whole-test test :forgets-deletes true)) {})
                each (vals (:streams r {"jepsen" r}))]]
    (is (false? (:valid? r)))
    (doseq [one each]
      (is (seq (:wrong-windows one)))
      (is (empty? (:state-vs-sink one)) "and the counts cannot tell"))))

(deftest the-client-with-sub-clusters
  (let [{:keys [setup calls history]} (whole-test two-sub-clusters)
        r       (checker/check (w/streams-checker) two-sub-clusters history {})
        through (fn [paths] (set (map :node (filter #(paths (:path %)) calls))))]
    (testing "both queues of a stream are made in its namespace"
      (is (= {"jepsen-src"      nil,    "jepsen-sink"      nil
              "jepsen-src-jns1" "jns1", "jepsen-sink-jns1" "jns1"
              "jepsen-src-jns2" "jns2", "jepsen-sink-jns2" "jns2"}
             (configured setup))))
    (testing "each stream counted its own messages, each once"
      (is (true? (:valid? r)) (pr-str r))
      (is (= {"jepsen" [20 20], "jepsen-jns1" [20 20], "jepsen-jns2" [20 20]}
             (update-vals (:streams r) (juxt :pushed :in-sink))))
      (is (= 3 (get-in r [:registered-again :count]))))
    (testing "producers and runners go through other nodes too, the final reads through their own"
      (is (< 1 (count (through #{"/api/v1/push" "/streams/v1/state/get" "/streams/v1/cycle"}))))
      (is (= #{"n1"} (through #{"/api/v1/fetch"}))))
    (testing "the moves checker judges who served each op"
      (let [owners (moves/check-owners two-sub-clusters history)]
        (is (true? (:valid? owners)) (pr-str owners))
        (is (= #{["" 0] ["jns1" 1] ["jns2" 0]} (set (keys (:by-namespace owners)))))))))

;; ---------------------------------------------------------------------------
;; The checker

(defn- done
  "An op for the stream in namespace `ns` that ended well: its invocation, and
  its completion with `more`."
  [process f ns more]
  (let [op (cond-> {:process process, :type :invoke, :f f
                    :value   (when (= :enqueue f) (:value more))}
             ns (assoc :ns ns))]
    [op (merge op {:type :ok} more)]))

(defn- cell
  "The state of a partition whose sink records hold these values."
  [values]
  {:count   (count values)
   :sum     (reduce + 0 values)
   :sq      (reduce + 0 (map #(* % %) values))
   :flushes 0})

(defn- life
  "All ops of one stream: `values` pushed to partition 0, then its sink, with a
  record for each of `batches`, and its state, as two nodes read them. The
  state is the one that goes with the sink unless given."
  ([ns values batches]
   (life ns values batches (cell (apply concat batches))))
  ([ns values batches state]
   (let [records (vec (map-indexed (fn [i batch] {:partition 0, :offset i, :txn (str "o0-" i)
                                                  :payload {:p 0, :values batch}})
                                   batches))]
     (concat (mapcat #(done 0 :enqueue ns {:value %, :partition 0}) values)
             (mapcat (fn [[process node]]
                       (concat (done process :read-sink ns {:value records, :node node})
                               (done process :read-state ns {:value {0 state}, :node node})))
                     [[0 "n1"] [1 "n4"]])))))

(defn- started-again
  "A runner of jns1's stream starts again, and is given `more`."
  [more]
  (done 2 :register "jns1" (merge {:known "q1", :query-id "q1", :fresh false} more)))

(def each-once {"jepsen" ["q0"], "jepsen-jns1" ["q1"], "jepsen-jns2" ["q2"]})

(defn- listed
  "A node's list of the streams."
  [value]
  (done 3 :list nil {:value value, :node "n1"
                     :known {"jepsen" "q0", "jepsen-jns1" "q1", "jepsen-jns2" "q2"}}))

(defn- check
  [test ops]
  (checker/check (w/streams-checker) test
                 (h/history (map-indexed (fn [i op] (assoc op :time i)) ops))
                 {}))

(defn- verdict
  "The checker's answer on a test in which all went well but for `changed`."
  [changed]
  (->> (merge {:home  (life "" [0 1 2] [[0 1] [2]])
               :jns1  (life "jns1" [3 4 5] [[3] [4 5]])
               :jns2  (life "jns2" [6 7] [[6 7]])
               :again (started-again {})
               :lists (listed each-once)
               :more  []}
              changed)
       vals
       (apply concat)
       (check two-sub-clusters)))

(deftest every-stream-is-judged-alone
  (testing "all went well"
    (let [r (verdict {})]
      (is (true? (:valid? r)) (pr-str r))
      (is (= {"jepsen" 3, "jepsen-jns1" 3, "jepsen-jns2" 2}
             (update-vals (:streams r) :in-sink)))))
  (testing "a message counted a second time after a move"
    (let [r (verdict {:jns1 (life "jns1" [3 4 5] [[3] [4 5] [5]])})]
      (is (false? (:valid? r)))
      (is (= [5] (get-in r [:streams "jepsen-jns1" :processed-twice])))
      (is (true? (get-in r [:streams "jepsen" :valid?])))))
  (testing "a message that a move lost"
    (let [r (verdict {:jns1 (life "jns1" [3 4 5] [[3] [4]])})]
      (is (false? (:valid? r)))
      (is (= [5] (get-in r [:streams "jepsen-jns1" :lost])))))
  (testing "a message in the sink of another stream"
    (let [r (verdict {:home (life "" [0 1 2] [[0 1] [2] [5]])
                      :jns1 (life "jns1" [3 4 5] [[3] [4]])})]
      (is (false? (:valid? r)))
      (is (= [5] (get-in r [:streams "jepsen" :unexpected])))
      (is (= [5] (get-in r [:streams "jepsen-jns1" :lost])))))
  (testing "a state from before the last cycle, which came back with a move"
    (let [r (verdict {:jns1 (life "jns1" [3 4 5] [[3] [4 5]] (cell [3]))})]
      (is (false? (:valid? r)))
      (is (= [0 0] (map :partition (get-in r [:streams "jepsen-jns1" :state-vs-sink]))))))
  (testing "the windows: the last cycle's alone is right, and a recording without them is judged too"
    (doseq [[valid? state] [[true  {:window 3, :windows ["w3"]}]
                            [true  {:windows []}]
                            [true  {}]
                            [false {:window 3, :windows ["w2" "w3"]}]
                            [false {:window 3, :windows []}]
                            [false {:windows ["w1"]}]]
            :let [r (verdict {:jns1 (life "jns1" [3 4 5] [[3] [4 5]]
                                          (merge (cell [3 4 5]) state))})]]
      (is (= valid? (:valid? r)) (pr-str state))
      (is (= (if valid? 0 2) (count (get-in r [:streams "jepsen-jns1" :wrong-windows]))))))
  (testing "one stream was never read: no verdict, however good the others are"
    (let [r (verdict {:jns2 (mapcat #(done 0 :enqueue "jns2" {:value %, :partition 0}) [6 7])})]
      (is (= :unknown (:valid? r)))
      (is (= :unknown (get-in r [:streams "jepsen-jns2" :valid?]))))))

(deftest a-stream-stays-the-one-that-was-registered
  (testing "a runner that starts again is given a new query"
    (is (false? (:valid? (verdict {:again (started-again {:query-id "q9", :fresh true})})))))
  (testing "or an old one, which is not the one the test works with"
    (is (false? (:valid? (verdict {:again (started-again {:query-id "q9"})})))))
  (testing "no runner started again: nothing was seen"
    (is (= :unknown (:valid? (verdict {:again []})))))
  (testing "a list with the copy that a move left behind"
    (is (false? (:valid? (verdict {:lists (listed (assoc each-once "jepsen-jns1" ["q1" "q1"]))})))))
  (testing "a list without the streams of a sub-cluster that did not answer the node"
    (is (true? (:valid? (verdict {:lists (concat (listed each-once)
                                                 (listed (dissoc each-once "jepsen-jns1")))})))))
  (testing "a stream that is in no list"
    (is (false? (:valid? (verdict {:lists (listed (dissoc each-once "jepsen-jns1"))})))))
  (testing "no list at all: nothing was seen"
    (is (= :unknown (:valid? (verdict {:lists []}))))))

(deftest a-registered-stream-is-never-denied
  (doseq [[what valid? error]
          [["a cycle: no such query" false
            [:cycle 404 {:success false, :error "query or partition not found"}]]
           ["a claim: no such query" false
            [:claim 404 {:error "not found"}]]
           ["a read of the state: no such query" false
            [:state-read 404]]
           ["a registration: its queues live apart" false
            [:register 400 {:code "cross_namespace", :error "a stream reads and writes in one sub-cluster"}]]
           ["a cycle: its sink lives elsewhere" false
            [:cycle "cross_namespace" "the sink lives in another sub-cluster"]]
           ["a cycle while its namespace moves" true
            [:cycle 503 {:code "not_leader"}]]
           ["a cycle whose lease ran out" true
            [:cycle "bad_lease" "the lease is gone"]]
           ["a cycle nobody answered" true
            [:cycle ::qh/timeout]]]]
    (testing what
      (let [op {:process 4, :type :invoke, :f :process, :value nil, :ns "jns1", :p 0}
            r  (verdict {:more [op (assoc op :type :fail, :error error)]})]
        (is (= valid? (:valid? r)) (pr-str r))
        (is (= (if valid? 0 1) (get-in r [:wrongly-refused :count])))))))

(deftest without-sub-clusters-the-answer-is-about-the-one-stream
  (let [r (check one-cluster (life nil [0 1] [[0] [1]]))]
    (is (true? (:valid? r)) (pr-str r))
    (is (= [2 2] ((juxt :pushed :in-sink) r)))
    (is (not (contains? r :streams))))
  (is (false? (:valid? (check one-cluster (life nil [0 1] [[0] [1] [1]]))))))
