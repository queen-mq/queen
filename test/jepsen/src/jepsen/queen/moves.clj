(ns jepsen.queen.moves
  "Namespaces moved between sub-clusters while the clients run
  (--sub-clusters, PLAN_GROUPS_AND_MOVES.md part 4), and the check that a
  namespace has one owner at every instant.

  --nemesis move: one move at a time, forever: a namespace of the test
  (jepsen.queen.namespaces/movable-now: the Kafka buckets of the test's
  topics once a client made them, else every jns<g>) to another
  sub-cluster, by POST
  /api/v1/cluster/moves or, every other time, by PUT
  /api/v1/namespaces/<ns> {subCluster} (the placement that is a move).
  The nemesis polls the move every 50 ms (GET /api/v1/cluster/moves/<id>)
  until it ends: took the namespace (keeping, cleaning, done) or called
  off (calledOff, failed). One move in ten is cancelled at a step it can
  still be cancelled at; one in ten that took the namespace is undone (a
  move back, polled the same way).

  --move-home: two moves in five take the tenant's home instead (POST
  /api/v1/cluster/homes/move): the default namespace, every name that no
  row places (the workloads' own KV namespaces), and the tenant's catalog.
  The broker refuses one while a namespace still has a kept copy: the next
  move is then the home's again, until it starts.

  --nemesis move-step: the same, and each move picks a step (registered,
  copyingMessages, copyingRows, following, frozen, givenAway, taken,
  keeping), a role (the source sub-cluster's leader, the target's, which
  runs the move's driver, or a node of sub-cluster 0, which runs the
  catalog) and SIGKILL or SIGSTOP: the first poll that sees the move at or
  past that step hits that node, until the move ends; then every node is
  resumed and started. A step shorter than a poll is hit at the next one
  (the op's value names both); a move that ended before its step was seen
  is hit at its end (:late). The steps a poll cannot catch are the crash
  points' (--crash-points move.apply_*, rsm/faults.rs).

  The owner check (owner-checker) reads every client op that names its
  namespace (:ns) and the sub-cluster or group that answered it (:served,
  the x-queen-sub-cluster header): an :ok op served by a sub-cluster that
  could not own the namespace at any instant between the op's invocation
  and its completion is an error. The owners over time come from the
  moves' own ops, all on the control node's clock: before a move's start
  is invoked, its source; until a poll sees it end, its source or its
  target; after, the target if it took the namespace, the source if not.
  A name that no row places is where the home is.
  Without moves, each namespace has its placement's owner throughout: the
  check then proves the routing (jns<g> served by its group or sub-cluster,
  the default namespace by group 0).

  A move may be called off: its target was not there, a freeze ran out, it was
  cancelled. Two reasons are none that a fault can give (copy-fault?), and fail
  the test: the copy is not what the source has, and a sub-cluster still has
  rows of a namespace that left it. Until 2026-12-25 both passed for one more
  move called off: five of campaign 16 did, four of them because a node had
  kept rows for good."
  (:require [clojure.string :as str]
            [jepsen [checker :as checker]
                    [control :as c]
                    [db :as db]
                    [generator :as gen]
                    [nemesis :as n]
                    [random :as rand]]
            [jepsen.queen [http :as qh]
                          [namespaces :as nsm]]))

(def steps
  "The driver's steps, in order (rsm/facade/groups/mover.rs)."
  ["registered" "copyingMessages" "copyingRows" "following" "frozen"
   "givenAway" "taken" "keeping"])

(def step-rank
  (into {} (map-indexed (fn [i s] [s i])) steps))

(defn reached?
  "Has a move at step `seen` reached `want`? An ended move has reached every
  step it passed; calledOff and failed reach none past their last."
  [seen want]
  (let [r (step-rank seen)]
    (and r (<= (long (step-rank want)) (long r)))))

(defn- any-node
  "f applied to the nodes in a random order until it answers non-nil."
  [test f]
  (some f (rand/shuffle (vec (:nodes test)))))

(defn- answer
  "A request's answer, or nil when it threw (refused, timeout, io)."
  [f]
  (try (f) (catch clojure.lang.ExceptionInfo _ nil)))

(defn- catalog-leader
  "The catalog's leader as the cluster overview (GET /api/v1/cluster) names
  it, or nil."
  [test http]
  (any-node test (fn [node]
                   (answer #(let [r (qh/request! http :get (str (qh/broker-url node) "/api/v1/cluster")
                                                 nil 3000)]
                              (when (= 200 (:status r))
                                (let [l (get-in r [:body :catalog :leader])]
                                  (when (some #{l} (:nodes test)) l))))))))

(defn- role-node
  "The node a step-aimed fault hits: :source / :target = that sub-cluster's
  leader as the routing map names it, :catalog = the catalog's leader as the
  overview names it; else a node of that sub-cluster (the catalog runs on
  sub-cluster 0's)."
  [test http role from to]
  (let [scs (nsm/sub-clusters test)]
    (case role
      :catalog (or (catalog-leader test http) (rand/nth (first scs)))
      (let [g  (if (= role :source) from to)
            ls (nsm/leaders http (nsm/node-of test (:nodes test)) (:nodes test) 1000)]
        (or (get ls g) (rand/nth (get scs g)))))))

(def home
  "What a move of the tenant's home names as its namespace."
  "")

(defn started-id
  "The id of the move that a call started, off the call's answer, or nil when
  it started none. A refusal can name a move too: the one that is in the way
  (409 move_running). Until 2026-12-25 an undo refused so was taken for that
  move, and the owner check went by an undo that nobody made (campaign 16,
  mv-home-kvttl-move-c3)."
  [r]
  (when (some-> r :status long #{200 201 202})
    (or (get-in r [:body :id]) (get-in r [:body :move]))))

(defn- start!
  "Starts a move of a random movable namespace, or of the tenant's home
  (--move-home), to another sub-cluster. Back
  to where an earlier move left a kept copy (`last-took`), half the time as
  an undo of that move (POST /api/v1/cluster/moves/<id>/undo); a fresh move
  there is called off (kept_copy) until the copy is cleaned. The value:
  {:id :ns :from :to :via}, or {:refused ...}. `home-due?`: the last one was
  the home's, and refused."
  [test http last-took home-due?]
  (let [ns   (if (or home-due? (and (:move-home test) (< (rand/double) 0.4)))
               home
               (rand/nth (nsm/movable-now test)))
        from (any-node test #(if (= home ns)
                               (nsm/home-sub-cluster http % 2000)
                               (nsm/namespace-group http % ns 2000)))
        subs (range (count (:sub-clusters test)))
        to   (when from (rand/nth (vec (remove #{from} subs))))
        prev (get last-took ns)
        skip? (boolean (:skip-consumed test))
        via  (cond
               (and prev (= to (:from prev)) (< (rand/double) 0.5)) :undo
               (= home ns)                                          :home
               :else (rand/nth [:post :put]))]
    (if-not to
      {:refused :no-routing-map, :ns ns}
      (let [r (any-node test
                        (fn [node]
                          (answer
                            #(case via
                               :post (nsm/move! http node ns to 10000 skip?)
                               :home (nsm/move-home! http node to 10000 skip?)
                               :put  (qh/request! http :put
                                                  (str (qh/broker-url node) "/api/v1/namespaces/" ns)
                                                  (cond-> {:subCluster to}
                                                    skip? (assoc :skipConsumed true))
                                                  10000)
                               :undo (qh/request! http :post
                                                  (str (qh/broker-url node) "/api/v1/cluster/moves/"
                                                       (:id prev) "/undo")
                                                  nil 10000)))))
            id (started-id r)]
        (if id
          (cond-> {:id id, :ns ns, :from from, :to to, :via via}
            (and skip? (not= via :undo)) (assoc :skipConsumed true)
            (= via :undo) (assoc :undoes (:id prev)))
          {:refused [(:status r) (:body r)], :ns ns, :from from, :to to, :via via})))))

(defn- poll
  "The move's row, as any node answers it, or nil."
  [test http id]
  (any-node test (fn [node]
                   (answer #(let [r (nsm/move-status http node id 3000)]
                              (when (= 200 (:status r)) (:body r)))))))

(defn- fire!
  "Hits the node of plan's role (kill or pause). The value of the hit."
  [test db http plan m]
  (let [node (role-node test http (:role plan) (:from m) (:to m))]
    (c/on-nodes test [node]
                (fn [test node]
                  (case (:how plan)
                    :pause (db/pause! db test node)
                    :kill  (db/kill! db test node))))
    (assoc plan :node node)))

(defn- heal!
  [test db]
  (c/on-nodes test (:nodes test)
              (fn [test node]
                (db/resume! db test node)
                (db/start! db test node))))

(defn- plan-move
  "What this move does besides moving: a step-aimed fault (move-step), a
  cancel, an undo."
  [faults]
  (cond-> {}
    (contains? faults :move-step)
    (assoc :fault {:step (rand/nth steps)
                   :role (rand/nth [:source :target :catalog])
                   :how  (rand/nth [:kill :pause])})
    (< (rand/double) 0.1)  (assoc :cancel-at (rand/nth ["registered" "copyingMessages"
                                                        "copyingRows" "following"]))
    (< (rand/double) 0.1)  (assoc :undo? true)))

(defn move-nemesis
  "The nemesis of the package below; `state` holds the move in flight."
  [db state]
  (let [http (delay (qh/client))]
    (reify
      n/Reflection
      (fs [_] #{:start-move :poll-move :heal-move :end-moves})

      n/Nemesis
      (setup! [this test] this)

      (invoke! [this test op]
        (case (:f op)
          :start-move
          (if (:current @state)
            (assoc op :value {:skipped :a-move-is-in-flight})
            (let [v (start! test @http (:last-took @state) (:home-due? @state))]
              (swap! state assoc :home-due? (boolean (and (:refused v) (= home (:ns v)))))
              (when (:id v)
                (swap! state assoc :current (assoc v
                                                   :plan (plan-move (:faults test))
                                                   :started (System/nanoTime))))
              (assoc op :value (cond-> v (:id v) (assoc :plan (get-in @state [:current :plan]))))))

          :poll-move
          (let [{:keys [id plan fired] :as m} (:current @state)]
            (if-not id
              (assoc op :value {:skipped :no-move})
              (let [row   (poll test @http id)
                    step  (:step row)
                    ended (contains? nsm/move-ended-steps step)
                    v     (cond-> {:id id, :ns (:ns m), :step step, :ended? ended}
                            row          (assoc :from (:from row), :to (:to row))
                            (:error row) (assoc :error (:error row)))
                    ; A step-aimed fault, once, at the first poll at or past
                    ; its step; a move that ended before it was seen there
                    ; (a short move, one called off early) gets it at its
                    ; end, marked late.
                    want  (get-in plan [:fault :step])
                    hit   (when (and (:fault plan) (not fired) step
                                     (or ended (reached? step want)))
                            (assoc (fire! test db @http (:fault plan) (merge m (select-keys row [:from :to])))
                                   :seen step
                                   :late (boolean (and ended (not (reached? step want))))))
                    _     (when hit (swap! state assoc-in [:current :fired] hit))
                    ; A cancel, at its step, while the move can be cancelled.
                    cancel (when (and (:cancel-at plan) (not (:cancelled m)) (:canCancel row)
                                      step (reached? step (:cancel-at plan)))
                             (swap! state assoc-in [:current :cancelled] true)
                             (let [r (any-node test #(answer
                                                       (fn [] (qh/request! @http :post
                                                                           (str (qh/broker-url %) "/api/v1/cluster/moves/" id "/cancel")
                                                                           nil 5000))))]
                               {:status (:status r), :body (:body r)}))
                    ; An undo, once the move took the namespace.
                    undo  (when (and ended (:undo? plan) (contains? nsm/move-took-steps step)
                                     (:canUndo row))
                            (let [r (any-node test #(answer
                                                      (fn [] (qh/request! @http :post
                                                                          (str (qh/broker-url %) "/api/v1/cluster/moves/" id "/undo")
                                                                          nil 10000))))]
                              {:status (:status r), :id (started-id r)}))
                    stuck (< 180e9 (- (System/nanoTime) (long (:started m))))]
                (when (and ended (contains? nsm/move-took-steps step))
                  (swap! state assoc-in [:last-took (:ns m)]
                         {:id id, :from (:from row), :to (:to row)}))
                (cond
                  (:id undo)
                  ; The undo is the move in flight now: polled, judged and
                  ; healed like any other.
                  (swap! state assoc :current {:id (:id undo), :ns (:ns m), :plan {}
                                               :undoes id, :started (System/nanoTime)})

                  (or ended stuck)
                  (swap! state dissoc :current)

                  :else nil)
                (assoc op :value (cond-> v
                                   hit    (assoc :fired hit)
                                   cancel (assoc :cancel cancel)
                                   undo   (assoc :undo (assoc undo :ns (:ns m)
                                                          :from (:to row) :to (:from row)))
                                   stuck  (assoc :stuck true))))))

          :heal-move
          (do (heal! test db)
              (assoc op :value :healed))

          :end-moves
          ; After the faults: every node up, and the move in flight polled
          ; until it ends, so the checker knows who owns what.
          (do (heal! test db)
              (let [{:keys [id] :as m} (:current @state)
                    row (when id
                          (try (nsm/await-move! @http (:nodes test) id 120000)
                               (catch Exception e {:step nil, :error (.getMessage e)})))]
                (swap! state dissoc :current)
                (assoc op :value (cond-> {:healed true}
                                   id (assoc :id id, :ns (:ns m), :step (:step row)
                                             :ended? (contains? nsm/move-ended-steps (:step row))
                                             :from (:from row), :to (:to row))
                                   (:error row) (assoc :error (:error row))))))))

      (teardown! [this test]))))

(defn move-package
  "--nemesis move / move-step (see the namespace doc)."
  [{:keys [faults interval db]}]
  (let [needed? (some faults [:move :move-step])
        state   (atom {})]
    {:nemesis   (move-nemesis db state)
     :generator
     (when needed?
       (fn move-cycle [test ctx]
         [{:type :info, :f :start-move, :value nil}
          (gen/delay 0.05
                     (fn [] (when (:current @state)
                              {:type :info, :f :poll-move, :value nil})))
          {:type :info, :f :heal-move, :value nil}
          (gen/sleep interval)]))
     :final-generator
     (when needed? {:type :info, :f :end-moves, :value nil})
     :perf #{{:name  "move"
              :start #{:start-move}
              :stop  #{:end-moves :heal-move}
              :color "#C8E9A0"}}}))

;; ---------------------------------------------------------------------------
;; The owner check

(defn moves-of
  "The moves in a history, from the nemesis's ops: {:id :ns :from :to :start
  :end :took? :error}, :start the invocation of the op that started it, :end
  the completion of the first poll that saw it end (nil: never seen ended),
  :error why it was called off."
  [history]
  (let [ops     (->> history (filter #(= :nemesis (:process %))) vec)
        ; Each nemesis op is :info twice: the invocation, then its value.
        pairs   (->> ops
                     (partition-all 2 1)
                     (keep (fn [[a b]]
                             (when (and b (= (:f a) (:f b)) (nil? (:value a)) (map? (:value b)))
                               [a b]))))
        started (for [[a b] pairs
                      :when (= :start-move (:f a))
                      :let  [v (:value b)]
                      :when (:id v)]
                  {:id (:id v), :ns (:ns v), :from (:from v), :to (:to v), :start (:time a)})
        undos   (for [[a b] pairs
                      :when (= :poll-move (:f a))
                      :let  [u (get-in b [:value :undo])]
                      :when (:id u)]
                  {:id (:id u), :ns (:ns u), :from (:from u), :to (:to u), :start (:time a)})
        polls   (for [[_ b] pairs
                      :when (#{:poll-move :end-moves} (:f b))
                      :let  [v (:value b)]
                      :when (:id v)]
                  (assoc v :time (:time b)))
        by-id   (group-by :id polls)]
    (->> (concat started undos)
         (map (fn [m]
                (let [ps    (by-id (:id m))
                      ; The move's own row names its ends.
                      known (first (filter :from ps))
                      end   (first (filter :ended? ps))]
                  (cond-> (merge m (select-keys known [:from :to]))
                    end (assoc :end (:time end)
                               :took? (contains? nsm/move-took-steps (:step end)))
                    (:error end) (assoc :error (:error end))))))
         (sort-by :start)
         vec)))

(defn segments
  "A namespace's owners over time: [[from-time to-time #{sub-clusters}] ...]
  covering [0, inf), from its first owner and its moves in start order."
  [home moves]
  (let [inf Long/MAX_VALUE]
    (loop [t 0, owner home, ms moves, out []]
      (if-let [m (first ms)]
        (let [start (long (:start m))
              end   (some-> (:end m) long)
              both  #{(:from m) (:to m)}
              after (if (:took? m) (:to m) (:from m))]
          (if end
            (recur end after (rest ms)
                   (conj out [t start #{owner}] [start end both]))
            ; Never seen ending: either from its start on.
            (conj out [t start #{owner}] [start inf both])))
        (conj out [t inf #{owner}])))))

(defn possible-owners
  "Every owner a namespace could have between t0 and t1."
  [segs t0 t1]
  (into #{} (comp (filter (fn [[a b _]] (and (<= (long a) (long t1)) (<= (long t0) (long b)))))
                  (mapcat last))
        segs))

(defn owner-of-namespace
  "The owner of a namespace that never moves, and the first owner of one
  that does: KV namespace or queue namespace name -> group or sub-cluster."
  [test ns]
  (let [g (some (fn [g] (when (= ns (nsm/group-namespace g)) g)) (nsm/namespace-group-ids test))]
    (if g (nsm/home-of test g) 0)))

(defn- moves-with
  "The moves that took namespace `ns` along, in order. A jns<g> has a place of
  its own from the start; any other name goes where the home goes, until a move
  of its own takes it (a Kafka bucket's)."
  [test by-ns ns]
  (let [own  (sort-by :start (by-ns ns))
        away (first (remove #(and (:end %) (not (:took? %))) own))]
    (if (or (= home ns) (some #{ns} (nsm/movable test)))
      own
      (->> (by-ns home)
           (filter #(or (nil? away) (< (long (:start %)) (long (:start away)))))
           (concat own)
           (sort-by :start)))))

(defn copy-fault?
  "Was a move called off for a fault of the copies themselves (see the
  namespace doc)? A home that cannot come for the timers of a queue that is
  gone has the same code as one of them, and is none: the broker names the
  queue then."
  [{{:keys [code message]} :error}]
  (or (= "copy_differs" code)
      (and (= "namespace_has_data" code)
           (str/includes? (str message) "does not own it"))))

(defn check-owners
  "See the namespace doc."
  [test history]
  (let [moves   (moves-of history)
        by-ns   (group-by :ns moves)
        ops     (->> history
                     (filter #(and (integer? (:process %)) (= :ok (:type %))
                                   (some? (:served %)) (contains? % :ns)))
                     vec)
        ; Each completion's invocation: the same process's last :invoke before it.
        inv-of  (let [last-inv (atom {})]
                  (into {} (keep (fn [op]
                                   (cond
                                     (and (integer? (:process op)) (= :invoke (:type op)))
                                     (do (swap! last-inv assoc (:process op) op) nil)
                                     (and (integer? (:process op)) (some? (:served op)))
                                     [(:index op) (get @last-inv (:process op))])))
                        history))
        segs    (memoize (fn [ns] (segments (owner-of-namespace test ns)
                                            (moves-with test by-ns ns))))
        bad     (->> ops
                     (keep (fn [op]
                             (let [ns  (:ns op)
                                   inv (get inv-of (:index op))
                                   t0  (long (:time inv (:time op)))
                                   t1  (long (:time op))
                                   can (possible-owners (segs ns) t0 t1)]
                               (when-not (contains? can (:served op))
                                 {:index (:index op), :process (:process op), :f (:f op)
                                  :ns ns, :served (:served op), :could-be can
                                  :value (:value op)}))))
                     vec)
        faults  (->> moves
                     (filter copy-fault?)
                     (mapv #(select-keys % [:id :ns :from :to :error])))]
    {:valid?          (and (empty? bad) (empty? faults))
     :ops-checked     (count ops)
     :by-namespace    (frequencies (map (juxt :ns :served) ops))
     :moves           (count moves)
     :moves-took      (count (filter :took? moves))
     :homes-took      (count (filter :took? (by-ns home)))
     :moves-called-off (count (filter #(and (:end %) (not (:took? %))) moves))
     :moves-unended   (count (remove :end moves))
     :copy-faults     faults
     :wrong-owner     (take 16 bad)
     :wrong-owner-count (count bad)}))

(defn owner-checker
  []
  (reify checker/Checker
    (check [this test history opts]
      (check-owners test history))))
