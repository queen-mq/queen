(ns jepsen.queen.workload.seek
  "W26 --workload seek: moving a consumer group (POST
  /api/v1/consumer-groups/:group/queues/:queue/seek, writing-applications/
  pop.mdx): to the end, or to a point in time. W2's client pushes and
  consumes (group g1); twice in a test a client seeks:

    at 30% of the time limit  {toEnd: true}: the group skips everything the
                              queue holds
    at 60%                    {timestamp: 5 s before the seek}: the group
                              goes on from there. What it had read since
                              that point in time it reads again; what it had
                              not read yet from before it, it skips

  The checker rejects, the first two judged only without clock faults (1 s of
  margin for the broker's clock, which stamps the messages):
    - after the seek to the end answered, a pop delivering a message whose
      push was acknowledged before that seek was sent (it should have been
      skipped), until the second seek was sent;
    - a message pushed at least 1 s after the second seek's point in time,
      and acknowledged before that seek was sent, that no pop sent after the
      seek answered delivered (the group must read it again);
    - a message pushed after the seek to the end answered that never ended: no
      pop delivered it with an ack that succeeded, or may have. Not one that
      the second seek may have skipped (`may-skip`);
    - a message whose ack was refused 3 times in a row or more, each time
      inside its lease. The group stands still at such a message, and all
      that is behind it in its partition waits. A seek refuses the acks of
      the pops it meets, once each. With clock faults, which end leases
      early, only the final drain is judged;
    - an ack refused because the broker has no partition of the id it had
      just delivered the message from (W2's rule). Once is enough: a seek
      ends leases, it deletes no partition.

  Until 2026-12-23 what the second seek had skipped counted as lost, and no
  rule looked at refused acks. In mv-home-seek-move every ack was refused for
  39 s, so the group was that far behind when it was sent to the point 5 s
  back. The seek skipped 938 messages, as it should. The checker called them
  lost, and said nothing of the acks.

  What a history cannot say, the checker does not guess: when the final drain
  did not reach the end of the queue, a message that did not come may still
  be in it, and the verdict is :unknown (:not-judged says why), unless
  another rule is broken.

  W2's other rules are reported, not judged: a seek skips messages for good,
  delivers acked ones again, and clears the group's leases.

  A seek that fails for sure (the node it went to was down, or it refused
  it) is sent again `retry-s` later, one at a time, until one is answered
  (`seek-until-ok`); one whose outcome is unknown is never sent again."
  (:require [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]]
            [jepsen.queen.http :as qh]
            [jepsen.queen.workload.queue :as queue])
  (:import (java.net URLEncoder)
           (java.time Instant)))

(def s 1000000000)
(def back-s 5)

(defn- enc [x] (URLEncoder/encode (str x) "UTF-8"))

(defrecord Client [inner]
  client/Client
  (open! [this test node] (assoc this :inner (client/open! inner test node)))
  (setup! [this test])
  (invoke! [this test op]
    (if (= :seek (:f op))
      (let [c    (:inner this)
            back (= :time (:value op))
            body (if back
                   {:timestamp (str (Instant/ofEpochMilli (- (System/currentTimeMillis) (* 1000 back-s))))}
                   {:toEnd true})
            r    (try (qh/request! (:http c) :post
                                   (str (:base c) "/api/v1/consumer-groups/g1/queues/"
                                        (enc (queue/queue-name test)) "/seek")
                                   body (:client-timeout-ms test))
                      (catch clojure.lang.ExceptionInfo e {:exception (ex-data e)}))]
        (assoc op
               :type (cond (= 200 (:status r)) :ok
                           (= ::qh/refused (:type (:exception r))) :fail
                           (:exception r) :info
                           (<= 400 (:status r) 499) :fail
                           :else :info)
               ; The seek's point in the history's own time base.
               :point (when back (- (:time op) (* back-s s)))
               :answer (or (:body r) (:type (:exception r)))))
      (client/invoke! (:inner this) test op)))
  (teardown! [this test])
  (close! [this test] (client/close! (:inner this) test))
  client/Reusable
  (reusable? [this test] true))

(def retry-s
  "How long after a seek that failed for sure the same seek is sent again."
  2)

(defrecord SeekUntilOk [value retry-ns state not-before]
  ; One seek at a time. A :fail never applied (connection refused, or a 4xx),
  ; so the same seek goes again `retry-ns` after it, until one is answered.
  ; An :info may have applied, even later than a second seek would: it is the
  ; last one, so the checker never judges against a point the group did not
  ; end up at. Campaign 4, seek-kill (2026-11-16): both of the test's two
  ; seeks met killed nodes and failed, and nothing about seek was tested.
  gen/Generator
  (op [this test ctx]
    (case state
      :done    nil
      :waiting [:pending this]
      (let [op (gen/fill-in-op {:f :seek, :value value} ctx)]
        (if (= :pending op)
          [:pending this]
          [(assoc op :time (max (:time op) not-before)) (assoc this :state :waiting)]))))
  (update [this test ctx event]
    (if (and (= :seek (:f event)) (= value (:value event)) (not= :invoke (:type event)))
      (if (= :fail (:type event))
        (assoc this :state :ready, :not-before (+ (:time event) retry-ns))
        (assoc this :state :done))
      this)))

(defn seek-until-ok
  "A seek to `value` (:end or :time), sent again after each sure failure."
  [value]
  (->SeekUntilOk value (* retry-s s) :ready 0))

;; ---------------------------------------------------------------------------
;; Checker

(def drain-empties
  "The empty pops in a row that end a client's final drain (`queue/workload`)."
  8)

(defn- drained?
  "Did the final drain, among the completed pops `pops`, reach the end of the
  queue? It did when one client got `drain-empties` empty pops after the last
  message that anybody got. A history without a drain counts as drained."
  [pops]
  (let [drain    (filter :drain? pops)
        last-msg (->> drain (filter (comp seq :msgs)) (map :time) (reduce max -1))]
    (or (empty? drain)
        (boolean (->> drain
                      (filter #(and (= :ok (:type %)) (empty? (:msgs %))
                                    (< last-msg (:time %))))
                      (map :process) frequencies vals
                      (some #(<= drain-empties %)))))))

(defn- may-skip
  "Returns a function of a message that never ended (its value, and its push
  {:inv :partition :offset}): may the seek back have skipped it? A seek in
  time takes each partition to its first message from that point on, forwards
  too: a group that is behind never reads what is between. A message may be
  skipped when all of this holds:
    - it was pushed before the point (and 1 s of margin). With clock faults
      nobody knows where the broker saw the point: pushed before the seek was
      answered;
    - the group had not gone past it when the seek was sent: no pop answered
      by then began at a later message of its partition;
    - no pop sent after the seek was answered got it.
  `back` is the seek that applied or, without an answer (:info), may have. It
  was sent at `sent`. nil: there is none. `ds` are the deliveries."
  [back sent judged? ds]
  (if-not back
    (constantly false)
    (let [answered (if (= :ok (:type back)) (:time back) Long/MAX_VALUE)
          before   (if judged?
                     (+ s (or (:point back) (- sent (* back-s s))))
                     answered)
          ; By partition, the furthest message that a pop answered before the
          ; seek was sent began at.
          reached  (->> ds
                        (filter #(< (:comp %) sent))
                        (group-by (juxt :partition :op))
                        (reduce (fn [m [[p _] ms]]
                                  (update m p (fnil max -1) (reduce min (map :offset ms))))
                                {}))
          came     (set (map :v (filter #(< answered (:inv %)) ds)))]
      (fn [v p]
        (and (< (:inv p) before)
             (<= (reached (:partition p) -1) (:offset p))
             (not (contains? came v)))))))

(defn- refused-in-a-row
  "Of the deliveries `ds`, the messages whose ack was refused 3 times in a row
  or more, inside the lease each time (pop and ack together took less than the
  lease lasts). An ack that succeeded ends a row. One without an answer, or
  refused after the lease, does not, and does not count."
  [ds]
  (let [refused?  #(and (= :rejected (:ack %)) (< (- (:comp %) (:inv %)) (:lease-ns %)))
        accepted? #(contains? #{:acked :noop} (:ack %))]
    (->> (group-by :v ds)
         (keep (fn [[v gs]]
                 (let [row (->> (sort-by :comp gs)
                                (partition-by accepted?)
                                (map #(filterv refused? %))
                                (apply max-key count))]
                   (when (<= 3 (count row))
                     (assoc (select-keys (first row) [:partition :offset :pid :ack-error])
                            :v v, :times (count row))))))
         (sort-by :v)
         vec)))

(defn checker
  []
  (reify checker/Checker
    (check [this test history opts]
      (let [judged? (not (some #{:clock} (:faults test)))
            hist    (h/client-ops history)
            seek-of (fn [v] (->> hist (h/filter #(and (= :seek (:f %)) (= v (:value %)) (= :ok (:type %))))
                                 first))
            end     (seek-of :end)
            back    (seek-of :time)
            inv-of  (fn [op] (:time (h/invocation hist op)))
            pushes  (->> hist (h/filter #(and (= :enqueue (:f %)) (= :ok (:type %))))
                         (map (fn [op] [(:value op) {:inv (inv-of op), :comp (:time op)
                                                     :partition (queue/partition-name (:partition op))
                                                     :offset    (:offset op)}]))
                         (into {}))
            pops    (->> hist (h/filter #(and (= :dequeue (:f %)) (#{:ok :info} (:type %)))) vec)
            ; With those whose every ack was refused (:fail).
            all-pops (->> hist (h/filter #(and (= :dequeue (:f %)) (not= :invoke (:type %)))) vec)
            drained (drained? all-pops)
            ; Seek to the end: nothing older than it delivered after it,
            ; until the seek back was sent.
            until   (if back (inv-of back) Long/MAX_VALUE)
            skipped (if-not end
                      []
                      (vec (for [op pops
                                 :let [pinv (inv-of op)]
                                 :when (< (:time end) pinv until)
                                 m (:msgs op)
                                 :let [p (pushes (:v m))]
                                 :when (and p (< (:comp p) (inv-of end)))]
                             {:v (:v m), :pop (:index op)})))
            ; Seek back: every message after its point, there before it,
            ; delivered again after it: by a pop sent after the seek
            ; answered, or by a pop in flight while it applied that brought
            ; back a message acked before that pop was sent, which only the
            ; seek can do (seek-pause 2026-11-14: a 1 s long-poll sent 4 ms
            ; before the seek answered re-read 12267 and acked it).
            acked-before (fn [v t] (some (fn [op] (and (< (:time op) t)
                                                       (some #(and (= v (:v %)) (= :acked (:ack %))) (:msgs op))))
                                         pops))
            again   (set (concat
                           (for [op pops :when (and back (< (:time back) (inv-of op)))
                                 m (:msgs op)]
                             (:v m))
                           (for [op pops :when (and back (< (inv-of back) (:time op))
                                                    (<= (inv-of op) (:time back)))
                                 m (:msgs op)
                                 :when (acked-before (:v m) (inv-of op))]
                             (:v m))))
            missed  (if-not (and back drained)
                      []
                      (->> pushes
                           (filter (fn [[v p]] (and (<= (+ (:point back) s) (:inv p))
                                                    (< (:comp p) (inv-of back)))))
                           (map key)
                           (remove again)
                           sort vec))
            ; Every message that a pop delivered, however its ack ended.
            ds      (vec (for [op all-pops
                               :let [sent (inv-of op)]
                               m (:msgs op)]
                           (assoc m :op (:index op), :op-type (:type op), :drain? (:drain? op)
                                  :inv sent, :comp (:time op)
                                  :lease-ns (* s (long (:lease-s op 3))))))
            ; Ended: an ack of it succeeded, or may have.
            ended   (set (map :v (remove #(or (= :fail (:op-type %)) (= :rejected (:ack %))) ds)))
            never   (if-not end
                      []
                      (->> pushes (filter (fn [[v p]] (< (:time end) (:inv p))))
                           (remove (fn [[v p]] (contains? ended v)))
                           (sort-by key)))
            ; The seek back that applied or may have, and what it skipped.
            maybe-back (->> hist (h/filter #(and (= :seek (:f %)) (= :time (:value %)) (#{:ok :info} (:type %))))
                            first)
            skip?   (may-skip maybe-back (when maybe-back (inv-of maybe-back)) judged? ds)
            skipped-back (for [[v p] never :when (skip? v p)] v)
            open    (for [[v p] never :when (not (skip? v p))] v)
            lost    (if drained open [])
            refused (refused-in-a-row (if judged? ds (filter :drain? ds)))
            ; W2's rules: reported only, but for the acks refused for a
            ; partition that the broker had just delivered from.
            qc      (checker/check (queue/queue-checker) test hist opts)]
        {:valid?        (cond (or (and judged? (or (seq skipped) (seq missed)))
                                  (seq lost) (seq refused)
                                  (seq (:ack-no-partition qc))) false
                              drained                       true
                              :else                         :unknown)
         :not-judged    (if drained
                          []
                          ["what did not come: the final drain did not reach the end of the queue"])
         :lost-after-seek-to-end (take 16 lost)
         :lost-after-seek-to-end-count (count lost)
         ; Lost when the drain reached the end, else perhaps still in the queue.
         :not-ended-count (count open)
         :skipped-by-seek-back (take 16 skipped-back)
         :skipped-by-seek-back-count (count skipped-back)
         :ack-refused-in-a-row (take 16 refused)
         :ack-refused-in-a-row-count (count refused)
         :ack-no-partition       (:ack-no-partition qc)
         :ack-no-partition-count (:ack-no-partition-count qc)
         :judged?       judged?
         :seek-to-end   (some? end)
         :seek-back     (some? back)
         :not-skipped   (take 16 skipped)
         :not-skipped-count (count skipped)
         :not-read-again (take 16 missed)
         :not-read-again-count (count missed)
         :leases        (select-keys qc [:lease-overlap-count :acked-twice-count :deliveries :acked])}))))

(defn workload
  [opts]
  (let [inner (queue/workload opts)
        tl    (long (:time-limit opts 300))]
    {:client          (->Client (:client inner))
     :checker         (checker)
     :generator       (gen/any
                        (gen/phases (gen/sleep (long (* 0.3 tl)))
                                    (seek-until-ok :end)
                                    (gen/sleep (long (* 0.3 tl)))
                                    (seek-until-ok :time))
                        (:generator inner))
     :final-generator (:final-generator inner)}))
