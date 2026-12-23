(ns jepsen.queen.workload.bank
  "W33 --workload bank: Jepsen's bank test on Queen's KV, the accounts spread
  over the namespaces (run it with --namespace-groups: kv/ns-of), so a
  transfer between accounts of two groups is a step across namespaces, and a
  read of every account is one too.

    :transfer {:from a, :to b, :amount n}
              GET both accounts (value and version), then ONE
              POST /api/v1/transaction with two puts, each with expect = the
              version read and required: true, so the step commits only if
              neither account changed since. :fail when the from account
              holds less than n (nothing is sent), when a read failed
              (nothing is sent), or when the step rolled back; :info when its
              outcome is unknown.
    :read     ONE POST /api/v1/transaction of a get of every account: the
              balances at one point, across every group. A read changes
              nothing, so any failure is :fail.

  Setup puts each account's opening balance (100) with expect 0: a key
  already there is kept.

  Checkers:
    bank   jepsen.tests.bank's: every :ok read holds every account, sums to
           the total and has no negative balance. A step visible in one group
           and not yet in the other (a read between the two finishes) breaks
           the sum.
    final  the last :ok read of the final phase (after the faults), each
           account within [opening + its :ok transfers + the :info transfers
           that would lower it, the same + the :info transfers that would
           raise it]. A transfer acknowledged and lost, or applied twice,
           falls out of that band; so does one answered as rolled back that
           committed."
  (:require [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [client :as client]
                    [generator :as gen]
                    [history :as h]
                    [util :as util]]
            [jepsen.tests.bank :as bank]
            [jepsen.queen [http :as qh]
                          [kv :as kv]
                          [verdict :as verdict]]))

(def opening
  "Each account's balance at setup."
  100)

(defn account-key
  [a]
  (str "acct" a))

(defn- request
  [client method url body timeout]
  (try (qh/request! (:http client) method url body timeout)
       (catch clojure.lang.ExceptionInfo e
         (if (#{::qh/refused ::qh/timeout ::qh/io} (:type (ex-data e)))
           {:exception (ex-data e)}
           (throw e)))))

(defn- txn-url
  [client]
  (str (:base client) "/api/v1/transaction"))

(defn read-balances
  "{account balance} from a committed read's results, in account order. An
  account whose get found nothing reads nil (the bank checker's :nil-balance)."
  [accounts results]
  (let [by-op (into {} (for [r results :when (= "kv" (:type r))] [(:opIndex r) r]))]
    (into (sorted-map)
          (map-indexed (fn [i a]
                         (let [r (get by-op i)]
                           [a (when (and (map? r) (true? (:found r))) (:value r))]))
                       accounts))))

(defn- read!
  [client test op]
  (let [accounts (:accounts test)
        kvops    (mapv (fn [a]
                         (let [k (account-key a)]
                           {:op "get", :ns (kv/ns-of test k), :key k}))
                       accounts)
        r        (request client :post (txn-url client) {:kv kvops}
                          (:client-timeout-ms test))]
    (cond
      (:exception r)
      (assoc op :type :fail, :error [:read (:type (:exception r))])

      (and (= 200 (:status r)) (true? (:success (:body r))))
      (assoc op :type :ok, :value (read-balances accounts (:results (:body r))))

      :else
      (assoc op :type :fail, :error [:read (:status r) (:body r)]))))

(defn transfer-body
  "The step of a transfer: both puts conditional on the versions read."
  [test {:keys [from to amount]} f t]
  (let [fk (account-key from)
        tk (account-key to)]
    {:kv [{:op "put", :ns (kv/ns-of test fk), :key fk
           :value (- (long (:value f)) (long amount))
           :expect (:version f), :required true, :forever true}
          {:op "put", :ns (kv/ns-of test tk), :key tk
           :value (+ (long (:value t)) (long amount))
           :expect (:version t), :required true, :forever true}]}))

(defn- transfer!
  [client test op]
  (let [{:keys [from to amount]} (:value op)
        f (kv/get! test client (account-key from))
        t (kv/get! test client (account-key to))]
    (cond
      (or (:error f) (:error t))
      (assoc op :type :fail, :error [:read (or (:error f) (:error t))])

      (not (and (:found? f) (:found? t)))
      (assoc op :type :fail, :error [:account-missing from (:found? f) to (:found? t)])

      (< (long (:value f)) (long amount))
      (assoc op :type :fail, :error [:insufficient (:value f)])

      :else
      (let [r (request client :post (txn-url client) (transfer-body test (:value op) f t)
                       (:client-timeout-ms test))
            op (assoc op :read {:from (select-keys f [:value :version])
                                :to   (select-keys t [:value :version])})]
        (cond
          (:exception r)
          (assoc op :type (kv/exception-type (:type (:exception r)))
                 :error [:txn (:type (:exception r))])

          (and (= 200 (:status r)) (true? (:success (:body r))))
          (assoc op :type :ok)

          (= 200 (:status r))
          ; Rolled back. A "duplicate" can answer a second attempt of a step
          ; whose first attempt committed: unknown.
          (let [reason (:reason (:body r))]
            (assoc op :type (if (= "duplicate" reason) :info :fail)
                   :error [:rolled-back reason]))

          :else
          (assoc op :type (kv/write-failure [(:status r) (:body r)])
                 :error [:txn (:status r) (:body r)]))))))

(defn- open-accounts!
  "Each account's opening balance, expect 0 (a key already there is kept),
  each retried until the broker answers."
  [client test]
  (doseq [a (:accounts test)]
    (util/await-fn
      (fn []
        (let [r (kv/put! test client (account-key a) opening 0)]
          (when (:error r)
            (throw (ex-info "opening put failed" r)))
          r))
      {:timeout 60000, :retry-interval 1000, :log-interval 10000
       :log-message (str "opening " (account-key a))}))
  (info "accounts opened:" (count (:accounts test)) "of" opening))

(defrecord Client [node base http]
  client/Client
  (open! [this test node]
    (assoc this :node node, :base (qh/base-url node), :http (qh/client)))

  (setup! [this test]
    (when (= node (first (:nodes test)))
      (open-accounts! this test)))

  (invoke! [this test op]
    (try
      (case (:f op)
        :read     (read! this test op)
        :transfer (transfer! this test op))
      (catch clojure.lang.ExceptionInfo e
        (let [{:keys [type msg]} (ex-data e)]
          ; Thrown only before a step was sent (the reads of a transfer): it
          ; changed nothing.
          (if (#{::qh/refused ::qh/timeout ::qh/io} type)
            (assoc op :type :fail, :error [(keyword (name type)) msg])
            (throw e))))))

  (teardown! [this test])
  (close! [this test])

  client/Reusable
  (reusable? [this test] true))

;; ---------------------------------------------------------------------------
;; Checker

(defn- fail-reason
  "A failed read's reason: the server's (cross_vote_no, ...) or the client's
  (:jepsen.queen.http/refused, ...)."
  [e]
  (let [[_ a b] (when (sequential? e) e)]
    (or (when (map? b) (:reason b)) a)))

(defn final-balances
  "The final check over a history (see the namespace doc)."
  [test history]
  (let [accounts  (:accounts test)
        hist      (h/client-ops history)
        transfers (->> hist
                       (h/filter #(and (= :transfer (:f %)) (not= :invoke (:type %))))
                       vec)
        ok        (filter #(= :ok (:type %)) transfers)
        unknown   (filter #(= :info (:type %)) transfers)
        add       (fn [m a n] (update m a (fnil + 0) n))
        net       (reduce (fn [m {{:keys [from to amount]} :value}]
                            (-> m (add from (- amount)) (add to amount)))
                          {} ok)
        lower     (reduce (fn [m {{:keys [from amount]} :value}] (add m from (- amount)))
                          {} unknown)
        higher    (reduce (fn [m {{:keys [to amount]} :value}] (add m to amount))
                          {} unknown)
        finals    (->> hist (h/filter #(and (= :read (:f %)) (:final? %))) vec)
        final     (->> finals (filter #(= :ok (:type %))) last)
        ; How long the system took to answer a read after the faults: from
        ; the first final read to the first that answered.
        first-at  (some #(when (= :invoke (:type %)) (:time %)) finals)
        first-ok  (some #(when (= :ok (:type %)) (:time %)) finals)
        bad       (when final
                    (vec (for [a accounts
                               :let [v    (get (:value final) a)
                                     base (+ opening (get net a 0))
                                     lo   (+ base (get lower a 0))
                                     hi   (+ base (get higher a 0))]
                               :when (not (and (number? v) (<= lo v hi)))]
                           {:account a, :balance v, :lowest lo, :highest hi})))]
    {:valid?         (cond (nil? final) :unknown
                           (seq bad)    false
                           :else        true)
     :final          (:value final)
     :final-wait-s   (when (and first-at first-ok)
                       (/ (Math/round (/ (- first-ok first-at) 1e8)) 10.0))
     :final-fails    (->> finals
                          (filter #(= :fail (:type %)))
                          (map #(fail-reason (:error %)))
                          frequencies)
     :ok-transfers   (count ok)
     :info-transfers (count unknown)
     :fail-reasons   (->> transfers
                          (filter #(= :fail (:type %)))
                          (map #(first (:error %)))
                          frequencies)
     :out-of-band    bad}))

(defn final-checker
  []
  (reify checker/Checker
    (check [this test history opts]
      (final-balances test history))))

(defn workload
  [opts]
  (let [accounts (vec (range (:bank-accounts opts 8)))]
    {:client          (->Client nil nil nil)
     :checker         (verdict/compose
                        {:bank  (bank/checker {:negative-balances? false})
                         :final (final-checker)})
     :generator       (bank/generator)
     ; After the faults each thread reads, about a second apart, until a read
     ; answers (at most 60). A step that a group's fault left prepared holds
     ; its keys until the resolver finishes it, and reads sent at once by
     ; every thread are steps that refuse each other's holds: three reads
     ; back to back failed together (campaign 12, 2026-12-20). The final
     ; check takes the last read that answered and reports the wait
     ; (:final-wait-s) and the refusals before it (:final-fails).
     :final-generator (gen/each-thread
                        (gen/until-ok
                          (gen/limit 60
                            (gen/stagger 1 (gen/repeat {:f :read, :final? true})))))
     :db-env          kv/db-env
     :test-opts       {:accounts     accounts
                       :total-amount (* opening (count accounts))
                       :max-transfer 20}}))
