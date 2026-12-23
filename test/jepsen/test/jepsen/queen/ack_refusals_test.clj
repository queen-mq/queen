(ns jepsen.queen.ack-refusals-test
  "W2's rule for the acks refused with \"no partition <pid>\"
  (queue/no-partition-refusals): every workload that has it records a refusal
  the way the rule reads it. The clients are the real ones, the broker is in
  memory. No cluster."
  (:require [clojure.string :as str]
            [clojure.test :refer :all]
            [jepsen.client :as client]
            [jepsen.queen.http :as qh]
            [jepsen.queen.workload [dlq :as dlq]
                                   [dlqops :as dlqops]
                                   [pipeline :as pipeline]
                                   [queue :as queue]
                                   [routing :as routing]
                                   [scoped :as scoped]
                                   [tenants :as tenants]
                                   [timers :as timers]]))

(def test-map
  {:nodes ["n1"], :queue-names ["jepsen-0" "jepsen-1"], :client-timeout-ms 5000})

(defn- broker
  "Delivers one message of partition 1 to every pop, and refuses its ack, alone
  or in a transaction, with `why`."
  [why]
  (fn [_http _method url _body _timeout & _headers]
    (condp #(str/includes? %2 %1) url
      "/api/v1/pop/queue/"
      {:status 200
       :body   {:messages [{:data 0, :transactionId "t0", :partitionId "1", :partition "w0"
                            :offset 0, :leaseId "l0", :deliveryAttempt 1}]}}

      "/api/v1/ack/batch"
      {:status 200, :body [{:index 0, :success false, :error why}]}

      "/api/v1/transaction"
      {:status 200, :body {:success false, :reason "rejected_ack"
                           :error   (str "QTXN " why "; the transaction rolled back")}})))

(defn- ask
  "What client `c` completes `op` with, when the ack is refused with `why`."
  [c op why]
  (with-redefs [qh/request!   (broker why)
                qh/base-url   (fn [node] (str "http://" node))
                qh/client     (fn [] nil)
                scoped/tokens (atom {"d0" "a token"})]
    (client/invoke! (client/open! c test-map "n1") test-map
                    (assoc op :type :invoke, :process 0, :value nil))))

;; Until 2026-12-23 the clients of W10, W15, W21, W22 and W23 did not record why
;; an ack was refused: nothing could tell such a run from one with old leases.
(deftest an-ack-refused-in-a-batch
  (doseq [[w [c op]] {"W2 queue"     [(queue/client) {:f :dequeue}]
                      "W3 dlq"       [(:client (dlq/workload {})) {:f :dequeue}]
                      "W10 timers"   [(:client (timers/workload {})) {:f :consume}]
                      "W15 filtered" [(:client (routing/filtered-workload {})) {:f :dequeue, :group "ga"}]
                      "W21 tenants"  [(:client (tenants/workload {})) {:f :dequeue, :tenant "t"}]
                      "W22 scoped"   [(:client (scoped/workload {:via-proxy true})) {:f :pop-own}]
                      "W23 dlqops"   [(:client (dlqops/workload {})) {:f :dequeue}]}]
    (testing w
      (let [refused (fn [why] (queue/no-partition-refusals (:msgs (ask c op why))))]
        (is (= ["1"] (map :pid (refused "no partition 1"))))
        (is (= [] (refused "no partition 2")) "another partition than the message's")
        (is (= [] (refused "invalid or expired lease")))))))

(deftest an-ack-refused-in-a-transaction
  (doseq [[w [c op]] {"W5 pipeline" [(pipeline/client) {:f :process}]
                      "W17 link"    [(:client (routing/link-workload {})) {:f :forward}]}]
    (testing w
      (let [refused (fn [why] (count (queue/no-partition-rollbacks [(ask c op why)])))]
        (is (= 1 (refused "no partition 1")))
        (is (= 0 (refused "invalid or expired lease")))))))

(deftest what-a-batch-ack-says-of-each-message
  (let [msgs [{:v 1} {:v 2} {:v 3} {:v 4}]]
    (is (= [[:acked nil] [:noop nil] [:rejected "no partition 1"] [:missing nil]]
           (map (juxt :ack :ack-error)
                (queue/ack-outcomes
                  msgs {:status 200
                        :body   [{:index 0, :success true}
                                 {:index 1, :success true, :noop true}
                                 {:index 2, :success false, :error "no partition 1"}]}))))
    (doseq [unanswered [{:status 503, :body {:error "no leader"}}
                        {:exception {:type ::qh/timeout}}]]
      (is (= [:unknown :unknown :unknown :unknown]
             (map :ack (queue/ack-outcomes msgs unanswered)))))))
