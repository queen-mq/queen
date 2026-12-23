(ns jepsen.queen.timers-test
  "W10 (timers): the checker on crafted histories. No cluster."
  (:require [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]
                    [util :as util]]
            [jepsen.queen.workload.timers :as w]))

(def test-map {:name "timers-synthetic", :start-time (util/local-time), :nodes ["n1"]})

(defn- one-timer
  "One timer without a delay. Its message is popped twice: the first ack is
  refused with `error`, the second is taken."
  [error]
  (let [msg     {:k 0, :ver 1, :txn "t0-1", :pid "1", :offset 0}
        consume (fn [outcome]
                  [{:process 1, :type :invoke, :f :consume, :value nil}
                   {:process 1, :type :ok, :f :consume, :value nil, :msgs [(merge msg outcome)]}])
        ops     (concat [{:process 0, :type :invoke, :f :schedule, :value [0 1 0]}
                         {:process 0, :type :ok, :f :schedule, :value [0 1 0], :status "scheduled"}]
                        (consume {:ack :rejected, :ack-error error})
                        (consume {:ack :acked}))]
    (checker/check (w/timers-checker) test-map
                   (h/history (map-indexed (fn [i op] (assoc op :time (* 1000000 i))) ops)) {})))

(deftest an-ack-refused-for-a-partition-the-broker-had-just-delivered-from
  (let [r (one-timer "no partition 1")]
    (is (false? (:valid? r)))
    (is (= 1 (:ack-no-partition-count r)))
    (is (= [{:v 1, :pid "1", :offset 0}] (:ack-no-partition r))))
  (testing "a lease that is refused can be over: not judged"
    (let [r (one-timer "invalid or expired lease")]
      (is (true? (:valid? r)) (pr-str r))
      (is (= 1 (:fired r))))))
