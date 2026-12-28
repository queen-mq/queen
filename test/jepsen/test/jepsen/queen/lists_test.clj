(ns jepsen.queen.lists-test
  "W34's checker: a clean history, and one for each thing it must reject; and
  what an answer becomes."
  (:require [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]]
            [jepsen.queen.workload.lists :as lists]))

(def two ["jepsen-0" "jepsen-1"])
(def test-map {:nodes ["n1" "n2"], :queue-names two})

(defn- check [ops]
  (let [final (for [n (:nodes test-map), k lists/kinds]
                {:type :ok, :f :list, :node n, :kind k, :value two, :final? true, :incomplete? false})]
    (checker/check (lists/checker) test-map
                   (h/history (map-indexed (fn [i o] (merge {:process 0, :time i, :f :list, :type :ok, :node "n1"} o))
                                           (concat ops final)))
                   {})))

(deftest a-list-says-what-it-lacks
  (let [r (check [{:kind :queues, :value two, :incomplete? false, :body-incomplete? false}
                  {:kind :queues, :value ["jepsen-0"], :incomplete? true, :body-incomplete? true}
                  {:kind :group, :value ["jepsen-1"], :incomplete? true}
                  {:kind :cached, :type :fail, :value nil, :error [503 "list_incomplete"]}])]
    (is (:valid? r))
    (is (= [2 1] [(:marked r) (:refused r)])))
  (doseq [[why op] {:lacks-a-part-silently {:kind :queues, :value ["jepsen-0"], :incomplete? false}
                    :queue-twice           {:kind :queues, :value ["jepsen-0" "jepsen-1" "jepsen-0"], :incomplete? false}
                    :partial-to-a-program  {:kind :cached, :value ["jepsen-0"], :incomplete? true}
                    :mark-differs          {:kind :queues, :value two, :incomplete? true, :body-incomplete? false}}]
    (let [r (check [op])]
      (is (false? (:valid? r)) why)
      (is (= 1 (count (why r))) why))))

(deftest every-node-gives-every-list-whole-at-the-end
  (let [r (checker/check (lists/checker) test-map
                         (h/history [{:process 0, :time 0, :type :ok, :f :list, :node "n1", :kind :queues, :value two
                                      :final? true, :incomplete? false}]) {})]
    (is (false? (:valid? r)))
    (is (= 7 (count (:never-whole-after-the-faults r))))))

(deftest an-answer-as-an-op
  (let [op {:f :list, :kind :queues}
        body {:queues [{:name "jepsen-0"}], :incomplete true}]
    (is (= {:type :ok, :value ["jepsen-0"], :incomplete? true, :body-incomplete? true}
           (select-keys (lists/completion op {:status 200, :body body, :incomplete? true})
                        [:type :value :incomplete? :body-incomplete?])))
    (is (= :fail (:type (lists/completion (assoc op :final? true) {:status 200, :body body, :incomplete? true}))))
    (is (= [503 "list_incomplete"] (:error (lists/completion op {:status 503, :body {:code "list_incomplete"}}))))
    (is (= two (lists/queues-in :group {:jepsen-0 {}, :jepsen-1 {}})))
    (is (= two (lists/queues-in :positions {:entries [{:queue "jepsen-0"} {:queue "jepsen-1"}]})))))
