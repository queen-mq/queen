(ns jepsen.queen.bank-test
  "W33 (bank across namespaces): the step a transfer sends, how a read is
  read back, and both checkers on crafted histories: clean ones, then one per
  planted fault. No cluster."
  (:require [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]
                    [util :as util]]
            [jepsen.tests.bank :as bank]
            [jepsen.queen.kv :as kv]
            [jepsen.queen.workload.bank :as w]))

(def test-map
  {:name "bank-synthetic", :start-time (util/local-time), :nodes ["n1" "n2"]
   :accounts [0 1 2], :total-amount 300, :max-transfer 20})

(defn hist
  [ops]
  (h/history (map-indexed (fn [i op] (assoc op :time (* 1000000 i))) ops)))

(defn xfer
  [p type from to amount]
  (let [v {:from from, :to to, :amount amount}]
    [{:process p, :type :invoke, :f :transfer, :value v}
     {:process p, :type type, :f :transfer, :value v}]))

(defn rd
  [p balances & {:keys [final?]}]
  [{:process p, :type :invoke, :f :read, :value nil, :final? final?}
   {:process p, :type :ok, :f :read, :value balances, :final? final?}])

(defn final-of
  [ops]
  (w/final-balances test-map (hist ops)))

(deftest the-step
  (testing "both puts conditional on the versions read, each in its account's namespace"
    (let [tm (assoc test-map :namespace-groups 2)
          b  (w/transfer-body tm {:from 0, :to 1, :amount 7}
                              {:value 50, :version 3} {:value 20, :version 9})]
      (is (= [{:key "acct0", :value 43, :expect 3, :required true}
              {:key "acct1", :value 27, :expect 9, :required true}]
             (mapv #(select-keys % [:key :value :expect :required]) (:kv b))))
      (is (= (map #(kv/ns-of tm %) ["acct0" "acct1"]) (map :ns (:kv b))))))
  (testing "a read: each account from its get by opIndex; one not found reads nil"
    (is (= {0 90, 1 nil, 2 110}
           (w/read-balances [0 1 2]
                            [{:type "kv", :opIndex 0, :found true, :value 90}
                             {:type "kv", :opIndex 1, :found false}
                             {:type "kv", :opIndex 2, :found true, :value 110}])))))

(deftest final-balances
  (testing "clean: two transfers acknowledged, one rolled back, the final read agrees"
    (is (true? (:valid? (final-of (concat (xfer 0 :ok 0 1 10)
                                          (xfer 1 :ok 1 2 5)
                                          (xfer 0 :fail 2 0 7)
                                          (rd 1 {0 90, 1 105, 2 105} :final? true)))))))
  (testing "an acknowledged transfer lost"
    (let [r (final-of (concat (xfer 0 :ok 0 1 10)
                              (rd 1 {0 100, 1 100, 2 100} :final? true)))]
      (is (false? (:valid? r)))
      (is (= #{0 1} (set (map :account (:out-of-band r)))))))
  (testing "a transfer applied twice"
    (is (false? (:valid? (final-of (concat (xfer 0 :ok 0 1 10)
                                           (rd 1 {0 80, 1 120, 2 100} :final? true)))))))
  (testing "a transfer answered rolled back that committed"
    (is (false? (:valid? (final-of (concat (xfer 0 :fail 0 1 10)
                                           (rd 1 {0 90, 1 110, 2 100} :final? true)))))))
  (testing "a transfer of unknown outcome: applied or not, both fine; twice is not"
    (is (true? (:valid? (final-of (concat (xfer 0 :info 0 1 10)
                                          (rd 1 {0 100, 1 100, 2 100} :final? true))))))
    (is (true? (:valid? (final-of (concat (xfer 0 :info 0 1 10)
                                          (rd 1 {0 90, 1 110, 2 100} :final? true))))))
    (is (false? (:valid? (final-of (concat (xfer 0 :info 0 1 10)
                                           (rd 1 {0 80, 1 120, 2 100} :final? true)))))))
  (testing "the LAST final read is the one judged; reads of the main phase are not"
    (is (true? (:valid? (final-of (concat (rd 2 {0 0, 1 0, 2 300})
                                          (xfer 0 :ok 0 1 10)
                                          (rd 1 {0 100, 1 100, 2 100} :final? true)
                                          (rd 1 {0 90, 1 110, 2 100} :final? true)))))))
  (testing "no final read answered: unknown, not valid"
    (is (= :unknown (:valid? (final-of (xfer 0 :ok 0 1 10)))))))

(deftest bank-checker
  (let [check (fn [ops] (checker/check (bank/checker {:negative-balances? false})
                                       test-map (hist ops) {}))]
    (testing "clean reads"
      (is (true? (:valid? (check (concat (rd 0 {0 100, 1 100, 2 100})
                                         (rd 1 {0 90, 1 110, 2 100})))))))
    (testing "a read between a step's two finishes: the debit without the credit"
      (let [r (check (rd 0 {0 90, 1 100, 2 100}))]
        (is (false? (:valid? r)))
        (is (contains? (:errors r) :wrong-total))))
    (testing "a read without an account"
      (let [r (check (rd 0 {0 100, 1 nil, 2 100}))]
        (is (false? (:valid? r)))
        (is (contains? (:errors r) :nil-balance))))
    (testing "a negative balance"
      (let [r (check (rd 0 {0 -10, 1 210, 2 100}))]
        (is (false? (:valid? r)))
        (is (contains? (:errors r) :negative-value))))))
