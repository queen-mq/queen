(ns jepsen.queen.verdict-test
  "Every checker ends in a verdict; one that does not leaves the others'
  answers alone; the final reads run however the final drain ends. No
  cluster."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [history :as h]]
            [jepsen.generator.test :as gt]
            [jepsen.queen [core :as core]
                          [verdict :as verdict]]
            [jepsen.queen.workload [queue :as queue]
                                   [retention :as retention]
                                   [streams :as streams]
                                   [timers :as timers]])
  (:import (java.io File)))

(def push-ops
  "One acknowledged push."
  [{:process 0, :type :invoke, :f :enqueue, :value 1, :time 0}
   {:process 0, :type :ok, :f :enqueue, :value 1, :time 10, :partition 0, :offset 0}])

(def one-push
  "A history with one push, and nothing after it."
  (h/history push-ops))

(defn- answers
  "A checker that answers r."
  [r]
  (reify checker/Checker (check [_ _ _ _] r)))

(defn- ends-in
  "A checker that throws t."
  [t]
  (reify checker/Checker (check [_ _ _ _] (throw t))))

;; mv-home-dlq-move, 2026-12-23: the workload's checker answered {:valid? nil},
;; jepsen.checker/compose threw on it, and that exception was the result of the
;; test: no answer of the 13 checkers was kept.
(deftest a-checker-without-a-verdict-leaves-the-others-answers-alone
  (let [check (fn [checkers] (checker/check (verdict/compose checkers) {} one-push {}))]
    (testing "a map without a verdict"
      (let [r (check {:workload (answers {:valid? nil, :pushed 3})
                      :stats    (answers {:valid? true, :count 7})})]
        (is (= :unknown (:valid? r)))
        (is (= {:valid? true, :count 7} (:stats r)))
        (is (= :unknown (get-in r [:workload :valid?])))
        (is (= 3 (get-in r [:workload :pushed])))
        (is (string? (get-in r [:workload :no-verdict])))))
    (testing "no map at all"
      (let [r (check {:silent (answers nil), :listing (answers [1 2])})]
        (is (= :unknown (:valid? r)))
        (is (= :unknown (get-in r [:silent :valid?])))
        (is (= :unknown (get-in r [:listing :valid?])))
        (is (= [1 2] (get-in r [:listing :answer])))))
    (testing "what another checker found still decides"
      (let [r (check {:workload (answers {:pushed 3})
                      :owner    (answers {:valid? false, :wrong-owner [1]})})]
        (is (false? (:valid? r)))
        (is (= [1] (get-in r [:owner :wrong-owner])))))
    (testing "an Error, which jepsen.checker/check-safe lets through"
      (let [r (check {:workload (ends-in (StackOverflowError.))
                      :owner    (answers {:valid? false, :wrong-owner [1]})})]
        (is (false? (:valid? r)))
        (is (= [1] (get-in r [:owner :wrong-owner])))
        (is (= :unknown (get-in r [:workload :valid?])))
        (is (some? (get-in r [:workload :error])))))
    (testing "verdicts are left as they are"
      (is (= {:valid? false, :a {:valid? true}, :b {:valid? :unknown, :error "x"}, :c {:valid? false}}
             (check {:a (answers {:valid? true})
                     :b (answers {:valid? :unknown, :error "x"})
                     :c (answers {:valid? false})}))))))

;; A composition made with jepsen.checker/compose itself still throws on a
;; checker without a verdict.
(deftest every-composition-goes-through-the-guard
  (let [dir (.getParentFile ^File (io/file (io/resource "jepsen/queen/verdict.clj")))]
    (doseq [^File f (file-seq dir)
            :when (and (str/ends-with? (.getName f) ".clj")
                       (not= "verdict.clj" (.getName f)))]
      (is (not (str/includes? (slurp f) "(checker/compose"))
          (str f " composes its checkers without jepsen.queen.verdict")))))

;; Until 2026-12-23 each of these answered nil: an `and` whose first form was
;; the seq of what was read.
(deftest a-history-without-a-read-is-unknown
  (testing "retention: no node was asked for its watermarks"
    (is (= :unknown (:valid? (checker/check (retention/retention-checker) {} one-push {})))))
  (testing "timers: no timer was made, no message came"
    (is (= :unknown (:valid? (checker/check (timers/timers-checker) {} one-push {})))))
  (testing "streams: the sink was not read, so the push is not lost"
    (is (= :unknown (:valid? (checker/check (streams/streams-checker) {} one-push {}))))))

;; Until 2026-12-23 `every? :valid?` took :unknown, the verdict on a check that
;; broke off, for valid.
(deftest a-group-whose-check-broke-off-is-not-valid
  (with-redefs [queue/queue-checker (constantly (ends-in (ex-info "broke off" {})))]
    (let [r (checker/check (queue/per-group-checker) {:w2-groups 2}
                           (h/history (into push-ops
                                            (mapcat (fn [p g]
                                                      [{:process p, :type :invoke, :f :dequeue
                                                        :value nil, :time (* 100 p), :group g}
                                                       {:process p, :type :ok, :f :dequeue
                                                        :value [1], :time (+ 10 (* 100 p)), :group g
                                                        :msgs [{:v 1, :offset 0, :ack :acked}]}])
                                                    [1 2] ["g1" "g2"])))
                           {})]
      (is (= :unknown (:valid? r)) (pr-str r))
      (is (true? (get-in r [:groups "g1" :total-queue :valid?]))))))

(defn- never-empty
  "Completes the ops of a simulated test whose queue never gets empty: a pop
  takes a second and gets a message, a sleep takes its time, any other op
  10 ns."
  [_ctx op]
  (cond (= :sleep (:type op)) (update op :time + (long (* 1e9 (:value op))))
        (= :dequeue (:f op))  (-> op
                                  (assoc :type :ok, :msgs [{:v 1}])
                                  (update :time + 1000000000))
        :else                 (-> op
                                  (assoc :type :ok)
                                  (update :time + gt/perfect-latency))))

;; mv-home-dlq-move, 2026-12-23: the drain and the reads after it had one
;; --final-time-limit together. The drain had no end, and nothing was read.
(deftest the-final-reads-run-although-the-drain-has-no-end
  (doseq [[w f] {:dlq :read-dlq, :dlqops :read-dlq, :retention :watermarks}]
    (testing w
      (let [ops (gt/simulate
                  (core/phases {:rate 10, :time-limit 5, :recovery-time 10, :final-time-limit 30}
                               ((get core/workloads w) {})
                               {:final-generator {:type :info, :f :heal}})
                  never-empty)]
        (is (some #(= f (:f %)) ops))))))
