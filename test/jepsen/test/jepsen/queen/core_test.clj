(ns jepsen.queen.core-test
  "When a test's final polls start, and what a lazyfs that died leaves for the
  checkers. No cluster."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer :all]
            [jepsen [checker :as checker]
                    [generator :as gen]
                    [store :as store]]
            [jepsen.generator.test :as gt]
            [jepsen.queen [core :as core]
                          [http :as qh]]))

(defn polls-after
  "Seconds from the last op of the main phase to the first final poll, in a
  simulated test of a workload with these keys: a sleep takes its time, every
  other op 10 ns."
  [workload]
  (let [ops (gt/simulate
              (core/phases {:rate 10, :time-limit 5, :recovery-time 10, :final-time-limit 120}
                           (merge {:generator       (repeat {:f :push})
                                   :final-generator (gen/each-thread (gen/once {:f :poll}))}
                                  workload)
                           {:final-generator {:type :info, :f :heal}})
              (fn [_ctx op]
                (if (= :sleep (:type op))
                  (update op :time + (long (* 1e9 (:value op))))
                  (-> op (assoc :type :ok) (update :time + gt/perfect-latency)))))
        at  (fn [f] (->> ops (filter #(= f (:f %))) (map :time)))]
    (/ (- (reduce min (at :poll)) (reduce max (at :push))) 1e9)))

(deftest the-final-polls-wait-until-nothing-can-still-commit
  (testing "a workload that needs a quiet cluster"
    (is (<= qh/settle-s (polls-after {:settle-s qh/settle-s}))))
  (testing "one that does not waits the recovery time only"
    (is (< 9.9 (polls-after {}) 11))))

(deftest every-workload-that-compares-the-nodes-settles-first
  (doseq [w [:txnelle :txnmix :reading :link :feedstream :streams :dlq]]
    (testing w
      (is (= qh/settle-s (:settle-s ((get core/workloads w) {}))))))
  (testing "pipeline, whose drain finds nothing in a partition that a step of several groups holds"
    (is (= qh/settle-s (:settle-s ((:pipeline core/workloads) {:namespace-groups 2}))))
    (is (= qh/settle-s (:settle-s ((:pipeline core/workloads) {:sub-clusters [3 3]}))))
    (is (< 9.9 (polls-after (dissoc ((:pipeline core/workloads) {}) :generator :final-generator)) 11)))
  (testing "failover, whose logs may end earlier on one node, but not its counters"
    (is (= qh/settle-s (:settle-s ((:failover core/workloads) {:w12-kv true}))))
    (is (nil? (:settle-s ((:failover core/workloads) {}))))))

(deftest a-node-that-lost-its-lazyfs-may-stop-and-the-result-says-why
  ; Campaign 16, rw-w2-lz-kill, 2026-12-25: lazyfs crashed on n3. The broker
  ; stopped on its dead disk, and that stop was reported as a panic. The lines
  ; are n3's, as logged.
  (let [d       (str (java.nio.file.Files/createTempDirectory
                       "queen-dead-lazyfs" (make-array java.nio.file.attribute.FileAttribute 0)))
        test    {:name "t", :start-time "s", :nodes ["n1" "n3"], :faults #{:kill}, :lazyfs true}
        write!  (fn [node file & lines]
                  (let [f (io/file d "t" "s" node file)]
                    (io/make-parents f)
                    (spit f (str (str/join "\n" lines) "\n"))))
        check   (fn [checker test]
                  (with-redefs [store/base-dir d]
                    (checker/check checker test [] {})))
        panics  #(check (core/panic-checker) %)
        deaths  #(let [r (check (core/lazyfs-checker) test)]
                   [(:valid? r) (get-in r [:nodes "n1" :deaths]) (get-in r [:nodes "n3" :deaths])])
        mount   "[2026-12-25 13:50:04.428] [global] [info] [lazyfs.fifo]: running LazyFS..."
        clear   "[2026-12-25 13:51:58.375] [global] [warning] [lazyfs.cmds]: cache is cleared."
        stop    (str "2026-12-25T13:52:30.200574276Z ERROR rsm: raft log writer poisoned; node stops "
                     "why=raft log write failed: Transport endpoint is not connected (os error 107)")
        aborted (str "2026-12-25T13:52:30.200574276Z ERROR rsm: raft log writer poisoned; node stops "
                     "why=raft log fsync failed: Software caused connection abort (os error 103)")]
    (doseq [n ["n1" "n3"]]
      (write! n "queen.log" "2026-12-25T13:50:20.000000Z  INFO rsm: leader elected")
      (write! n "lazyfs.log" mount clear))
    (is (= [true 0 0] (deaths)))
    (is (true? (:valid? (panics test))) "a clean log")

    (doseq [line [stop aborted]]
      (testing line
        (write! "n3" "queen.log" line)
        (testing "on a lazyfs that lived, the stop is a finding"
          (is (false? (:valid? (panics test)))))
        (testing "lazyfs died and was mounted again"
          (write! "n3" "lazyfs.log" mount clear mount)
          (is (= [true 0 1] (deaths)))
          (let [r (panics test)]
            (is (true? (:valid? r)))
            (is (= [{:node "n3", :line line}] (:excused r)) "it stays in the result"))
          (is (false? (:valid? (panics (dissoc test :lazyfs)))) "not in a test without --lazyfs"))
        (testing "the death of n3's excuses n3 only"
          (write! "n1" "queen.log" line)
          (is (= ["n1"] (map :node (:matches (panics test)))))
          (write! "n1" "queen.log" "2026-12-25T13:50:20.000000Z  INFO rsm: leader elected"))
        (write! "n3" "lazyfs.log" mount clear)))

    (testing "what else a node that lost its lazyfs logs stays a finding"
      (write! "n3" "lazyfs.log" mount clear mount)
      (doseq [line [(str "thread 'main' panicked at src/x.rs:1:1: " stop)
                    "2026-12-25T13:52:30.2Z ERROR panic: poisoned lock: aborting (shared state left mid-update)"
                    (str/replace stop #"Transport.*" "Input/output error (os error 5)")]]
        (write! "n3" "queen.log" line)
        (is (false? (:valid? (panics test))) line)))))
