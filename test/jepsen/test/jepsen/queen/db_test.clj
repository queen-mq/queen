(ns jepsen.queen.db-test
  "The scripts that start and kill a node (jepsen.queen.db/start-script and
  kill-script), run by bash with the run.sh loop of the nodes and a broker
  that is a shell script: a node never has two brokers. Run with `lein test`
  (no cluster)."
  (:require [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer :all]
            [jepsen.queen.db :as qdb])
  (:import (java.io File)
           (java.nio.file Files)
           (java.nio.file.attribute FileAttribute)))

(defn- lines
  "The lines of a file; none while it is not there."
  [path]
  (if (.exists (File. ^String path))
    (vec (remove str/blank? (str/split-lines (slurp path))))
    []))

(defn- await-true
  "Waits until (f) is true, 30 s at most."
  [what f]
  (let [end (+ (System/currentTimeMillis) 30000)]
    (loop []
      (cond (f)                                true
            (< end (System/currentTimeMillis)) (throw (ex-info (str "not within 30 s: " what) {}))
            :else                              (do (Thread/sleep 20) (recur))))))

(defn- node!
  "A node in a folder of its own.

  Its broker writes `up` to `lives`, runs until the test writes to the pipe
  `die`, and writes `gone`. It waits on a pipe, not in a loop over sleep: for
  a moment each sleep would be a second process with the broker's name. With
  :faults it kills itself at a crash point instead, until run.sh takes the
  point away.

  Between its two brokers run.sh marks the fired point with `touch`. Here that
  waits for a `go` file, so a test can look at the node while it has a run.sh
  and no broker. Every pgrep leaves a line in `looks`: a test sees that a
  script looks again instead of going on. With :no-pkill a pkill does
  nothing, as on a process that does not die."
  [{:keys [faults no-pkill wait-s]}]
  (let [d    (str (Files/createTempDirectory "node" (make-array FileAttribute 0)))
        p    #(str d "/" %)
        path (System/getenv "PATH")
        put! (fn [file & text]
               (spit (p file) (apply str text))
               (.setExecutable (File. ^String (p file)) true))
        real (str "export PATH='" path "'\n")]
    (.mkdirs (File. ^String (p "tools")))
    (shell/sh "mkfifo" (p "die"))
    (put! "queen"
          "#!/usr/bin/env bash\n"
          "echo up >> " (p "lives") "\n"
          "if [ -n \"${QUEEN_TEST_FAULTS:-}\" ]; then\n"
          "  echo \"fault: crash point $QUEEN_TEST_FAULTS fired\"\n"
          "  kill -KILL $$\n"
          "fi\n"
          "read -r _ < " (p "die") "\n"
          "echo gone >> " (p "lives") "\n")
    (put! "run.sh"
          "#!/usr/bin/env bash\n"
          (when faults "export QUEEN_TEST_FAULTS=move.apply_frozen\n")
          (qdb/wrapper-loop {:bin (p "queen"), :log (p "out.log")
                             :fired (p "s3-crash-fired")
                             :fault-fired (p "test-faults-fired")
                             :pid (p "broker.pid"), :wrapper-pid (p "wrapper.pid")}))
    (put! "tools/touch"
          "#!/usr/bin/env bash\n"
          "while [ ! -e " (p "go") " ]; do sleep 0.05; done\n"
          real "exec touch \"$@\"\n")
    (put! "tools/pgrep"
          "#!/usr/bin/env bash\n"
          "echo look >> " (p "looks") "\n"
          real "exec pgrep \"$@\"\n")
    (when no-pkill
      (put! "tools/pkill" "#!/usr/bin/env bash\nexit 0\n"))
    ; macOS has no setsid.
    (when-not (zero? (:exit (shell/sh "bash" "-c" "command -v setsid")))
      (put! "tools/setsid" "#!/usr/bin/perl\nuse POSIX;\nPOSIX::setsid();\nexec @ARGV;\n"))
    {:dir     d
     :env     (assoc (into {} (System/getenv)) "PATH" (str (p "tools") ":" path))
     :process {:run-sh (p "run.sh"), :log (p "out.log")
               ; The broker is a script: its process name is bash's on macOS.
               :broker (str "-f 'bash " (p "queen") "$'")
               :wait-s (or wait-s 30)}}))

(defn- with-node
  "Calls (f node), and leaves no process of the node behind."
  [opts f]
  (let [n (node! opts)]
    (try (f n)
         (finally (shell/sh "pkill" "-9" "-f" (:dir n))))))

(defn- in-node
  [n file]
  (str (:dir n) "/" file))

(defn- bash!
  "Runs `script` the way the nodes run it, and returns what it printed."
  [n script]
  (let [r (shell/sh "bash" "-c" script :env (:env n))]
    (when-not (zero? (:exit r))
      (throw (ex-info "the script failed" r)))
    (:out r)))

(defn- start! [n] (qdb/script-answer "n1" (bash! n (qdb/start-script (:process n)))))
(defn- kill!  [n] (qdb/script-answer "n1" (bash! n (qdb/kill-script (:process n)))))

(defn- alive
  "How many of the node's run.sh's and brokers live."
  [n]
  (count (remove str/blank?
                 (str/split-lines
                   (:out (shell/sh "pgrep" "-f" (str "bash " (:dir n) "/(run.sh|queen)$")))))))

(defn- lives [n] (lines (in-node n "lives")))
(defn- looks [n] (count (lines (in-node n "looks"))))

(defn- await-gap
  "Waits until the broker died at its crash point: run.sh is alive, and held
  before it starts the next one."
  [n]
  (await-true "run.sh saw its broker die"
              #(some (partial re-find #"queen exited rc=137") (lines (in-node n "out.log")))))

(defn- await-next-looks
  "Waits until a script that has begun looks a second time: it waits."
  [n before]
  (await-true "the script looks again" #(<= (+ before 4) (looks n))))

(deftest a-node-is-started-once-and-killed-whole
  (with-node {}
    (fn [n]
      (is (= :started (start! n)))
      (await-true "the broker is up" #(= ["up"] (lives n)))
      (is (= :already-running (start! n)))
      (is (= :killed (kill! n)))
      (is (zero? (alive n)))
      (is (= ["up"] (lives n)) "one broker, killed: it did not end by itself")
      (is (= :killed (kill! n)) "with nothing to kill"))))

(deftest a-start-between-two-brokers-of-run-sh-starts-no-second-one
  ; Campaign 15, mv-timers-lz-crash-r3, node n5, 2026-12-23: the broker killed
  ; itself at move.apply_frozen, and the nemesis's start looked for a broker in
  ; the 15 ms before run.sh started it again. It found none and started a
  ; second run.sh: two brokers in one data directory, until the second one met
  ; the first one's port.
  (with-node {:faults true}
    (fn [n]
      (is (= :started (start! n)))
      (await-gap n)
      (let [before (looks n)
            start  (future (start! n))]
        (await-next-looks n before)
        (is (not (realized? start)) "the start waits for run.sh")
        (spit (in-node n "go") "")
        (is (= :already-running (deref start 30000 :no-answer)))
        (await-true "run.sh's next broker is up" #(< 1 (count (lives n))))
        (is (= ["up" "up"] (lives n)) "the one that crashed, and run.sh's own next one")
        (is (= 2 (alive n)) "one run.sh, one broker")
        (is (= :killed (kill! n)))
        (is (zero? (alive n)))))))

(deftest a-kill-between-two-brokers-of-run-sh-ends-it-too
  ; run.sh has no broker at this moment. Left alive, it would start one after
  ; the kill said that the node is dead.
  (with-node {:faults true}
    (fn [n]
      (start! n)
      (await-gap n)
      (is (= :killed (kill! n)))
      (spit (in-node n "go") "")
      (is (zero? (alive n)) "nothing is left that could start a broker")
      (is (= ["up"] (lives n))))))

(defn- orphan!
  "Starts the node and kills its run.sh alone: what is left is a broker that
  takes its time to end."
  [n]
  (start! n)
  (await-true "the broker is up" #(= ["up"] (lives n)))
  (bash! n (str "kill -9 $(cat " (in-node n "wrapper.pid") ")"))
  (await-true "run.sh is gone" #(= 1 (alive n))))

(deftest a-start-waits-until-a-dying-broker-is-gone
  ; A start that found it still there said :already-running, and the node was
  ; down a moment later.
  (with-node {}
    (fn [n]
      (orphan! n)
      (let [before (looks n)
            start  (future (start! n))]
        (await-next-looks n before)
        (is (not (realized? start)) "the start waits for the end of the old broker")
        (spit (in-node n "die") "\n")
        (is (= :started (deref start 30000 :no-answer)))
        (await-true "the next broker is up" #(= 3 (count (lives n))))
        (is (= ["up" "gone" "up"] (lives n)) "the next one after the end of the old one")))))

(deftest a-start-or-a-kill-that-waited-too-long-says-what-is-there
  ; A kill that gave up after 5 s went on without a word: with --lazyfs into
  ; the power loss, under a broker that still ran.
  (with-node {:wait-s 1, :no-pkill true}
    (fn [n]
      (orphan! n)
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"(?s)^n1: a broker whose run\.sh is gone is still there.*/queen"
                            (start! n)))
      (is (= ["up"] (lives n)) "no second one")
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"(?s)^n1: still there 1 s after kill -9.*/queen"
                            (kill! n))))))

(deftest a-run-sh-without-a-broker-is-not-started-over
  (with-node {:faults true, :wait-s 1}
    (fn [n]
      (start! n)
      (await-gap n)
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                            #"(?s)^n1: run\.sh lives and has had no broker for 1 s.*/run\.sh"
                            (start! n)))
      (is (= ["up"] (lives n))))))
