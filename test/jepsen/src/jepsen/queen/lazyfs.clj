(ns jepsen.queen.lazyfs
  "lazyfs on Ubuntu 24.04. jepsen.lazyfs/install! wants libfuse3-4 (a Debian 13
  package); noble ships fuse3 3.14 with libfuse3-3, which libfuse3-dev pulls
  in. So this installs and builds lazyfs itself, once per node, and reuses
  jepsen.lazyfs for the lazyfs map, mount! and the fifo commands.

  A power loss here is: the process is already dead (kill -9), then lazyfs
  forgets every write not yet fsynced. Before the forget it logs the cache
  usage and which files hold un-fsynced bytes, so a run can show the fault had
  teeth (a FULL cache writes straight through and makes it toothless)."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [control :as c]
                    [lazyfs :as lazyfs]
                    [util :as util :refer [meh]]]
            [jepsen.control.util :as cu]
            [jepsen.os.debian :as debian]))

(def built-marker
  (str lazyfs/dir "/.queen-built"))

(defn install!
  "Installs and builds lazyfs `lazyfs/commit` on the bound node, unless this
  commit is already built there."
  []
  (c/su
    (let [built (try (str/trim (c/exec :cat built-marker))
                     (catch Exception _ nil))]
      (when-not (and (= built lazyfs/commit) (cu/exists? lazyfs/bin))
        (info "Installing lazyfs" lazyfs/commit)
        (debian/install [:g++ :cmake :libfuse3-dev :fuse3 :git])
        (when-not (cu/exists? lazyfs/dir)
          (c/exec :mkdir :-p (str/replace lazyfs/dir #"/[^/]+$" ""))
          (c/exec :git :clone :-q lazyfs/repo-url lazyfs/dir))
        (c/cd lazyfs/dir
              (c/exec :git :fetch :-q)
              (c/exec :git :checkout :-q lazyfs/commit)
              (c/exec :git :clean :-fxq)
              (c/cd "libs/libpcache" (c/exec "./build.sh"))
              (c/cd "lazyfs" (c/exec "./build.sh")))
        (c/exec :echo lazyfs/commit :> built-marker)))
    (c/exec :sed :-i "/\\s*user_allow_other/s/^#//g" "/etc/fuse.conf")))

(defn lazyfs-map
  "The lazyfs map for Queen's data directory."
  [test dir]
  (lazyfs/lazyfs {:dir dir, :cache-size (:lazyfs-cache test "1GB")}))

(defn mounted?
  "Does the bound node's lazyfs answer? Not when nothing is mounted there, and
  not when its process has died: that mount is still there, and every access to
  it says `Transport endpoint is not connected`. A command that could not run
  is an exception, not a no: a no ends the broker (db/start-node!)."
  [lfs]
  (= "yes" (str/trim (c/su (c/exec :bash :-c (str "mountpoint -q " (:dir lfs)
                                                  " && echo yes || echo no"))))))

(defn mount!
  [lfs]
  (lazyfs/mount! lfs))

(defn- earlier-log
  "Where the logs of the lazyfs processes that died are kept."
  [lfs]
  (str (:log-file lfs) ".earlier"))

(defn mount-again!
  "Gives the bound node its data directory back after the lazyfs process died.
  What was not fsynced went with the process: for the broker, which must be
  dead already, one more power loss.

  lazyfs crashed in one of the 96 tests that campaign 16 had run with it
  (rw-w2-lz-kill, 2026-12-25: a segfault on a null lock). A kill then took the
  dead mount for no lazyfs at all, 9 starts ended on it, and the node was out
  for the rest of the test."
  [lfs]
  (warn "lazyfs has died under" (:dir lfs) "and is mounted again")
  (c/su
    ; Never two of them over one directory.
    (meh (c/exec :pkill :-9 :-x :lazyfs))
    (meh (c/exec :fusermount :-uz (:dir lfs)))
    ; The next process empties the log.
    (meh (c/exec :cat (:log-file lfs) :>> (earlier-log lfs))))
  (mount! lfs)
  {:lazyfs-died true})

(defn whole-log!
  "Writes all that lazyfs logged on the bound node in this test to one file,
  the processes that died first, and returns its path."
  [lfs]
  (let [whole (str (:log-file lfs) ".whole")]
    (c/su (c/exec :bash :-c (str "cat " (earlier-log lfs) " " (:log-file lfs)
                                 " 2>/dev/null > " whole "; true")))
    whole))

(def mount-line
  "What every lazyfs process logs once: all but the first of a test were
  mounted because the one before had died."
  #"running LazyFS")

(defn umount!
  "Unmounts lazyfs, if there is one, and removes its directories. It does not
  ask `mounted?` first: when the lazyfs process has died its mount is still
  there, `mountpoint` says no, and `rm -rf` cannot remove the directory. Every
  later test on that node then failed in its setup (36 in a row, 2026-12-22)."
  [lfs]
  (c/su
    (meh (c/exec :fusermount :-uz (:dir lfs)))
    (c/exec :rm :-rf (:lazyfs-dir lfs))))

(defn- log-count
  [lfs pattern]
  (try (parse-long (str/trim (c/su (c/exec :grep :-c pattern (:log-file lfs)))))
       (catch Exception _ 0)))

(defn- log-since-last
  "The lazyfs log from the last line matching pattern to its end."
  [lfs pattern]
  (try (str/split-lines
         (c/su (c/exec :awk (str "/" pattern "/{n=NR} {l[NR]=$0} "
                                 "END{if (n) for(i=n;i<=NR;i++) print l[i]}")
                       (:log-file lfs))))
       (catch Exception _ [])))

(defn power-loss!
  "Forgets the un-fsynced writes of the bound node's lazyfs, and waits until
  lazyfs says the cache is cleared. Call it with the process already dead.
  Returns what it logged: the cache usage, the un-fsynced byte total and the
  files that held un-fsynced bytes."
  [lfs]
  (let [cleared  (log-count lfs "cache is cleared")
        reported (log-count lfs "report generated")]
    (lazyfs/fifo! lfs "lazyfs::display-cache-usage")
    (lazyfs/fifo! lfs "lazyfs::unsynced-data-report")
    (util/await-fn (fn [] (or (< reported (log-count lfs "report generated"))
                              (throw (ex-info "no report yet" {}))))
                   {:timeout 10000, :retry-interval 100, :log-interval 5000
                    :log-message "waiting for the lazyfs unsynced report"})
    (let [lines (log-since-last lfs "cache usage")
          usage (some->> lines
                         (some #(re-find #"cache usage .* is ([0-9.]+)%" %))
                         second
                         parse-double)
          ; lazyfs prints a running total after each inode: the last one is
          ; the report's total.
          total (some->> lines
                         (keep #(re-find #"un-fsynced: (\d+) bytes" %))
                         last
                         second
                         parse-long)
          files (->> lines
                     (keep #(second (re-find #"=> file: '([^']+)'" %)))
                     distinct
                     vec)]
      (lazyfs/fifo! lfs "lazyfs::clear-cache")
      (util/await-fn (fn [] (or (< cleared (log-count lfs "cache is cleared"))
                                (throw (ex-info "not cleared yet" {}))))
                     {:timeout 10000, :retry-interval 100, :log-interval 5000
                      :log-message "waiting for lazyfs to clear its cache"})
      {:cache-usage-pct usage
       :unsynced-bytes  (or total 0)
       :unsynced-files  files})))

(defn usage!
  "Logs and returns the bound node's lazyfs cache usage (percent of pages)."
  [lfs]
  (let [n (log-count lfs "cache usage")]
    (lazyfs/fifo! lfs "lazyfs::display-cache-usage")
    (util/await-fn (fn [] (or (< n (log-count lfs "cache usage"))
                              (throw (ex-info "no usage yet" {}))))
                   {:timeout 10000, :retry-interval 100, :log-interval 5000
                    :log-message "waiting for the lazyfs cache usage"})
    (some->> (log-since-last lfs "cache usage")
             (some #(re-find #"cache usage .* is ([0-9.]+)%" %))
             second
             parse-double)))
