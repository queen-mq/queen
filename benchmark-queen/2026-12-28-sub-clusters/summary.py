#!/usr/bin/env python3
"""One run of the load generator (qload), many processes, into two CSV files.

  summary.py <run folder> <out prefix>

The run folder has one folder per sub-cluster (sc0, sc1, ...), each with one JSON per load process,
and `first/` for the processes of a load that was restarted. Writes:

  <prefix>-sub-clusters.csv   one row per sub-cluster: messages and latencies of the whole run
  <prefix>-minutes.csv        one row per minute: messages a second offered and pushed, all sub-clusters

Latencies are read from the processes' histograms added together (microseconds; below 1024 one
bucket each, then 64 buckets an octave; the upper edge of the bucket is reported).
"""
import collections, csv, glob, json, os, re, sys


def edge_ms(i):
    if i < 1024:
        return i / 1000
    o, s = divmod(i - 1024, 64)
    return 2 ** (10 + o) * (1 + (s + 1) / 64) / 1000


def pct(hist, q):
    n = sum(hist.values())
    if not n:
        return ""
    need, seen = q * n, 0
    for i in sorted(hist):
        seen += hist[i]
        if seen >= need:
            return round(edge_ms(i), 1)


def main(run, prefix):
    rows, minutes = [], collections.defaultdict(lambda: [0.0, 0.0])
    t0 = None
    files = {}
    for f in glob.glob(f"{run}/sc*/qns*.json") + glob.glob(f"{run}/sc*/first/qns*.json"):
        files.setdefault(int(re.search(r"/sc(\d+)/", f)[1]), []).append(f)
    for sc in sorted(files):
        c, push, e2e = collections.Counter(), collections.Counter(), collections.Counter()
        for f in files[sc]:
            o = json.load(open(f))
            c["pushed"] += o["pushed"]
            c["read"] += o["popped"]
            c["acked"] += o["acked"]
            c["dropped"] += o["msgs"]["shed"]
            c["push_failed"] += o["units"]["errors"]
            c["read_failed"] += o["pop_errors"]
            c["files"] += 1
            for k, v in o["hist_produce_us"].items():
                push[int(k)] += v
            for k, v in o["hist_e2e_us"].items():
                e2e[int(k)] += v
            for w in o["windows"]:
                m = w["end_ms"] // 60000
                minutes[m][0] += w["offered_per_s"] * w["secs"]
                minutes[m][1] += w["achieved_per_s"] * w["secs"]
        rows.append([sc, c["files"], c["pushed"], c["read"], c["acked"], c["dropped"], c["push_failed"], c["read_failed"],
                     pct(push, .5), pct(push, .99), pct(e2e, .5), pct(e2e, .99)])
    with open(prefix + "-sub-clusters.csv", "w", newline="") as h:
        w = csv.writer(h)
        w.writerow("sub_cluster load_processes messages_pushed messages_read messages_acked messages_not_sent pushes_failed reads_failed "
                   "push_p50_ms push_p99_ms push_to_read_p50_ms push_to_read_p99_ms".split())
        w.writerows(rows)
    first = min(minutes)
    with open(prefix + "-minutes.csv", "w", newline="") as h:
        w = csv.writer(h)
        w.writerow(["minute", "offered_msgs_per_s", "pushed_msgs_per_s"])
        for m in sorted(minutes):
            w.writerow([m - first, round(minutes[m][0] / 60), round(minutes[m][1] / 60)])
    t = [sum(r[i] for r in rows) for i in range(2, 8)]
    print(os.path.basename(prefix), "| sub-clusters", len(rows), "| pushed", f"{t[0]:,}", "read", f"{t[1]:,}", "acked", f"{t[2]:,}", "not sent", f"{t[3]:,}", "push failed", t[4], "read failed", t[5])


main(*sys.argv[1:3])
