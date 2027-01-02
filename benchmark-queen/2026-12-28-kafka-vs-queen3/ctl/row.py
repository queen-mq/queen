#!/usr/bin/env python3
"""row.py <queen|kafka> <offered msg/s> <run dir> [name]: one line and one JSON row (results.jsonl beside ctl/) for a point.
Latency = the docs statistic: e2e p50/p99 of the slowest load process in each 10 s window of seconds 30-60 of the
load, the median of those three windows (the worst of them after it). Carried = 99.5% pushed and 99% of that consumed
in those windows, nothing shed and no error in the whole run. Cores = the three brokers' processes, seconds 30-60."""
import glob, json, os, statistics, subprocess, sys
sysname, rate, d = sys.argv[1], int(sys.argv[2]), sys.argv[3].rstrip("/")
name = sys.argv[4] if len(sys.argv) > 4 else "/".join(d.split("/")[-2:])
files = glob.glob(d + "/q*.json") if sysname == "queen" else glob.glob(d + "/loaders/l*/p*.json")
js = [json.load(open(f)) for f in sorted(files)]
row = dict(system=sysname, name=name, rate=rate, procs=len(js))
if len(js) != 9:
    print(f"{name}: only {len(js)} of 9 load processes reported"); sys.exit(1)
per = [[w for w in j["windows"] if w["offered_per_s"] > 0][-4:-1] for j in js]
mx = lambda k: [max(p[i][k] for p in per) for i in range(3)]
row["e50"], row["e99"] = statistics.median(mx("e2e_p50_ms")), statistics.median(mx("e2e_p99_ms"))
row["e99_worst"] = max(mx("e2e_p99_ms")); row["win_e99"] = [round(x, 1) for x in mx("e2e_p99_ms")]
row["push50"], row["push99"] = statistics.median(mx("p50_ms")), statistics.median(mx("p99_ms"))
s = lambda k: sum(w[k] for p in per for w in p) / 3
row["pushed"], row["consumed"] = round(s("achieved_per_s")), round(s("popped_per_s"))
row["shed"] = sum(j["msgs"]["shed"] for j in js)
row["errors"] = sum(j["msgs"]["errors"] + j.get("pop_errors", 0) + j.get("ack_errors", 0) for j in js)
row["carried"] = row["shed"] == 0 and row["errors"] == 0 and row["pushed"] >= .995 * (rate // 9 * 9) and row["consumed"] >= .99 * row["pushed"]
t0 = js[0]["start_ms"] / 1000
cores, mem, disk = [], [], []
for n in (1, 2, 3):
    f = f"{d}/sample-n{n}.log" if sysname == "queen" else f"{d}/samples/b{n}.txt"
    rs = []
    for l in (open(f) if os.path.exists(f) else []):
        r = dict(x.split("=", 1) for x in l.split() if "=" in x)
        if sysname == "kafka" and l[:1].isdigit(): r["t"] = l.split()[0]
        rs.append(r)
    rs = [r for r in rs if ("ticks" in r or "kafka_ticks" in r or "queen_ticks" in r) and t0 + 30 - 3 <= float(r.get("t", r.get("ts", 0))) <= t0 + 60 + 3]
    if len(rs) > 1:
        k = "ticks" if sysname == "queen" else ("queen_ticks" if name.startswith("facade") else "kafka_ticks"); T = lambda r: float(r.get("t", r.get("ts", 0)))
        cores.append(round((int(rs[-1][k]) - int(rs[0][k])) / 100 / (T(rs[-1]) - T(rs[0])), 1))
        mem.append(round(max(int(r.get("rss_kb", r.get("kafka_rss_kb", r.get("queen_rss_kb", 0)))) for r in rs) / 1e6, 1))
        w = "disk_wsect" if sysname == "kafka" else None
        if w and w in rs[0]: disk.append(round((int(rs[-1][w]) - int(rs[0][w])) * 512 / (T(rs[-1]) - T(rs[0])) / 1e6))
    if sysname == "queen" and os.path.exists(f"{d}/net-n{n}.log"):
        ns = [dict(x.split("=", 1) for x in l.split() if "=" in x) for l in open(f"{d}/net-n{n}.log")]
        ns = [r for r in ns if "wsec" in r and t0 + 30 <= float(r["t"]) <= t0 + 60]
        if len(ns) > 1: disk.append(round((int(ns[-1]["wsec"]) - int(ns[0]["wsec"])) * 512 / (float(ns[-1]["t"]) - float(ns[0]["t"])) / 1e6))
row.update(cores=cores, cores_total=round(sum(cores), 1), rss_gb=mem, disk_mb_s=disk)
out = os.environ.get("RESULTS", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results.jsonl"))
if out != "-":
    with open(out, "a") as f: f.write(json.dumps(row) + "\n")
print(f"{name:34} {'OK ' if row['carried'] else 'NOT CARRIED'} pushed {row['pushed']:,} consumed {row['consumed']:,} shed {row['shed']:,} err {row['errors']} | "
      f"e2e {row['e50']:.1f}/{row['e99']:.1f} ({row['e99_worst']:.0f}) push {row['push50']:.1f}/{row['push99']:.1f} | cores {row['cores_total']} {cores} | RSS GB {mem} | disk MB/s {disk}")
