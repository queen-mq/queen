#!/usr/bin/env python3
"""readme_svg.py: redraws assets/bench-queen-e2e-{light,dark}.svg in place from results/results.jsonl.

The p99 from push to read at 3M msg/s of 256-byte messages and at 1M msg/s of 1 KB messages, deduplication on, from 10 to
10 million partitions (the median of the three 10-second windows in seconds 30 to 60). The axes of the picture stay as they
are (0 to 90 ms); its y mapping is y = 284 - v * (284 - 61.78) / 80."""
import json
import os
import re

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
PARTS = (10, 100, 1000, 10_000, 100_000, 1_000_000, 10_000_000)
Y0, KY = 284.0, (284 - 61.7777777777778) / 80

rows = {}
for line in open(os.path.join(HERE, "results", "results.jsonl")):
    row = json.loads(line)
    rows[row["name"]] = row
s3 = [round(rows[f"d3600-3m-p{p}-r3000000"]["e99"]) for p in PARTS]
s1 = [round(rows[f"d3600-1kb-p{p}-r1000000"]["e99"]) for p in PARTS]
alt = ("QueenMQ 3.0 end-to-end p99 against the partition count from 10 to 10,000,000 on three GCP nodes with local NVMe: "
       "at 3,000,000 msg/s of 256-byte messages " + ", ".join(map(str, s3[:-1])) + f" and {s3[-1]} ms; at 1,000,000 msg/s "
       "of 1 KB messages " + ", ".join(map(str, s1[:-1])) + f" and {s1[-1]} ms.")

for theme in ("light", "dark"):
    path = os.path.join(REPO, "assets", f"bench-queen-e2e-{theme}.svg")
    svg = open(path).read()
    xs = [float(x) for x in re.findall(r'<text x="([0-9.]+)" y="301"', svg)]
    assert len(xs) == 7, xs
    lines = [[Y0 - v * KY for v in s] for s in (s3, s1)]
    paths = iter(lines)
    svg, n = re.subn(r'<path d="[^"]*"', lambda m: '<path d="' + " ".join(
        ("M" if i == 0 else "L") + f" {x:.1f} {y:.1f}" for i, (x, y) in enumerate(zip(xs, next(paths)))) + '"', svg)
    assert n == 2, n
    ys = iter(lines[0] + lines[1])
    svg, n = re.subn(r'(<circle cx="[^"]*" cy=")[^"]*"', lambda m: f'{m.group(1)}{next(ys):.1f}"', svg)
    assert n == 14, n
    a, b = lines[0][-1] + 4, lines[1][-1] + 4  # the two end labels, at least 13 px apart
    if abs(a - b) < 13:
        mid = (a + b) / 2
        a, b = (mid - 6.5, mid + 6.5) if a <= b else (mid + 6.5, mid - 6.5)
    for label, y in (("3M msg/s, 256 B", a), ("1M msg/s, 1 KB", b)):
        svg, n = re.subn(r'(<text x="703\.48" y=")[0-9.]+("[^>]*>' + re.escape(label) + "</text>)",
                         lambda m: f"{m.group(1)}{y:.1f}{m.group(2)}", svg)
        assert n == 1, label
    svg = re.sub(r'aria-label="[^"]*"', f'aria-label="{alt}"', svg, count=1)
    open(path, "w").write(svg)
print(s3, s1)
