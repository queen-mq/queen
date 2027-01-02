import { line } from "@/lib/figure-spec";

// The README's chart (assets/bench-queen-e2e-{light,dark}.svg), drawn by
// benchmark-queen/2026-12-28-kafka-vs-queen3/readme_svg.py on the same axes; not on a docs page. Deduplication on.
// Three GCP c4-standard-24-lssd brokers, 2026-12-28, 70 s a point: the median of the three 10-second windows in
// seconds 30 to 60, each window the slowest of nine load processes. Queen: pre-release build c62fbed09 of 3.0.
export default line({
  alt: "QueenMQ 3.0 end-to-end p99 against the partition count from 10 to 10,000,000 on three GCP nodes with local NVMe: at 3,000,000 msg/s of 256-byte messages 88, 29, 17, 23, 16, 18 and 20 ms; at 1,000,000 msg/s of 1 KB messages 40, 23, 20, 22, 18, 19 and 23 ms.",
  caption: "QueenMQ 3.0, e2e p99 by partition count at 3M msg/s of 256-byte messages and 1M msg/s of 1 KB messages.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "partitions in one queue", log: true, ticks: [10, 100, 1000, 10000, 100000, 1000000, 10000000], min: 7, max: 14000000 },
  y: { label: "p99 end-to-end latency", format: "ms", ticks: [0, 20, 40, 60, 80], min: 0, max: 90 },
  width: 820,
  height: 330,
  series: [
    { label: "3M msg/s, 256 B", tone: "s1", points: [[10, 88], [100, 29], [1000, 17], [10000, 23], [100000, 16], [1000000, 18], [10000000, 20]] },
    { label: "1M msg/s, 1 KB", points: [[10, 40], [100, 23], [1000, 20], [10000, 22], [100000, 18], [1000000, 19], [10000000, 23]] },
  ],
});
