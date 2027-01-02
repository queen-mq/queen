import { line } from "@/lib/figure-spec";

// benchmarks/transactions.mdx, "Against Kafka": delivered against offered, ten messages a transaction, 200 partitions,
// 2026-12-28. Hollow: behind.
export default line({
  alt: "Messages delivered per second against messages offered through the transaction pipeline, both on log scales. QueenMQ keeps up to 288,000 msg/s and delivers 260,700 of 576,000. Kafka keeps up to 36,000 and delivers 58,400 of 72,000.",
  caption: "Where a line leaves the diagonal, the system fell behind (hollow). Kafka kept up with 3,600 transactions a second, QueenMQ with 28,800.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "offered msg/s", log: true, ticks: [10000, 30000, 100000, 300000], min: 7000, max: 700000 },
  y: { label: "delivered msg/s", log: true, ticks: [10000, 30000, 100000, 300000], min: 7000, max: 700000 },
  series: [
    { label: "QueenMQ 3.0", tone: "s1", points: [[9000, 9000], [18000, 18000], [36000, 36000], [72000, 72000], [144000, 144000], [288000, 288000], { x: 576000, y: 260700, hollow: true }] },
    { label: "Kafka 4.3.1", tone: "s2", points: [[9000, 9000], [18000, 18000], [36000, 36000], { x: 72000, y: 58400, hollow: true }] },
  ],
});
