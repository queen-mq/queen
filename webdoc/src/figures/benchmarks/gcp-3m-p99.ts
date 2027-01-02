import { line } from "@/lib/figure-spec";

// benchmarks/queen-vs-kafka.mdx, "3,000,000 msg/s": p99 at 3M msg/s of 256-byte messages.
// Three GCP c4-standard-24-lssd brokers, 2026-12-28, 70 s a point: the median of the three 10-second windows in
// seconds 30 to 60, each window the slowest of nine load processes. Queen: pre-release build c62fbed09 of 3.0.
// Pulsar 4.2.4 and Redpanda 26.2.3: 2026-10-16, the same machine types. Off the axis: Redpanda at 10,000 (782 ms).
// Not drawn, not carried: Kafka at 50,000 and 100,000, Pulsar at 100,000, Redpanda at 50,000.
export default line({
  alt: "p99 end-to-end latency in milliseconds at 3,000,000 msg/s against the partition count (log scale). QueenMQ 3.0: 88 at 10, 29 at 100, 17 at 1,000, 23 at 10,000, 20 at 50,000, 16 at 100,000, 18 at 1,000,000, 20 at 10,000,000. Kafka: 12 at 10, 7.6 at 100, 8.2 at 1,000, 22 at 10,000, 90 at 25,000, where it no longer carries the rate. Pulsar, in October: 25 at 10 and 100, 20 at 1,000 and 10,000, 21 at 50,000, and 100,000 not carried. Redpanda, in October: 44 at 10, 14 at 100 and 1,000, 782 at 10,000, and 50,000 not carried.",
  caption: "At 3M msg/s Kafka has the lowest p99 from 10 to 1,000 partitions. From 100,000 up only QueenMQ carried the rate. Off the axis: Redpanda at 10,000, 782 ms. Hollow: not carried. Pulsar and Redpanda ran in October, on the same machine types.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results (QueenMQ, Kafka); benchmark-queen/2026-09-30-kafka-pulsar/runs (Pulsar, Redpanda)",
  x: { label: "partitions in the queue or topic", log: true, ticks: [10, 100, 1000, 10000, 100000, 1000000, 10000000], min: 7, max: 14000000 },
  y: { label: "p99 end-to-end latency", format: "ms", ticks: [0, 20, 40, 60, 80, 100], min: 0, max: 100 },
  series: [
    { label: "QueenMQ 3.0", tone: "s1", points: [[10, 88], [100, 29], [1000, 17], [10000, 23], [50000, 20], [100000, 16], [1000000, 18], [10000000, 20]] },
    { label: "Kafka 4.3.1", tone: "s2", points: [[10, 12], [100, 7.6], [1000, 8.2], [10000, 22], { x: 25000, y: 90, hollow: true }] },
    { label: "Pulsar 4.2.4, October", tone: "s3", points: [[10, 25], [100, 25], [1000, 20], [10000, 20], [50000, 21]] },
    { label: "Redpanda 26.2.3, October", tone: "s4", points: [[10, 44], [100, 14], [1000, 14]] },
  ],
});
