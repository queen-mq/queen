import { line } from "@/lib/figure-spec";

// benchmarks/queen-vs-kafka.mdx, "1,000,000 msg/s of 1 KB messages": p99 at 1M msg/s of 1 KB JSON messages.
// Three GCP c4-standard-24-lssd brokers, 2026-12-28, 70 s a point: the median of the three 10-second windows in
// seconds 30 to 60, each window the slowest of nine load processes. Queen: pre-release build c62fbed09 of 3.0.
// Kafka at 10,000 partitions ran twice: 212 ms, then 19 ms (drawn). At 50,000 and 100,000 it pushed under 180,000
// msg/s and is not drawn.
export default line({
  alt: "p99 end-to-end latency in milliseconds at 1,000,000 msg/s of 1 KB messages against the partition count (log scale). QueenMQ 3.0: 40 at 10, 23 at 100, 20 at 1,000, 22 at 10,000, 18 at 100,000, 19 at 1,000,000, 23 at 10,000,000. Kafka: 9.5 at 10, 9.2 at 100, 9.4 at 1,000, 19 at 10,000, 45 at 25,000, where it no longer carries the rate; its first run at 10,000 read 212.",
  caption: "With 1 KB messages at 1M msg/s Kafka's p99 is under 10 ms up to 1,000 partitions. QueenMQ's is 18 to 23 ms from 100 to ten million. At 10,000 Kafka ran twice, 212 and 19 ms; the second is drawn. Hollow: not carried.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "partitions in the queue or topic", log: true, ticks: [10, 100, 1000, 10000, 100000, 1000000, 10000000], min: 7, max: 14000000 },
  y: { label: "p99 end-to-end latency", format: "ms", ticks: [0, 10, 20, 30, 40, 50], min: 0, max: 54 },
  series: [
    { label: "QueenMQ 3.0", tone: "s1", points: [[10, 40], [100, 23], [1000, 20], [10000, 22], [100000, 18], [1000000, 19], [10000000, 23]] },
    { label: "Kafka 4.3.1", tone: "s2", points: [[10, 9.5], [100, 9.2], [1000, 9.4], [10000, 19], { x: 25000, y: 45, hollow: true }] },
  ],
});
