import { line } from "@/lib/figure-spec";

// benchmarks/partitions.mdx: p99 at 3,000,000 msg/s of 256-byte messages against the partition count.
// Three GCP c4-standard-24-lssd brokers, 2026-12-28, 70 s a point: the median of the three 10-second windows in
// seconds 30 to 60, each window the slowest of nine load processes. Queen: pre-release build c62fbed09 of 3.0.
// Hollow: Kafka at 25,000, not carried. At 50,000 and 100,000 it pushed under 170,000 msg/s and is not drawn.
export default line({
  alt: "p99 end-to-end latency in milliseconds at 3,000,000 msg/s against the partition count (log scale), three GCP nodes with local NVMe. QueenMQ 3.0: 88 at 10, 29 at 100, 17 at 1,000, 23 at 10,000, 20 at 50,000, 16 at 100,000, 18 at 1,000,000, 20 at 10,000,000. With deduplication off: 29 at 10, 20 at 100, 17 at 1,000, 18 at 10,000, 19 at 50,000, 18 at 100,000, 17 at 1,000,000, 25 at 10,000,000. Kafka: 12 at 10, 7.6 at 100, 8.2 at 1,000, 22 at 10,000, 90 at 25,000, where it no longer carries the rate; at 50,000 and 100,000 it pushed under 170,000 msg/s.",
  caption: "3,000,000 msg/s into one queue or topic. From 100 partitions to ten million QueenMQ stays between 16 and 29 ms. With ten, the duplicate check slows it down. Kafka is faster up to 1,000 and stops carrying the rate at 25,000 (hollow).",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "partitions in the queue or topic", log: true, ticks: [10, 100, 1000, 10000, 100000, 1000000, 10000000], min: 7, max: 14000000 },
  y: { label: "p99 end-to-end latency", format: "ms", ticks: [0, 20, 40, 60, 80, 100], min: 0, max: 100 },
  series: [
    { label: "QueenMQ 3.0", tone: "s1", points: [[10, 88], [100, 29], [1000, 17], [10000, 23], [50000, 20], [100000, 16], [1000000, 18], [10000000, 20]] },
    { label: "QueenMQ 3.0, deduplication off", tone: "s4", dash: "dash", points: [[10, 29], [100, 20], [1000, 17], [10000, 18], [50000, 19], [100000, 18], [1000000, 17], [10000000, 25]] },
    { label: "Kafka 4.3.1", tone: "s2", points: [[10, 12], [100, 7.6], [1000, 8.2], [10000, 22], { x: 25000, y: 90, hollow: true }] },
  ],
});
