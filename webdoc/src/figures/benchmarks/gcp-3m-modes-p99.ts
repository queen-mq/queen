import { line } from "@/lib/figure-spec";

// benchmarks/queen-vs-kafka.mdx, "Kafka in queue mode": the p99 at 3M msg/s. Queue mode = a share group (KIP-932), run at
// 100, 1,000 and 10,000 partitions only.
// Three GCP c4-standard-24-lssd brokers, 2026-12-28, 70 s a point: the median of the three 10-second windows in
// seconds 30 to 60, each window the slowest of nine load processes. Queen: pre-release build c62fbed09 of 3.0.
// Hollow = not carried.
export default line({
  alt: "p99 end-to-end latency in milliseconds at 3,000,000 msg/s against the partition count (log scale). QueenMQ 3.0: 88 at 10, 29 at 100, 17 at 1,000, 23 at 10,000, 20 at 50,000, 16 at 100,000, 18 at 1,000,000, 20 at 10,000,000. Kafka with a consumer group: 12 at 10, 7.6 at 100, 8.2 at 1,000, 22 at 10,000, 90 at 25,000, where it no longer carries the rate. Kafka with a share group: 9.2 at 100, 21 at 1,000, 153 at 10,000.",
  caption: "In queue mode Kafka's p99 is 9 ms at 100 partitions, 21 at 1,000 and 153 at 10,000, where QueenMQ reads 29, 17 and 23.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "partitions in the queue or topic", log: true, ticks: [10, 100, 1000, 10000, 100000, 1000000, 10000000], min: 7, max: 14000000 },
  y: { label: "p99 end-to-end latency", format: "ms", ticks: [0, 40, 80, 120, 160], min: 0, max: 176 },
  series: [
    { label: "QueenMQ 3.0", tone: "s1", points: [[10, 88], [100, 29], [1000, 17], [10000, 23], [50000, 20], [100000, 16], [1000000, 18], [10000000, 20]] },
    { label: "Kafka, consumer group (streaming)", tone: "s2", points: [[10, 12], [100, 7.6], [1000, 8.2], [10000, 22], { x: 25000, y: 90, hollow: true }] },
    { label: "Kafka, share group (queue mode)", tone: "s3", points: [[100, 9.2], [1000, 21], [10000, 153]] },
  ],
});
