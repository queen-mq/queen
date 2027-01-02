import { line } from "@/lib/figure-spec";

// benchmarks/queen-vs-kafka.mdx, "3,000,000 msg/s": the three brokers' cores summed (of 72 vCPU), the runs of gcp-3m-p99.ts.
// Redpanda: its shards' busy time, because its reactors poll and the OS counts 66 to 71 cores. Hollow = not carried.
export default line({
  alt: "Cores used by the three brokers together at 3,000,000 msg/s against the partition count (log scale). QueenMQ 3.0: 20.4 at 10, 28.4 at 100, 25.7 at 1,000, 25.8 at 10,000, 25.8 at 50,000, 25.9 at 100,000, 25.8 at 1,000,000, 26.3 at 10,000,000. Kafka: 11.6 at 10, 15.1 at 100, 20.4 at 1,000, 51.7 at 10,000, 55.0 at 25,000, 53.4 at 50,000, 59.2 at 100,000; from 25,000 it did not carry the rate. Pulsar, in October: 5.4 at 10, 11.4 at 100, 15.1 at 1,000, 17.2 at 10,000, 21.7 at 50,000, and 22.8 at 100,000, not carried. Redpanda's busy shards, in October: 8.8 at 10, 19.9 at 100, 22.4 at 1,000, 30.7 at 10,000, and 33.8 at 50,000, not carried.",
  caption: "Pulsar uses the least CPU at every count it carried. QueenMQ's stays between 20 and 28 cores. Kafka needs twice as much from 10,000 partitions. Hollow: not carried.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results (QueenMQ, Kafka); benchmark-queen/2026-09-30-kafka-pulsar/runs (Pulsar, Redpanda)",
  x: { label: "partitions in the queue or topic", log: true, ticks: [10, 100, 1000, 10000, 100000, 1000000, 10000000], min: 7, max: 14000000 },
  y: { label: "cores, three brokers together (of 72)", ticks: [0, 20, 40, 60], min: 0, max: 64 },
  series: [
    { label: "QueenMQ 3.0", tone: "s1", points: [[10, 20.4], [100, 28.4], [1000, 25.7], [10000, 25.8], [50000, 25.8], [100000, 25.9], [1000000, 25.8], [10000000, 26.3]] },
    { label: "Kafka 4.3.1", tone: "s2", points: [[10, 11.6], [100, 15.1], [1000, 20.4], [10000, 51.7], { x: 25000, y: 55.0, hollow: true }, { x: 50000, y: 53.4, hollow: true }, { x: 100000, y: 59.2, hollow: true }] },
    { label: "Pulsar 4.2.4, October", tone: "s3", points: [[10, 5.4], [100, 11.4], [1000, 15.1], [10000, 17.2], [50000, 21.7], { x: 100000, y: 22.8, hollow: true }] },
    { label: "Redpanda 26.2.3 (busy shards), October", tone: "s4", points: [[10, 8.8], [100, 19.9], [1000, 22.4], [10000, 30.7], { x: 50000, y: 33.8, hollow: true }] },
  ],
});
