import { line } from "@/lib/figure-spec";

// benchmarks/queen-vs-kafka.mdx, "1,000,000 msg/s of 1 KB messages": the three brokers' cores summed (of 72 vCPU), the
// runs of gcp-1m1k-p99.ts. Hollow = not carried.
export default line({
  alt: "Cores used by the three brokers together at 1,000,000 msg/s of 1 KB messages against the partition count (log scale). QueenMQ 3.0: 15.2 at 10, 18.8 at 100, 17.6 at 1,000, 17.6 at 10,000, 17.5 at 100,000, 17.6 at 1,000,000, 17.7 at 10,000,000. Kafka: 7.4 at 10, 7.9 at 100, 10.4 at 1,000, 29.6 at 10,000, 53.2 at 25,000, 59.9 at 50,000, 57.3 at 100,000; from 25,000 it did not carry the rate.",
  caption: "With 1 KB messages Kafka uses less CPU than QueenMQ up to 1,000 partitions and more from 10,000. QueenMQ stays at 15 to 19 cores up to ten million. Hollow: not carried.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "partitions in the queue or topic", log: true, ticks: [10, 100, 1000, 10000, 100000, 1000000, 10000000], min: 7, max: 14000000 },
  y: { label: "cores, three brokers together (of 72)", ticks: [0, 20, 40, 60], min: 0, max: 64 },
  series: [
    { label: "QueenMQ 3.0", tone: "s1", points: [[10, 15.2], [100, 18.8], [1000, 17.6], [10000, 17.6], [100000, 17.5], [1000000, 17.6], [10000000, 17.7]] },
    { label: "Kafka 4.3.1", tone: "s2", points: [[10, 7.4], [100, 7.9], [1000, 10.4], [10000, 29.6], { x: 25000, y: 53.2, hollow: true }, { x: 50000, y: 59.9, hollow: true }, { x: 100000, y: 57.3, hollow: true }] },
  ],
});
