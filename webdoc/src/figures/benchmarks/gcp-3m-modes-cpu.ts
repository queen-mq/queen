import { line } from "@/lib/figure-spec";

// Broker CPU of the same runs as gcp-3m-modes-p99.ts: the three brokers summed (of 72 vCPU). Hollow = not carried.
export default line({
  alt: "Cores used by the three brokers together at 3,000,000 msg/s against the partition count (log scale). QueenMQ 3.0: 20.4 at 10, 28.4 at 100, 25.7 at 1,000, 25.8 at 10,000, 25.8 at 50,000, 25.9 at 100,000, 25.8 at 1,000,000, 26.3 at 10,000,000. Kafka with a consumer group: 11.6 at 10, 15.1 at 100, 20.4 at 1,000, 51.7 at 10,000, 55.0 at 25,000, 53.4 at 50,000, 59.2 at 100,000; from 25,000 it did not carry the rate. Kafka with a share group: 25.4 at 100, 32.9 at 1,000, 51.2 at 10,000.",
  caption: "Queue mode costs Kafka cores: 10 more than streaming at 100 partitions and 13 more at 1,000. Hollow: not carried.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "partitions in the queue or topic", log: true, ticks: [10, 100, 1000, 10000, 100000, 1000000, 10000000], min: 7, max: 14000000 },
  y: { label: "cores, three brokers together (of 72)", ticks: [0, 20, 40, 60], min: 0, max: 64 },
  series: [
    { label: "QueenMQ 3.0", tone: "s1", points: [[10, 20.4], [100, 28.4], [1000, 25.7], [10000, 25.8], [50000, 25.8], [100000, 25.9], [1000000, 25.8], [10000000, 26.3]] },
    { label: "Kafka, consumer group (streaming)", tone: "s2", points: [[10, 11.6], [100, 15.1], [1000, 20.4], [10000, 51.7], { x: 25000, y: 55.0, hollow: true }, { x: 50000, y: 53.4, hollow: true }, { x: 100000, y: 59.2, hollow: true }] },
    { label: "Kafka, share group (queue mode)", tone: "s3", points: [[100, 25.4], [1000, 32.9], [10000, 51.2]] },
  ],
});
