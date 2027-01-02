import { line } from "@/lib/figure-spec";

// benchmarks/queen-vs-kafka.mdx, "The ceiling at 1,000 partitions": p99 against the offered rate, a fresh cluster each rate.
// Three GCP c4-standard-24-lssd brokers, 2026-12-28, 70 s a point: the median of the three 10-second windows in
// seconds 30 to 60, each window the slowest of nine load processes. Queen: pre-release build c62fbed09 of 3.0.
// Not carried and not drawn: Queen with deduplication at 5,000,000, without it at 5,500,000.
export default line({
  alt: "p99 end-to-end latency in milliseconds against the offered rate on 1,000 partitions. QueenMQ 3.0: 17 at 3,000,000, 23 at 3,500,000, 31 at 4,000,000, 48 at 4,500,000, and 5,000,000 not carried. With deduplication off: 17 at 3,000,000, 21 at 3,500,000, 35 at 4,000,000, 59 at 4,500,000, 78 at 5,000,000, and 5,500,000 not carried. Kafka: 8.2 at 3,000,000, 8.2 at 4,000,000, 8.8 at 5,000,000, 9.9 at 6,000,000, 9.8 at 7,000,000, 11 at 8,000,000, 17 at 10,000,000.",
  caption: "On 1,000 partitions Kafka's p99 stays under 12 ms up to 8M msg/s. QueenMQ's climbs from 3.5M; it carried 4.5M, and 5M with deduplication off.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "offered msg/s", ticks: [3000000, 4000000, 6000000, 8000000, 10000000], min: 2800000, max: 10300000 },
  y: { label: "p99 end-to-end latency", format: "ms", ticks: [0, 20, 40, 60, 80], min: 0, max: 90 },
  series: [
    { label: "QueenMQ 3.0", tone: "s1", points: [[3000000, 17], [3500000, 23], [4000000, 31], [4500000, 48]] },
    { label: "QueenMQ 3.0, deduplication off", tone: "s4", dash: "dash", points: [[3000000, 17], [3500000, 21], [4000000, 35], [4500000, 59], [5000000, 78]] },
    { label: "Kafka 4.3.1", tone: "s2", points: [[3000000, 8.2], [4000000, 8.2], [5000000, 8.8], [6000000, 9.9], [7000000, 9.8], [8000000, 11], [10000000, 17]] },
  ],
});
