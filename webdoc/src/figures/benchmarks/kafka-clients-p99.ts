import { line } from "@/lib/figure-spec";

// benchmarks/kafka-clients.mdx, "Rate": p99 against the rate on one topic of 200 partitions, 2026-12-28. The facade at
// 2,000,000 msg/s read 155 ms and is left off the linear axis.
export default line({
  alt: "p99 end-to-end latency in milliseconds against the offered rate on 200 partitions. Kafka clients on QueenMQ: 8.8 at 300,000, 9.3 at 600,000, 10 at 1,000,000, 16 at 1,500,000, 155 at 2,000,000. QueenMQ's own clients: 3.9 at 300,000, 4.4 at 600,000, 5.4 at 1,000,000, 6.6 at 1,500,000, 7.9 at 2,000,000. Kafka clients on Kafka: 8.1 at 300,000, 8.1 at 600,000, 8.0 at 1,000,000, 7.8 at 1,500,000, 7.6 at 2,000,000.",
  caption: "The same Kafka clients on QueenMQ and on Kafka, and QueenMQ's own. Up to 1,000,000 msg/s the three are within 5 ms. At 2,000,000 the Kafka clients on QueenMQ read 155 ms (not drawn).",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "offered msg/s, 200 partitions", ticks: [500000, 1000000, 1500000, 2000000], min: 200000, max: 2100000 },
  y: { label: "p99 end-to-end latency", format: "ms", ticks: [0, 5, 10, 15, 20], min: 0, max: 21 },
  series: [
    { label: "Kafka clients on QueenMQ", tone: "s1", points: [[300000, 8.8], [600000, 9.3], [1000000, 10], [1500000, 16]] },
    { label: "QueenMQ clients", tone: "s4", dash: "dash", points: [[300000, 3.9], [600000, 4.4], [1000000, 5.4], [1500000, 6.6], [2000000, 7.9]] },
    { label: "Kafka clients on Kafka", tone: "s2", points: [[300000, 8.1], [600000, 8.1], [1000000, 8.0], [1500000, 7.8], [2000000, 7.6]] },
  ],
});
