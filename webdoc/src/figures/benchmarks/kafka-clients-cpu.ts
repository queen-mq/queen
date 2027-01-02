import { line } from "@/lib/figure-spec";

// benchmarks/kafka-clients.mdx, "Rate": the three brokers' cores summed (of 72 vCPU), the runs of kafka-clients-p99.ts.
export default line({
  alt: "Cores used by the three brokers together against the offered rate on 200 partitions. Kafka clients on QueenMQ: 11.1 at 300,000, 14.2 at 600,000, 16.9 at 1,000,000, 19.1 at 1,500,000, 17.8 at 2,000,000. QueenMQ's own clients: 7.6 at 300,000, 11.5 at 600,000, 14.9 at 1,000,000, 17.8 at 1,500,000, 20.6 at 2,000,000. Kafka clients on Kafka: 2.3 at 300,000, 4.2 at 600,000, 6.7 at 1,000,000, 9.5 at 1,500,000, 11.8 at 2,000,000.",
  caption: "Kafka does the same work with fewer cores at these partition counts.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "offered msg/s, 200 partitions", ticks: [500000, 1000000, 1500000, 2000000], min: 200000, max: 2100000 },
  y: { label: "cores, three brokers together (of 72)", ticks: [0, 5, 10, 15, 20], min: 0, max: 24 },
  series: [
    { label: "Kafka clients on QueenMQ", tone: "s1", points: [[300000, 11.1], [600000, 14.2], [1000000, 16.9], [1500000, 19.1], [2000000, 17.8]] },
    { label: "QueenMQ clients", tone: "s4", dash: "dash", points: [[300000, 7.6], [600000, 11.5], [1000000, 14.9], [1500000, 17.8], [2000000, 20.6]] },
    { label: "Kafka clients on Kafka", tone: "s2", points: [[300000, 2.3], [600000, 4.2], [1000000, 6.7], [1500000, 9.5], [2000000, 11.8]] },
  ],
});
