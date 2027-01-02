import { bar } from "@/lib/figure-spec";

// benchmarks/transactions.mdx, "Against Kafka": commit p99, ten messages a transaction, 200 partitions, 2026-12-28.
export default bar({
  alt: "p99 time to commit a transaction of ten messages at 9,000, 18,000 and 36,000 messages a second. QueenMQ: 1, 1, 1 ms. Kafka: 11, 23, 45 ms.",
  caption: "Ten messages a transaction. In QueenMQ a transaction is one log entry, so it costs about what one write costs. Kafka's goes through a coordinator and writes a marker into every partition it touched.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  categories: ["9,000 msg/s", "18,000 msg/s", "36,000 msg/s"],
  x: { label: "milliseconds to commit, p99", format: "ms" },
  series: [
    { label: "QueenMQ 3.0", tone: "s1", values: [1, 1, 1] },
    { label: "Kafka 4.3.1", tone: "s2", values: [11, 23, 45] },
  ],
});
