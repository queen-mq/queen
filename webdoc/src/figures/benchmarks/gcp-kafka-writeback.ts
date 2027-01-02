import { bar } from "@/lib/figure-spec";

// benchmarks/queen-vs-kafka.mdx, "Kafka and the filesystem": Kafka 4.3.1's p99 at 3M msg/s on ext4 and XFS, the same thread
// pools in all four (24 request handlers, 12 network threads, 12 replica fetchers). 2026-12-28, the median window.
export default bar({
  alt: "Kafka's p99 end-to-end latency in milliseconds at 3,000,000 msg/s at 10, 100, 1,000 and 10,000 partitions. ext4, writeback at 5% of memory: 586, 31, 76, 125. ext4, writeback from 1 GiB: 489, 67, 71, 61. ext4 lazytime, 1 GiB: 117, 17, 14, 28. XFS, 1 GiB: 12, 7.6, 8.2, 22.",
  caption: "Kafka's p99 at 3M msg/s, the median of three windows. XFS is the lowest at every partition count, ext4 with lazytime comes next.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  categories: ["10 partitions", "100", "1,000", "10,000"],
  x: { label: "p99 end-to-end latency, median window", format: "ms" },
  width: 880,
  series: [
    { label: "ext4, writeback at 5% of memory", tone: "s3", values: [586, 31, 76, 125] },
    { label: "ext4, writeback from 1 GiB", tone: "s2", values: [489, 67, 71, 61] },
    { label: "ext4 lazytime, 1 GiB", tone: "s4", values: [117, 17, 14, 28] },
    { label: "XFS, 1 GiB", tone: "s1", values: [12, 7.6, 8.2, 22] },
  ],
});
