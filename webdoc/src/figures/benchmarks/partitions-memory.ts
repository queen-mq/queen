import { line } from "@/lib/figure-spec";

// benchmarks/partitions.mdx, "What a partition costs": the most resident memory of the leader and of a follower in
// seconds 30 to 60 of a point, deduplication on, nothing deleted.
// Three GCP c4-standard-24-lssd brokers, 2026-12-28, 70 s a point: the median of the three 10-second windows in
export default line({
  alt: "Resident memory in GB of QueenMQ 3.0's nodes against the partition count (log scale). Leader at 3,000,000 msg/s of 256-byte messages: 6.2 at 10, 6.2 at 100, 7.0 at 1,000, 8.1 at 10,000, 12.0 at 50,000, 7.6 at 100,000, 10.7 at 1,000,000, 23.5 at 10,000,000. Follower: 4.5 at 10, 4.5 at 100, 4.7 at 1,000, 5.0 at 10,000, 5.0 at 50,000, 5.1 at 100,000, 6.6 at 1,000,000, 16.4 at 10,000,000. Leader at 1,000,000 msg/s of 1 KB messages: 3.1 at 10, 3.2 at 100, 3.6 at 1,000, 5.0 at 10,000, 5.6 at 100,000, 7.4 at 1,000,000, 17.9 at 10,000,000.",
  caption: "A partition costs QueenMQ about 1.7 KB on the leader and 1.2 KB on a follower. Ten million of them took 24 GB of the leader's 88.",
  source: "benchmark-queen/2026-12-28-kafka-vs-queen3/results",
  x: { label: "partitions in the queue", log: true, ticks: [10, 100, 1000, 10000, 100000, 1000000, 10000000], min: 7, max: 14000000 },
  y: { label: "resident memory of a node", format: "gb", ticks: [0, 5, 10, 15, 20, 25], min: 0, max: 25 },
  series: [
    { label: "Leader, 3M msg/s of 256 B", tone: "s1", points: [[10, 6.2], [100, 6.2], [1000, 7.0], [10000, 8.1], [50000, 12.0], [100000, 7.6], [1000000, 10.7], [10000000, 23.5]] },
    { label: "Follower, 3M msg/s of 256 B", tone: "s2", points: [[10, 4.5], [100, 4.5], [1000, 4.7], [10000, 5.0], [50000, 5.0], [100000, 5.1], [1000000, 6.6], [10000000, 16.4]] },
    { label: "Leader, 1M msg/s of 1 KB", tone: "s3", points: [[10, 3.1], [100, 3.2], [1000, 3.6], [10000, 5.0], [100000, 5.6], [1000000, 7.4], [10000000, 17.9]] },
  ],
});
