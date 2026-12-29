import { line } from "@/lib/figure-spec";

// benchmarks/sub-clusters.mdx: messages pushed a second, all 20 sub-clusters together, minute by minute, in the two
// runs of 2026-12-28 on 60 brokers. Copied from the pushed_msgs_per_s column of fifty-million-minutes.csv and
// one-billion-partitions-minutes.csv, in millions; the first and the last minute are left out, they are not whole.
const from = (values: number[]): [number, number][] => values.map((v, i) => [i + 1, v]);

export default line({
  alt: "Messages pushed per second by 20 sub-clusters on 60 brokers, minute by minute, linear axis from zero. The run with 200 million partitions holds 50.0 million a second for 13 minutes, moves between 45.3 and 49.6 million until minute 23, holds 49.0 million until minute 45, dips to 46.8 at minute 47 and holds 48.5 million to the end at minute 69. The run with one billion partitions is a flat line at 20.0 million a second for 60 minutes.",
  caption: "Two runs on 20 sub-clusters, 60 brokers. At minutes 20 and 47 we restarted the load of three sub-clusters at a lower rate, because they had fallen behind.",
  source: "benchmark-queen/2026-12-28-sub-clusters/results (fifty-million-minutes.csv, one-billion-partitions-minutes.csv)",
  x: { label: "minutes", ticks: [0, 10, 20, 30, 40, 50, 60, 70], min: 0, max: 71 },
  y: { label: "million messages pushed a second", ticks: [0, 10, 20, 30, 40, 50], min: 0, max: 55 },
  height: 280,
  series: [
    { label: "200 million partitions", tone: "s1", marks: false, points: from([50, 50, 50, 50, 50, 50, 50, 50, 50, 50, 50, 50, 49.98, 49.08, 49.15, 49.61, 49.59, 49.47, 48.57, 45.3, 46.55, 47.89, 48.93, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 49, 48.84, 46.85, 47.83, 48.49, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.5, 48.49]) },
    { label: "1 billion partitions", tone: "s2", marks: false, points: from([20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 19.99, 20, 19.97, 19.99, 20.01, 19.99, 20.02, 19.97, 19.97, 20.01, 20, 20, 20.01, 19.98, 19.96, 19.93, 19.93, 20.03, 20, 20, 20, 20, 19.99, 20.01, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 19.99, 20.01, 20, 20, 20, 20, 20]) },
  ],
});
