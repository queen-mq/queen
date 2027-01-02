/**
 * The homepage's measured numbers, in one place: the page prints them, its
 * pictures draw them (src/scripts/home/) and its markdown twin lists them.
 *
 * Every number is of a pre-release build of 3.0, measured between 2026-12-20
 * and 28. The pages under /benchmarks/ name the build and the day.
 *
 * All runs: 256-byte messages, three copies, on disk before the answer. The
 * folders named here are the runs' own, under benchmark-queen/.
 */

export interface Run {
  /** Groups of three brokers. */
  groups: number;
  brokers: number;
  /** Messages a second: the counter on the first screen runs at this rate. */
  rate: number;
  say: string;
  how: string;
}

/**
 * The four sizes of the cluster on the first screen, on 32-core machines with
 * network disks:
 *   3 brokers   2026-12-28-n4-hour, run hour-1
 *   18, 45      2026-12-22-n4, runs s6-18m-10min and s15-45m-10min
 *   60          2026-12-28-n4-hour, run many-50m
 */
export const RUNS: readonly Run[] = [
  { groups: 1, brokers: 3, rate: 2e6, say: "2 million messages a second", how: "3 brokers, 55 minutes, 6.6 billion messages. None refused." },
  { groups: 6, brokers: 18, rate: 18e6, say: "18 million messages a second", how: "18 brokers, 10 minutes, 10.7 billion messages. None refused." },
  { groups: 15, brokers: 45, rate: 44.9e6, say: "44.9 million messages a second", how: "45 brokers, 10 minutes, 26.7 billion messages. 14 of the 15 groups kept up." },
  { groups: 20, brokers: 60, rate: 48.9e6, say: "48.9 million messages a second", how: "60 brokers, 70 minutes, 205 billion messages. 16 of the 20 groups kept up." },
];

/** The largest: what the first screen opens with. */
export const LAST = RUNS[RUNS.length - 1];

export interface GrowthLine {
  name: string;
  runs: readonly { brokers: number; millions: number; how: string }[];
}

/**
 * The same runs by length, for the chart of "Add brokers while it runs": with
 * 3 million messages a second for each group for ten minutes, and with 2 to
 * 2.5 million for about an hour. (3 brokers at 3 million: 2026-12-28-n4-hour,
 * run hour-3m, which held for 13 minutes.)
 */
export const GROWTH: readonly GrowthLine[] = [
  {
    name: "for ten minutes",
    runs: [
      { brokers: 3, millions: 3, how: "3 brokers, ten minutes: 3 million a second." },
      { brokers: 18, millions: 18, how: "18 brokers, ten minutes: 18 million a second." },
      { brokers: 45, millions: 44.9, how: "45 brokers, ten minutes: 44.9 million a second." },
    ],
  },
  {
    name: "for an hour",
    runs: [
      { brokers: 3, millions: 2, how: "3 brokers, 55 minutes: 2 million a second." },
      { brokers: 60, millions: 48.9, how: "60 brokers, 70 minutes: 48.9 million a second." },
    ],
  },
];

/** Milliseconds from push to read for 99 of 100 messages, and the processor cores of the three brokers together. */
export type Point = readonly [ms: number, cores: number];

export interface Row {
  queues: number;
  queen?: Point;
  kafka?: Point;
  /** Kafka did not carry the load with this many. */
  lost?: true;
}

/**
 * Time from push to read against the number of queues, for the chart of "As
 * fast with ten million queues": three brokers with 24 cores and local disks
 * each, 3 million messages a second, duplicates checked.
 * 2026-12-28-kafka-vs-queen3, runs/results.jsonl.
 */
export const SPEED: readonly Row[] = [
  { queues: 100, queen: [28.5, 28], kafka: [7.6, 15] },
  { queues: 1000, queen: [17.3, 26], kafka: [8.2, 20] },
  { queues: 10000, queen: [22.9, 26], kafka: [21.6, 52] },
  { queues: 25000, kafka: [89.6, 55], lost: true },
  { queues: 50000, queen: [20.1, 26], lost: true },
  { queues: 100000, queen: [16.3, 26], lost: true },
  { queues: 1000000, queen: [17.8, 26] },
  { queues: 10000000, queen: [20.1, 26] },
];

const WORDS: Record<number, string> = { 1000000: "1 million", 10000000: "10 million" };

/** A number of queues in words: "25,000", "10 million". */
export const count = (n: number): string => WORDS[n] ?? n.toLocaleString("en-US");
