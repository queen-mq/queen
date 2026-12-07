/**
 * The landing page's words, in one place.
 *
 * The landing page is the tour's Overview (src/pages/index.astro, in the
 * console's frame: src/components/tour/). Its numbers, proof and next steps
 * are the tour's Cluster and Start parts (src/lib/tour.ts). The markdown twin
 * (src/pages/index.md.ts) writes the same words for agents and
 * `llms-full.txt`, so the page and its twin cannot say different things.
 * `scripts/check-markdown.mjs` still reads the built page and checks that
 * every element marked `data-md` reached `dist/index.md`.
 *
 * Voice: plain and short. Every number with its conditions, or a link to the
 * page that gives them. No em dashes (scripts/check-prose.mjs reads this file).
 */

/** The image every copy-paste command on the site runs. One place to bump it. */
export const IMAGE = "ghcr.io/queen-mq/queen:2.12.1";

/**
 * The `<title>`. NimbusHead appends " | QueenMQ" because this differs from
 * the site title, so the brand stays out of the string. It leads with what
 * QueenMQ is and keeps the words a reader searches for ("message broker").
 * 54 characters: with the suffix it stays under the 65 that
 * scripts/check-seo.mjs allows.
 */
export const HOME_TITLE = "A kernel for distributed systems, and a message broker";

/** One line describing the page, for the index and corpus rows that list it. */
export const HOME_SUMMARY =
  "The landing page: a kernel for distributed systems (a FIFO queue and state per entity, one " +
  "transaction per step, all in one log, and so also the broker), that step in code (JavaScript), " +
  "why a kernel in five lines, what " +
  "it replaces and what you keep, why trust it (568 tests of our own written with the Jepsen " +
  "library, 3M msg/s on three nodes, in production, and the limit), the parts of the tour (queues, " +
  "consume, streams, state, commit, patterns, connectors, cluster), the measured numbers with their " +
  "conditions, how to run a node and add a client in JavaScript, Python, Go, Rust, PHP or C++, and " +
  "where to go next.";

/** The release line, "2.12" from the image's tag, so the two move together. */
export const LINE = IMAGE.slice(IMAGE.lastIndexOf(":") + 1).split(".").slice(0, 2).join(".");

/**
 * The first screen, on the logo's yellow: the line, the promise under it, the
 * way in, and beside them (from 1400 px up) the promise in code: one step that
 * acks, writes the state, pushes the next message and sets a timer in one
 * commit. The README's first screen says the same words.
 */
export const hero = {
  eyebrow: `QueenMQ ${LINE}`,
  headline: "A kernel for distributed systems.",
  /** Under the headline: what the kernel means, with the promise on its own line. */
  lead: {
    text: ["What a kernel gives a program (queues, memory, timers, locks),", "QueenMQ gives a distributed system."],
    close: "And they commit together.",
  },
  /** The buttons: the first goes to Start, the second to the tour's first part (src/lib/tour.ts). */
  primary: "Run it in five minutes",
  secondary: "Take the tour",
  /** The talk, for a reader who knows another broker: built by webdoc/talks/, served from public/. */
  talk: {
    label: "Coming from another broker?",
    more: "See the talk",
    href: "/talks/coming-from-another-broker/",
  },
  /**
   * The window's bar: the part, the worker that runs the step (its consumer
   * group in the code is "fulfillment"), and the way to the step in the tour.
   * Its code is the tour's (heroStep() in src/lib/tour.ts).
   */
  code: {
    label: "commit",
    title: "fulfillment: one step, one commit",
    more: "The step",
  },
};

/**
 * Under the hero, the left card: the README's five lines under its lead, word
 * for word and one idea to a line, then its "What it replaces, what you keep".
 * The README's "Why a kernel" table says the same at length.
 */
export const why = {
  title: "Why a kernel",
  lines: [
    "Every queue splits into FIFO subqueues, one per entity, each with its own state.",
    "Take a message, update the state, send the next ones: one transaction.",
    "All in one log.",
    "So it's also the broker: any number of readers, replay from any point.",
    "One Rust binary, replicated with Raft, Apache-2.0. Nothing else to run.",
  ],
  replaces: {
    label: "It replaces",
    text:
      "the broker (Kafka, RabbitMQ, SQS) and the glue around it: the Redis lock, the cron job, the retry " +
      "table, the idempotency table. With the PostgreSQL connector, Debezium too.",
  },
  keeps: {
    label: "You keep",
    text:
      "your database. QueenMQ's state has no queries, so the records you search stay in PostgreSQL, or " +
      "wherever they live today.",
  },
};

/**
 * Beside it: what backs the claims, each with its conditions and a link to the
 * page that gives them in full, and the limit on the same screen. The tests
 * say whose they are: "Jepsen tests" alone reads as an analysis by Jepsen.
 * The Jepsen line follows CHANGELOG.md: the whole suite on 2.12, 568 tests,
 * all valid.
 */
export const trust: { title: string; rows: { title: string; body: string; href: string }[] } = {
  title: "Why trust it",
  rows: [
    {
      title: "568 tests",
      body: "Our own, written with the Jepsen library. All valid on 2.12: no acknowledged message lost, no lease held twice.",
      href: "/benchmarks/jepsen/",
    },
    {
      title: "3M msg/s",
      body: "On three nodes and ten million queues, with every write synced to disk on two.",
      href: "/benchmarks/queen-vs-kafka/#3000000-msgs-of-256-byte-messages",
    },
    { title: "In production", body: "At Smartness, where QueenMQ is built.", href: "/introduction/about/" },
    {
      title: "The limit",
      body: "A transaction is one call, not a SQL session. Your own database is outside it.",
      href: "/writing-applications/transactions/",
    },
  ],
};

/** The tour's Numbers: the conditions, then each figure. */
export const proofSection = {
  lead:
    "Three GCP nodes, 24 vCPU each, local NVMe. A write is confirmed only after two nodes have " +
    "written it to disk (fsync). Kafka, Pulsar and Redpanda ran on the same machines.",
  link: { label: "Full details", href: "/benchmarks/" },
};

/** Each figure, unit and body reaches dist/index.md (checked). */
export const proof: { figure: string; unit: string; body: string; href?: string }[] = [
  {
    figure: "3M msg/s",
    unit: "in and out of one queue",
    body: "From 10 to 10M partitions, p99 15-25 ms. Kafka and Redpanda could not keep up at 50,000 partitions, Pulsar at 100,000.",
    href: "/benchmarks/queen-vs-kafka/",
  },
  {
    figure: "1M msg/s",
    unit: "of 1 KB messages",
    body: "About 1 GB/s, p99 16-22 ms.",
    href: "/benchmarks/queen-vs-kafka/",
  },
  {
    figure: "5M msg/s",
    unit: "on one queue at most",
    body: "One queue of 1,000 partitions.",
    href: "/benchmarks/queen-vs-kafka/",
  },
  {
    figure: "100 GB",
    unit: "of lag drained in 32 s",
    body: "3.4 GB/s, 104.7M messages of 1 KB.",
  },
  {
    figure: "4 ms",
    unit: "p99 per transaction",
    body: "10 messages each, at 6,000 transactions per second.",
    href: "/benchmarks/transactions/",
  },
];

/** The tour's Proven. The Jepsen line follows CHANGELOG.md: the whole suite on 2.12, 568 tests, all valid. */
export const proven: { title: string; body: string; href: string }[] = [
  {
    title: "568 Jepsen tests",
    body: "On 2.12, all valid. No acknowledged message lost, no lease held twice.",
    href: "/benchmarks/jepsen/",
  },
  { title: "In production", body: "At Smartness, where QueenMQ is built.", href: "/introduction/about/" },
  { title: "Rust, Apache-2.0", body: "Written in Rust. Open source under Apache-2.0.", href: "https://github.com/queen-mq/queen" },
];

/**
 * The top bar's capsule: the release and the proof in four words, a link to
 * Numbers. A narrower window drops the last ones (`hideBelow`, in px: what the
 * bar holds, measured).
 */
export const capsule: { key: string; value: string; hideBelow?: 1460 | 900 }[] = [
  { key: "Version", value: LINE },
  { key: "Jepsen", value: "568 passed" },
  { key: "3 nodes", value: "3M msg/s", hideBelow: 900 },
  { key: "In production", value: "Smartness", hideBelow: 1460 },
];

/** The MCP server, for a reader with a coding agent. */
export const nextSection = {
  mcp: "claude mcp add --transport http queen https://queenmq.com/mcp",
};

/** The book, above the cards of Start (public/book/, book/build.sh --publish). */
export const book = {
  title: "The little book of QueenMQ",
  body:
    "The whole story in one free PDF, written by the authors of QueenMQ: what it is and why we " +
    "built it, how to build with it, how to run it, and how it works inside.",
  href: "/book/",
};

export const start: { title: string; body: string; href: string }[] = [
  { title: "Write applications", body: "Every feature of the client, one page each, in six languages.", href: "/writing-applications/" },
  { title: "Pick a client", body: "Six SDKs, curl, queenctl and the broker embedded in Rust.", href: "/writing-applications/clients/" },
  { title: "The model", body: "Partitions, leases, transactions and a plain HTTP interface.", href: "/introduction/model/" },
  { title: "Patterns", body: "Work queue, pub/sub, request/reply, workflows, rate limits and more.", href: "/patterns/" },
  { title: "Kafka, PostgreSQL, S3", body: "Kafka protocol, PostgreSQL in and out, S3 export, all inside the broker.", href: "/integrations/" },
  { title: "Compare", body: "Against Kafka, RabbitMQ, SQS and Temporal, and when to pick them.", href: "/introduction/compare/" },
];

/** The last line of the tour. */
export const closing = "Nothing happens halfway.";
