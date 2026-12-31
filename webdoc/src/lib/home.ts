/**
 * The landing page's words, in the order of the page (src/pages/index.astro).
 * Its markdown twin (src/pages/index.md.ts) writes the same words for agents
 * and `llms-full.txt`, so the two cannot say different things:
 * `scripts/check-markdown.mjs` reads the built page and looks for every element
 * marked `data-md` in `dist/index.md`.
 *
 * Elsewhere: the measured numbers (home-runs.ts), the programs and their
 * colours (home-code.ts), the list of tests (home-tests.ts), and what the
 * pictures say when a reader touches them (src/scripts/home/).
 *
 * Voice: plain and short. Every number with its conditions, or a link to the
 * page that gives them. No em dashes (scripts/check-prose.mjs reads this file).
 *
 * BEFORE THE RELEASE OF 3.0. This page, the docs, the README, the book and the
 * talk are written for the release and measured on alphas of it. On the day:
 *   1. the numbers here and in home-runs.ts, measured again on the release, and
 *      with them benchmarks/sub-clusters.mdx, the README and the talk;
 *   2. the list of tests, when a campaign runs on the release (scripts/home-tests.mjs),
 *      and benchmarks/jepsen.mdx, which names the commit that was tested;
 *   3. the console's picture, taken again from those runs, wide and phone;
 *   4. the image below and in every command of the docs (`git grep 3.0.0-rc.2`), which
 *      run the release candidate, and the lines that send production to 2.12.4;
 *   5. CHANGELOG.md: a section "3.0.0 - <date>";
 *   6. manage/operator.mdx, "Install": the operator's `latest` is then 3.0, so the
 *      command that sets the candidate's image goes;
 *   7. the book: `book/build.sh --publish`, which takes the version from
 *      server/server.json (edition.json was set to 3.0.0 by hand).
 */

import { existsSync } from "node:fs";
import { join } from "node:path";
import { LAST } from "./home-runs";
import { TEST_GROUPS } from "./home-tests";
import { SITE_NAV, type SiteLink } from "./site-nav";

/** The image the homepage's commands run. */
export const IMAGE = "ghcr.io/queen-mq/queen:3.0.0-rc.2";

export const GITHUB: SiteLink = { label: "GitHub", href: "https://github.com/queen-mq/queen", external: true };

/**
 * The `<title>`. NimbusHead appends " | QueenMQ" because this differs from
 * the site title, so the brand stays out of the string. It leads with what
 * QueenMQ is and keeps the words a reader searches for ("message broker").
 * 54 characters: with the suffix it stays under the 65 that
 * scripts/check-seo.mjs allows.
 */
export const HOME_TITLE = "A kernel for distributed systems, and a message broker";

const number = (n: number) => n.toLocaleString("en-US");

/** The tests by what went wrong on purpose, and how many of each. */
export const faults = TEST_GROUPS.map((g) => ({ name: g.name, tests: g.tests.split(";").length }));
const allTests = faults.reduce((sum, g) => sum + g.tests, 0);
const withFault = TEST_GROUPS.flatMap((g) => g.tests.split(";")).filter((t) => !t.endsWith(" none")).length;

/** One line describing the page, for the index and corpus rows that list it. */
export const HOME_SUMMARY =
  "The landing page: QueenMQ as a kernel for distributed systems (queues, state, timers and locks that " +
  `commit together in one log), how 3.0 scales out by groups of three brokers (measured: ${LAST.say} on ` +
  `${LAST.brokers} brokers), one step as one commit against four systems with four, the time from push to ` +
  "read next to Kafka's from 100 queues to 10 million, what it replaces (a broker, Debezium, Redis locks, " +
  `cron jobs, retry and idempotency tables) with the code for each, ${number(allTests)} tests of our own ` +
  "written with the Jepsen library, the console, one step in six languages and over Kafka clients, every " +
  "feature linked to its docs, and where to go next.";

// ---- words with links in them ------------------------------------------------------------

export const escapeHtml = (s: string) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

/** A docs page a link sends you to must be there: src/content/docs holds every one. */
export function checkPage(href: string, where: string): string {
  const path = href.split("#")[0].replace(/^\/|\/$/g, "");
  const base = join(process.cwd(), "src", "content", "docs", path);
  if (![".mdx", ".md", "/index.mdx", "/index.md"].some((x) => existsSync(base + x))) {
    throw new Error(`homepage: ${where} links to ${href}, which no page in src/content/docs is`);
  }
  return href;
}

/** Words as HTML. A link in them is written as in Markdown, and the twin keeps it that way. */
export const withLinks = (md: string): string =>
  escapeHtml(md).replace(
    /\[([^\]]+)\]\(([^)]+)\)/g,
    (_, words: string, href: string) => `<a href="${href.startsWith("/") ? checkPage(href, `"${words}"`) : href}">${words}</a>`,
  );

// ---- the top bar -----------------------------------------------------------------------------

/** The site's pages, without the book: the foot of the page has it. */
export const nav: readonly SiteLink[] = [...SITE_NAV.filter((l) => l.href !== "/book/"), GITHUB];

// ---- the first screen ------------------------------------------------------------------------

export const hero = {
  /** Two lines on the page. */
  title: ["A kernel for", "distributed systems."],
  lead:
    "What a kernel gives a program (queues, memory, timers, locks), QueenMQ gives a distributed system. " +
    "And they commit together.",
  news: "New in 3.0, it scales out: add brokers, and throughput grows with them.",
  run: `docker run -p 6632:6632 ${IMAGE}`,
};

/** The picture: every ring a broker (src/scripts/home/cluster.ts), at the four sizes of home-runs.ts. */
export const cluster = {
  alt:
    `A cluster of ${LAST.brokers} brokers, each drawn as a ring, in twenty groups of three. Each group writes its own ` +
    "entries: the ring of a broker fills as it copies one, and turns yellow once two of three have it.",
  sizes: "Brokers in the cluster",
  since: "messages since you opened this page, at that rate",
  tell:
    "Each ring is a broker, and each column of three keeps its own queues in three copies. " +
    "A ring turns yellow when a commit lands.",
  stop: "Stop a broker",
};

// ---- the sections ----------------------------------------------------------------------------

export const commit = {
  title: "One commit for the whole step.",
  text:
    "A worker saves an order, tells shipping and sets a reminder. When each goes to a system of its own, a crash " +
    "in between leaves the work half done. QueenMQ writes all of it as one entry. Drag the line to where the " +
    "worker dies.",
  apart: "Four systems, four commits",
  together: "QueenMQ, one commit",
  line: "the worker dies here",
  slider: "Where the worker dies",
  fine:
    "Kafka’s own transactions can join the send and the offset; Redis and the reminder stay outside. In QueenMQ " +
    "[a transaction is one call, not a SQL session](/writing-applications/transactions/), and your own database " +
    "stays outside it.",
  /** For the twin: what a reader finds by dragging the line (src/scripts/home/stop.ts). */
  outcome:
    "On the page a line can be dragged through both programs. With four systems, a worker that dies between the " +
    "send and the last commit leaves the customer with 2 parcels, or 2 parcels and 2 reminders, because the next " +
    "try sends again. With QueenMQ the customer gets 1 parcel and 1 reminder wherever the worker dies.",
};

export const scale = {
  title: "Add brokers while it runs.",
  text:
    "A cluster grows by groups of three brokers. Each group keeps its own namespaces: queues, with their state, " +
    "timers and locks. No group waits for another, so each one you add brings 2 to 3 million messages a second more.",
  chart: { title: "Messages a second, by number of brokers", conditions: "256 bytes, three copies" },
  alt:
    "Messages a second against the number of brokers, a straight line. For ten minutes: 3 brokers carried 3 million, " +
    "18 carried 18 million, 45 carried 44.9 million. For about an hour: 3 brokers carried 2 million, 60 carried 48.9 million.",
  grow: "Start another group",
  move: "Move a namespace there, while it is in use",
  after:
    "Its messages are copied while it works. Writes wait only for the last part and the state, then go on in the new " +
    "group. A transaction that touches two groups still commits whole.",
  fine:
    "Each broker has 32 cores and network disks. The 60 had a larger log cache and higher memory limits than the " +
    "defaults, and checked for duplicates over 15 minutes instead of an hour. At 45 brokers 14 of the 15 groups kept " +
    "up with their load, at 60 brokers 16 of the 20.",
};

export const speed = {
  title: "As fast with ten million queues.",
  text:
    "Give every customer a queue, and a slow one delays nobody else. You never choose how many: the first message " +
    "creates it. Up to about ten thousand queues Kafka is faster. Beyond that it no longer keeps up, and QueenMQ " +
    "stays as it was.",
  chart: {
    title: "From push to read, for 99 of 100 messages",
    conditions: "3 million messages a second on three brokers",
  },
  alt:
    "Time from push to read against the number of queues. QueenMQ stays between 16 and 29 milliseconds from 100 queues " +
    "to 10 million. Kafka takes 8 milliseconds up to 1,000 queues, 22 at 10,000, and no longer carries 3 million " +
    "messages a second from 25,000.",
  facts: [
    { figure: "4.5 million", words: "messages a second, the most that three brokers carried" },
    { figure: "288,000", words: "messages a second in transactions of ten. Kafka kept up with 36,000" },
    { figure: "3 ms", words: "to commit one of those transactions, and 5 ms for 99 of 100" },
    { figure: "1 billion", words: "queues on 60 brokers, at 20 million messages a second for an hour" },
  ],
  fine:
    "A queue here is one ordered line of messages, what Kafka calls a partition. Three brokers have 24 cores and " +
    "local disks each; the 60 are the ones above. QueenMQ writes to disk before it answers; Kafka, with its own " +
    "defaults, does not. [All the numbers, and how they were measured](/benchmarks/)",
};

/** What it takes the place of. Each has its program in home-code.ts (`REPLACES`), under the same id. */
export const less = {
  title: "Less to run.",
  text:
    "You run these because the parts of a step commit apart. Pick one to see what takes its place. You keep your " +
    "database.",
  more: "How it works",
  /** The one that is open when the page is. */
  open: "locks",
  items: [
    {
      id: "broker",
      name: "A broker",
      text:
        "Kafka, RabbitMQ or SQS. QueenMQ is one itself: any number of readers, replay from any point. Your Kafka " +
        "clients keep their code and change this line.",
      href: "/integrations/kafka/",
    },
    {
      id: "debezium",
      name: "Debezium",
      text: "Every change of a PostgreSQL table becomes a message. The broker does it: one call, and no Kafka Connect.",
      href: "/integrations/postgres/",
    },
    {
      id: "locks",
      name: "Redis locks",
      text: "A lock that knows about your work: the push below commits only while the lock is still yours.",
      href: "/writing-applications/kv-locks-timers/",
    },
    {
      id: "cron",
      name: "Cron jobs",
      text: "A timer is a message that arrives later. It has a key, so you can move it or cancel it.",
      href: "/patterns/delayed-messages/",
    },
    {
      id: "retries",
      name: "A retry table",
      text:
        "Throw, and the message comes back after a delay. After three failures it goes to the dead letters, and the " +
        "queue moves on.",
      href: "/patterns/retries-dead-letters/",
    },
    {
      id: "idempotency",
      name: "An idempotency table",
      text: "Name the work. The same name a second time writes nothing.",
      href: "/writing-applications/transactions/",
    },
  ],
} as const;

export const tests = {
  title: "Tested under faults.",
  text:
    `Each ring is one test: real brokers under load and, in ${number(withFault)} of the ${number(allTests)}, something going ` +
    "wrong on purpose. The tests are our own, written with the Jepsen library.",
  alt: `${number(allTests)} rings, one for each test. All of them held.`,
  held: `All ${number(allTests)} held.`,
  pick: "Pick a ring to read its test.",
};

/** The console, a word JavaScript already uses. */
export const theConsole = {
  title: "The console is included.",
  text:
    "Every broker serves it, on the port you already opened: queues, messages, dead letters, state, timers and one " +
    "health score.",
  /** A real capture of the 60 brokers under load, wide and on a phone, never retouched. */
  picture: {
    wide: { src: "/screenshots/console-60-brokers.png", width: 2400, height: 1363 },
    phone: { src: "/screenshots/console-60-brokers-phone.png", width: 1040, height: 1584 },
  },
  alt:
    "The console’s Overview: the cluster is up, 60 of 60 nodes are voting, 48,500,068 messages a second come in and " +
    "48,499,697 are acked, in 200,000,000 partitions, with 43,920,604,300 messages stored.",
  caption: "The 60 brokers from the top of this page, 65 minutes into their run.",
};

export const begin = {
  title: "Start with one broker.",
  text: "One Rust binary, Apache-2.0. It stores and replicates its own data, so there is nothing else to install.",
  run: { title: "Run it", after: "The console opens at localhost:6632. 3.0.0-rc.2 is the release candidate: for production, use 2.12.4 until 3.0.0 is out." },
  write: {
    title: "Write a step",
    after:
      "In your language, or with the Kafka client you already have. [The five-minute guide](/writing-applications/) " +
      "has the rest.",
  },
  agent: {
    title: "Or let your coding agent write it",
    command: "claude mcp add --transport http queen https://queenmq.com/mcp",
    after: "It learns the model, the traps, and the examples that run.",
  },
  languages: "Language",
  kafka: {
    label: "Kafka clients",
    text: "Turn on the Kafka port. Producers and consumers work unchanged, on the same queues as everybody else.",
  },
};

/** The talk for a reader who knows another broker: built by webdoc/talks/, served from public/. */
const TALK = "/talks/coming-from-another-broker/";

export const foot: { text: string; links: readonly SiteLink[] } = {
  text: "In production at [Smartness](https://www.smartness.com/en), where QueenMQ is built.",
  links: [
    { label: "Docs", href: "/introduction/" },
    { label: "The book", href: "/book/" },
    { label: "The talk", href: TALK },
    { label: "Patterns", href: "/patterns/" },
    { label: "Compare", href: "/introduction/compare/" },
    { label: "Benchmarks", href: "/benchmarks/" },
    { label: "Tests", href: "/benchmarks/jepsen/" },
    // The blog is here from the moment the site's own list has it.
    ...SITE_NAV.filter((l) => l.href === "/blog/"),
    GITHUB,
  ],
};

// ---- for the markdown twin -----------------------------------------------------------------------

/** The book, first of where to go next (public/book/, book/build.sh --publish). */
export const book = {
  title: "The little book of QueenMQ",
  body:
    "The full story in one free PDF, written by the authors of QueenMQ: why we built it, " +
    "how to build with it, how to run it in production, and how it works under the hood.",
  href: "/book/",
};

export const start: { title: string; body: string; href: string }[] = [
  { title: "Write applications", body: "Every client feature, one page each, with runnable code in six languages.", href: "/writing-applications/" },
  { title: "Pick a client", body: "Six SDKs, plain HTTP/curl, queenctl, or an embedded Rust broker.", href: "/writing-applications/clients/" },
  { title: "The model", body: "Entity partitions, leases, atomic transactions, and a plain HTTP API.", href: "/introduction/model/" },
  { title: "Patterns", body: "Work queues, pub/sub, request/reply, workflows, rate limits, and more.", href: "/patterns/" },
  { title: "Kafka, PostgreSQL, S3", body: "Built-in Kafka protocol port, PostgreSQL connectors, and S3 export.", href: "/integrations/" },
  { title: "Compare", body: "Side by side against Kafka, RabbitMQ, SQS, Pulsar, and Temporal, and when to pick them.", href: "/introduction/compare/" },
  { title: "Coming from another broker?", body: "A talk for a reader who knows one.", href: TALK },
];

/** The last line of the markdown twin, as of the README. */
export const closing = "Nothing happens halfway.";
