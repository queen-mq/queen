/**
 * The tour: QueenMQ explained in the console's frame. The homepage is its
 * Overview; every other part is one page, /tour/<part>/: what the part can do,
 * one row per feature, each row a link to the docs section that says it in
 * full. No code on these pages: the docs have it, in six languages.
 *
 * Nothing here is new copy where a source already says it:
 *   - Queues to Connectors are the map (src/lib/map.ts): every core and feature
 *     with its label, its few words (`brief`), other brokers' names and docs
 *     link, and the "I want to" goals as Patterns;
 *   - Cluster's numbers and Commit's limit are the homepage's (src/lib/home.ts);
 *   - the hero's window is a step of the programs that run (src/lib/book-code.ts).
 * What is written here: each part's opening lines, and the rows of Cluster and
 * Start, which point at docs pages the map does not hold. No em dashes
 * (scripts/check-prose.mjs reads this file).
 */

import { existsSync } from "node:fs";
import { join } from "node:path";
import { cores, goals, intro as mapIntro, type CoreId, type MapEntry } from "./map";
import { SDK_LANGS, sdkCode, type SdkId } from "./book-code";
import { IMAGE, proof, proven, trust } from "./home";
import { drawCode, escapeHtml, excerpt } from "./tour-paint";

export type PartId =
  | "overview"
  | "queues"
  | "consume"
  | "streams"
  | "state"
  | "commit"
  | "patterns"
  | "connectors"
  | "cluster"
  | "start";

export interface TourPart {
  id: PartId;
  title: string;
  /** An icon of the console's set (app/src/ui/icons.js). */
  icon: string;
  /** G, then this key, opens the part. */
  key: string;
  /** What the part holds, in a few words: the rail's tooltip, the page's title, the homepage's markdown. */
  blurb?: string;
  /** The docs page that says the part in full (the homepage's markdown). */
  docs?: { href: string; label: string };
  /** "/" for the Overview, /tour/<id>/ for the others. */
  href: string;
}

/** One feature: its name, its few words, and the docs section that says it in full. */
export interface PartRow {
  label: string;
  /** The few words, as HTML: `code` is set as code. */
  html: string;
  href: string;
}

/** A group of the part: a core of the map, the goals, or a docs section. */
export interface PartCard {
  id: string;
  title: string;
  icon: string;
  /** The docs page of the whole group. */
  docs: string;
  /** The line under the title, as HTML, when the part has more than one card. */
  lead?: string;
  rows: PartRow[];
  /** The width of the names' column, in px, when the names are long. */
  names?: number;
}

/** A part's page: the opening card, what sits beside it, and the groups. */
export interface PartPage {
  part: TourPart;
  /** The opening lines, as HTML; a command is set as code. */
  lines: { html: string; command?: boolean }[];
  /** Beside the lines: what other brokers call these, or the part's numbers. */
  side?: { label: string; rows: { name: string; value: string }[]; numbers?: boolean };
  cards: PartCard[];
  /** The one step that commits together, in code, under the rows (Commit's page). */
  step?: boolean;
  /** The page's description, plain text. */
  description: string;
}

// ---- words: the map's text may hold `code` ------------------------------------

/** The map's words as HTML: `code` is set as code, a markdown link keeps its words. */
export function inline(s: string | undefined): string {
  const text = (s ?? "").replace(/\[([^\]]+)\]\([^)]+\)/g, "$1");
  return escapeHtml(text).replace(/`([^`]+)`/g, "<code>$1</code>");
}

/** The same words as plain text, for a description. */
export function plain(s: string | undefined): string {
  return (s ?? "").replace(/\[([^\]]+)\]\([^)]+\)/g, "$1").replace(/`([^`]+)`/g, "$1");
}

// ---- the parts ------------------------------------------------------------------

interface PartSpec {
  id: PartId;
  title: string;
  icon: string;
  key: string;
  blurb?: string;
  docs?: { href: string; label: string };
}

const PARTS_SPEC: PartSpec[] = [
  { id: "overview", title: "Overview", icon: "overview", key: "o" },
  {
    id: "queues",
    title: "Queues",
    icon: "queues",
    key: "q",
    blurb: "a FIFO queue per entity",
    docs: { href: "/writing-applications/queues/", label: "Every queue option" },
  },
  {
    id: "consume",
    title: "Consume",
    icon: "group",
    key: "c",
    blurb: "groups, acks, replay",
    docs: { href: "/writing-applications/pop/", label: "Groups, leases and acks" },
  },
  {
    id: "streams",
    title: "Streams",
    icon: "streams",
    key: "s",
    blurb: "windows over a queue or the feed",
    docs: { href: "/writing-applications/streams/", label: "Streams" },
  },
  {
    id: "state",
    title: "State",
    icon: "state",
    key: "k",
    blurb: "key-value, locks, timers",
    docs: { href: "/writing-applications/kv-locks-timers/", label: "KV, locks and timers" },
  },
  {
    id: "commit",
    title: "Commit",
    icon: "check",
    key: "t",
    blurb: "all of it, one transaction",
    docs: { href: "/writing-applications/transactions/", label: "Transactions" },
  },
  {
    id: "patterns",
    title: "Patterns",
    icon: "actions",
    key: "p",
    blurb: `${goals.length} jobs, done with these parts`,
    docs: { href: "/patterns/", label: "Patterns" },
  },
  {
    id: "connectors",
    title: "Connectors",
    icon: "connectors",
    key: "n",
    blurb: "PostgreSQL, MySQL, S3, Kafka",
    docs: { href: "/integrations/", label: "Kafka, PostgreSQL, S3" },
  },
  {
    id: "cluster",
    title: "Cluster",
    icon: "cluster",
    key: "l",
    blurb: "Raft, one binary per node",
    docs: { href: "/benchmarks/", label: "Benchmarks" },
  },
  {
    id: "start",
    title: "Start",
    icon: "to",
    key: "r",
    blurb: "run a node, then add the client",
    docs: { href: "/writing-applications/", label: "Write applications" },
  },
];

/** The rail draws a line after these parts. */
export const RAIL_BREAK_AFTER = new Set<PartId>(["overview", "streams", "commit", "patterns"]);
/** A phone's bottom bar: these parts, then More. */
export const PHONE_PARTS: PartId[] = ["overview", "queues", "state", "patterns"];

const partHref = (id: PartId) => (id === "overview" ? "/" : `/tour/${id}/`);

/** Every part, in the rail's order, the Overview first. */
export function tourParts(): TourPart[] {
  return PARTS_SPEC.map((s) => ({ ...s, href: partHref(s.id) }));
}

export function tourPart(id: PartId): TourPart {
  const p = tourParts().find((x) => x.id === id);
  if (!p) throw new Error(`tour: no part "${id}"`);
  return p;
}

/** The parts before and after one, for J and K: the Overview first, Start last. */
export function neighbours(id: PartId): { prev?: TourPart; next?: TourPart } {
  const all = tourParts();
  const i = all.findIndex((p) => p.id === id);
  return { prev: all[i - 1], next: all[i + 1] };
}

// ---- what each page says -------------------------------------------------------------

/** What other brokers call the entries a part opens with: every name of each, at most three a broker. */
function elsewhere(ids: string[], brokers: string[]): { name: string; value: string }[] {
  const entries = ids.map((id) => {
    const e = [...cores, ...cores.flatMap((c) => c.items)].find((x) => x.id === id);
    if (!e) throw new Error(`tour: the map has no entry "${id}"`);
    return e;
  });
  return brokers.map((b) => {
    const names = [...new Set(entries.flatMap((e) => e.aka?.[b] ?? []))].slice(0, 3);
    if (!names.length) throw new Error(`tour: no entry of ${ids.join(", ")} names what ${b} calls it`);
    return { name: b, value: names.join(", ") };
  });
}

/** A docs page the row sends you to must be there: src/content/docs holds every one. */
function checkPage(href: string, where: string): string {
  const path = href.split("#")[0].replace(/^\/|\/$/g, "");
  const base = join(process.cwd(), "src", "content", "docs", path);
  if (![".mdx", ".md", "/index.mdx", "/index.md"].some((x) => existsSync(base + x))) {
    throw new Error(`tour: ${where} links to ${href}, which no page in src/content/docs is`);
  }
  return href;
}

function entryRow(e: MapEntry, where: string): PartRow {
  if (!e.brief) throw new Error(`tour: the map's "${e.id}" has no brief, the few words of its row on ${where}`);
  return { label: e.label, html: inline(e.brief), href: checkPage(e.docs, where) };
}

/** A card for each core of the map the part holds; its own line goes under its title when there are several. */
function coreCards(part: PartId, ids: CoreId[], icons: string[]): PartCard[] {
  const where = `/tour/${part}/`;
  return ids.map((id, i) => {
    const c = cores.find((x) => x.id === id);
    if (!c) throw new Error(`tour: the map has no core "${id}"`);
    if (ids.length > 1 && !c.brief) throw new Error(`tour: the map's core "${id}" has no brief, the line under its card's title`);
    return {
      id,
      title: c.label,
      icon: icons[i],
      docs: checkPage(c.docs, where),
      lead: ids.length > 1 ? inline(c.brief) : undefined,
      rows: c.items.map((e) => entryRow(e, where)),
    };
  });
}

/** A card the map does not hold: rows that send you to docs pages. */
function handCard(part: PartId, card: Omit<PartCard, "rows" | "lead"> & { lead: string; rows: [string, string, string][] }): PartCard {
  const where = `/tour/${part}/`;
  return {
    ...card,
    docs: checkPage(card.docs, where),
    lead: escapeHtml(card.lead),
    rows: card.rows.map(([label, words, href]) => ({ label, html: inline(words), href: checkPage(href, where) })),
  };
}

const text = (s: string) => ({ html: inline(s) });
const core = (id: CoreId) => cores.find((c) => c.id === id)!;

function buildPage(part: TourPart): Omit<PartPage, "part" | "description"> {
  switch (part.id) {
    case "queues":
      return {
        lines: [
          text("A queue is a named set of partitions that share one configuration."),
          text("A partition is one entity: a customer, an order, a conversation. Order holds inside it, and a slow entity holds up no other."),
          text("Consuming does not delete: a queue is a log, kept for its retention."),
        ],
        side: { label: "Called elsewhere", rows: elsewhere(["queue", "partition"], ["Kafka", "Amazon SQS", "Google Pub/Sub", "NATS JetStream"]) },
        cards: coreCards("queues", ["push", "queue", "ephemeral"], ["push", "queues", "message"]),
      };
    case "consume":
      return {
        lines: [
          text(core("pop").line),
          text("A worker holds what it took for a lease, and its ack moves the cursor."),
          text("For workers that compete for jobs, and for services that each want every event."),
        ],
        side: { label: "Called elsewhere", rows: elsewhere(["pop"], ["Kafka", "RabbitMQ", "Amazon SQS", "Google Pub/Sub"]) },
        cards: coreCards("consume", ["pop"], ["group"]),
      };
    case "streams":
      return {
        lines: [
          text(core("stream").line),
          text("Counting, summing and grouping over time in a normal process, with no separate stream processor."),
          text("In the JavaScript, Python, Go and Rust clients."),
        ],
        side: { label: "Called elsewhere", rows: elsewhere(["stream"], ["Kafka", "Also called"]) },
        cards: coreCards("streams", ["stream"], ["streams"]),
      };
    case "state":
      return {
        lines: [
          text("Keys and values in the same log as the messages, and the locks built on them."),
          text("A timer is a message scheduled for later, named by its queue and its key."),
          text("KV has no queries: the records you search stay in your database."),
        ],
        side: {
          label: "Called elsewhere",
          rows: elsewhere(["kv", "timers"], ["Redis", "NATS JetStream", "Azure Service Bus", "Also called"]),
        },
        cards: coreCards("state", ["kv", "timers"], ["state", "clock"]),
      };
    case "commit": {
      const limit = trust.rows.find((r) => r.title === "The limit");
      if (!limit) throw new Error('tour: the homepage\'s "Why trust it" has no "The limit" row');
      return {
        lines: [text(core("transaction").line), text(core("transaction").use), text(limit.body)],
        side: { label: "Called elsewhere", rows: elsewhere(["transaction"], ["Kafka", "Also called"]) },
        cards: coreCards("commit", ["transaction"], ["check"]),
        step: true,
      };
    }
    case "patterns":
      return {
        lines: [
          text(`${goals.length} jobs, each done with these parts.`),
          text("Each pattern page has a real case and the code that solves it, in six languages."),
        ],
        cards: [
          {
            id: "goals",
            title: mapIntro.goalsLabel,
            icon: "actions",
            docs: checkPage("/patterns/", "/tour/patterns/"),
            names: 240,
            rows: goals.map((g) => {
              if (!g.brief) throw new Error(`tour: the map's goal "${g.id}" has no brief`);
              return { label: g.label, html: inline(g.brief), href: checkPage(g.href, "/tour/patterns/") };
            }),
          },
        ],
      };
    case "connectors":
      return {
        lines: [text(core("connectors").line), text("No other process runs. A connector is configured on the broker, not in your code.")],
        side: { label: "Called elsewhere", rows: elsewhere(["connectors"], ["Kafka", "Also called"]) },
        cards: coreCards("connectors", ["connectors"], ["connectors"]),
      };
    case "cluster": {
      const num = (figure: string) => {
        const p = proof.find((x) => x.figure === figure);
        if (!p) throw new Error(`tour: the homepage's numbers have no "${figure}"`);
        return { name: p.unit.charAt(0).toUpperCase() + p.unit.slice(1), value: p.figure };
      };
      // "568 Jepsen tests" / "On 2.12, all valid. ..." on the homepage: the count and the release, read from there
      const jepsen = proven.find((p) => /Jepsen/.test(p.title));
      const tests = jepsen?.title.match(/^\d+/)?.[0];
      const release = jepsen?.body.match(/^On ([\d.]+), all valid\./)?.[1];
      if (!jepsen || !tests || !release) throw new Error("tour: the homepage's proof has no Jepsen count or release");
      return {
        lines: [
          text(
            "One Rust binary, replicated with Raft, Apache-2.0. Queues, state, timers and locks all live in one log, " +
              "so a step that touches several of them is one entry of it.",
          ),
          text("A write is confirmed only after two nodes have written it to disk (fsync)."),
        ],
        side: {
          label: "On three nodes, every write on two disks",
          numbers: true,
          rows: [num("3M msg/s"), num("1M msg/s"), num("4 ms"), { name: "Jepsen tests, all valid", value: tests }],
        },
        cards: [
          handCard("cluster", {
            id: "manage",
            title: "Manage clusters",
            icon: "settings",
            docs: "/manage/",
            names: 170,
            lead: "A broker starts with no settings; most installations change very few.",
            rows: [
              ["Docker", "Three nodes with Docker Compose", "/manage/docker/"],
              ["Kubernetes", "A StatefulSet, with a Helm chart or the operator", "/manage/kubernetes/"],
              ["Operator", "Rolls upgrades one node at a time", "/manage/operator/"],
              ["Terraform", "Queues, tenants and keys as resources", "/manage/terraform/"],
              ["Security", "JWT, TLS, API keys and encryption", "/manage/security/"],
              ["Tenants", "API keys and quotas per customer", "/manage/tenants/"],
              ["Client tokens", "Browsers and devices, each to its own queues", "/manage/client-tokens/"],
              ["Upgrade and monitor", "One node at a time, the way back open", "/manage/upgrades-monitoring/"],
              ["Backups", "Back up a node while it runs", "/manage/backups/"],
              ["Recovery", "A node down, a majority down: the steps", "/manage/recovery/"],
              ["Standby cluster", "A second cluster to fail over to", "/manage/standby/"],
            ],
          }),
          handCard("cluster", {
            id: "architecture",
            title: "Architecture",
            icon: "cluster",
            docs: "/architecture/",
            names: 170,
            lead: "A node is one process; every write is decided once, on its tenant's leader.",
            rows: [
              ["Raft", "Elections, timings and snapshots", "/architecture/raft/"],
              ["Write path", "Admission, batch, plan, apply", "/architecture/write-path/"],
              ["Leader and followers", "The leader orders writes; followers answer reads", "/architecture/leader-followers/"],
              ["Storage", "The files on disk, down to their bytes", "/architecture/storage/"],
              ["Memory state", "What each node keeps in memory", "/architecture/memory-state/"],
            ],
          }),
          handCard("cluster", {
            id: "benchmarks",
            title: "Benchmarks",
            icon: "workload",
            docs: "/benchmarks/",
            names: 170,
            lead: "Three GCP nodes, local NVMe; Kafka, Pulsar and Redpanda on the same machines.",
            rows: [
              ["Against Kafka", "Kafka, Pulsar and Redpanda, same nodes", "/benchmarks/queen-vs-kafka/"],
              ["Partitions", "From 10 to 10,000,000 partitions", "/benchmarks/partitions/"],
              ["Transactions", "Exactly-once, against Kafka", "/benchmarks/transactions/"],
              ["Jepsen", `${tests} tests, all valid on ${release}`, "/benchmarks/jepsen/"],
              ["Soak", "Hours under kill -9", "/benchmarks/soak/"],
            ],
          }),
        ],
      };
    }
    case "start":
      return {
        lines: [
          text("One binary serves the HTTP API and the dashboard on one port."),
          { html: escapeHtml(`docker run -p 6632:6632 ${IMAGE}`), command: true },
          text("Then add the client for JavaScript, Python, Go, Rust, PHP or C++."),
        ],
        side: {
          label: "The broker",
          rows: [
            { name: "Port", value: "6632: the API and the dashboard" },
            { name: "Platforms", value: "linux/amd64, linux/arm64" },
            { name: "Clients", value: SDK_LANGS.map((l) => l.label).join(", ") },
            { name: "License", value: "Apache-2.0" },
          ],
        },
        cards: [
          handCard("start", {
            id: "next",
            title: "Where to go from here",
            icon: "to",
            docs: "/writing-applications/",
            lead: "Every code block on these pages runs against a real node.",
            rows: [
              ["Write applications", "Every feature of the client, one page each", "/writing-applications/"],
              ["Pick a client", "Six SDKs, curl and queenctl", "/writing-applications/clients/"],
              ["The model", "Partitions, leases, transactions, plain HTTP", "/introduction/model/"],
              ["Patterns", "Work queue, pub/sub, request/reply, workflows", "/patterns/"],
              ["Integrations", "Kafka, PostgreSQL and S3, inside the broker", "/integrations/"],
              ["Coding agents", "Your agent gets the rules and checks its code", "/writing-applications/ai-agents/"],
            ],
          }),
          handCard("start", {
            id: "introduction",
            title: "Introduction",
            icon: "overview",
            docs: "/introduction/",
            lead: "What QueenMQ is, what it promises, and when to pick something else.",
            rows: [
              ["The little book", "The whole story in one free PDF", "/book/"],
              ["Guarantees", "What QueenMQ promises, and what it does not", "/introduction/guarantees/"],
              ["Compare", "Against Kafka, RabbitMQ, SQS and Temporal", "/introduction/compare/"],
              ["When not to use it", "The one exception, and what to use instead", "/introduction/when-not-to-use/"],
              ["Why it exists", "From a Postgres table to a log", "/introduction/why/"],
            ],
          }),
        ],
      };
    default:
      throw new Error(`tour: the Overview is the homepage, not a part page`);
  }
}

/** The parts that have a page of their own: all but the Overview. */
export function partIds(): PartId[] {
  return PARTS_SPEC.map((p) => p.id).filter((id) => id !== "overview");
}

/** A part's page: what it says and the docs it sends you to. */
export function partPage(id: PartId): PartPage {
  const part = tourPart(id);
  const page = buildPage(part);
  const description = page.lines
    .filter((l) => !l.command)
    .map((l) => l.html.replace(/<[^>]+>/g, "").replace(/&amp;/g, "&").replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&#39;/g, "'"))
    .join(" ");
  return { part, ...page, description };
}

/**
 * The page's title, before the site's " | QueenMQ": the part and what it holds,
 * so a search result says where it lands. scripts/check-seo.mjs wants 30 to 65
 * characters with the suffix.
 */
export function partTitle(part: TourPart): string {
  return part.blurb ? `${part.title}: ${part.blurb}` : part.title;
}

/** The six programs behind every snippet of the site: the language menu links the one in the page's language. */
export const PROGRAMS = SDK_LANGS.map((l) => ({
  lang: l.id,
  label: l.label,
  href: `https://github.com/queen-mq/queen/blob/master/examples/tutorials/${l.files[0]}`,
}));

// ---- the hero's window: one step of the programs, in six languages ----------------------

export interface CodeVariant {
  lang: SdkId;
  label: string;
  /** The code, drawn; null when the language has no code for the step. */
  html: string | null;
  /** The sentence shown instead of code. */
  note: string | null;
}

/** The transaction step shows its transaction alone: from the line that starts it to the one that commits it. */
const TX: [RegExp, RegExp] = [/TimerSchedule reminder|transaction\(\)/i, /commit\(/i];

/**
 * The Overview's hero window: the step that commits together, the transaction
 * step of the five-minute programs (the same tested region in all six
 * languages, cut to its transaction), its JavaScript as text for the markdown
 * twin, and the docs page that explains it. A change that takes the step out of
 * a program fails the build here.
 */
export function heroStep(): { variants: CodeVariant[]; js: string; href: string } {
  const where = "the Overview's hero (src/lib/tour.ts)";
  const variants: CodeVariant[] = sdkCode("transaction", where).map((v) =>
    v.code === null
      ? { lang: v.lang.id, label: v.lang.label, html: null, note: v.note }
      : { lang: v.lang.id, label: v.lang.label, html: drawCode(excerpt(v.code, ...TX), v.lang.id, null), note: null },
  );
  const js = sdkCode("transaction", where).find((v) => v.lang.id === "js")?.code;
  if (!js) throw new Error("tour: the five-minute program has no JavaScript transaction step");
  return { variants, js: excerpt(js, ...TX), href: checkPage(core("transaction").docs, "the hero") };
}
