/**
 * The tour: QueenMQ explained in the console's frame, one part per screen. The
 * homepage is its Overview; every topic is its own page, /tour/<part>/<topic>/.
 *
 * Nothing here is new copy where a source already says it:
 *   - Queues to Connectors are the map (src/lib/map.ts): every core and feature
 *     with its words, settings, other brokers' names and docs link, and the 14
 *     "I want to" goals as Patterns;
 *   - every snippet is a step of the programs that run (src/lib/book-code.ts), in
 *     six languages, or the docs page's own example where the map names one;
 *   - Cluster and Start read the homepage's numbers, proof and links
 *     (src/lib/home.ts);
 *   - the pictures are the book's (figures/src, built into public/figures).
 * What is written here: the parts, which picture shows what, and the few lines
 * of Cluster and Start that no other page has. No em dashes
 * (scripts/check-prose.mjs reads this file).
 */

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { cores, goals, type CoreId, type MapEntry } from "./map";
import { SDK_LANGS, sdkCode, type SdkId } from "./book-code";
import { IMAGE, book, closing, nextSection, proof, proofSection, proven, start } from "./home";
import { drawCode, escapeHtml, excerpt, litLines, type PaintLang } from "./tour-paint";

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
  /** What the part holds, in a few words: the Overview's list and the rail's tooltip. */
  blurb?: string;
  /** The docs page under the part's list. */
  docs?: { href: string; label: string };
  /** The address of its first stop: the part is that page. */
  href: string;
  topics: TourTopic[];
}

export interface TourFigure {
  id: string;
  alt: string;
  height: number;
  caption: string;
}

export interface CodeVariant {
  lang: SdkId;
  label: string;
  /** The code, drawn; null when the language has no code for the step. */
  html: string | null;
  /** The sentence shown instead of code. */
  note: string | null;
  /** Some lines are lit: the others fade. */
  lit: boolean;
}

export interface CodeBox {
  caption: string;
  /**
   * `lang`: one variant per language, shown in the language the page is set to.
   * Anything else is the kind of a box that is the same in every language
   * ("Shell", "HTTP", "JavaScript").
   */
  kind: string;
  variants: CodeVariant[];
  /** The box of a fixed kind. */
  single?: string;
  /** Languages with no code: the copy button hides for them. */
  missing: SdkId[];
}

export type Block =
  | { kind: "p"; html: string; dim?: boolean; closing?: boolean; program?: boolean }
  | { kind: "steps"; items: { html: string; href?: string; label?: string }[] }
  | { kind: "sets"; name: string; head: string; rows: { name: string; html: string }[] }
  | { kind: "code"; box: CodeBox }
  | { kind: "nums"; rows: { figure: string; unit: string; body: string; href: string }[] }
  | { kind: "facts"; rows: { title: string; body: string; href: string }[] }
  | { kind: "book"; title: string; body: string; href: string }
  | { kind: "grid"; rows: { title: string; body: string; href: string }[] };

export interface TourTopic {
  part: PartId;
  /** The last segment of its address. */
  id: string;
  title: string;
  icon: string;
  /** A core of the map: its row is bold, first of its group. */
  core: boolean;
  /** A space in the list before this row: a new group. */
  gapBefore: boolean;
  href: string;
  /** What the list's filter matches: the name, other brokers' names, the settings. */
  keywords: string;
  /** One or two sentences, plain text: the page's description. */
  description: string;
  since?: string;
  blocks: Block[];
  figure?: TourFigure;
  docs?: { href: string; label: string };
  /** "Called elsewhere: Kafka produce, ..." as HTML. */
  aka?: string;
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
  /** The map's cores this part holds, in order. */
  groups?: CoreId[];
  /** The map's goals. */
  goals?: true;
}

const PARTS_SPEC: PartSpec[] = [
  { id: "overview", title: "Overview", icon: "overview", key: "o" },
  {
    id: "queues",
    title: "Queues",
    icon: "queues",
    key: "q",
    blurb: "a FIFO queue per entity",
    groups: ["push", "queue", "ephemeral"],
    docs: { href: "/writing-applications/queues/", label: "Every queue option" },
  },
  {
    id: "consume",
    title: "Consume",
    icon: "group",
    key: "c",
    blurb: "groups, acks, replay",
    groups: ["pop"],
    docs: { href: "/writing-applications/pop/", label: "Groups, leases and acks" },
  },
  {
    id: "streams",
    title: "Streams",
    icon: "streams",
    key: "s",
    blurb: "windows over a queue or the feed",
    groups: ["stream"],
    docs: { href: "/writing-applications/streams/", label: "Streams" },
  },
  {
    id: "state",
    title: "State",
    icon: "state",
    key: "k",
    blurb: "key-value, locks, timers",
    groups: ["kv", "timers"],
    docs: { href: "/writing-applications/kv-locks-timers/", label: "KV, locks and timers" },
  },
  {
    id: "commit",
    title: "Commit",
    icon: "check",
    key: "t",
    blurb: "all of it, one transaction",
    groups: ["transaction"],
    docs: { href: "/writing-applications/transactions/", label: "Transactions" },
  },
  {
    id: "patterns",
    title: "Patterns",
    icon: "actions",
    key: "p",
    blurb: `${goals.length} jobs, done with these parts`,
    goals: true,
    docs: { href: "/patterns/", label: "Patterns" },
  },
  {
    id: "connectors",
    title: "Connectors",
    icon: "connectors",
    key: "n",
    blurb: "PostgreSQL, MySQL, S3, Kafka",
    groups: ["connectors"],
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
  { id: "start", title: "Start", icon: "to", key: "r", docs: { href: "/writing-applications/", label: "Write applications" } },
];

/** The rail draws a line after these parts. */
export const RAIL_BREAK_AFTER = new Set<PartId>(["overview", "streams", "commit", "patterns"]);
/** A phone's bottom bar: these parts, then More. */
export const PHONE_PARTS: PartId[] = ["overview", "queues", "state", "patterns"];

// ---- which picture shows what -------------------------------------------------------

/** The book's figure that shows a feature or a goal, by its id on the map. */
const FIGMAP: Record<string, string> = {
  answers: "push-verdicts",
  "buffered-push": "push-buffer",
  queue: "queue-anatomy",
  lease: "lease-cycle",
  "burst-window": "chat-burst",
  retention: "short-lived-partitions",
  ephemeral: "request-reply",
  pop: "queue-mode-vs-groups",
  "consumer-groups": "cursor-per-group",
  "group-start": "subscription-start",
  "one-or-batch": "batch-ack-rule",
  worker: "consume-loop",
  conflation: "last-value",
  "four-answers": "retry-dlq",
  stream: "stream-cycle",
  windows: "window-shapes",
  gate: "sms-gate",
  lock: "singleton",
  guard: "lock-fence",
  schedule: "timer-reminder",
  transaction: "one-step-one-commit",
  "postgres-source": "pg-source",
  "postgres-sink": "pg-sink",
  "s3-sink": "s3-sink",
  kafka: "kafka-mapping",
  "goal-work": "work-queue",
  "goal-pubsub": "pubsub",
  "goal-workflow": "order-workflow",
  "goal-reply": "request-reply",
  "goal-later": "timer-reminder",
  "goal-once": "singleton",
  "goal-retry": "webhook-retries",
  "goal-latest": "last-value",
  "goal-burst": "chat-burst",
  "goal-rate": "sms-gate",
  "goal-window": "window-shapes",
  "goal-cdc": "pg-source",
  "goal-kafka": "kafka-mapping",
};

/** The program step that does each goal: the patterns pages show the same ones. */
const GOALCODE: Record<string, string> = {
  "goal-work": "uc-work",
  "goal-pubsub": "uc-pubsub",
  "goal-workflow": "uc-order",
  "goal-reply": "uc-reply",
  "goal-later": "uc-reminder",
  "goal-once": "uc-singleton",
  "goal-retry": "uc-webhook",
  "goal-latest": "uc-latest",
  "goal-burst": "uc-chat",
  "goal-rate": "uc-rate",
  "goal-window": "stream",
};

/** A sentence a topic keeps beside the map's words. */
const EXTRA: Record<string, string> = {
  push:
    "Partitions are for ordering. Not for scaling. In Kafka you choose a number of partitions and hash keys " +
    "onto them, so a slow customer holds up every customer that shares its partition.",
};

/** The transaction step shows its transaction alone: from the line that starts it to the one that commits it. */
const TX: [RegExp, RegExp] = [/TimerSchedule reminder|transaction\(\)/i, /commit\(/i];

// ---- the pictures ---------------------------------------------------------------------

let figIndex: Record<string, { alt: string; height: number }> | null = null;

function figure(id: string, caption?: string): TourFigure {
  // public/figures is written by `node ../figures/build.mjs --site public/figures`,
  // which `pnpm build` and `pnpm dev` run first (see src/components/Fig.astro).
  figIndex ??= JSON.parse(readFileSync(join(process.cwd(), "public", "figures", "index.json"), "utf8"));
  const fig = figIndex![id];
  if (!fig) throw new Error(`tour: no figure "${id}" in figures/src`);
  // The caption: the figure's first sentence, whole.
  return { id, alt: fig.alt, height: fig.height || 400, caption: caption ?? fig.alt.split(/(?<=\.)\s/)[0] };
}

// ---- the code boxes -------------------------------------------------------------------

const PROGRAM = ["From the five-minute guide", "From the client guide", "From the patterns"];

/** The names in a feature's settings that are code (`.call(...)`, camelCase, snake_case): the lines to light. */
function settingTokens(e: MapEntry): string[] {
  const toks: string[] = [];
  for (const s of e.settings ?? []) {
    const name = s.name.trim();
    const m = name.match(/^\.?([A-Za-z_]\w*)/);
    if (!m || m[1].length < 4) continue;
    if (name.startsWith(".") || name.includes("(") || /[a-z][A-Z]/.test(name) || name.includes("_")) toks.push(m[1]);
  }
  return toks;
}

/** One step of the programs in the six languages: the code that ran, lit where the topic is. */
function stepBox(step: string, where: string, opts: { tokens?: string[]; cut?: [RegExp, RegExp]; caption?: string } = {}): CodeBox {
  const variants = sdkCode(step, where);
  const jsFile = variants[0].file ?? "";
  const caption = opts.caption ?? PROGRAM[SDK_LANGS[0].files.findIndex((f) => jsFile.endsWith(f))] ?? "From the programs";
  const missing: SdkId[] = [];
  const out: CodeVariant[] = variants.map((v) => {
    if (v.code === null) {
      missing.push(v.lang.id);
      return { lang: v.lang.id, label: v.lang.label, html: null, note: v.note, lit: false };
    }
    const text = opts.cut ? excerpt(v.code, ...opts.cut) : v.code;
    const on = opts.tokens ? litLines(text, v.lang.id, opts.tokens) : null;
    return { lang: v.lang.id, label: v.lang.label, html: drawCode(text, v.lang.id, on), note: null, lit: on !== null };
  });
  return { caption, kind: "lang", variants: out, missing };
}

/** A box that is the same in every language: a command, a request, the docs' own example. */
function fixedBox(text: string, kind: string, caption: string): CodeBox {
  const lang: PaintLang = kind === "JavaScript" ? "js" : "sh";
  return { caption, kind, variants: [], single: drawCode(text, lang), missing: [] };
}

/** The command that adds the client, in the page's language. */
function installBox(): CodeBox {
  return {
    caption: "Add the client",
    kind: "lang",
    variants: SDK_LANGS.map((l) => ({ lang: l.id, label: l.label, html: drawCode(l.install, "sh"), note: null, lit: false })),
    missing: [],
  };
}

// ---- the topics --------------------------------------------------------------------------

const href = (part: PartId, id: string) => `/tour/${part}/${id}/`;

function akaLine(aka: Record<string, string[]> | undefined): string | undefined {
  if (!aka) return undefined;
  const bits = Object.entries(aka).map(
    ([k, v]) => `<b>${escapeHtml(k === "Also called" ? "also" : k)}</b> ${escapeHtml(v.join(", "))}`,
  );
  return `Called elsewhere: ${bits.join(" · ")}`;
}

function flatAka(e: MapEntry): string {
  return [...Object.values(e.aka ?? {}).flat(), ...(e.settings ?? []).map((s) => s.name)].join(", ");
}

function entryTopic(part: PartSpec, e: MapEntry, core: boolean, gapBefore: boolean): TourTopic {
  const where = `the tour's page ${href(part.id, e.id)} (src/lib/tour.ts)`;
  const blocks: Block[] = [{ kind: "p", html: inline(e.line) }];
  if (EXTRA[e.id]) blocks.push({ kind: "p", html: escapeHtml(EXTRA[e.id]) });
  if (e.use) blocks.push({ kind: "p", html: inline(e.use), dim: true });
  if (e.settings?.length) {
    blocks.push({
      kind: "sets",
      name: e.settingsName ?? "Setting",
      head: e.settingsHead ?? "Default",
      rows: e.settings.map((s) => ({ name: s.name, html: inline(s.value) })),
    });
  }
  if (e.code) {
    blocks.push({
      kind: "code",
      box: stepBox(e.code, where, { tokens: core ? undefined : settingTokens(e), cut: e.code === "transaction" ? TX : undefined }),
    });
  } else if (e.snippet) {
    const kind = ["js", "ts", "javascript"].includes(e.snippet.lang) ? "JavaScript" : e.snippet.code.includes("curl") ? "HTTP" : "Shell";
    blocks.push({ kind: "code", box: fixedBox(e.snippet.code, kind, "From the docs") });
  }
  return {
    part: part.id,
    id: e.id,
    title: e.label,
    icon: part.icon,
    core,
    gapBefore,
    href: href(part.id, e.id),
    keywords: `${e.label} ${flatAka(e)}`.toLowerCase(),
    description: plain(e.line),
    since: e.since,
    blocks,
    figure: FIGMAP[e.id] ? figure(FIGMAP[e.id]) : undefined,
    docs: e.docs ? { href: e.docs, label: "Docs" } : undefined,
    aka: akaLine(e.aka),
  };
}

/** Cluster: what runs, its numbers, and what backs them. */
function clusterTopics(): Omit<TourTopic, "part" | "href" | "core" | "gapBefore" | "keywords">[] {
  return [
    {
      id: "raft",
      title: "One binary, one log",
      icon: "cluster",
      description:
        "One Rust binary, replicated with Raft. Queues, state, timers and locks all live in one log, so a step " +
        "that touches several of them is one entry of it.",
      blocks: [
        {
          kind: "p",
          html:
            "One Rust binary, replicated with Raft, Apache-2.0. Queues, state, timers and locks all live in one " +
            "log, so a step that touches several of them is one entry of it.",
        },
        { kind: "p", dim: true, html: "A write is confirmed only after two nodes have written it to disk (fsync)." },
      ],
      figure: figure(
        "cluster-write",
        "A client pushes to the leader of three nodes. Once one follower has the entry on disk too, two of three " +
          "hold it: it is committed and the client gets its answer.",
      ),
    },
    {
      id: "numbers",
      title: "Numbers",
      icon: "workload",
      description: `What QueenMQ measured on three nodes, with the conditions. ${proofSection.lead}`,
      blocks: [
        { kind: "p", dim: true, html: escapeHtml(proofSection.lead) },
        { kind: "nums", rows: proof.map((p) => ({ ...p, href: p.href ?? proofSection.link.href })) },
      ],
      docs: { href: proofSection.link.href, label: proofSection.link.label },
    },
    {
      id: "proven",
      title: "Proven",
      icon: "check",
      description: proven.map((p) => `${p.title}: ${p.body}`).join(" "),
      blocks: [{ kind: "facts", rows: proven }],
    },
  ];
}

/** The six programs behind the snippets: the link under a snippet goes to the one in the page's language. */
export const PROGRAMS = SDK_LANGS.map((l) => ({
  lang: l.id,
  label: l.label,
  href: `https://github.com/queen-mq/queen/blob/master/examples/tutorials/${l.files[0]}`,
}));

/** Start: run a node, where to read next, and the MCP server. */
function startTopics(): Omit<TourTopic, "part" | "href" | "core" | "gapBefore" | "keywords">[] {
  const runLead =
    "One binary serves the HTTP API and the dashboard on one port. Open localhost:6632 and watch every step of " +
    "these pages land. Then add the client, in the language the page is set to.";
  const mcpLead = "Add the MCP server, and your agent can read the docs and check its QueenMQ code as it writes it.";
  return [
    {
      id: "run",
      title: "Run a node",
      icon: "to",
      description: runLead,
      blocks: [
        { kind: "p", html: escapeHtml(runLead) },
        {
          kind: "p",
          dim: true,
          program: true,
          html: "Every snippet here comes from a program that runs all the steps against the node and checks each one.",
        },
        { kind: "code", box: fixedBox(`docker run -p 6632:6632 ${IMAGE}`, "Shell", "Run a node") },
        { kind: "code", box: installBox() },
      ],
      figure: figure(
        "one-node",
        "One process: the HTTP API, the dashboard, /health and the metrics, all on port 6632, with its data in one directory.",
      ),
    },
    {
      id: "next",
      title: "Where to go from here",
      icon: "right",
      description: `${book.title}: ${book.body}`,
      blocks: [
        { kind: "book", ...book },
        { kind: "grid", rows: start },
      ],
    },
    {
      id: "mcp",
      title: "Using a coding agent?",
      icon: "actions",
      description: mcpLead,
      blocks: [
        { kind: "p", html: escapeHtml(mcpLead) },
        { kind: "code", box: fixedBox(nextSection.mcp, "Shell", "Add the MCP server") },
        { kind: "p", dim: true, closing: true, html: escapeHtml(closing) },
      ],
    },
  ];
}

function build(): TourPart[] {
  const byId = new Map(cores.map((c) => [c.id, c]));
  const parts: TourPart[] = [];
  for (const spec of PARTS_SPEC) {
    let topics: TourTopic[] = [];
    if (spec.groups) {
      spec.groups.forEach((gid, n) => {
        const c = byId.get(gid);
        if (!c) throw new Error(`tour: the map has no core "${gid}"`);
        [c, ...c.items].forEach((e, k) => topics.push(entryTopic(spec, e, k === 0, n > 0 && k === 0)));
      });
    } else if (spec.id === "cluster" || spec.id === "start") {
      const hand = spec.id === "cluster" ? clusterTopics() : startTopics();
      topics = hand.map((t) => ({
        ...t,
        part: spec.id,
        href: href(spec.id, t.id),
        core: false,
        gapBefore: false,
        keywords: t.title.toLowerCase(),
      }));
    }
    parts.push({
      id: spec.id,
      title: spec.title,
      icon: spec.icon,
      key: spec.key,
      blurb: spec.blurb,
      docs: spec.docs,
      href: spec.id === "overview" ? "/" : "",
      topics,
    });
  }

  // The goals come last: their steps link to the topics above.
  const where = new Map<string, TourTopic>();
  for (const p of parts) for (const t of p.topics) where.set(t.id, t);
  const patterns = parts.find((p) => p.id === "patterns")!;
  const spec = PARTS_SPEC.find((p) => p.id === "patterns")!;
  const pgSource = cores.flatMap((c) => c.items).find((i) => i.id === "postgres-source");
  patterns.topics = goals.map((g) => {
    const id = g.id.replace(/^goal-/, "");
    const at = `the tour's page ${href("patterns", id)} (src/lib/tour.ts)`;
    const blocks: Block[] = [
      { kind: "p", html: inline(g.intro) },
      {
        kind: "steps",
        items: g.steps.map((s) => {
          const t = where.get(s.id);
          if (!t) throw new Error(`tour: the goal "${g.id}" names "${s.id}", which no topic shows`);
          return { html: inline(s.text), href: t.href, label: t.title };
        }),
      },
    ];
    if (GOALCODE[g.id]) blocks.push({ kind: "code", box: stepBox(GOALCODE[g.id], at) });
    else if (g.id === "goal-cdc" && pgSource?.snippet) {
      blocks.push({ kind: "code", box: fixedBox(pgSource.snippet.code, "HTTP", "From the docs") });
    }
    return {
      part: "patterns" as const,
      id,
      title: g.label,
      icon: spec.icon,
      core: false,
      gapBefore: false,
      href: href("patterns", id),
      keywords: `${g.label} ${g.intro}`.toLowerCase(),
      description: plain(g.intro),
      blocks,
      figure: FIGMAP[g.id] ? figure(FIGMAP[g.id]) : undefined,
      docs: { href: g.href, label: "The pattern" },
    };
  });

  for (const p of parts) if (p.id !== "overview") p.href = p.topics[0].href;
  // Two topics of one part with the same address would be one page.
  for (const p of parts) {
    const seen = new Set<string>();
    for (const t of p.topics) {
      if (seen.has(t.id)) throw new Error(`tour: two topics at ${t.href}`);
      seen.add(t.id);
    }
  }
  return parts;
}

let built: TourPart[] | null = null;

/** Every part, in the rail's order, the Overview first. */
export function tourParts(): TourPart[] {
  built ??= build();
  return built;
}

export function tourPart(id: PartId): TourPart {
  const p = tourParts().find((x) => x.id === id);
  if (!p) throw new Error(`tour: no part "${id}"`);
  return p;
}

/** Every topic, in the order J walks them. */
export function tourTopics(): TourTopic[] {
  return tourParts().flatMap((p) => p.topics);
}

/**
 * The Overview's hero window: the step that commits together, Commit's
 * transaction topic. Its code box in the six languages (the same tested region
 * and the same cut as the topic), and its JavaScript as text for the markdown
 * twin. A change that takes the code out of that topic fails the build here.
 */
export function heroStep(): { topic: TourTopic; box: CodeBox; js: string } {
  const topic = tourPart("commit").topics.find((t) => t.id === "transaction");
  const block = topic?.blocks.find((b): b is Extract<Block, { kind: "code" }> => b.kind === "code");
  if (!topic || !block || block.box.kind !== "lang") {
    throw new Error("tour: the hero's window wants Commit's transaction topic with its code in six languages");
  }
  const js = sdkCode("transaction", "the Overview's hero").find((v) => v.lang.id === "js")?.code;
  if (!js) throw new Error("tour: the five-minute program has no JavaScript transaction step");
  return { topic, box: block.box, js: excerpt(js, ...TX) };
}

export interface Stop {
  href: string;
  /** "Lease", or "Consume: Pop" when the stop is in another part. */
  label: string;
}

/** The stops before and after a page: the Overview, then every topic of every part. */
export function neighbours(topic: TourTopic | null): { prev?: Stop; next?: Stop } {
  const stops = [{ part: "overview" as PartId, href: "/", title: "Overview" }, ...tourTopics()];
  const i = topic ? stops.findIndex((s) => s.href === topic.href) : 0;
  const label = (s: (typeof stops)[number]) =>
    s.part === "overview" || s.part === topic?.part ? s.title : `${tourPart(s.part).title}: ${s.title}`;
  const stop = (s: (typeof stops)[number] | undefined) => (s ? { href: s.href, label: label(s) } : undefined);
  return { prev: i > 0 ? stop(stops[i - 1]) : undefined, next: stop(stops[i + 1]) };
}

/**
 * The page's title, before the site's " | QueenMQ": the topic, its part, and the
 * tour, so a search result says where it lands. scripts/check-seo.mjs wants 30 to
 * 65 characters with the suffix.
 */
export function topicTitle(t: TourTopic): string {
  const part = tourPart(t.part).title;
  const full = `${t.title} · ${part} · the tour`;
  return t.title !== part && full.length <= 55 ? full : `${t.title} · the tour`;
}

/** The topic and its part, once when they share a name ("Connectors"). */
export function topicHeadline(t: TourTopic): string {
  const part = tourPart(t.part).title;
  return t.title === part ? t.title : `${t.title}: ${part}`;
}
