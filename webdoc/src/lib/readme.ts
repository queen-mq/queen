/**
 * The README's words, for the homepage. Under its first screen the homepage is
 * the README's body in the README's order: the console, every feature, the two
 * ideas with their figures, the benchmarks and how to run a node. This module
 * reads README.md (the repository's root) at build time, so a sentence changed
 * there changes on the page with the next build, and a README that loses a
 * section, or a feature that has no docs page here, fails the build.
 *
 * What is written here and not in the README: the docs page each feature
 * links to (the pages the map, src/lib/map.ts, gives the same features), the
 * console's numbers as its screenshot shows them, and where a benchmark's long
 * bold phrase splits into its figure and its words. No em dashes
 * (scripts/check-prose.mjs reads this file).
 */

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { escapeHtml } from "./tour-paint";
import { checkPage } from "./tour";

/** Markdown and the same words as HTML: `code` is set as code, **bold** as bold, a link keeps its words. */
export interface Words {
  md: string;
  html: string;
}

let text: string | undefined;
/** README.md, read once a build. process.cwd() is webdoc/ under `astro dev` and `astro build`. */
function readme(): string {
  text ??= readFileSync(join(process.cwd(), "..", "README.md"), "utf8");
  return text;
}

const oneLine = (s: string) => s.replace(/\s*\n\s*/g, " ").trim();

function words(md: string): Words {
  const flat = oneLine(md);
  const html = escapeHtml(flat.replace(/\[([^\]]+)\]\([^)]+\)/g, "$1"))
    .replace(/\*\*([^*]+)\*\*/g, "<b>$1</b>")
    .replace(/`([^`]+)`/g, "<code>$1</code>");
  return { md: flat, html };
}

/** A section's lines: from its heading to the next heading of the same level or higher. */
function section(title: string, level = 2): string[] {
  const lines = readme().split("\n");
  const start = lines.indexOf(`${"#".repeat(level)} ${title}`);
  if (start < 0) throw new Error(`readme: README.md has no heading "${"#".repeat(level)} ${title}", which the homepage shows`);
  const out: string[] = [];
  for (const l of lines.slice(start + 1)) {
    const h = l.match(/^(#{1,6}) /);
    if (h && h[1].length <= level) break;
    out.push(l);
  }
  return out;
}

/** Its prose paragraphs: no list, code, HTML, table or rule. */
function paragraphs(lines: string[]): string[] {
  return lines
    .join("\n")
    .split(/\n\s*\n/)
    .map((p) => p.trim())
    .filter((p) => p && !/^(<|```|- |---|\|)/.test(p));
}

function first(lines: string[], where: string): string {
  const p = paragraphs(lines)[0];
  if (!p) throw new Error(`readme: README.md's ${where} has no paragraph`);
  return p;
}

const bullets = (lines: string[]) => lines.filter((l) => l.startsWith("- ")).map((l) => l.slice(2));

/** A README link to the site, as a path of the site; anything else as it is. */
const sitePath = (href: string) => href.replace(/^https:\/\/queenmq\.com/, "");

// ---- the features ---------------------------------------------------------------

/**
 * The docs page of each of the README's features, by its bold name: the page
 * the map links for the same feature. A feature added to the README without a
 * line here fails the build.
 */
const FEATURE_DOCS: Record<string, string> = {
  "A FIFO queue per entity": "/writing-applications/push/",
  "One transaction per step": "/writing-applications/transactions/",
  "Consumer groups": "/writing-applications/pop/#queue-mode-and-consumer-groups",
  Leases: "/writing-applications/pop/#leases-and-long-work",
  "Replay from any point": "/writing-applications/pop/#read-it-again",
  Deduplication: "/writing-applications/push/",
  "Retries and dead letters": "/writing-applications/retries/",
  "State per entity": "/writing-applications/kv-locks-timers/#kv",
  Timers: "/writing-applications/kv-locks-timers/#timers",
  "Locks and semaphores": "/writing-applications/kv-locks-timers/#locks-and-semaphores",
  "Streams with windows": "/writing-applications/streams/#four-kinds-of-window",
  Conflation: "/writing-applications/pop/#only-the-newest-message-conflation",
  "Ephemeral queues": "/writing-applications/ephemeral/",
  "A Kafka port": "/integrations/kafka/",
  "Connectors run by the broker": "/integrations/",
  "Tenants, API keys and quotas": "/manage/tenants/",
  Encryption: "/writing-applications/queues/#every-option",
  "Replicated with Raft": "/architecture/raft/",
  "A standby cluster": "/manage/standby/",
  "A plain HTTP and JSON interface": "/writing-applications/clients/",
  "The console": "/manage/upgrades-monitoring/",
  Backups: "/manage/backups/",
  "One binary, no external database": "/manage/docker/",
};

export interface Feature extends Words {
  /** The bold name it starts with. */
  name: string;
  href: string;
}

/** Every bullet of the README's Features, each with its docs page. */
export function features(): Feature[] {
  const list = bullets(section("Features")).map((md) => {
    const name = md.match(/^\*\*([^*]+)\*\*/)?.[1];
    if (!name) throw new Error(`readme: a feature of README.md does not start with its name in bold: "${md.slice(0, 60)}"`);
    const href = FEATURE_DOCS[name];
    if (!href) throw new Error(`readme: README.md's feature "${name}" has no docs page in FEATURE_DOCS (src/lib/readme.ts)`);
    return { name, href: checkPage(href, `the homepage's feature "${name}"`), ...words(md) };
  });
  if (list.length < 10) throw new Error(`readme: README.md's Features has ${list.length} bullets; the homepage expects the whole list`);
  return list;
}

// ---- the console ------------------------------------------------------------------

/** The README's Console section, its first two sentences: the third points at the picture "above", which here is beside it. */
export function consoleWords(): Words {
  const sentences = oneLine(first(section("Console"), "Console")).split(/(?<=\.)\s+/);
  return words(sentences.slice(0, 2).join(" "));
}

/** The console's own numbers, as its screenshot (public/screenshots/console-overview.png, the README's) shows them. */
export const CONSOLE_NUMBERS: { name: string; value: string }[] = [
  { name: "Nodes", value: "3 of 3 voting" },
  { name: "Partitions", value: "10,410,000" },
  { name: "Messages stored", value: "4,258,559,460" },
  { name: "In and acked", value: "1.15 million a second" },
];

// ---- the two ideas: the five-minute guide's own words ----------------------------------

/** "Partitions are for ordering. Not for scaling.": step 3's bold opening, and the words after it. */
export function ordering(): { title: string } & Words {
  const p = oneLine(first(section("3. Push to a partition", 3), "step 3"));
  const m = p.match(/^\*\*([^*]+)\*\*\s+(.+)$/);
  if (!m) throw new Error("readme: README.md's step 3 no longer opens with a bold sentence");
  return { title: m[1], ...words(m[2]) };
}

/** Step 5, "One step, one commit": its heading without the number, and its paragraph. */
export function oneStep(): { title: string } & Words {
  const heading = "5. One step, one commit";
  return { title: heading.replace(/^\d+\.\s*/, ""), ...words(first(section(heading, 3), "step 5")) };
}

// ---- the benchmarks ----------------------------------------------------------------

export interface Benchmark {
  /** The number, set large: the bold phrase, or its first two words when it is longer. */
  figure: string;
  /** The words after the figure, as HTML. */
  html: string;
  /** The whole bullet, as the README writes it (the markdown twin). */
  md: string;
  /** The page that gives the figure in full, when the README links one. */
  href?: string;
}

/** The README's Benchmarks: its conditions, then every figure with its words and the page that gives it in full. */
export function benchmarks(): { lead: Words; figures: Benchmark[] } {
  const lines = section("Benchmarks");
  const figures = bullets(lines).map((md): Benchmark => {
    const linked = md.match(/^\[\*\*([^*]+)\*\*\]\(([^)]+)\)\s*(.*)$/);
    const bold = md.match(/^\*\*([^*]+)\*\*\s*(.*)$/);
    const m = linked ?? bold;
    if (!m) throw new Error(`readme: a benchmark of README.md does not start with its figure in bold: "${md.slice(0, 60)}"`);
    let figure = m[1];
    let rest = linked ? linked[3] : m[2];
    // "100 GB of lag drained in 32 seconds": the figure is "100 GB", the rest are its words
    const w = figure.split(" ");
    if (w.length > 2) {
      rest = `${w.slice(2).join(" ")} ${rest}`;
      figure = w.slice(0, 2).join(" ");
    }
    const path = linked ? sitePath(linked[2]) : undefined;
    return {
      figure,
      html: words(rest).html,
      md: oneLine(md),
      href: path?.startsWith("/") ? checkPage(path, `the homepage's benchmark "${figure}"`) : path,
    };
  });
  return { lead: words(first(lines, "Benchmarks")), figures };
}

// ---- run a node -------------------------------------------------------------------------

/** Step 1, "Run a node": its commands and the sentence after them. */
export function runNode(): { title: string; commands: string[]; after: Words } {
  const heading = "1. Run a node";
  const lines = section(heading, 3);
  const open = lines.findIndex((l) => l.startsWith("```"));
  const close = lines.findIndex((l, i) => i > open && l.startsWith("```"));
  if (open < 0 || close < 0) throw new Error("readme: README.md's step 1 has no commands");
  return { title: heading.replace(/^\d+\.\s*/, ""), commands: lines.slice(open + 1, close), after: words(first(lines, "step 1")) };
}
