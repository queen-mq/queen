/**
 * The README's features, for the homepage's markdown twin (src/pages/index.md.ts).
 * This module reads README.md (the repository's root) at build time, so a
 * feature changed there changes in the twin with the next build, and a feature
 * that has no docs page here fails the build.
 *
 * What is written here and not in the README: the docs page each feature links
 * to, the page the map (src/lib/map.ts) gives the same feature. No em dashes
 * (scripts/check-prose.mjs reads this file).
 */

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { checkPage } from "./home";

let text: string | undefined;
/** README.md, read once a build. process.cwd() is webdoc/ under `astro dev` and `astro build`. */
function readme(): string {
  text ??= readFileSync(join(process.cwd(), "..", "README.md"), "utf8");
  return text;
}

/** A section's lines: from its heading to the next heading of the same level or higher. */
function section(title: string, level = 2): string[] {
  const lines = readme().split("\n");
  const start = lines.indexOf(`${"#".repeat(level)} ${title}`);
  if (start < 0) throw new Error(`readme: README.md has no heading "${"#".repeat(level)} ${title}", which the homepage's twin shows`);
  const out: string[] = [];
  for (const l of lines.slice(start + 1)) {
    const h = l.match(/^(#{1,6}) /);
    if (h && h[1].length <= level) break;
    out.push(l);
  }
  return out;
}

const bullets = (lines: string[]) => lines.filter((l) => l.startsWith("- ")).map((l) => l.slice(2));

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
  "Scales out with sub-clusters": "/manage/sub-clusters/",
  "A standby cluster": "/manage/standby/",
  "A plain HTTP and JSON interface": "/writing-applications/clients/",
  "The console": "/manage/upgrades-monitoring/",
  Backups: "/manage/backups/",
  "One binary, no external database": "/manage/docker/",
};

export interface Feature {
  /** The bullet as the README writes it. */
  md: string;
  href: string;
}

/** Every bullet of the README's Features, each with its docs page. */
export function features(): Feature[] {
  const list = bullets(section("Features")).map((md) => {
    const name = md.match(/^\*\*([^*]+)\*\*/)?.[1];
    if (!name) throw new Error(`readme: a feature of README.md does not start with its name in bold: "${md.slice(0, 60)}"`);
    const href = FEATURE_DOCS[name];
    if (!href) throw new Error(`readme: README.md's feature "${name}" has no docs page in FEATURE_DOCS (src/lib/readme.ts)`);
    return { md, href: checkPage(href, `the feature "${name}"`) };
  });
  if (list.length < 10) throw new Error(`readme: README.md's Features has ${list.length} bullets; the homepage's twin expects the whole list`);
  return list;
}
