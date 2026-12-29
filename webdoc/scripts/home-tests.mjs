/**
 * Writes `src/lib/home-tests.ts`, the list behind the homepage's rings: every
 * test of a campaign with its workload and its fault, in the page's order.
 *
 *   node scripts/home-tests.mjs <the campaign's folder>
 *
 * Run by hand, on the campaign of the release: the folders are not in the
 * repository (benchmark-queen/<date>-jepsen-<version>/). It reads the lists of
 * tests that were run (`matrix/rig<n>-all<n>.txt`) and what they said
 * (`saved/all.txt`).
 *
 * The list in the repository is of the last campaign before 3.0, 28 December,
 * 3.0.0-smartness-alpha-5.
 */

import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { WEBDOC } from "./lib/source.mjs";

const from = process.argv[2];
if (!from) {
  console.error("usage: node scripts/home-tests.mjs <the campaign's folder>");
  process.exit(1);
}

/**
 * The page says that every test held, so one that did not stops this script.
 * These two did not hold in the campaign above. Both faults are fixed
 * (9fe8f1099, 4e7d471cb) and both tests held in every repeat since. Empty this
 * list for the release: its campaign has to hold without it.
 */
const FIXED = ["mv-eph-kill", "ns-pipe-lz-kill"];

/**
 * The upgrade tests of the campaign above upgraded nothing: every broker
 * started on the new release (benchmarks/jepsen.mdx tells it). They ran under
 * load alone, and the page counts them so. Set this to false for the release:
 * its campaign has to upgrade for real.
 */
const UPGRADED_NOTHING = true;

/** The faults, by the name the page gives them. */
const GROUPS = [
  ["Broker killed", /^(kill|snap-kill|pause-kill|part-kill)$/],
  ["Queues moved during faults", /^move/],
  ["Network cut or lossy", /^(partition|bridge|packet)$/],
  ["Leader lost or deaf", /^(leader-deaf|group-quorum|group-leader)$/],
  ["Load only", /^none$/],
  ["Broker frozen", /^pause$/],
  ["Broker restarted", /^(restart|upgrade)$/],
  ["Brokers added, removed", /^membership/],
  ["Clocks wrong", /^clock$/],
  ["Disk full or damaged", /^(corrupt|disk-full)$/],
  ["Connector killed", /^runner/],
  ["Everything at once", /^all$/],
];

const rows = [];
for (const file of readdirSync(join(from, "matrix"))) {
  if (!/^rig\d+-all\d\.txt$/.test(file)) continue;
  for (const line of readFileSync(join(from, "matrix", file), "utf8").split("\n")) {
    if (!line.trim() || line.startsWith("#")) continue;
    const option = (name) => (line.match(new RegExp(`--${name} (\\S+)`)) ?? [])[1] ?? "";
    const fault = option("nemesis");
    rows.push({
      name: line.trim().split(/\s+/)[0],
      workload: option("workload"),
      fault: fault === "upgrade" && UPGRADED_NOTHING ? "none" : fault,
    });
  }
}

const bad = readFileSync(join(from, "saved", "all.txt"), "utf8")
  .split("\n")
  .filter((line) => /INVALID/.test(line))
  .map((line) => line.split(/\s+/)[2].replace(":", ""))
  .filter((name) => !FIXED.includes(name));
if (bad.length) throw new Error(`did not hold: ${bad.join(" ")}`);

const groups = GROUPS.map(([name, faults]) => ({
  name,
  tests: rows.filter((r) => faults.test(r.fault)).sort((a, b) => (a.name < b.name ? -1 : 1)),
}));
const total = groups.reduce((sum, g) => sum + g.tests.length, 0);
if (!total || total !== rows.length || new Set(rows.map((r) => r.name)).size !== rows.length) {
  throw new Error(`${rows.length} tests, ${total} of them with a fault the page knows, and each name once`);
}

const line = (g) => `  { name: ${JSON.stringify(g.name)}, tests: ${JSON.stringify(g.tests.map((t) => `${t.name} ${t.workload} ${t.fault}`).join(";"))} },`;
writeFileSync(
  join(WEBDOC, "src", "lib", "home-tests.ts"),
  `// Written by scripts/home-tests.mjs: ${total} tests, all held.

export interface TestGroup {
  /** What went wrong on purpose. */
  name: string;
  /** "name workload fault", one test after the other. */
  tests: string;
}

export const TEST_GROUPS: readonly TestGroup[] = [
${groups.map(line).join("\n")}
];
`,
);
console.log(`${total} tests: ${groups.map((g) => `${g.name} ${g.tests.length}`).join(", ")}`);
