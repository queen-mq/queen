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
 * The list in the repository is of the campaign of 3.0.0-rc.1, in the night to
 * 31 December. A part that ran again on a later commit has its own lists
 * (`matrix2/`, `saved2/`), and each of its tests is one more ring.
 */

import { existsSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { WEBDOC } from "./lib/source.mjs";

const from = process.argv[2];
if (!from) {
  console.error("usage: node scripts/home-tests.mjs <the campaign's folder>");
  process.exit(1);
}

/** The faults, by the name the page gives them. */
const GROUPS = [
  ["Broker killed", /^(kill|snap-kill|pause-kill|part-kill)$/],
  ["Queues moved during faults", /^move/],
  ["Sub-clusters turned on", /^switch/],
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
for (const [lists, verdicts, again] of [["matrix", "saved", ""], ["matrix2", "saved2", "-again"]]) {
  if (again && !existsSync(join(from, lists))) continue;
  const said = readFileSync(join(from, verdicts, "all.txt"), "utf8");
  for (const file of readdirSync(join(from, lists))) {
    if (!/^rig\d+-all\d\.txt$/.test(file)) continue;
    for (const line of readFileSync(join(from, lists, file), "utf8").split("\n")) {
      if (!line.trim() || line.startsWith("#")) continue;
      const option = (name) => (line.match(new RegExp(`--${name} (\\S+)`)) ?? [])[1] ?? "";
      const name = line.trim().split(/\s+/)[0];
      // The page says that every test held.
      if (!said.includes(` ${name}: valid `)) throw new Error(`did not hold: ${name}`);
      rows.push({ name: name + again, workload: option("workload"), fault: option("nemesis") });
    }
  }
}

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
