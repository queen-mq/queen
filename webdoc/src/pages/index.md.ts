/**
 * `/index.md` — the markdown alternate for the landing page.
 *
 * Every docs page gets one of these from `pages/[...slug]/index.md.ts`. The
 * landing page is a hand-written `index.astro`, not an entry of the `docs`
 * collection, so it gets this route instead, and `llms-full.txt.ts` prepends
 * the same block so the corpus opens with what the product is.
 *
 * The words, numbers and programs come from the modules the page itself
 * renders (src/lib/home.ts, home-runs.ts, home-code.ts), so the two cannot
 * disagree. What the page draws is written out here: its charts as tables, its
 * rings as a list. After the page's words come the facts an agent asks for
 * next: every feature with its docs page, as the README lists them, and where
 * to read on. The `scripts/check-markdown.mjs` probe reads the built page and
 * fails when an element marked `data-md` is missing here.
 */

import { config } from "virtual:nimbus/config";
import {
  GITHUB, HOME_SUMMARY as SUMMARY, begin, book, closing, commit, faults, foot, hero, less, scale, speed, start, tests, theConsole,
} from "@/lib/home";
import { APART, GROW, KAFKA, LANGUAGES, MOVE, REPLACES, TOGETHER, type Program } from "@/lib/home-code";
import { GROWTH, RUNS, SPEED, count, type Point } from "@/lib/home-runs";
import { features } from "@/lib/readme";

export const prerender = true;

const url = (path: string) => (config.site ? new URL(path, config.site).href : path);

/** The page's `<h1>`, verbatim. */
export const HOME_HEADLINE = hero.title.join(" ");

/** One line describing the page, for the index and corpus rows that list it. */
export const HOME_SUMMARY = SUMMARY;

/**
 * Everything under the `<h1>`. The heading itself is left to the caller so
 * this block can be dropped into `llms-full.txt`, whose own heading levels
 * differ.
 */
export function homepageBody(): string {
  const lines: string[] = [];
  const say = (...paragraphs: string[]) => {
    // A link in the words is a path of the site: whole here, where nobody is on it.
    for (const p of paragraphs) lines.push(p.replace(/\]\((\/[^)]*)\)/g, (_, path: string) => `](${url(path)})`), "");
  };
  const code = ({ lang, text }: Program) => lines.push(`\`\`\`${lang}`, text, "```", "");
  const command = (text: string) => code({ lang: "bash", text });
  const list = (items: string[]) => say(items.map((x) => `- ${x}`).join("\n"));
  const table = (head: string[], rows: string[][]) =>
    say([head, head.map(() => "---"), ...rows].map((r) => `| ${r.join(" | ")} |`).join("\n"));

  say(hero.lead, hero.news);
  command(hero.run);
  table(["Brokers", "Measured", "The run"], RUNS.map((r) => [String(r.brokers), r.say, r.how]));

  say(`## ${commit.title}`, commit.text, `### ${commit.apart}`);
  code(APART);
  say(`### ${commit.together}`);
  code(TOGETHER);
  say(commit.outcome, commit.fine);

  say(`## ${scale.title}`, scale.text, `${scale.chart.title} (${scale.chart.conditions}):`);
  list(GROWTH.flatMap((line) => line.runs.map((r) => r.how)));
  say(`### ${scale.grow}`);
  code(GROW);
  say(`### ${scale.move}`);
  code(MOVE);
  say(scale.after, scale.fine);

  const point = (p?: Point) => (p ? `${Math.round(p[0])} ms with ${p[1]} cores` : "not measured");
  say(`## ${speed.title}`, speed.text, `${speed.chart.title}, at ${speed.chart.conditions}:`);
  table(
    ["Queues", "QueenMQ", "Kafka 4.3.1"],
    SPEED.map((r) => [count(r.queues), point(r.queen), r.lost ? "does not carry the load" : point(r.kafka)]),
  );
  list(speed.facts.map((f) => `**${f.figure}** ${f.words}`));
  say(speed.fine);

  say(`## ${less.title}`, less.text);
  for (const x of less.items) {
    say(`### ${x.name}`, x.text);
    code(REPLACES[x.id]);
    say(`[${less.more}](${x.href})`);
  }

  say(`## ${tests.title}`, tests.text, `**${tests.held}** By what went wrong:`);
  list(faults.map((f) => `${f.name}: ${f.tests}`));

  say(`## ${theConsole.title}`, theConsole.text, `${theConsole.caption} ${theConsole.alt}`);

  say(`## ${begin.title}`, begin.text, `### ${begin.run.title}`);
  command(hero.run);
  say(begin.run.after, `### ${begin.write.title}`, begin.write.after);
  const [first, ...others] = LANGUAGES;
  say(`${first.label}:`);
  command(first.install);
  code(first.program);
  say("The same step in every language: [transactions](/writing-applications/transactions/). To add the client:");
  for (const l of others) {
    say(`${l.label}${l.needs ? `, ${l.needs}` : ""}:`);
    command(l.install);
  }
  say(`${begin.kafka.label}:`, begin.kafka.text);
  code(KAFKA);
  say(`### ${begin.agent.title}`);
  command(begin.agent.command);
  say(begin.agent.after);

  say("## Features");
  list(features().map((f) => `${f.md} ([docs](${url(f.href)}))`));

  say("## Where to go from here", `**[${book.title}](${book.href})**: ${book.body}`);
  list(start.map((x) => `[${x.title}](${url(x.href)}): ${x.body}`));
  say(`The code: [${GITHUB.label}](${GITHUB.href}). ${foot.text}`, `**${closing}**`);

  return lines.join("\n").trim();
}

export async function GET() {
  const body = [
    "---",
    `title: ${JSON.stringify(config.title)}`,
    ...(config.description ? [`description: ${JSON.stringify(config.description)}`] : []),
    ...(config.socialImage ? [`image: ${JSON.stringify(url(config.socialImage))}`] : []),
    "---",
    "",
    // Same order as the per-page alternates: summary, then index. See
    // `pages/[...slug]/index.md.ts`.
    "> QueenMQ documentation, for AI agents",
    `> Complete self-contained summary of QueenMQ: ${url("/llms-brief.txt")}`,
    "> Fetch that first when the question is about the product rather than about this page.",
    `> Index of all pages: ${url("/llms.txt")}`,
    "",
    `# ${HOME_HEADLINE}`,
    "",
    homepageBody(),
    "",
    `Source: ${url("/")}`,
    "",
  ].join("\n");

  return new Response(body, {
    headers: { "Content-Type": "text/markdown; charset=utf-8" },
  });
}
