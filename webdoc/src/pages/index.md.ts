/**
 * `/index.md` — the markdown alternate for the landing page.
 *
 * Every docs page gets one of these from `pages/[...slug]/index.md.ts`. The
 * landing page is a hand-written `index.astro`, not an entry of the `docs`
 * collection, so it gets this route instead, and `llms-full.txt.ts` prepends
 * the same block so the corpus opens with what the product is.
 *
 * The words come from the modules the page itself renders, `src/lib/home.ts`
 * (the first screen), `src/lib/readme.ts` (the README's body under it) and
 * `src/lib/tour.ts` (the hero's code), so the two cannot disagree. After the
 * page's words come the facts an agent asks for next: how to add a client in
 * each language, and where to read next. The `scripts/check-markdown.mjs`
 * probe still reads the built page and fails when an element marked `data-md`
 * is missing here.
 */

import { config } from "virtual:nimbus/config";
import { HOME_SUMMARY as SUMMARY, book, closing, hero, nextSection, start, trust, why } from "@/lib/home";
import { SDK_LANGS } from "@/lib/book-code";
import { CONSOLE_NUMBERS, benchmarks, consoleWords, features, oneStep, ordering, runNode } from "@/lib/readme";
import { heroStep } from "@/lib/tour";

export const prerender = true;

const url = (path: string) => (config.site ? new URL(path, config.site).href : path);

/** The page's `<h1>`, verbatim. */
export const HOME_HEADLINE = hero.headline;

/** One line describing the page, for the index and corpus rows that list it. */
export const HOME_SUMMARY = SUMMARY;

/**
 * Everything under the `<h1>`. The heading itself is left to the caller so
 * this block can be dropped into `llms-full.txt`, whose own heading levels
 * differ.
 */
export function homepageBody(): string {
  const lines: string[] = [];
  const link = (l: { label: string; href: string }) => `[${l.label}](${url(l.href)})`;

  lines.push(`*${hero.eyebrow}*`, "");
  lines.push(`${hero.lead.text.join(" ")} **${hero.lead.close}**`, "");
  lines.push(
    [
      link(hero.primary),
      link(hero.secondary),
      "[GitHub](https://github.com/queen-mq/queen)",
    ].join(" · "),
    "",
  );
  lines.push(`${hero.talk.label} [${hero.talk.more}](${url(hero.talk.href)})`, "");

  // The hero's window: the promise in code, in JavaScript; its docs page has the step in every language.
  const step = heroStep();
  lines.push(`One step, one commit, in JavaScript ([${hero.code.more.toLowerCase()} in every language](${url(step.href)})):`, "");
  lines.push("```js", step.js, "```", "");

  // The first screen's two cards, as the page shows them.
  lines.push(`## ${why.title}`, "");
  for (const l of why.lines) lines.push(l, "");
  lines.push(`**${why.replaces.label}** ${why.replaces.text}`, "");
  lines.push(`**${why.keeps.label}** ${why.keeps.text}`, "");

  lines.push(`## ${trust.title}`, "");
  for (const r of trust.rows) lines.push(`- **${link({ label: r.title, href: r.href })}**: ${r.body}`);
  lines.push("");

  // Under the first screen, the README's body, in its order.
  lines.push("## The console", "", consoleWords().md, "");
  for (const n of CONSOLE_NUMBERS) lines.push(`- ${n.name}: ${n.value}`);
  lines.push("");

  lines.push("## Features", "");
  for (const f of features()) lines.push(`- ${f.md} ([docs](${url(f.href)}))`);
  lines.push("");

  const order = ordering();
  lines.push(`## ${order.title}`, "", order.md, "");
  const one = oneStep();
  lines.push(`## ${one.title}`, "", one.md, "");

  const bench = benchmarks();
  lines.push("## Benchmarks", "", bench.lead.md, "");
  for (const b of bench.figures) lines.push(`- ${b.md}`);
  lines.push("", link({ label: "Full details", href: "/benchmarks/" }), "");

  // A reader of the markdown has no language picker: every language's command.
  const run = runNode();
  lines.push(`## ${run.title}`, "", "```bash", ...run.commands, "```", "", run.after.md, "", "Or add the client in another language:", "");
  for (const l of SDK_LANGS) lines.push(`${l.label}:`, "", "```bash", l.install, "```", "");

  lines.push("## Where to go from here", "");
  lines.push(`**[${book.title}](${url(book.href)})**: ${book.body}`, "");
  for (const x of start) lines.push(`- [${x.title}](${url(x.href)}): ${x.body}`);
  lines.push("", "Using a coding agent? Add the MCP server:", "", "```bash", nextSection.mcp, "```");
  lines.push("", `**${closing}**`);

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
