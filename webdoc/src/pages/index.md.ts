/**
 * `/index.md` — the markdown alternate for the landing page.
 *
 * Every docs page gets one of these from `pages/[...slug]/index.md.ts`. The
 * landing page is a hand-written `index.astro` (the tour's Overview), not an
 * entry of the `docs` collection, so it gets this route instead, and
 * `llms-full.txt.ts` prepends the same block so the corpus opens with what the
 * product is.
 *
 * The words come from `src/lib/home.ts` and `src/lib/tour.ts`, the modules the
 * page itself renders, so the two cannot disagree. Under the Overview's words
 * (the hero and its two cards) come the parts of the tour and its Cluster and
 * Start, the facts an agent asks for first: the numbers with their conditions,
 * how to run a node and add a client in each language, and where to read
 * next. The `scripts/check-markdown.mjs`
 * probe still reads the built page and fails when an element marked `data-md`
 * is missing here.
 */

import { config } from "virtual:nimbus/config";
import { HOME_SUMMARY as SUMMARY, IMAGE, book, closing, hero, nextSection, proof, proofSection, start, trust, why } from "@/lib/home";
import { SDK_LANGS } from "@/lib/book-code";
import { heroStep, tourPart, tourParts } from "@/lib/tour";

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
      link({ label: hero.primary, href: tourPart("start").href }),
      link({ label: hero.secondary, href: tourPart("queues").href }),
      "[GitHub](https://github.com/queen-mq/queen)",
    ].join(" · "),
    "",
  );
  lines.push(`${hero.talk.label} [${hero.talk.more}](${url(hero.talk.href)})`, "");

  // The hero's window: the promise in code, in JavaScript; the tour has the step in every language.
  const step = heroStep();
  lines.push(`One step, one commit, in JavaScript ([${hero.code.more.toLowerCase()} in every language](${url(step.topic.href)})):`, "");
  lines.push("```js", step.js, "```", "");

  // The Overview's two cards, as the page shows them.
  lines.push(`## ${why.title}`, "");
  for (const l of why.lines) lines.push(l, "");
  lines.push(`**${why.replaces.label}** ${why.replaces.text}`, "");
  lines.push(`**${why.keeps.label}** ${why.keeps.text}`, "");

  lines.push(`## ${trust.title}`, "");
  for (const r of trust.rows) lines.push(`- **${link({ label: r.title, href: r.href })}**: ${r.body}`);
  lines.push("");

  // The parts of the tour (the page's rail), each with the docs page that says it in full.
  lines.push("## The tour", "");
  for (const p of tourParts()) {
    if (p.id === "overview" || !p.blurb) continue;
    lines.push(`- ${link({ label: p.title, href: p.href })}: ${p.blurb}.${p.docs ? ` In the docs: ${link(p.docs)}.` : ""}`);
  }
  lines.push("");

  lines.push("## Numbers", "", proofSection.lead, "");
  for (const p of proof) {
    const more = p.href ? ` ([details](${url(p.href)}))` : "";
    lines.push(`- **${p.figure}** ${p.unit}: ${p.body}${more}`);
  }
  lines.push("", link(proofSection.link), "");

  // A reader of the markdown has no language picker: every language's command.
  lines.push("## Run a node", "", "```bash", `docker run -p 6632:6632 ${IMAGE}`, "```", "", "Then add the client:", "");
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
