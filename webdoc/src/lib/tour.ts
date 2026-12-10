/**
 * The homepage's frame and its code window. The homepage (src/pages/index.astro)
 * is drawn in the console's frame (src/components/tour/TourFrame.astro): its
 * first screen is the hero and two cards (src/lib/home.ts), and under it the
 * README's body (src/lib/readme.ts). Until 2026-12-10 the frame also had a
 * column of parts and a page for each part, /tour/<part>/; the homepage's list
 * of features took their place, and public/_redirects sends their addresses to
 * the docs.
 *
 * What is here: the check that a link goes to a docs page that exists, the
 * six programs behind every snippet (the language menu links them), and the
 * hero's window, one step of those programs. No em dashes
 * (scripts/check-prose.mjs reads this file).
 */

import { existsSync } from "node:fs";
import { join } from "node:path";
import { cores } from "./map";
import { SDK_LANGS, sdkCode, type SdkId } from "./book-code";
import { drawCode, excerpt } from "./tour-paint";

/** A docs page a link sends you to must be there: src/content/docs holds every one. */
export function checkPage(href: string, where: string): string {
  const path = href.split("#")[0].replace(/^\/|\/$/g, "");
  const base = join(process.cwd(), "src", "content", "docs", path);
  if (![".mdx", ".md", "/index.mdx", "/index.md"].some((x) => existsSync(base + x))) {
    throw new Error(`tour: ${where} links to ${href}, which no page in src/content/docs is`);
  }
  return href;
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
 * The hero's window: the step that commits together, the transaction step of
 * the five-minute programs (the same tested region in all six languages, cut
 * to its transaction), its JavaScript as text for the markdown twin, and the
 * docs page that explains it. A change that takes the step out of a program
 * fails the build here.
 */
export function heroStep(): { variants: CodeVariant[]; js: string; href: string } {
  const where = "the homepage's hero (src/lib/tour.ts)";
  const variants: CodeVariant[] = sdkCode("transaction", where).map((v) =>
    v.code === null
      ? { lang: v.lang.id, label: v.lang.label, html: null, note: v.note }
      : { lang: v.lang.id, label: v.lang.label, html: drawCode(excerpt(v.code, ...TX), v.lang.id, null), note: null },
  );
  const js = sdkCode("transaction", where).find((v) => v.lang.id === "js")?.code;
  if (!js) throw new Error("tour: the five-minute program has no JavaScript transaction step");
  const transaction = cores.find((c) => c.id === "transaction");
  if (!transaction) throw new Error("tour: the map has no core \"transaction\"");
  return { variants, js: excerpt(js, ...TX), href: checkPage(transaction.docs, "the hero") };
}
