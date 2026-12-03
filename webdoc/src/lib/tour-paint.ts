/**
 * The tour's code, coloured at build time: one `<span class="ln">` per line, and
 * inside it five runs, as the homepage hero draws its code windows (keywords,
 * strings, calls, punctuation, the rest), with comments a step quieter. No Shiki:
 * the tour's code is set in the site's own warm palette (src/styles/tour.css), the
 * same in six languages, and a line can be lit to show where the topic is.
 *
 * The lexer is per line, so a string that runs over several lines is coloured to
 * the end of its first line only. The tutorial programs have none that matter.
 */

import type { SdkId } from "./book-code";

export type PaintLang = SdkId | "sh";

const KEYWORDS: Record<PaintLang, string> = {
  js:
    "await async const let var if else for of in while try catch finally return new import from export function class " +
    "true false null undefined this typeof",
  py:
    "await async def for in if elif else try except finally return import from as with lambda None True False class " +
    "while not and or is yield",
  go: "func return if else for range var const type struct interface map chan go defer package import nil true false",
  rust:
    "let mut async move await fn use pub impl if else match for in while loop return struct enum trait where as ref " +
    "self Self true false",
  php:
    "function fn use return if else elseif foreach for as new array try catch finally static public private class " +
    "echo true false null",
  cpp:
    "const auto for if else return struct class namespace using true false nullptr new delete template typename void " +
    "int bool static",
  sh: "",
};

/** How a comment starts, per language. */
export const COMMENT: Record<PaintLang, string> = { js: "//", py: "#", go: "//", rust: "//", php: "//", cpp: "//", sh: "#" };

const BT = "`";
const reEscape = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

function lexer(lang: PaintLang): RegExp {
  const kws = KEYWORDS[lang].split(/\s+/).filter(Boolean);
  // An unclosed quote runs to the line's end. Rust's single quote is a lifetime, not a string.
  const quotes = [String.raw`"(?:\\.|[^"\\])*"?`];
  if (lang !== "rust") quotes.push(String.raw`'(?:\\.|[^'\\])*'?`, String.raw`${BT}(?:\\.|[^${BT}\\])*${BT}?`);
  const prefix = lang === "py" ? String.raw`(?:\b[rbfRBF]{1,2})?` : "";
  const parts = [`(?<s>${prefix}(?:${quotes.join("|")}))`];
  if (kws.length) parts.push(String.raw`(?<k>\b(?:${kws.map(reEscape).join("|")})\b)`);
  // A call on something: .push( ->put( ::new(
  parts.push(String.raw`(?<f>(?:\.|->|::)[A-Za-z_]\w*(?=\s*\())`);
  // Go's chains put the call at the line's start.
  if (lang === "go") parts.push(String.raw`(?<g>\b[A-Z]\w*(?=\())`);
  parts.push(String.raw`(?<p>[{}()\[\],;:]|(?<!\d)\.(?!\d))`);
  return new RegExp(parts.join("|"), "g");
}

const LEXERS = new Map<PaintLang, RegExp>();
const RUN: Record<string, string> = { s: "s", k: "k", f: "f", g: "f", p: "p" };

export const escapeHtml = (s: string) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

function paint(code: string, lang: PaintLang): string {
  let re = LEXERS.get(lang);
  if (!re) LEXERS.set(lang, (re = lexer(lang)));
  re.lastIndex = 0;
  let out = "";
  let at = 0;
  for (const m of code.matchAll(re)) {
    const run = Object.entries(m.groups ?? {}).find(([, v]) => v !== undefined)?.[0] ?? "p";
    out += escapeHtml(code.slice(at, m.index)) + `<span class="${RUN[run]}">${escapeHtml(m[0])}</span>`;
    at = m.index + m[0].length;
  }
  return out + escapeHtml(code.slice(at));
}

/** The code and the comment of one line: the comment starts at `mark` outside a string. */
export function splitComment(line: string, mark: string): [string, string] {
  let quote: string | null = null;
  for (let i = 0; i < line.length; i++) {
    const c = line[i];
    if (quote) {
      if (c === "\\") {
        i++;
        continue;
      }
      if (c === quote) quote = null;
    } else if (c === "'" || c === '"' || c === BT) {
      quote = c;
    } else if (line.startsWith(mark, i)) {
      return [line.slice(0, i), line.slice(i)];
    }
  }
  return [line, ""];
}

/**
 * Which lines name one of the feature's settings (case and underscores ignored), or
 * null when that lights nothing or every line: then nothing is lit.
 */
export function litLines(text: string, lang: PaintLang, tokens: string[]): boolean[] | null {
  if (!tokens.length) return null;
  const norm = (s: string) => s.replace(/[_\s]/g, "").toLowerCase();
  const toks = tokens.map(norm);
  const on = text.split("\n").map((l) => toks.some((t) => norm(splitComment(l, COMMENT[lang])[0]).includes(t)));
  const lit = on.filter(Boolean).length;
  return lit > 0 && lit < on.length ? on : null;
}

/** A block of code as HTML: one span per line, lit lines marked `on`. */
export function drawCode(text: string, lang: PaintLang, on: boolean[] | null = null): string {
  return text
    .split("\n")
    .map((line, i) => {
      const [code, comment] = splitComment(line, COMMENT[lang]);
      const inner = paint(code, lang) + (comment ? `<span class="cm">${escapeHtml(comment)}</span>` : "");
      return `<span class="ln${on?.[i] ? " on" : ""}">${inner}</span>`;
    })
    .join("");
}

/**
 * The lines of a region from the first that matches `start` to the next that
 * matches `end`. A start line that continues a chain (`.x` or `->x`) brings the
 * line before it; lines after the end that continue it (`.await`) come too. Every
 * line shown is a line of the program.
 */
export function excerpt(text: string, start: RegExp, end: RegExp): string {
  const lines = text.split("\n");
  let i = lines.findIndex((l) => start.test(l));
  if (i < 0) throw new Error(`tour: no line matches ${start} in the step`);
  if (i > 0 && /^\s*(\.|->)/.test(lines[i])) i--;
  let j = lines.findIndex((l, k) => k >= i && end.test(l));
  if (j < 0) throw new Error(`tour: no line matches ${end} after ${start}`);
  while (j + 1 < lines.length && /^\s*\./.test(lines[j + 1])) j++;
  const kept = lines.slice(i, j + 1);
  while (kept.length && !kept[0].trim()) kept.shift();
  while (kept.length && !kept[kept.length - 1].trim()) kept.pop();
  const indents = kept.filter((l) => l.trim()).map((l) => (l.match(/^[ \t]*/) ?? [""])[0].length);
  const cut = indents.length ? Math.min(...indents) : 0;
  return kept.map((l) => l.slice(cut).replace(/\s+$/, "")).join("\n");
}
