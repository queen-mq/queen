import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, readdirSync, statSync } from "node:fs";
import { join } from "node:path";

/**
 * `<lastmod>` for every sitemap URL, from the same source as the "Updated"
 * line on each page: a `lastUpdated` in the page's frontmatter, else the
 * author date of the last commit that touched the page's source file (Nimbus
 * reads `%at` for `getLastUpdated`).
 *
 * Never the build date. A sitemap whose every URL changes on every deploy
 * teaches a crawler to ignore the field; one that moves only when a page does
 * tells it which pages to fetch again.
 *
 * The homepage is `src/pages/index.astro`, its first screen's copy in
 * `src/lib/home.ts` and the rest read from the repository's README.md
 * (`src/lib/readme.ts`), drawn in the console's frame. It takes the newest of
 * its sources. A file git does not know yet (a page written but not committed)
 * takes its modification time. A shallow clone has no history to read, so it gets no
 * dates at all rather than wrong ones; CI checks out with `fetch-depth: 0`
 * for the same reason.
 */

/** The repository's README, outside webdoc/: the homepage under its first screen. */
const README = "../README.md";
/** The homepage and its frame. Directories hold every file under them. */
const HOME_SOURCES = [
  "src/pages/index.astro",
  "src/lib/home.ts",
  "src/lib/readme.ts",
  README,
  "src/lib/tour.ts",
  "src/lib/tour-paint.ts",
  "src/components/tour",
  "src/styles/tour.css",
  "src/scripts/tour.client.ts",
];
const DOCS_DIR = "src/content/docs";

/** Blog posts, one file each: `/blog/<slug>/` is built from `src/content/blog/<slug>.mdx`. */
const BLOG_DIR = "src/content/blog";
/** The blog's list page: its route and every post, so a new post moves its date. */
const BLOG_INDEX_SOURCES = ["src/pages/blog/index.astro", BLOG_DIR];

type Dates = Map<string, string>;

function git(webdoc: string, args: string[]): string {
  return execFileSync("git", ["-c", "core.quotePath=false", ...args], {
    cwd: webdoc,
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
    stdio: ["ignore", "pipe", "ignore"],
  });
}

/** Repo-relative-to-webdoc path -> ISO author date of its last commit. */
function readGitDates(webdoc: string): Dates | null {
  try {
    if (git(webdoc, ["rev-parse", "--is-shallow-repository"]).trim() === "true") return null;
    const paths = [DOCS_DIR, ...BLOG_INDEX_SOURCES, ...HOME_SOURCES.filter((p) => p !== README)];
    const log = git(webdoc, ["log", "--format=t:%aI", "--name-only", "--relative", "--", ...paths]);
    const dates: Dates = new Map();
    let current: string | undefined;
    for (const line of log.split("\n")) {
      if (line.startsWith("t:")) current = line.slice(2);
      else if (line && current && !dates.has(line)) dates.set(line, current);
    }
    // `--relative` names only files under webdoc/: the README's date is read on its own
    const readme = git(webdoc, ["log", "-1", "--format=%aI", "--", README]).trim();
    if (readme) dates.set(README, readme);
    return dates;
  } catch {
    return null;
  }
}

/** `lastUpdated:` from a content file's frontmatter, as an ISO date. */
function frontmatterDate(abs: string): string | undefined {
  if (!/\.mdx?$/.test(abs)) return undefined;
  const frontmatter = readFileSync(abs, "utf8").match(/^---\n([\s\S]*?)\n---/);
  const value = frontmatter?.[1].match(/^lastUpdated:\s*["']?([^"'\n]+)["']?\s*$/m)?.[1];
  const time = value ? Date.parse(value) : Number.NaN;
  return Number.isNaN(time) ? undefined : new Date(time).toISOString();
}

/**
 * The same precedence as the "Updated" line in src/pages/[...slug].astro:
 * frontmatter wins, git is the fallback. A generated page (the changelog) is
 * gitignored and written at build time, so without its frontmatter date it
 * would fall through to its mtime, which is the build.
 */
function dateOf(webdoc: string, dates: Dates, file: string): string | undefined {
  const abs = join(webdoc, file);
  if (!existsSync(abs)) return undefined;
  return frontmatterDate(abs) ?? dates.get(file) ?? statSync(abs).mtime.toISOString();
}

/** A source list with its directories expanded to the files under them. */
function files(webdoc: string, sources: string[]): string[] {
  const out: string[] = [];
  const walk = (rel: string) => {
    const abs = join(webdoc, rel);
    if (!existsSync(abs)) return;
    if (statSync(abs).isDirectory()) for (const name of readdirSync(abs)) walk(`${rel}/${name}`);
    else out.push(rel);
  };
  sources.forEach(walk);
  return out;
}

/** The source files a URL path is built from. */
function sourcesOf(webdoc: string, pathname: string): string[] {
  const slug = pathname.replace(/^\/+|\/+$/g, "");
  if (!slug) return files(webdoc, HOME_SOURCES);
  if (slug === "blog") return files(webdoc, BLOG_INDEX_SOURCES);
  const inBlog = slug.startsWith("blog/");
  const dir = inBlog ? BLOG_DIR : DOCS_DIR;
  const rest = inBlog ? slug.slice("blog/".length) : slug;
  const candidates = [".mdx", ".md", "/index.mdx", "/index.md"].map((ext) => `${dir}/${rest}${ext}`);
  return candidates.filter((file) => existsSync(join(webdoc, file))).slice(0, 1);
}

/** Git's dates, read once per build. */
const datesByRoot = new Map<string, Dates | null>();
function datesOf(webdoc: string): Dates | null {
  if (!datesByRoot.has(webdoc)) datesByRoot.set(webdoc, readGitDates(webdoc));
  return datesByRoot.get(webdoc)!;
}

/** The newest date of the sources of `pathname`, or undefined (a shallow clone, or no source). */
export function lastModified(webdoc: string, pathname: string): string | undefined {
  const known = datesOf(webdoc);
  if (known === null) return undefined;
  // Dates carry their author's UTC offset, so compare instants, not strings.
  return sourcesOf(webdoc, pathname)
    .map((file) => dateOf(webdoc, known, file))
    .filter((d): d is string => Boolean(d))
    .reduce<string | undefined>((newest, d) => (!newest || Date.parse(d) > Date.parse(newest) ? d : newest), undefined);
}

/** Builds the `serialize` hook for `nimbus(..., { sitemap: { serialize } })`. */
export function sitemapLastmod(webdoc: string) {
  return <T extends { url: string; lastmod?: string }>(item: T): T => {
    const lastmod = lastModified(webdoc, new URL(item.url).pathname);
    return lastmod ? { ...item, lastmod } : item;
  };
}
