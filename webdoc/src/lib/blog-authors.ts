/**
 * Who writes on the blog. A post names one of these keys in its `author:`
 * frontmatter, and the content schema (src/content.config.ts) rejects any
 * other, so a byline can never point at nobody.
 *
 * Kept apart from src/lib/blog.ts because the content config imports it, and
 * that file reads the collections the config defines.
 */

export interface Author {
  /** As printed in the byline and the author line. */
  name: string;
  /** Completes "<name> is ...", at the foot of each post. */
  role: string;
  /** The author's own page, linked from the author line. */
  link: { label: string; url: string };
}

export const AUTHORS = {
  "alice-viola": {
    name: "Alice Viola Setti",
    role: "the lead maintainer of QueenMQ",
    link: { label: "GitHub", url: "https://github.com/alice-viola" },
  },
} as const satisfies Record<string, Author>;

export type AuthorId = keyof typeof AUTHORS;

export const AUTHOR_IDS = Object.keys(AUTHORS) as [AuthorId, ...AuthorId[]];
