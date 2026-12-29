/**
 * The blog: posts in `src/content/blog/<slug>.mdx`, served at `/blog/<slug>/`
 * in the docs frame (src/pages/blog/). One layout for the whole site: a post
 * reads like a docs page, with a byline where a docs page has its "Updated"
 * line, and the sidebar's "Blog" row marks where the reader is.
 */

import { getCollection, type CollectionEntry } from "astro:content";
import type { HeadElement } from "@cloudflare/nimbus-docs/types";
import { AUTHORS, type Author } from "./blog-authors";

export { AUTHORS, type Author };

export type Post = CollectionEntry<"blog">;

/** The list page's words, and where its feed is. */
export const BLOG = {
  /** The list page's heading. */
  heading: "Blog",
  /** Its `<title>` before " | QueenMQ": a result list needs more than "Blog". */
  title: "Blog: posts by the people who build QueenMQ",
  description: "Posts by the people who build QueenMQ.",
  feed: "/blog/rss.xml",
  /** Shown when no post is published yet. */
  empty: "No posts yet.",
} as const;

/** In the head of every blog page, so a feed reader finds the feed from any of them. */
export const FEED_HEAD: HeadElement = {
  tag: "link",
  attrs: { rel: "alternate", type: "application/rss+xml", title: "QueenMQ blog", href: BLOG.feed },
};

/** Reading speed for the "N min read" line. */
const WORDS_PER_MINUTE = 230;

/**
 * Published posts, newest first. Drafts appear in `astro dev` only, the rule
 * the post route applies (getCollectionStaticPaths filters them from builds).
 */
export async function blogPosts(): Promise<Post[]> {
  const posts = await getCollection("blog", (post) => import.meta.env.DEV || !post.data.draft);
  return posts.sort(
    (a, b) => b.data.date.getTime() - a.data.date.getTime() || a.id.localeCompare(b.id),
  );
}

export const postUrl = (post: Post): string => `/blog/${post.id}/`;

/** The author a post names. */
export const authorOf = (post: Post): Author => AUTHORS[post.data.author];

/**
 * "Dec 18, 2026". A post's date is a calendar day (YAML reads it as midnight
 * UTC), so it is written in UTC: in any other zone it could print the day
 * before.
 */
export function formatDate(date: Date): string {
  return new Intl.DateTimeFormat("en-US", {
    year: "numeric",
    month: "short",
    day: "numeric",
    timeZone: "UTC",
  }).format(date);
}

/** `2026-12-18`, for `<time datetime>`. */
export const isoDay = (date: Date): string => date.toISOString().slice(0, 10);

/**
 * Minutes to read a post, from its source: import and export lines and
 * markup are not words, code is (a reader reads it too).
 */
export function readingMinutes(body: string | undefined): number {
  const text = (body ?? "")
    .replace(/^(?:import|export)\s.*$/gm, " ")
    .replace(/<[^>]+>/g, " ");
  const words = text.split(/\s+/).filter((word) => /[\p{L}\p{N}]/u.test(word)).length;
  return Math.max(1, Math.ceil(words / WORDS_PER_MINUTE));
}
