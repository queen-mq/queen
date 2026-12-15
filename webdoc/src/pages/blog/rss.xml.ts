/**
 * `/blog/rss.xml`: the blog's feed, RSS 2.0, every published post newest
 * first. No `lastBuildDate`: like the sitemap's `<lastmod>`, a date that moves
 * on every deploy teaches a reader to ignore it.
 */

import { config } from "virtual:nimbus/config";
import { BLOG, authorOf, blogPosts, postUrl } from "@/lib/blog";

export const prerender = true;

const escape = (text: string): string =>
  text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");

export async function GET() {
  // Never a draft, also under `astro dev`, where the list shows them.
  const posts = (await blogPosts()).filter((post) => !post.data.draft);
  const site = config.site;
  const items = posts.map((post) => {
    const url = new URL(postUrl(post), site).href;
    return [
      "    <item>",
      `      <title>${escape(post.data.title)}</title>`,
      `      <link>${url}</link>`,
      `      <guid isPermaLink="true">${url}</guid>`,
      `      <pubDate>${post.data.date.toUTCString()}</pubDate>`,
      `      <dc:creator>${escape(authorOf(post).name)}</dc:creator>`,
      ...(post.data.description ? [`      <description>${escape(post.data.description)}</description>`] : []),
      "    </item>",
    ].join("\n");
  });

  const xml = [
    '<?xml version="1.0" encoding="utf-8"?>',
    '<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom" xmlns:dc="http://purl.org/dc/elements/1.1/">',
    "  <channel>",
    "    <title>QueenMQ blog</title>",
    `    <link>${new URL("/blog/", site).href}</link>`,
    `    <description>${escape(BLOG.description)}</description>`,
    "    <language>en</language>",
    `    <atom:link href="${new URL(BLOG.feed, site).href}" rel="self" type="application/rss+xml"/>`,
    ...items,
    "  </channel>",
    "</rss>",
    "",
  ].join("\n");

  return new Response(xml, {
    headers: { "Content-Type": "application/rss+xml; charset=utf-8" },
  });
}
