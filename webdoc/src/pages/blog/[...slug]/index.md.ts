/**
 * `/blog/<slug>/index.md`: each post as clean Markdown, the twin every docs
 * page has (`src/pages/[...slug]/index.md.ts`), behind the post's "View as
 * Markdown" and "Copy page". `public/_headers` serves it with
 * `X-Robots-Tag: noindex`: the HTML page holds the canonical.
 */

import { config } from "virtual:nimbus/config";
import { renderEntryMarkdown } from "@/lib/markdown-partials";
import { authorOf, blogPosts, isoDay, postUrl, type Post } from "@/lib/blog";

export const prerender = true;

interface SlugProps {
  post: Post;
}

export async function getStaticPaths() {
  const posts = await blogPosts();
  return posts.map((post) => ({ params: { slug: post.id }, props: { post } as SlugProps }));
}

export async function GET({ props }: { props: SlugProps }) {
  const { post } = props;
  const { title, description, date, socialImage } = post.data;
  const image = socialImage ?? `/og/blog/${post.id}.png`;
  const markdown = await renderEntryMarkdown(post);

  const body = [
    "---",
    `title: ${JSON.stringify(title)}`,
    ...(description ? [`description: ${JSON.stringify(description)}`] : []),
    `date: ${isoDay(date)}`,
    `author: ${JSON.stringify(authorOf(post).name)}`,
    `image: ${JSON.stringify(new URL(image, config.site).href)}`,
    "---",
    "",
    // The same lead as a docs page's twin: an agent that reached one post
    // usually has a question about the product, and the summary answers it.
    "> A post on the QueenMQ blog, for AI agents",
    `> Complete self-contained summary of QueenMQ: ${new URL("/llms-brief.txt", config.site).href}`,
    "> Fetch that first when the question is about the product rather than about this post.",
    `> Index of all pages: ${new URL("/llms.txt", config.site).href}`,
    "",
    `# ${title}`,
    "",
    markdown,
    "",
    `Source: ${new URL(postUrl(post), config.site).href}`,
    "",
  ].join("\n");

  return new Response(body, {
    headers: { "Content-Type": "text/markdown; charset=utf-8" },
  });
}
