import { getCollection } from "astro:content";
import { OGImageRoute } from "astro-og-canvas";
import { BLOG } from "../../lib/blog";
import { ogCardConfig } from "./_og-card-config";

// The map draws its own preview image, the map itself: ./map.png.ts.
const entries = await getCollection("docs", (entry) => !entry.data.draft && entry.id !== "map");
// The blog's list page is /og/blog.png, each post /og/blog/<slug>.png.
const posts = await getCollection("blog", (post) => !post.data.draft);

interface Card {
  title: string;
  description: string;
}
const card = (title: string, description?: string): Card => ({ title, description: description ?? "" });

const pages: Record<string, Card> = Object.fromEntries<Card>([
  ...entries.map((entry): [string, Card] => [entry.id, card(entry.data.title, entry.data.description)]),
  ["blog", card(BLOG.heading, BLOG.description)],
  ...posts.map((post): [string, Card] => [`blog/${post.id}`, card(post.data.title, post.data.description)]),
]);

export const { getStaticPaths, GET } = await OGImageRoute({
  pages,
  getImageOptions: (_path, page) => ({
    title: page.title,
    description: page.description,
    ...ogCardConfig,
  }),
});
