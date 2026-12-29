import { defineCollection } from "astro:content";
// `z` re-exported from `astro:content` is deprecated; import it from
// `astro/zod` (the pattern nimbus-docs' own schema helpers document).
import { z } from "astro/zod";
import { docsCollection, partialsCollection } from "@cloudflare/nimbus-docs/content";
import { AUTHOR_IDS } from "./lib/blog-authors";

/**
 * Queen MQ docs frontmatter.
 *
 * The base Nimbus schema is strict — an undeclared key fails the build. The
 * fields below exist because this site makes claims about a running system,
 * and every claim has to stay traceable:
 *
 *   type          the Nimbus content recipe the page follows. One page, one
 *                 reader question.
 *   tier          which reading tier the page belongs to: `use` (build on
 *                 Queen), `operate` (host it), `internals` (understand it).
 *   status        publication maturity. Anything other than `stable` renders
 *                 a badge, so a reader never mistakes a preview for a
 *                 contract.
 *   audience      marks content written specifically for human readers so the
 *                 layout can adjust its alternate-format controls.
 *   sourceOfTruth repo-relative paths of the code that governs the page. If
 *                 that code changes, the page is in debt.
 *   verifiedBy    repo-relative paths of tests or examples that execute the
 *                 code shown on the page. A page that promises "verified"
 *                 names what verified it.
 *   generated     the page or partial is emitted by webdoc/scripts/. Hand
 *                 edits are lost on the next regeneration.
 *   digest        the few sentences this page contributes to a summary of the
 *                 whole product, phrased for a machine rather than for a
 *                 reader: flat, literal, the subject named, every figure
 *                 carrying its own conditions in the same sentence. Collected
 *                 into `/llms-brief.txt` (see `src/pages/llms-brief.txt.ts`),
 *                 which is the one document an agent is pointed at first.
 *                 Optional, and most pages should not have one: a page earns a
 *                 digest by stating a fact the product cannot be understood
 *                 without. Scope is the page, with one exception: a section's
 *                 own `index.mdx` may speak for its section, because that is
 *                 what a front door is for and because the alternative is
 *                 giving a digest to each of its children to say one line.
 */
const RECIPE_TYPES = [
  "overview",
  "quickstart",
  "tutorial",
  "how-to",
  "concept",
  "reference",
  "example",
  "troubleshooting",
  "changelog",
] as const;

export const collections = {
  docs: defineCollection(
    docsCollection({
      schemaFields: {
        type: z.enum(RECIPE_TYPES).optional(),
        tier: z.enum(["use", "operate", "internals"]).optional(),
        status: z.enum(["stable", "beta", "preview", "internal"]).default("stable"),
        audience: z.literal("human").optional(),
        sourceOfTruth: z.array(z.string()).optional(),
        verifiedBy: z.array(z.string()).optional(),
        generated: z.boolean().default(false),
        digest: z.string().optional(),
      },
    }),
  ),
  partials: defineCollection(partialsCollection()),
  /**
   * Blog posts: `src/content/blog/<slug>.mdx`, served at `/blog/<slug>/` by
   * src/pages/blog/[...slug].astro. The docs schema (so `description`,
   * `draft` and the rest behave as on a docs page) plus:
   *
   *   date       the day the post is published, `2026-12-18`. Orders the list
   *              and the feed, and is the date in the byline.
   *   author     a key of src/lib/blog-authors.ts.
   *   metaTitle  the `<title>` a search result shows, when `title` is longer
   *              than 55 characters (the result cuts it near 65, with
   *              " | QueenMQ" added). The heading keeps the full title.
   */
  blog: defineCollection(
    docsCollection({
      base: "blog",
      schemaFields: {
        date: z.coerce.date(),
        author: z.enum(AUTHOR_IDS),
        metaTitle: z.string().max(55).optional(),
      },
    }),
  ),
};
