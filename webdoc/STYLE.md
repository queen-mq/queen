# QueenMQ Documentation Voice & Style Guide

These docs should read like a sharp, candid engineer explaining a system to a peer: clear, grounded in real code, and free of both marketing hype and stiff spec-speak.

## Core principles

- **Direct and human.** Write the way engineers actually talk when explaining architecture clearly. Use natural contractions (`don't`, `isn't`, `doesn't`, `can't`, `you're`, `it's`) in prose. Save uncontracted forms for deliberate emphasis ("does not commit", "will not recover").
- **Radically honest, zero hype.** State limits up front. Show where Kafka, Pulsar, RabbitMQ, SQS, or Temporal are better choices. Never use filler or cheerleading ("blazing fast", "seamlessly", "effortlessly", "robust", "powerful", "unlock", "dive into", "at scale").
- **Precise, with conditions attached.** Every performance or correctness number must carry its conditions (hardware, fsync durability, partition count, release) in the same sentence or a direct link. This is mandatory in `digest` frontmatter (see `src/lib/llms-brief.ts`).
- **Be accurate about Jepsen.** Call them our own tests written with the Jepsen library (never imply an independent Jepsen audit).

## Use normal developer vocabulary

Plain English does not mean avoiding standard engineering terms. Use the words developers expect instead of stripped-down substitutes:

| Avoid | Prefer |
| --- | --- |
| answers 200 / a lost answer | returns 200 / a lost response |
| messages a `where` takes / takes `headers` | messages a `where` matches / accepts `headers` |
| names its own partition / `expect` names the version | specifies its own partition / `expect` checks the version |
| QueenMQ reads a p99 of 15 ms | QueenMQ measured (or hit) a p99 of 15 ms |
| the leader held 8 GB / a record that holds headers | the leader used 8 GB / a record containing headers |
| how fast old data leaves / a row leaves the store | how fast old data expires / a row is evicted |
| keep settings | retention settings |
| errors it meets | errors it hits (or encounters) |
| filed without its payload | sent to the DLQ (or recorded) without its payload |
| refused whole | rejected / rolled back as a whole |
| write over | overwrite |

## Sentence craft

- **No em dashes (`—`)** in any reader-facing text (`scripts/check-prose.mjs` fails the build on them). Use periods, commas, colons, or parentheses instead. En dashes (`–`) are fine for numeric ranges (`15–25 ms`).
- **Break up colon chains.** If a sentence has two colons, a semicolon, and a parenthetical, split it into two sentences or a short bulleted list.
- **Vary sentence length.** Mix crisp one-liners with fuller explanations so paragraphs breathe instead of marching in lockstep.
- **Avoid stacked inanimate possessives.** Prefer "records in a reading queue" and "the logs on every node" over "a reading queue's records" and "every node's log of both sets".
- **Use bullet lists for 3+ distinct conditions or failure cases.** A reader scanning for an error code should spot it in two seconds, not dig through a five-line paragraph.

## Page structure and components

- **`<Why>` blocks.** Keep them to 1–2 sentences right after the concept or feature they justify. Start with a capital letter so they read cleanly both beside the `WHY` badge in HTML and after `**Why:**` in markdown alternates.
- **Integrate new features into the flow.** Never tack new feature sections onto the bottom of a page after `## See also`. Keep `## See also` (or `## Next steps`) last.
- **Check for drift across pages.** When a major feature ships (like zero-copy routing or a new benchmark/Jepsen campaign), update overview, comparison, and "when not to use" pages too, not just the feature's own page.
- **Preserve authentic stories.** Narrative pages like `introduction/why.mdx` carry the authors' real history. Polish for flow and clarity without flattening their voice.

## Automated checks to keep green

Run `pnpm verify` in `webdoc/` before finishing any docs pass:

- **Titles (`check-seo.mjs`):** `<title>` must be 30–65 characters including `" | QueenMQ"` (10 chars), so keep frontmatter `title` between 20 and 55 characters and unique across the site.
- **Prose (`check-prose.mjs`):** Zero em dashes in docs, figures, landing page, and tour copy.
- **Landing page parity (`check-markdown.mjs`):** Keep the landing page's words in `src/lib/home.ts` (its numbers in `home-runs.ts`, its programs in `home-code.ts`) so `index.astro` and `index.md.ts` stay in sync, and mark what the page says with `data-md`.
- **Agent brief (`check-brief.mjs`):** `dist/llms-brief.txt` must stay under 30 KB and include every page `digest`.
- **Freshness (`check-sourceoftruth.mjs`):** Keep `sourceOfTruth` lists intact and accurate when updating pages.
