import { defineConfig } from "astro/config";
import tailwindcss from "@tailwindcss/vite";
import nimbus, { defineConfig as defineNimbusConfig } from "@cloudflare/nimbus-docs";
import { tableScroll } from "@cloudflare/nimbus-docs/markdown";
import { fileURLToPath } from "node:url";
import { sitemapLastmod } from "./src/lib/sitemap-lastmod";

// Site-wide structured data. Nothing else on the site states what this
// software is, so the framework's WebSite node is the only machine-readable
// claim; these three add the software itself, its source and its publisher.
// Deliberately no `softwareVersion`: the repository and the registries
// disagree on it, and a hardcoded version here goes stale without failing
// anything. No `softwareRequirements` either: since 2.0 the broker needs
// nothing beside itself but a data directory on local disk.
//
// `sameAs` is how a search engine or a model ties this site to the same thing
// elsewhere: the GitHub organisation for the publisher, the repository for the
// software. Not the npm, PyPI, crates.io or Packagist pages: those are the
// client libraries, a different thing from the broker.
//
// The WebSite node's @id is the one the framework's own WebSite node (on the
// homepage) and every page's isPartOf carry, through patches/ and
// DocsLayout.astro, so consumers merge them into one site.
const DESCRIPTION =
  "A kernel for distributed systems: queues per entity, state, timers and locks that commit together in one transaction. One Rust binary, replicated with Raft.";

const structuredData = {
  "@context": "https://schema.org",
  "@graph": [
    {
      "@type": "WebSite",
      "@id": "https://queenmq.com/#website",
      name: "QueenMQ",
      url: "https://queenmq.com/",
      inLanguage: "en",
      publisher: { "@id": "https://queenmq.com/#org" },
    },
    {
      "@type": "Organization",
      "@id": "https://queenmq.com/#org",
      name: "QueenMQ",
      url: "https://queenmq.com/",
      logo: "https://queenmq.com/queen-tile.png",
      sameAs: ["https://github.com/queen-mq"],
    },
    {
      "@type": "SoftwareApplication",
      "@id": "https://queenmq.com/#software",
      name: "QueenMQ",
      alternateName: "Queen MQ",
      description: DESCRIPTION,
      applicationCategory: "DeveloperApplication",
      applicationSubCategory: "Message broker",
      operatingSystem: "Linux",
      programmingLanguage: "Rust",
      license: "https://www.apache.org/licenses/LICENSE-2.0",
      downloadUrl: "https://ghcr.io/queen-mq/queen",
      installUrl: "https://queenmq.com/writing-applications/",
      url: "https://queenmq.com/",
      image: "https://queenmq.com/queen-tile.png",
      author: { "@id": "https://queenmq.com/#org" },
      publisher: { "@id": "https://queenmq.com/#org" },
      offers: { "@type": "Offer", price: "0", priceCurrency: "USD" },
      sameAs: ["https://github.com/queen-mq/queen"],
    },
    {
      "@type": "SoftwareSourceCode",
      "@id": "https://queenmq.com/#source",
      name: "QueenMQ source code",
      codeRepository: "https://github.com/queen-mq/queen",
      programmingLanguage: "Rust",
      license: "https://www.apache.org/licenses/LICENSE-2.0",
      about: { "@id": "https://queenmq.com/#software" },
    },
  ],
};

const nimbusConfig = defineNimbusConfig({
  site: "https://queenmq.com",
  title: "QueenMQ",
  description: DESCRIPTION,
  locale: "en",
  homeLabel: "QueenMQ",
  github: "https://github.com/queen-mq/queen",
  editPattern: "https://github.com/queen-mq/queen/edit/master/webdoc/{path}",
  socialImageAlt: "QueenMQ documentation",
  // Brand assets are generated: the header's logo, the favicons, the touch
  // icon and the tile by assets/redesign/src/web.py (from the icons
  // assets/redesign/src/make.py draws). The favicon is the icon, a
  // sunflower on its stem in its box; the SVG turns the box white and the
  // stem black when the tab strip is dark.
  // No `rel="icon"` entry here: NimbusHead already emits one for whichever of
  // favicon.svg / .ico / .png it finds in public/, and repeating it produced
  // two identical <link> tags on every page.
  head: [
    { tag: "link", attrs: { rel: "apple-touch-icon", href: "/apple-touch-icon.png" } },
    {
      tag: "script",
      attrs: { type: "application/ld+json" },
      // Injected with set:html: close off the one sequence that could end the
      // script element early, as DocsLayout does for its own JSON-LD.
      content: JSON.stringify(structuredData).replace(/</g, "\\u003c"),
    },
  ],
  sidebar: {
    // The whole tree in every rail, with groups collapsed. Section-scoped rails
    // read shorter, but they hide the rest of the site behind the header tabs —
    // a reader who does not know a section exists never opens it. Six collapsed
    // groups fit on screen, and the group holding the current page opens itself.
    scope: "full",
    defaultCollapsed: true,
    overviewLabel: "Overview",
    indexDisplay: "overview-leaf",
    // Eight sections, in the order of the little book of QueenMQ, which the site follows:
    // what it is, how to write applications, the patterns, the systems around it, how to
    // run it, the exhaustive tables, how it works inside, and the evidence.
    // Above them, three rows that lead out of the tree: the book, the map and
    // the blog (src/pages/blog/, whose pages mark this row as where you are).
    items: [
      { label: "The little book (PDF)", link: "/book/" },
      { label: "Everything on one map", link: "/map/" },
      { label: "Blog", link: "/blog/" },
      { label: "Introduction", icon: "ph:rocket-launch", autogenerate: { directory: "introduction" } },
      { label: "Writing applications", icon: "ph:code", autogenerate: { directory: "writing-applications" } },
      { label: "Patterns", icon: "ph:app-window", autogenerate: { directory: "patterns" } },
      { label: "Integrations", icon: "ph:plugs-connected", autogenerate: { directory: "integrations" } },
      { label: "Manage clusters", icon: "ph:hard-drives", autogenerate: { directory: "manage" } },
      { label: "Reference", icon: "ph:book-open-text", autogenerate: { directory: "reference" } },
      { label: "Architecture", icon: "ph:cpu", autogenerate: { directory: "architecture" } },
      { label: "Benchmarks", icon: "ph:chart-line-up", autogenerate: { directory: "benchmarks" } },
    ],
  },
});

export default defineConfig({
  // Static output: `pnpm build` emits dist/, which Cloudflare Pages serves
  // directly (build command `pnpm build`, output directory `dist`).
  output: "static",
  // Tailwind v4 via its Vite plugin (the integration Astro recommends for
  // Tailwind v4 — replaces the PostCSS plugin, which doesn't build under
  // Astro 7's Vite 8 bundler).
  vite: {
    plugins: [tailwindcss()],
  },
  // Hover-prefetch link targets so full-page navigations feel instant without
  // a client-side router.
  prefetch: {
    prefetchAll: true,
    defaultStrategy: "hover",
  },
  integrations: [
    nimbus(nimbusConfig, {
      // Every rule that can catch a structural or factual regression is an
      // error. Large parts of this site are generated from source code and
      // cross-linked to it, so a broken link or a malformed frontmatter
      // block usually means a page has drifted from what it documents.
      rules: {
        "nimbus/frontmatter-shape": "error",
        // The generated OpenAPI documents are static assets under public/, not
        // pages, so the route map the rule checks against does not contain
        // them. Everything else must resolve to a real page.
        "nimbus/internal-link": ["error", { ignore: ["/openapi/**"] }],
        "nimbus/description-required": "error",
        "nimbus/single-h1": "error",
        "nimbus/heading-hierarchy": "error",
        "nimbus/code-block-lang": "error",
        "nimbus/code-block-prompt-prefix": "error",
        "nimbus/no-self-host-url": "error",
        "nimbus/image-ref": "error",
        "nimbus/duplicate-heading-text": "warn",
        "nimbus/heading-punctuation": "warn",
        "nimbus/bare-url": "warn",
      },
      // Wrap wide tables so they scroll instead of overflowing the page
      // (styled by `.nb-table-scroll` in src/styles/prose.css).
      markdown: {
        hastPlugins: [tableScroll()],
      },
      // `<lastmod>` from git, the same date as each page's "Updated" line.
      sitemap: {
        serialize: sitemapLastmod(fileURLToPath(new URL(".", import.meta.url))),
      },
    }),
  ],
});
