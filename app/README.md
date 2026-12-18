# The console

QueenMQ's web console: what needs you, the queues and their messages,
streams, connectors, the work, entities, state, the nodes and the settings.

Both binaries carry it. `npm run build` writes it to
[`server/webapp/dist`](../server/webapp/dist), which the broker
(`server/src/handlers/static_files.rs`) and the proxy (`proxy/src/webapp.rs`)
embed when they are compiled, so compile them again after a build. Git keeps
only that folder's `index.html` and icons, so that a clone compiles without
Node. The image and CI build the console themselves.

It is Vue 3 and Vite, with no component or chart library: every list, chart
and dialog is in `src/ui`.

## Run it

Node 24 or later.

```sh
npm ci
npm run dev       # http://localhost:4020, with its API on http://localhost:6711
npm test
npm run build     # into ../server/webapp/dist
```

`QUEEN_DEV_UPSTREAM` picks another API:

| API | What you get |
|---|---|
| the proxy (`http://localhost:6711`, the default) | sign-in, roles, plans and limits, as in production |
| a broker (`http://localhost:6632`) | no sign-in: everything the broker serves |

Use an API on this machine to try changes. The proxy refuses a change whose
`Origin` is not its `Host`. For an API on this machine, the dev server passes
the browser's own host along, so the two match. Through the dev server, an API
elsewhere only takes reads. Reads also cost it memory and CPU: do not open
many pages at once against a cluster other people use.

`QUEEN_APP_BASE=/console/ npm run build` makes a build that is served under a
prefix. `QUEEN_APP_OUT` changes where the build goes.

`QUEEN_DEV_CLUSTER_FIXTURE=<state>` (dev only) answers the cluster API of
sub-clusters and moves (`GET /api/v1/cluster` and the routes of
`PLAN_GROUPS_AND_MOVES_API.md`) from `dev/cluster`, and sends every other call
to the API above, as before. The states are `calm`, `moving`, `advice`,
`joining`, `trouble`, `single` and `none` (no catalog: the page is as it was);
`/__cluster-fixture/<state>` starts again in another one. Its starts, cancels,
undos, advice and retires change what it answers, so every button can be
tried. A build never has it.

## Where things are

| Folder | What is in it |
|---|---|
| `src/pages` | A folder a page: its tabs, details and dialogs |
| `src/console` | What each page reads (`use…Page.js`), and its rules and words in plain modules |
| `src/composables` | What the pages judge by: alert lines, acks, dead letters, groups, nodes |
| `src/stores` | What several pages share: who you are, queues, groups, settings |
| `src/api` | The HTTP client, the API calls, and what each error means |
| `src/frame` | Around every page: sidebar, phone bars, header, search, time |
| `src/ui` | The parts pages are made of: cards, lists, charts, details, dialogs |
| `src/styles` | Colours, type and space (`tokens.css`), then the shared styles |
| `index.html` | The theme, and the empty frame shown until the app starts |
| `dev` | What the dev server answers by itself: the cluster fixture |
| `test` | Tests of the plain modules, which need no browser |

Addresses of the first console redirect to their page here (`src/router`).

## How it works

The rules that hold on every page. When you change one, change it everywhere.

**Four widths** (`src/frame/useLayout.js`, `tokens.css`)

| Window | Layout |
|---|---|
| up to 719 px | a phone: a bar at the top, the main pages at the bottom, rows of two lines |
| 720 to 1179 px | a narrow sidebar; cards stack and the page scrolls; a detail is a sheet |
| 1180 to 1279 px | a narrow sidebar; each page fits on one screen |
| from 1280 px | the full sidebar; each page fits on one screen |

A list's columns follow the width of its card, not of the window.

**The frame has a tone, the page has lines**
- The sidebar and a phone's bars stand on `--side`, and what opens over the
  page (a dialog, a sheet, search) on `--card`. In dark and soft those are
  one tone, lighter than the page. In light the frame is grey and the page
  white.
- The page is `--bg`, and its cards have that tone too (`.page` in
  `src/frame/AppFrame.vue`).
- The word's row in the sidebar is as tall as the header. Its letters stand on
  the baseline of the page's name, and the first block starts at the header's
  line.
- Under the word, the sidebar is a few blocks: the pages, **Actions**, the
  system numbers (one link, to Cluster), and you with the cluster you are on.
  Of the pages, only the one you are on is filled. The last block's menu has
  your other clusters, the theme, help and sign out. The phone's menu and the
  narrow sidebar's panel show the same at their end.
- Cards have no gap and no corners. Each draws a 1 px ring in the space
  beside it, where its neighbour draws one too, so two cards share one line
  (`--rule`). There is no line beside the sidebar: its tone is the edge.
- Cards beside each other are as tall as each other, so a line has no holes.
- Inside a card, lines part the rows of a list that scrolls, which is a table
  to read across. A few rows, and groups of numbers, are apart by space.
- The boot frame in `index.html` draws the lines the page will have, and no
  others, so none moves when the app starts. `test/theme.test.js` checks its
  colours, the height of its first row and that of the block of pages.
- In a short window the sidebar's pages get smaller, then its numbers go a row
  at a time, each only where it no longer fits (the same test). Then the pages
  scroll. The narrow sidebar shows only the numbers that fit whole.
- The bars never hide what the keyboard reaches (`scroll-padding`, in
  `src/styles/base.css`).

**Colour says one thing**
- Red is a ring or a dot that means something needs you. It is never words.
- Yellow is the page and the tab you are on.
- Everything else is a pure grey (R = G = B), and there is no green for
  "fine". Colours are written only in `tokens.css` (the boot frame in
  `index.html` and the address bar's in `useLook.js` are checked against it).
- Words have a contrast of 4.5:1 or more on what they stand on, in each theme.

`test/theme.test.js` checks all of it but the meanings.

**Words have three inks**, so what needs you is seen first
- `--ink` is for what needs you, the page you are on, and what you open, pick,
  type or point at. A row with a red ring has its name in it.
- `--ink2` is for names, numbers and titles. `--ink3` is for what they are:
  labels, notes and a chart's line.
- On the page itself, labels are a step fainter (`--page-ink3`). What has a
  tone of its own there, or opens over it, keeps the normal grey
  (`src/frame/AppFrame.vue`).

**An alert is a name and one fact** (`src/console/alertFact.js`), with its
last hour beside it. The whole row opens the page that shows the rest. Its
state and its causes are in its tooltip, and the causes are read only when
you point at it or focus it. The Overview shows five at most, then how many
more need you.

**Loading**
- A placeholder stands where the words will be, in the same columns, so
  nothing moves when they come. Titles, labels and buttons are there at once.
- It shows after 0.2 s and stays still. After 3 s a list says what it is
  still reading.
- It is for the first read only: a refresh keeps what is on screen.
- It ends when its read fails. Then the page says why, with **Try again**
  where that can help. What could not be read is "–", never 0.
- A page gives its answer once everything the answer depends on was read, or
  failed, so it never says one thing and then another. `stores/judged.js`
  says when that is for what needs you.

**Lists stay still.** The order is taken once. Numbers change in place, and a
new row goes last, or waits behind "3 newer" in a list that has the newest
first. A list that changes by itself stands still while the pointer is on it.

**One thing opens at a time.** The list does not move: a detail covers the
card beside it, or is a sheet when the cards stack. The address keeps what is
open and Back closes it, except for what can say who somebody is: names of
keys, locks and timers, emails, and searches for users.

**Changes say what they do.** A dialog names the cluster and what changes, and
shows the exact call, with any password hidden. What cannot be undone asks for
a name first, or for how many queues when there are several. A change that
failed says why in the dialog, which stays open and brings it into view.

**Charts** have three value lines, at round numbers: 0, the middle and the
top. They have none for the time. A quiet minute is 0. A minute nobody
recorded is a gap. The number beside a chart never counts the minute that is
still filling.

**Long names** are cut in the middle, so names that start the same still
differ (`QMid`).

**A box that scrolls** has a `position`. Without one, a label only screen
readers get is placed outside the box, and what is around it can scroll too:
on a phone, a dialog's buttons left the screen.

**A page's style has a class of its own.** The browser fetches every page's
code, with its styles, once the first page is up. So one made only of shared
classes (`.line .sub .ell`) changes the other pages a moment after they open.

`test/styles.test.js` checks these last two, and `test/names.test.js` that
every name a file uses is there: the build does not.

**The sign-in page is the proxy's** (`proxy/src/oauth.rs`), drawn before any
of this is served. It restates the colours of `tokens.css` and the theme rule
of `useLook.js`, and two of the proxy's tests fail when either differs, so
change them together. It also inlines `public/queen-wordmark.svg`, the same
word as the console's and no icon (a test compares them), and
`public/favicon.svg`: keep those names.
