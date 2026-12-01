# The console

QueenMQ's web console: what needs you, the queues and their messages,
streams, connectors, the work, entities, state, the nodes and the settings.

It is the console in the image: the Dockerfile builds it into the folder both
binaries embed. The one before it is still in [`app/`](../app), for reference,
until [the swap](#the-swap).

It is Vue 3 and Vite, with no component or chart library: every list, chart
and dialog is in `src/ui`.

## Run it

Node 24 or later.

```sh
npm ci
npm run dev       # http://localhost:4020, with its API on http://localhost:6711
npm test
npm run build     # into dist/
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
  the baseline of the page's name, and the first tile starts at the header's
  line.
- Cards have no gap and no corners. Each draws a 1 px ring in the space
  beside it, where its neighbour draws one too, so two cards share one line
  (`--rule`). There is no line beside the sidebar: its tone is the edge.
- Cards beside each other are as tall as each other, so a line has no holes.
- The boot frame in `index.html` draws the lines the page will have, and no
  others, so none moves when the app starts. `test/theme.test.js` checks its
  colours and the height of its first row.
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

**Charts** have round lines from 0. A quiet minute is 0. A minute nobody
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

## The swap

`webapp/` takes the place of `app/`. The Dockerfile already builds `webapp/`,
and `tests.yml` names the console only as `app/`.

1. Remove `app/`, then rename `webapp/` to `app/`, in the Dockerfile and
   `.dockerignore` too. The contributing page names both folders.
2. In `vite.config.js`, make `../server/webapp/dist` the default `outDir`,
   relative to the config file, as the old console does. Then the Dockerfile
   needs no `QUEEN_APP_OUT`. Both binaries embed
   that folder: the broker (`server/src/handlers/static_files.rs`) and the
   proxy (`proxy/src/webapp.rs`).
3. The sign-in page (`proxy/src/oauth.rs`) copies the old console's look, and
   two of its tests read the old files:
   - `the_sign_in_tokens_are_the_consoles` includes
     `app/src/console/console.css`, which is gone, so the proxy's tests do not
     compile. The colours are now in `src/styles/tokens.css`.
   - `the_sign_in_page_takes_the_consoles_look` reads
     `src/console/useLook.js`, which has no `lines` or `tone` setting any more.

   Give the page the new colours and themes, and point both tests at the new
   files. It also inlines `queen-wordmark.svg` and `favicon.svg` from
   `public/`: keep those names.
4. `assets/redesign/src/web.py` writes brand files into `app/`. This console
   uses them from the same paths, so with the same folder name it needs no
   change, but a comment in it names the old `ConsoleShell.vue`.
5. `app/test/time-ranges.test.js` tests `shared/timeRanges.mjs`, which only
   `proxy/console` uses then. Move it to `proxy/console/test`, and correct its
   import.
6. Four docs pages list the old console's files in `sourceOfTruth`, and some
   are gone: `reference/supervisor-status`, `manage/upgrades-monitoring`,
   `writing-applications/streams` and `integrations/laravel/dashboard`. Read
   each page against the new console, then list its files.
7. Run the console's tests and build it into `server/webapp/dist`. Then run
   the proxy's tests and lints as in `tests.yml`, and the docs checks. Build
   the image and sign in to it in each theme, on a wide window and a phone.
