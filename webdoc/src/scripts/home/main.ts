/**
 * The homepage in the browser: its small things, and the start of each picture.
 * Every picture is a file of its own and starts on its own, so one that fails
 * leaves the rest of the page working.
 */
import { LAST, RUNS, type Run } from "@/lib/home-runs";
import { every, need } from "./dom";

const reduced = matchMedia("(prefers-reduced-motion: reduce)");
const failed = (e: unknown) => console.error(e);

// ---- the theme: the site's own setting (BaseLayout.astro), here with two states ----
const root = document.documentElement;
need("#theme").addEventListener("click", () => {
  const next = root.dataset.mode === "dark" ? "light" : "dark";
  try {
    localStorage.setItem("ui-mode", next);
    window.__nbApplyTheme?.();
  } catch {
    // Private mode: the choice lasts as long as this page.
    if (next === "dark") root.dataset.mode = "dark";
    else delete root.dataset.mode;
    root.style.colorScheme = next;
  }
});

// ---- copy: a command, or the program under the button ----
for (const button of every<HTMLButtonElement>("[data-copy], [data-copy-code]", need(".home"))) {
  const label = button.textContent;
  button.addEventListener("click", () => {
    const text = button.dataset.copy ?? need("code", button.parentElement ?? undefined).textContent ?? "";
    navigator.clipboard
      .writeText(text)
      .then(() => {
        button.textContent = "Copied";
        setTimeout(() => (button.textContent = label), 1600);
      })
      .catch(() => (button.textContent = "Select it"));
  });
}

/** Runs something only while its element is on the screen. */
function whileVisible(el: Element, on: () => void, off: () => void) {
  let seen = false;
  const set = () => (seen && !document.hidden ? on() : off());
  new IntersectionObserver((entries) => {
    seen = entries[entries.length - 1].isIntersecting;
    set();
  }).observe(el);
  document.addEventListener("visibilitychange", set);
}

// ---- the first screen ----
let run: Run = LAST;

// How many messages the cluster on the screen would have taken since the page
// was opened, at the rate its run was measured at.
{
  const out = need("#since");
  let sum = 0;
  let last = performance.now();
  let beat = 0;
  const add = () => {
    const t = performance.now();
    sum += ((t - last) / 1000) * run.rate;
    last = t;
    out.textContent = (Math.round(sum / 1e5) * 1e5).toLocaleString("en-US");
  };
  whileVisible(
    out,
    () => {
      clearInterval(beat);
      add();
      beat = window.setInterval(add, reduced.matches ? 5000 : 100);
    },
    () => clearInterval(beat),
  );
}

import("./cluster")
  .then(({ createCluster }) => {
    const canvas = need<HTMLCanvasElement>("#cluster");
    const sizes = need("#sizes");
    const tell = need("#tell");
    const first = [...tell.childNodes];
    const inputs = every<HTMLInputElement>("input", sizes);
    let quiet = 0;
    const cluster = createCluster(canvas, (news) => {
      clearTimeout(quiet);
      if (news.kind === "back") {
        tell.textContent = `Broker ${news.broker} is back, and has copied what it missed.`;
        quiet = window.setTimeout(() => tell.replaceChildren(...first), 3500);
      } else if (news.left < 2) {
        tell.textContent = `Broker ${news.broker} stopped too. This group waits for a second broker, and the other groups go on.`;
      } else if (news.led) {
        tell.textContent = `Broker ${news.broker} stopped. It led its group: the other two choose a new leader and go on. Nothing committed is lost.`;
      } else {
        tell.textContent = `Broker ${news.broker} stopped. The other two of its group go on. Nothing committed is lost.`;
      }
    });

    // Its colours are the page's, and change with the theme.
    const paint = () => {
      const page = getComputedStyle(need(".home"));
      const colour = (name: string) => page.getPropertyValue(name).trim();
      cluster.paint({ ring: colour("--ring"), ink: colour("--ink"), yellow: colour("--yellow"), red: colour("--red") });
    };
    paint();
    new MutationObserver(paint).observe(root, { attributes: true, attributeFilter: ["data-mode"] });

    // Each knob stands under the last column of its size.
    const place = () => {
      for (const x of inputs) x.closest("label")?.style.setProperty("--at", `${cluster.middle(Number(x.value))}px`);
      sizes.style.setProperty("--half", `${cluster.middle(1)}px`);
      sizes.style.setProperty("--now", `${cluster.middle(run.groups) - cluster.middle(1)}px`);
    };
    for (const x of inputs) {
      x.addEventListener("change", () => {
        run = RUNS.find((r) => r.groups === Number(x.value)) ?? LAST;
        cluster.size(run.groups, reduced.matches);
        need("#rate").textContent = run.say;
        need("#run").textContent = run.how;
        place();
      });
    }
    new ResizeObserver(() => {
      cluster.resize();
      place();
    }).observe(need(".cluster"));

    need("#halt").addEventListener("click", () => {
      cluster.play();
      cluster.stopAny();
    });
    canvas.addEventListener("click", () => cluster.play());

    // It grows once, from the first group to the last, when the page opens.
    // With reduced motion it is simply there.
    const whole = () => {
      cluster.size(run.groups, true);
      cluster.at(7.4);
    };
    if (reduced.matches) whole();
    else {
      cluster.size(run.groups);
      whileVisible(canvas, cluster.play, cluster.pause);
      // A window in the background or a link preview gets no animation frames:
      // the cluster is there anyway, and goes on from there once frames come.
      setTimeout(() => {
        if (cluster.played() < 0.3) whole();
      }, 800);
    }
    requestAnimationFrame(place);
  })
  .catch(failed);

// ---- the pictures of the sections ----
import("./stop").then(({ createStop }) => createStop(need(".bench"))).catch(failed);

import("./chart")
  .then(({ createGrowth, createSpeed }) => {
    createGrowth({ svg: need<SVGSVGElement>("#growth"), read: need("#growth-say") });
    createSpeed({ svg: need<SVGSVGElement>("#chart"), read: need("#chart-say") });
  })
  .catch(failed);

import("./rings")
  .then(({ createRings }) => createRings({ svg: need<SVGSVGElement>("#rings"), list: need("#faults"), say: need("#ring-say") }))
  .catch(failed);

// ---- less to run: one of the list is open ----
{
  const items = every(".swap li");
  for (const li of items) {
    need("button", li).addEventListener("click", () => {
      for (const x of items) {
        x.classList.toggle("on", x === li);
        need("button", x).setAttribute("aria-expanded", String(x === li));
      }
    });
  }
}

// ---- the language: one setting for the whole site, shared with the docs' tabs ----
{
  const SYNC = "ui-synced-tabs__queen-sdk";
  const tabs = every<HTMLButtonElement>(".langs [role=tab]");
  const pick = (tab: HTMLButtonElement) => {
    for (const x of tabs) {
      const on = x === tab;
      x.setAttribute("aria-selected", String(on));
      x.tabIndex = on ? 0 : -1;
      need(`#${x.getAttribute("aria-controls")}`).hidden = !on;
    }
  };
  /** A reader's choice, kept. "Kafka clients" is no language of the docs, so it lasts as long as this page. */
  const choose = (tab: HTMLButtonElement) => {
    pick(tab);
    if (!tab.hasAttribute("data-sdk")) return;
    try {
      localStorage.setItem(SYNC, tab.textContent ?? "");
    } catch {
      // Private mode: the choice lasts as long as this page.
    }
  };
  tabs.forEach((tab, i) => {
    tab.addEventListener("click", () => choose(tab));
    tab.addEventListener("keydown", (e) => {
      const step = { ArrowRight: 1, ArrowLeft: -1 }[e.key];
      if (!step) return;
      const next = tabs[(i + step + tabs.length) % tabs.length];
      choose(next);
      next.focus();
    });
  });
  try {
    const kept = localStorage.getItem(SYNC);
    const tab = tabs.find((t) => t.hasAttribute("data-sdk") && t.textContent === kept);
    if (tab) pick(tab);
  } catch {
    // Private mode: JavaScript.
  }
}
