/**
 * The tour's frame in the browser (src/components/tour/TourFrame.astro): the code
 * language, copy, the language menu, the keys, a long list's filter, the picture
 * that waits behind a button when a topic does not fit the screen, and the phone's
 * sheets. Every topic is its own page, so the way on is a link: J and K follow the
 * page's previous and next stop, G and a letter open a part.
 *
 * The theme toggle is the site's (theme-toggle.client.ts); search is the site's
 * dialog (BaseLayout), which takes ⌘K itself.
 */
import "@/components/ui/theme-toggle/theme-toggle.client";

const frame = document.querySelector<HTMLElement>(".qt");
if (frame) init(frame);

function init(frame: HTMLElement) {
  const root = document.documentElement;
  const $ = <T extends Element = HTMLElement>(s: string, el: ParentNode = frame) => el.querySelector<T>(s);
  const $$ = <T extends Element = HTMLElement>(s: string, el: ParentNode = frame) => [...el.querySelectorAll<T>(s)];

  // ---- the code language: one setting for the whole site, shared with the docs' SDK tabs ----
  const SYNC = "ui-synced-tabs__queen-sdk";
  const menu = $("#langmenu")!;
  const items = $$<HTMLButtonElement>(".mi", menu);
  const langs = items.map((b) => ({ id: b.dataset.lang!, label: b.textContent!.trim() }));

  function setLang(id: string, say: boolean) {
    const l = langs.find((x) => x.id === id) ?? langs[0];
    root.setAttribute("data-lang", l.id);
    try {
      localStorage.setItem(SYNC, l.label);
    } catch {
      // private mode: the choice lasts this page
    }
    items.forEach((b) => b.setAttribute("aria-checked", String(b.dataset.lang === l.id)));
    if (say) toast(`Every snippet is now in ${l.label}`);
    fit();
  }
  items.forEach((b) => b.setAttribute("aria-checked", String(b.dataset.lang === root.getAttribute("data-lang"))));

  // ---- what floats: one at a time; Esc or a click outside closes it ----
  const scrim = $("#scrim")!;
  let open: { el: HTMLElement; opener?: HTMLElement | null; onClose?: () => void } | null = null;
  function show(el: HTMLElement, opener?: HTMLElement | null, { modal = true, onClose }: { modal?: boolean; onClose?: () => void } = {}) {
    close();
    el.hidden = false;
    scrim.hidden = !modal;
    open = { el, opener, onClose };
  }
  function close() {
    if (!open) return;
    const { el, opener, onClose } = open;
    open = null;
    el.hidden = true;
    scrim.hidden = true;
    onClose?.();
    opener?.focus?.({ preventScroll: true });
  }
  scrim.addEventListener("click", close);
  document.addEventListener("pointerdown", (e) => {
    const t = e.target as Node;
    if (open && !open.el.contains(t) && !open.opener?.contains(t) && t !== scrim) close();
  });
  $$("[data-close]").forEach((b) => b.addEventListener("click", close));

  function openMenu(btn: HTMLElement) {
    if (open?.el === menu && open.opener === btn) {
      close();
      return;
    }
    show(menu, btn, { modal: false, onClose: () => btn.setAttribute("aria-expanded", "false") });
    btn.setAttribute("aria-expanded", "true");
    const r = btn.getBoundingClientRect();
    const w = menu.offsetWidth;
    const h = menu.offsetHeight;
    let top = r.bottom + 6;
    if (top + h > innerHeight - 8) top = Math.max(8, r.top - h - 6);
    menu.style.top = `${top}px`;
    menu.style.left = `${Math.min(Math.max(8, r.right - w), innerWidth - w - 8)}px`;
    (items.find((b) => b.getAttribute("aria-checked") === "true") ?? items[0]).focus();
  }
  frame.addEventListener("click", (e) => {
    const b = (e.target as Element).closest<HTMLElement>("[data-langmenu]");
    if (b) {
      e.preventDefault();
      openMenu(b);
    }
  });
  items.forEach((b) =>
    b.addEventListener("click", () => {
      setLang(b.dataset.lang!, true);
      close();
    }),
  );
  menu.addEventListener("keydown", (e) => {
    const i = items.indexOf(document.activeElement as HTMLButtonElement);
    if (e.key === "ArrowDown") {
      e.preventDefault();
      items[(i + 1) % items.length].focus();
    }
    if (e.key === "ArrowUp") {
      e.preventDefault();
      items[(i - 1 + items.length) % items.length].focus();
    }
  });
  addEventListener("scroll", () => open?.el === menu && close(), { passive: true });

  // ---- the answer after an action ----
  let toastTimer = 0;
  function toast(text: string) {
    const t = $("#toast")!;
    t.textContent = text;
    t.classList.add("on");
    clearTimeout(toastTimer);
    toastTimer = window.setTimeout(() => t.classList.remove("on"), 1800);
  }

  // ---- copy: the snippet in the language you see ----
  async function copyText(text: string): Promise<boolean> {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      const ta = document.createElement("textarea");
      ta.value = text;
      ta.setAttribute("readonly", "");
      ta.style.position = "fixed";
      ta.style.opacity = "0";
      document.body.append(ta);
      ta.select();
      let ok = false;
      try {
        ok = document.execCommand("copy");
      } catch {
        ok = false;
      }
      ta.remove();
      return ok;
    }
  }
  frame.addEventListener("click", async (e) => {
    const b = (e.target as Element).closest<HTMLElement>("[data-copy]");
    if (!b) return;
    const box = b.closest(".codebox")!;
    const pre = box.querySelector(`pre[data-l="${root.getAttribute("data-lang")}"]`) ?? box.querySelector("pre:not([data-l])");
    if (!pre) return;
    const text = [...pre.querySelectorAll(".ln")].map((l) => l.textContent).join("\n");
    toast((await copyText(text)) ? "Copied" : "Could not copy: select the text instead");
  });

  // ---- a picture goes under its code only while the topic fits the screen; else it waits behind a button ----
  const topic = $(".topic");
  function fit() {
    if (!topic?.querySelector(".fig")) return;
    topic.classList.remove("tight");
    if (root.scrollHeight > innerHeight + 1) topic.classList.add("tight");
  }
  fit();
  document.fonts?.ready.then(fit);
  addEventListener("resize", fit);
  frame.addEventListener("click", (e) => {
    const b = (e.target as Element).closest<HTMLElement>(".figbtn");
    if (!b) return;
    const fig = b.closest(".fig")!;
    $("#figtitle")!.textContent = b.dataset.title ?? "";
    const body = $("#figbody")!;
    body.replaceChildren(...[...fig.querySelectorAll("img")].map((i) => {
      const c = i.cloneNode() as HTMLImageElement;
      c.loading = "eager";
      return c;
    }));
    const p = document.createElement("p");
    p.textContent = fig.querySelector("figcaption")?.textContent ?? "";
    body.append(p);
    show($("#figdlg")!, b);
  });

  // ---- the list: where you are, where it was scrolled, and a filter on a long one ----
  const list = $(".topics-in");
  $(".tlist a[aria-current]")?.scrollIntoView({ block: "nearest" });
  addEventListener("pagehide", () => {
    if (!list) return;
    try {
      sessionStorage.setItem("qt-list", JSON.stringify({ part: location.pathname.split("/")[2], top: list.scrollTop }));
    } catch {
      // private mode: the list starts at the top
    }
  });
  const filter = $<HTMLInputElement>(".tfind input");
  if (filter) {
    const rows = $$<HTMLAnchorElement>(".tlist a");
    const run = () => {
      const w = filter.value.trim().toLowerCase();
      let shown = 0;
      for (const a of rows) {
        const ok = !w || (a.dataset.k ?? "").includes(w);
        a.hidden = !ok;
        if (ok) shown++;
      }
      $$(".tlist .tgap").forEach((g) => (g.hidden = !!w));
      let none = $(".tlist .none");
      if (!shown && !none) {
        none = document.createElement("div");
        none.className = "none";
        none.textContent = "No topic by that name.";
        $(".tlist")!.append(none);
      }
      if (none) none.hidden = !!shown;
    };
    filter.addEventListener("input", run);
    filter.addEventListener("keydown", (e) => {
      if (e.key === "Enter") {
        // a row whose name holds the words goes before one that matched by a setting or another broker's name
        const w = filter.value.trim().toLowerCase();
        const shown = rows.filter((x) => !x.hidden);
        const a = shown.find((x) => (x.textContent ?? "").toLowerCase().includes(w)) ?? shown[0];
        if (a) location.href = a.href;
      }
      if (e.key === "Escape") {
        e.stopPropagation();
        filter.value = "";
        run();
        filter.blur();
      }
    });
  }

  // ---- the phone's sheets: every part, and the topics of this part ----
  $("[data-sheet]")?.addEventListener("click", (e) => show($("#sheet")!, e.currentTarget as HTMLElement));
  $("[data-topics]")?.addEventListener("click", (e) => {
    show($("#tsheet")!, e.currentTarget as HTMLElement);
    $("#tsheet a[aria-current]")?.scrollIntoView({ block: "nearest" });
  });

  // ---- the keys, as in the console ----
  const help = $("#help")!;
  const keys = new Map($$<HTMLAnchorElement>(".rail .tile").map((t) => [t.dataset.key!, t.href]));
  const typing = (t: EventTarget | null) =>
    t instanceof HTMLElement && (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName));
  let gAt = 0;
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      if (open) {
        e.preventDefault();
        close();
      }
      return;
    }
    // ⌘K is the site's search; a dialog of the site's own (search) takes the keys while open
    if (e.metaKey || e.ctrlKey || e.altKey || typing(e.target) || open || document.querySelector("dialog[open]")) return;
    const k = e.key.toLowerCase();
    if (gAt && Date.now() - gAt < 1200) {
      gAt = 0;
      const to = keys.get(k);
      if (to) {
        e.preventDefault();
        location.href = to;
      }
      return;
    }
    if (k === "g") {
      gAt = Date.now();
      return;
    }
    if (k === "j" || e.key === "ArrowRight") {
      if (frame.dataset.next) {
        e.preventDefault();
        location.href = frame.dataset.next;
      }
      return;
    }
    if (k === "k" || e.key === "ArrowLeft") {
      if (frame.dataset.prev) {
        e.preventDefault();
        location.href = frame.dataset.prev;
      }
      return;
    }
    if (e.key === "/" && !e.shiftKey) {
      e.preventDefault();
      if (filter && innerWidth >= 720) filter.focus();
      else $("[data-search-trigger]")?.click();
      return;
    }
    if (e.key === "?" || (e.shiftKey && e.code === "Slash")) {
      e.preventDefault();
      show(help, document.activeElement as HTMLElement);
      $("[data-close]", help)?.focus();
      return;
    }
    if (k === "l") {
      const i = langs.findIndex((x) => x.id === root.getAttribute("data-lang"));
      setLang(langs[(i + 1) % langs.length].id, true);
    }
  });
}
