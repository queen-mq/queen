/**
 * The tour's frame in the browser (src/components/tour/TourFrame.astro): the code
 * language and its menu, the keys, and the phone's sheet of parts. Every part is
 * its own page, so the way on is a link: J and K follow the page's previous and
 * next part, G and a letter open a part.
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

  // ---- the phone's sheet: every part ----
  $("[data-sheet]")?.addEventListener("click", (e) => show($("#sheet")!, e.currentTarget as HTMLElement));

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
      $("[data-search-trigger]")?.click();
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
