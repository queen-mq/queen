/**
 * "One commit for the whole step." One position, 0 to 8: how many lines ran
 * before the worker died. Both sides answer the same question for it: what does
 * the customer have, once the message came back and the work was tried again?
 */
import { draw, every, need } from "./dom";

const LINES = 8;
const RADIUS = 36;

const spot = (deg: number) => {
  const a = (deg * Math.PI) / 180;
  return `${(50 + RADIUS * Math.sin(a)).toFixed(2)} ${(50 - RADIUS * Math.cos(a)).toFixed(2)}`;
};
const arc = (from: number, to: number) => `M${spot(from)}A${RADIUS} ${RADIUS} 0 ${to - from > 180 ? 1 : 0} 1 ${spot(to)}`;
const CIRCLE = "M50 14A36 36 0 1 1 49.99 14Z";

const path = (kind: string, d: string, width: number) =>
  draw("path", { class: kind, d, fill: "none", "stroke-width": width, "stroke-linecap": "butt" });

function got(parcels: number, reminders: number): string {
  const part = (n: number, word: string) => `<b${n > 1 ? ' class="bad"' : ""}>${n} ${word}${n > 1 ? "s" : ""}</b>`;
  return `The customer gets ${part(parcels, "parcel")} and ${part(reminders, "reminder")}.`;
}

/** The left side, by how many of its four systems were written. */
const FOUR = [
  { got: got(1, 1), say: "Nothing ran yet. The next try does it all." },
  { got: got(1, 1), say: "Redis says paid and nobody ships, until the next try." },
  { got: got(2, 1), say: "The parcel had already left. The next try sends another." },
  { got: got(2, 2), say: "Both had already left. The next try sends both again." },
  { got: got(1, 1), say: "All four ran, so there is no next try." },
];

export function createStop(root: HTMLElement) {
  const input = need<HTMLInputElement>("#cut", root);
  const side = (name: string) => {
    const el = need(name, root);
    return {
      el,
      code: need(".code", el),
      lines: every(".ln", el),
      cut: need(".cut", el),
      ring: need<SVGSVGElement>(".q4", el),
      got: need(".got", el),
      say: need(".out .say", el),
    };
  };
  const [four, one] = [side(".side.a"), side(".side.b")];
  const sides = [four, one];

  const quarters = [0, 90, 180, 270];
  const written = quarters.map((q) => {
    const part = path("part", arc(q + 3, q + 87), 7);
    four.ring.append(path("bed", arc(q + 3, q + 87), 2.6), part);
    return part;
  });
  const done = path("part", CIRCLE, 7);
  one.ring.append(path("bed", CIRCLE, 2.6), done);
  const prepared = quarters.map((q) => {
    const part = path("prep", arc(q, q + 90), 7);
    one.ring.append(part);
    return part;
  });

  let shown = -1;
  function set(n: number) {
    for (const s of sides) {
      s.lines.forEach((l, i) => l.classList.toggle("off", i >= n));
      s.cut.style.transform = `translateY(${n * (s.lines[0].offsetHeight || 34)}px)`;
    }
    if (n === shown) return;
    shown = n;
    const systems = Math.floor(n / 2);
    written.forEach((p, i) => (p.style.display = i < systems ? "" : "none"));
    const all = n === LINES;
    done.style.display = all ? "" : "none";
    // The lines that prepare each part: the ack, the state, the next message, the timer.
    [2, 3, 5, 7].forEach((line, i) => (prepared[i].style.display = !all && n >= line ? "" : "none"));

    four.got.innerHTML = FOUR[systems].got;
    four.say.textContent = FOUR[systems].say;
    one.got.innerHTML = got(1, 1);
    one.say.textContent = all
      ? "All of it was written, as one entry of the log."
      : n === 0
        ? "Nothing ran yet. The next try does it all."
        : "Nothing was written. The next try does it all.";
    const name = need("h3", four.el).textContent;
    input.setAttribute("aria-valuetext", `After line ${n} of ${LINES}. ${name}: ${four.got.textContent} QueenMQ: ${one.got.textContent}`);
  }
  const value = () => Number(input.value);
  input.addEventListener("input", () => set(value()));
  input.addEventListener("keydown", () => root.classList.remove("pointed"));

  // Drag on the code itself. With a finger only the grip drags, so that the
  // page still scrolls; a tap on a line moves the cut there.
  for (const s of sides) {
    const to = (e: MouseEvent) => {
      const { top, height } = s.lines[0].getBoundingClientRect();
      const n = Math.max(0, Math.min(LINES, Math.round((e.clientY - top) / height)));
      input.value = String(n);
      set(n);
    };
    const on = (e: Event, selector: string) => e.target instanceof Element && e.target.closest(selector) !== null;
    let dragging = false;
    s.code.addEventListener("pointerdown", (e) => {
      if (e.button) return;
      const grip = on(e, ".grip");
      if (e.pointerType === "touch" && !grip) return;
      dragging = true;
      root.classList.add("pointed", "dragging"); // pointed: no focus ring for a mouse
      s.code.setPointerCapture(e.pointerId);
      if (!grip) to(e);
      e.preventDefault();
      input.focus({ preventScroll: true });
    });
    s.code.addEventListener("pointermove", (e) => {
      if (dragging) to(e);
    });
    const end = () => {
      dragging = false;
      root.classList.remove("dragging");
    };
    s.code.addEventListener("pointerup", end);
    s.code.addEventListener("pointercancel", end);
    s.code.addEventListener("click", (e) => {
      if (on(e, ".ln")) to(e);
    });
  }
  const again = () => set(value());
  again();
  new ResizeObserver(again).observe(four.code);
  void document.fonts?.ready.then(again);
}
