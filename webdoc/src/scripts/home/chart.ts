/**
 * The two charts: how throughput grows with the brokers, and how the time from
 * push to read does not grow with the queues. Their numbers are
 * src/lib/home-runs.ts. Both start at zero and are linear upwards.
 */
import { GROWTH, SPEED, count, type Row } from "@/lib/home-runs";
import { draw } from "./dom";

interface Target {
  svg: SVGSVGElement;
  /** The line above the chart: its title, or the point under the pointer. */
  read: HTMLElement;
}

/** Shows a point while the pointer is over the chart, and the title again after it. */
function follow(svg: SVGSVGElement, show: (x: number, y: number) => void, clear: () => void) {
  const at = (e: PointerEvent) => {
    const box = svg.getBoundingClientRect();
    show(e.clientX - box.left, e.clientY - box.top);
  };
  svg.addEventListener("pointermove", at);
  svg.addEventListener("pointerdown", at);
  svg.addEventListener("pointerleave", (e) => {
    if (e.pointerType !== "touch") clear();
  });
}

/** A level line and its name, for each number. */
function levels(svg: SVGSVGElement, width: number, y: (n: number) => number, numbers: number[], name: (n: number) => string) {
  for (const n of numbers) {
    const at = Math.round(y(n)) + 0.5;
    svg.append(draw("line", { class: "level", x1: 0, x2: width, y1: at, y2: at }));
    if (n) svg.append(draw("text", { x: 0, y: y(n) - 7 }, name(n)));
  }
}

const MAX = 40; // milliseconds
const LEAST = 100;
const MOST = 10000000;

/** Time from push to read against the number of queues, for QueenMQ and Kafka. */
export function createSpeed({ svg, read }: Target) {
  const title = read.textContent ?? "";
  let x = (_: number) => 0;
  let y = (_: number) => 0;
  let here: SVGLineElement | undefined;

  function layout() {
    const [w, h] = [svg.clientWidth, svg.clientHeight];
    if (!w) return;
    const small = w < 620;
    const top = 26;
    const base = h - 34;
    const left = 52;
    const right = w - (small ? 26 : 34);
    x = (queues) => left + ((Math.log10(queues) - 2) / 5) * (right - left);
    y = (ms) => base - (ms / MAX) * (base - top);
    svg.setAttribute("viewBox", `0 0 ${w} ${h}`);
    svg.replaceChildren();
    levels(svg, w, y, [0, 20, 40], (ms) => `${ms} ms`);
    for (const q of small ? [LEAST, 10000, MOST] : [LEAST, 1000, 10000, 100000, 1000000, MOST]) {
      svg.append(
        q === MOST
          ? draw("text", { x: w, y: h - 10, "text-anchor": "end" }, `${count(q)} queues`)
          : draw("text", { x: x(q), y: h - 10, "text-anchor": "middle" }, count(q)),
      );
    }
    here = draw("line", { class: "here", y1: top, y2: base, visibility: "hidden" });
    svg.append(here);

    const spots = (of: "queen" | "kafka") =>
      SPEED.flatMap((r) => {
        const point = r[of];
        return point && !(of === "kafka" && r.lost) ? [{ q: r.queues, ms: point[0] }] : [];
      });
    const line = (all: { q: number; ms: number }[]) => all.map((s, i) => `${i ? "L" : "M"}${x(s.q).toFixed(1)} ${y(s.ms).toFixed(1)}`).join("");
    const [queen, kafka] = [spots("queen"), spots("kafka")];
    // Kafka's line leaves the picture on its way to the first count it did not carry.
    const a = kafka[kafka.length - 1];
    const first = SPEED.find((r) => r.kafka && r.lost);
    if (!a || !first?.kafka) throw new Error("homepage: the chart needs Kafka's last count and the first it did not carry");
    const out = x(a.q) + ((x(first.queues) - x(a.q)) * (MAX - a.ms)) / (first.kafka[0] - a.ms);
    svg.append(
      draw("path", { class: "k", d: line(kafka) }),
      draw("path", { class: "k lost", d: `M${x(a.q)} ${y(a.ms)}L${out} ${y(MAX)}` }),
      draw("path", { class: "q", d: line(queen) }),
      ...kafka.map((s) => draw("circle", { class: "dk", cx: x(s.q), cy: y(s.ms), r: 3 })),
      ...queen.map((s) => draw("circle", { class: "dq", cx: x(s.q), cy: y(s.ms), r: 3.5 })),
      draw("text", { class: "name", x: x(MOST), y: y(queen[queen.length - 1].ms) - 14, "text-anchor": "end" }, "QueenMQ"),
      draw("text", { x: x(1000), y: y(8.2) + 24, "text-anchor": "middle" }, "Kafka 4.3.1"),
      draw("text", { x: out + 12, y: y(MAX) + 20 }, small ? "Kafka stops here" : `from ${count(first.queues)} queues Kafka no longer carries this load`),
    );
  }

  const say = (r: Row) => {
    const words = [`${count(r.queues)} queues:`];
    if (r.queen) words.push(`QueenMQ ${Math.round(r.queen[0])} ms with ${r.queen[1]} cores${r.kafka || r.lost ? "," : "."}`);
    if (r.lost) words.push("Kafka does not carry it.");
    else if (r.kafka) words.push(`Kafka ${Math.round(r.kafka[0])} ms with ${r.kafka[1]}.`);
    return words.join(" ");
  };
  follow(
    svg,
    (at) => {
      const r = SPEED.reduce((best, one) => (Math.abs(x(one.queues) - at) < Math.abs(x(best.queues) - at) ? one : best));
      const shown = [r.queen, r.lost ? undefined : r.kafka].flatMap((p) => (p ? [p[0]] : []));
      here?.setAttribute("visibility", "visible");
      here?.setAttribute("x1", String(x(r.queues)));
      here?.setAttribute("x2", String(x(r.queues)));
      here?.setAttribute("y1", String(y(shown.length ? Math.max(...shown) : MAX * 0.8)));
      read.textContent = say(r);
    },
    () => {
      here?.setAttribute("visibility", "hidden");
      read.textContent = title;
    },
  );
  layout();
  new ResizeObserver(layout).observe(svg);
}

/**
 * Messages a second against the number of brokers: a straight line through zero
 * is what growing by groups that never wait for each other looks like.
 */
export function createGrowth({ svg, read }: Target) {
  const title = read.textContent ?? "";
  let points: { x: number; y: number; how: string }[] = [];
  let here: SVGLineElement | undefined;

  function layout() {
    const [w, h] = [svg.clientWidth, svg.clientHeight];
    if (!w) return;
    const top = 26;
    const base = h - 34;
    const right = w - 8;
    const x = (brokers: number) => (brokers / 60) * right;
    const y = (millions: number) => base - (millions / 50) * (base - top);
    svg.setAttribute("viewBox", `0 0 ${w} ${h}`);
    svg.replaceChildren();
    levels(svg, w, y, [0, 25, 50], (millions) => `${millions} million`);
    for (const n of [15, 30, 45]) svg.append(draw("text", { x: x(n), y: h - 10, "text-anchor": "middle" }, String(n)));
    svg.append(draw("text", { x: w, y: h - 10, "text-anchor": "end" }, "60 brokers"));
    here = draw("line", { class: "here", y1: top, y2: base, visibility: "hidden" });
    svg.append(here);
    // The label under the lower line, clear of it whatever the slope.
    const under = 18 + 72 * ((base - top) / 50) * (48.9 / 60) * (60 / right);
    points = [];
    GROWTH.forEach((line, i) => {
      const end = line.runs[line.runs.length - 1];
      const path = line.runs.map((r) => `L${x(r.brokers).toFixed(1)} ${y(r.millions).toFixed(1)}`).join("");
      svg.append(draw("path", { class: i ? "q" : "q brief", d: `M${x(0)} ${y(0)}${path}` }));
      for (const r of line.runs) {
        svg.append(draw("circle", { class: "dq", cx: x(r.brokers), cy: y(r.millions), r: i ? 3.5 : 2.5 }));
        points.push({ x: x(r.brokers), y: y(r.millions), how: r.how });
      }
      svg.append(draw("text", { class: "name", x: x(end.brokers) - 10, y: y(end.millions) + (i ? under : -7), "text-anchor": "end" }, line.name));
    });
  }

  follow(
    svg,
    (atX, atY) => {
      const far = (p: { x: number; y: number }) => Math.hypot(p.x - atX, (p.y - atY) / 2);
      const p = points.reduce((best, one) => (far(one) < far(best) ? one : best));
      here?.setAttribute("visibility", "visible");
      here?.setAttribute("x1", String(p.x));
      here?.setAttribute("x2", String(p.x));
      here?.setAttribute("y1", String(p.y));
      read.textContent = p.how;
    },
    () => {
      here?.setAttribute("visibility", "hidden");
      read.textContent = title;
    },
  );
  layout();
  new ResizeObserver(layout).observe(svg);
}
