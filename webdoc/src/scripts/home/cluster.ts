/**
 * The picture of the first screen: a cluster. Each ring is a broker, and each
 * column of three is a group that keeps the same queues in three copies.
 *
 * What it shows is how a commit works. The leader of a group (the one with the
 * dot) writes an entry, the other two copy it, and once two of three have it
 * the entry is committed: the rings that have it turn yellow. No group waits
 * for another, which is why adding groups adds throughput.
 *
 * A stopped broker is an open ring. With two left the group goes on (after an
 * election, when the leader was the one stopped); with one left it waits.
 */

const TAU = Math.PI * 2;
const TOP = -Math.PI / 2;
const GROUPS = 20;

const WRITE = 0.62; // one broker writes the entry
const HOLD = 0.85; // the rings stay yellow
const WIPE = 0.7; // then they are ready for the next entry
const ELECT = 1.2; // the others choose a new leader
const AWAY = 6; // a stopped broker comes back
const CATCH = 0.7; // and copies what it missed

interface Broker {
  k: number;
  off: boolean;
  until: number;
  back: number;
}

interface Group {
  i: number;
  lead: number;
  /** Entries so far. */
  n: number;
  /** When the next entry starts. */
  start: number;
  /** When this one was committed, or 0. */
  commit: number;
  /** When the others will have a new leader, or 0. */
  elect: number;
  /** 0 a dot, 1 a broker. */
  shown: number;
  from: number;
  to: number;
  at: number;
  brokers: Broker[];
}

export interface Colours {
  ring: string;
  ink: string;
  yellow: string;
  red: string;
}

/** What just happened to a broker, by its number in the cluster. */
export type News =
  | { kind: "back"; broker: number }
  | { kind: "stop"; broker: number; led: boolean; left: number };

const clamp = (x: number) => Math.max(0, Math.min(1, x));
const smooth = (x: number) => x * x * (3 - 2 * x);
/** The same number every time for the same two. */
const rnd = (a: number, b = 0) => {
  const s = Math.sin(a * 127.1 + b * 311.7) * 43758.5453;
  return s - Math.floor(s);
};

export function createCluster(canvas: HTMLCanvasElement, onNews: (news: News) => void) {
  const context = canvas.getContext("2d");
  if (!context) throw new Error("homepage: this browser does not draw on a canvas");
  const ctx = context;
  const groups: Group[] = Array.from({ length: GROUPS }, (_, i) => ({
    i,
    lead: Math.floor(rnd(i, 7) * 3),
    n: 0,
    start: ((i * 0.618034) % 1) * 3.4,
    commit: 0,
    elect: 0,
    shown: 0,
    from: 0,
    to: 0,
    at: 0,
    brokers: [0, 1, 2].map((k) => ({ k, off: false, until: 0, back: -9 })),
  }));
  let now = 0;
  let color: Colours = { ring: "#ccc", ink: "#000", yellow: "#fc0", red: "#c00" };
  let box = { w: 0, h: 0, r: 20, dx: 60, dy: 60, cols: GROUPS, gap: 0, thin: 1.25, thick: 2.5 };
  let over: { g: Group; b: Broker } | null = null;
  let frame = 0;
  let last = 0;

  // ---- a group ----
  function progress(g: Group, b: Broker): number {
    if (b.off || now < g.start || (g.elect && !g.commit)) return 0;
    if (b.back > g.start) return clamp((now - b.back) / CATCH);
    const late = b.k === g.lead ? 0 : 0.12 + 0.16 * rnd(g.i * 3 + b.k, g.n);
    return clamp((now - g.start - late) / WRITE);
  }
  function step(g: Group) {
    for (const b of g.brokers) {
      if (b.off && now >= b.until) {
        b.off = false;
        b.back = now;
        onNews({ kind: "back", broker: g.i * 3 + b.k + 1 });
      }
    }
    const alive = g.brokers.filter((b) => !b.off);
    if (g.elect && now >= g.elect && alive.length >= 2) {
      g.lead = alive[Math.floor(rnd(g.i, g.n + 31) * alive.length)].k;
      g.elect = 0;
      if (!g.commit) g.start = now;
    }
    if (g.commit) {
      if (now > g.commit + HOLD + WIPE && !g.elect) {
        g.n++;
        g.commit = 0;
        g.start = now + 0.35 + 1.5 * rnd(g.i, g.n);
      }
    } else if (!g.elect && now >= g.start) {
      const have = g.brokers.filter((b) => progress(g, b) === 1);
      if (have.length >= 2 && have.some((b) => b.k === g.lead)) g.commit = now;
    }
    g.shown = g.from + (g.to - g.from) * smooth(clamp((now - g.at) / 0.7));
  }

  // ---- the drawing ----
  const place = (i: number, k: number): [number, number] => {
    const row = Math.floor(i / box.cols);
    return [
      box.r + box.thick / 2 + (i % box.cols) * box.dx,
      box.r + box.thick / 2 + row * (3 * box.dy + box.gap) + k * box.dy,
    ];
  };
  function ring(x: number, y: number, from: number, to: number, width: number, style: string, alpha = 1) {
    ctx.globalAlpha = alpha;
    ctx.strokeStyle = style;
    ctx.lineWidth = width;
    ctx.beginPath();
    ctx.arc(x, y, box.r, from, to);
    ctx.stroke();
  }
  function paintAll() {
    ctx.clearRect(0, 0, box.w, box.h);
    for (const g of groups) {
      const s = g.shown;
      if (s > 0) {
        ctx.globalAlpha = s;
        ctx.strokeStyle = color.ring;
        ctx.lineWidth = box.thin;
        ctx.beginPath();
        for (const k of [0, 1]) {
          if (g.brokers[k].off || g.brokers[k + 1].off) continue; // cut off from its group
          const [x, y] = place(g.i, k);
          ctx.moveTo(x, y + box.r);
          ctx.lineTo(x, y + box.r + (box.dy - 2 * box.r) * s);
        }
        ctx.stroke();
      }
      for (const b of g.brokers) {
        const [x, y] = place(g.i, b.k);
        if (s < 1) {
          ctx.globalAlpha = 1 - s;
          ctx.fillStyle = color.ring;
          ctx.beginPath();
          ctx.arc(x, y, 1.5, 0, TAU);
          ctx.fill();
        }
        if (s <= 0) continue;
        if (b.off) {
          ring(x, y, TOP + 0.55, TOP + TAU - 0.55, box.thin * 1.4, color.red, s);
          continue;
        }
        const hot = over !== null && over.g === g && over.b === b;
        ring(x, y, TOP, TOP + TAU * s, box.thin, hot ? color.ink : color.ring);
        const p = progress(g, b);
        if (p > 0 && s === 1) {
          if (g.commit && p === 1) {
            // Wiped off the way it was drawn: faded, yellow turns to mud.
            const gone = smooth(clamp((now - g.commit - HOLD) / WIPE));
            if (gone < 1) ring(x, y, TOP + TAU * gone, TOP + TAU, box.thick, color.yellow);
          } else ring(x, y, TOP, TOP + TAU * (p === 1 ? 1 : smooth(p)), box.thick, color.ink);
        }
        if (b.k === g.lead && !g.elect) {
          ctx.globalAlpha = s;
          ctx.fillStyle = color.ink;
          ctx.beginPath();
          ctx.arc(x, y, Math.max(1.4, box.r * 0.085), 0, TAU);
          ctx.fill();
        }
      }
    }
    ctx.globalAlpha = 1;
  }

  // ---- time ----
  function advance(dt: number) {
    now += dt;
    for (const g of groups) step(g);
  }
  function tick(t: number) {
    frame = requestAnimationFrame(tick);
    const dt = Math.min(0.05, (t - (last || t)) / 1000);
    last = t;
    advance(dt);
    paintAll();
  }

  // ---- what others call ----
  function resize() {
    const w = canvas.clientWidth;
    if (!w) return;
    const cols = w >= 620 ? GROUPS : GROUPS / 2;
    const thick = w >= 900 ? 3 : 2.5;
    const r = (w - thick) / (cols === GROUPS ? 54.4 : 27.6);
    const dx = (w - thick - 2 * r) / (cols - 1);
    const dy = dx * 1.22;
    const gap = dx * 0.3;
    const rows = GROUPS / cols;
    const h = rows * (2 * dy + 2 * r) + (rows - 1) * (dy - 2 * r + gap) + thick;
    box = { w, h, r, dx, dy, cols, gap, thin: 1.25, thick };
    const d = Math.min(3, devicePixelRatio || 1);
    canvas.style.height = `${h}px`;
    canvas.width = Math.round(w * d);
    canvas.height = Math.round(h * d);
    ctx.setTransform(d, 0, 0, d, 0, 0);
    paintAll();
  }
  /** Makes it a cluster of `n` groups, one group after the other, or all at once. */
  function size(n: number, atOnce = false) {
    const have = groups.filter((g) => g.to === 1).length;
    for (const g of groups) {
      const to = g.i < n ? 1 : 0;
      const same = g.to === to;
      if (same && !atOnce) continue;
      g.from = g.shown;
      g.to = to;
      g.at = atOnce ? -9 : now + Math.max(0, to ? g.i - have : have - 1 - g.i) * 0.055;
      if (atOnce) g.shown = to;
      if (to && !same) for (const b of g.brokers) b.off = false;
    }
    if (!frame) paintAll();
  }
  function stop(g: Group, b: Broker) {
    if (g.to !== 1 || b.off) return;
    b.off = true;
    b.until = now + AWAY;
    const left = g.brokers.filter((x) => !x.off).length;
    const led = b.k === g.lead;
    if (led) g.elect = now + ELECT;
    onNews({ kind: "stop", broker: g.i * 3 + b.k + 1, led, left });
    paintAll();
  }
  /** Stops the leader of one of the groups that has all three. */
  function stopAny() {
    const whole = groups.filter((g) => g.to === 1 && g.brokers.every((b) => !b.off));
    const g = whole[Math.floor(rnd(now, whole.length) * whole.length)];
    if (g) stop(g, g.brokers[g.lead]);
  }
  const under = (e: MouseEvent) => {
    const q = canvas.getBoundingClientRect();
    const [x, y] = [e.clientX - q.left, e.clientY - q.top];
    for (const g of groups) {
      if (g.to !== 1) continue;
      for (const b of g.brokers) {
        const [bx, by] = place(g.i, b.k);
        if (Math.hypot(x - bx, y - by) <= box.r + 6) return { g, b };
      }
    }
    return null;
  };
  canvas.addEventListener("pointermove", (e) => {
    if (e.pointerType === "touch") return;
    over = under(e);
    canvas.style.cursor = over && !over.b.off ? "pointer" : "";
    if (!frame) paintAll();
  });
  canvas.addEventListener("pointerleave", () => {
    over = null;
    if (!frame) paintAll();
  });
  canvas.addEventListener("click", (e) => {
    const hit = under(e);
    if (hit) stop(hit.g, hit.b);
  });

  resize();
  return {
    size,
    stopAny,
    resize,
    paint(colours: Colours) {
      color = colours;
      paintAll();
    },
    play() {
      if (frame) return;
      last = 0;
      frame = requestAnimationFrame(tick);
    },
    pause() {
      cancelAnimationFrame(frame);
      frame = 0;
    },
    /** The middle of the column that ends a cluster of `n` groups, in px from the left. */
    middle: (n: number) => box.r + box.thick / 2 + (Math.min(n, box.cols) - 1) * box.dx,
    /** The same picture every time: for reduced motion, and for a window that gets no frames. */
    at(t: number) {
      while (now < t) advance(1 / 60);
      paintAll();
    },
    /** How long it has been playing, in seconds. */
    played: () => now,
  };
}
