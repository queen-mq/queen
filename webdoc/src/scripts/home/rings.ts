/** "Tested under faults." One ring per test, from the real list (src/lib/home-tests.ts). */
import { TEST_GROUPS } from "@/lib/home-tests";
import { draw, every } from "./dom";

const FAULT: Record<string, string> = {
  kill: "brokers killed with kill -9",
  "snap-kill": "a broker killed while it writes a snapshot",
  "pause-kill": "brokers frozen, others killed",
  "part-kill": "the network cut, and brokers killed",
  partition: "the network cut between brokers",
  bridge: "the network cut in two, with one broker in both halves",
  packet: "packets lost, late and doubled",
  pause: "brokers frozen, then let go",
  none: "load, and no fault",
  restart: "brokers restarted",
  upgrade: "brokers upgraded one by one",
  move: "queues moved to another group of brokers",
  "move-step": "a move stopped at one of its steps",
  "move,kill": "queues moved while brokers were killed",
  "move,partition": "queues moved while the network was cut",
  "move,pause": "queues moved while brokers were frozen",
  "move,clock": "queues moved while the clocks were wrong",
  "move,restart": "queues moved while brokers restarted",
  "move,packet": "queues moved on a lossy network",
  switch: "a cluster turned into the first of several",
  "switch,kill": "a cluster turned into the first of several while brokers were killed",
  "switch,partition": "a cluster turned into the first of several while the network was cut",
  "switch,pause": "a cluster turned into the first of several while brokers were frozen",
  "leader-deaf": "a leader that hears nobody",
  "group-quorum": "a group of brokers without its majority",
  "group-leader": "a group of brokers that loses its leader",
  clock: "clocks set wrong",
  membership: "brokers added and removed",
  "membership,kill": "brokers added, removed and killed",
  corrupt: "files damaged on disk",
  "disk-full": "a full disk",
  runner: "the connector stopped",
  "runner,pause": "the connector stopped, brokers frozen",
  "runner,partition": "the connector stopped, the network cut",
  "runner,kill": "the connector stopped, brokers killed",
  all: "every fault, one after the other",
};

/** What each kind of test looks at. */
const LOOKS: Record<string, string> = {
  log: "nothing lost, nothing out of order",
  pipeline: "a chain of steps, each done entirely",
  queue: "each message to one worker at a time",
  failover: "a second site takes over",
  txnelle: "transactions seen in one order",
  txnmix: "messages, state and timers in one transaction",
  kafka: "Kafka clients",
  bank: "the money of all accounts adds up",
  register: "a value read is the last one written",
  duppush: "the same message sent twice is stored once",
  dedup: "the same message sent twice is stored once",
  locks: "one holder at a time",
  streams: "windows count every message",
  claim: "of several claims, one wins",
  semaphore: "never more than n holders",
  elle: "operations seen in one order",
  timers: "every timer arrives",
  retention: "only old messages are removed",
  dlq: "every dead letter is kept",
  counter: "the count is right",
  feed: "a feed misses nothing",
  reading: "reading queues miss nothing",
  lists: "a list is whole, or says so",
  kvttl: "state expires when it should",
  filtered: "a filter lets the right messages through",
  ephemeral: "messages kept in memory",
  seek: "a consumer group moved back in time",
  dlqops: "dead letters replayed",
  s3sink: "the S3 connector",
  tenants: "tenants never see each other",
  link: "linked queues",
  queueopts: "the settings of a queue",
  feedstream: "windows over a feed",
  pgsource: "every change of a PostgreSQL table",
  pgsink: "every row written to PostgreSQL",
  scoped: "keys with a narrow scope",
  lifecycle: "queues deleted and made again",
};

interface Test {
  name: string;
  workload: string;
  fault: string;
  group: number;
  ring: SVGUseElement;
}

const capital = (s: string) => s[0].toUpperCase() + s.slice(1);

/** `list` has a button for each fault, in the order of the list of tests. */
export function createRings({ svg, list, say }: { svg: SVGSVGElement; list: HTMLElement; say: HTMLElement }) {
  const defs = draw("defs", {});
  defs.append(draw("circle", { id: "ring-c", r: 5.6, fill: "none", "stroke-width": 1.25 }));
  svg.append(defs);
  const tests: Test[] = TEST_GROUPS.flatMap((g, group) =>
    g.tests.split(";").map((t) => {
      const [name, workload, fault] = t.split(" ");
      return { name, workload, fault, group, ring: draw("use", { href: "#ring-c" }) };
    }),
  );
  svg.append(...tests.map((t) => t.ring));
  const title = [...say.childNodes];

  let cols = 0;
  let pitch = 20;
  function layout() {
    const w = svg.clientWidth;
    if (!w) return;
    cols = Math.max(12, Math.floor(w / (w < 520 ? 13 : 20)));
    pitch = w / cols;
    const h = Math.ceil(tests.length / cols) * pitch;
    svg.setAttribute("viewBox", `0 0 ${w} ${h}`);
    svg.style.height = `${h}px`;
    const scale = pitch < 19 ? ` scale(${(pitch / 20).toFixed(3)})` : "";
    tests.forEach((t, i) => {
      const [x, y] = [((i % cols) + 0.5) * pitch, (Math.floor(i / cols) + 0.5) * pitch];
      t.ring.setAttribute("transform", `translate(${x} ${y})${scale}`);
    });
  }
  layout();
  new ResizeObserver(layout).observe(svg);

  const items = every("li", list);
  let now = "";
  function pick(group: number, test: Test | null) {
    const key = `${group}/${test ? test.name : ""}`;
    if (key === now) return;
    now = key;
    svg.classList.add("pick");
    items.forEach((li, i) => li.classList.toggle("on", i === group));
    for (const t of tests) t.ring.classList.toggle("hot", test ? t === test : t.group === group);
    say.innerHTML = test
      ? `<code>${test.name}</code> <b>Held.</b><br>${capital(FAULT[test.fault] ?? test.fault)}. Checked: ${LOOKS[test.workload] ?? test.workload}.`
      : `<b>${TEST_GROUPS[group].name}: ${tests.filter((t) => t.group === group).length} tests.</b> All held.`;
  }
  function clear() {
    now = "";
    svg.classList.remove("pick");
    items.forEach((li) => li.classList.remove("on"));
    say.replaceChildren(...title);
  }

  items.forEach((li, group) => {
    const button = li.querySelector("button");
    for (const event of ["pointerenter", "focus", "click"]) button?.addEventListener(event, () => pick(group, null));
    button?.addEventListener("blur", clear);
  });
  list.addEventListener("pointerleave", clear);

  const move = (e: PointerEvent) => {
    const box = svg.getBoundingClientRect();
    const col = Math.floor((e.clientX - box.left) / pitch);
    const row = Math.floor((e.clientY - box.top) / pitch);
    const test = col >= 0 && col < cols && row >= 0 ? tests[row * cols + col] : undefined;
    if (test) pick(test.group, test);
    else clear();
  };
  svg.addEventListener("pointermove", move);
  svg.addEventListener("pointerdown", move);
  svg.addEventListener("pointerleave", (e) => {
    if (e.pointerType !== "touch") clear();
  });
}
