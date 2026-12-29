/**
 * The homepage's programs, and their colours.
 *
 * The code of QueenMQ is cut out of the programs in `examples/tutorials/` that
 * run every step against a broker (src/lib/book-code.ts), so what a reader
 * copies has run. For the page's narrow panels two things change, and nothing
 * else: where a line breaks (`BREAKS`), and where a comment stands (`fit`).
 *
 * Shiki reads the languages while the site is built, so the page loads nothing
 * for its colours. The page knows a few kinds of words, one class each, and
 * src/styles/home.css gives them their colours:
 *   k keyword   s string   n number, true, false   f the name of a call
 *   a a key of YAML or JSON, an option of a command   p punctuation   i comment
 */

import { createHighlighter } from "shiki";
import { SDK_LANGS, sdkCode, type SdkId } from "./book-code";
import { IMAGE, escapeHtml } from "./home";

type Lang = "javascript" | "python" | "go" | "rust" | "php" | "cpp" | "bash" | "yaml" | "ini" | "json";

export interface Program {
  lang: Lang;
  text: string;
}

// ---- cut out of the tutorials --------------------------------------------------------------

const WHERE = "the homepage (src/lib/home-code.ts)";

/** One step of the tutorials in one language. A language without it fails the build. */
function step(id: string, lang: SdkId): string {
  const found = sdkCode(id, WHERE).find((v) => v.lang.id === lang);
  if (!found || found.code === null) throw new Error(`homepage: the tutorials have no step "${id}" in ${lang}`);
  return found.code.replace(/\t/g, "    ");
}

/** A step from the line that starts so to its end. */
function from(code: string, start: string): string {
  const at = code.indexOf(start);
  if (at < 0) throw new Error(`homepage: no line of the step starts with "${start}"`);
  return code.slice(at);
}

/** Single lines of a step, by how they start: the ones that import the client and connect it. */
function pick(code: string, ...starts: string[]): string[] {
  const lines = code.split("\n").map((l) => l.trim());
  return starts.map((s) => {
    const line = lines.find((l) => l.startsWith(s));
    if (!line) throw new Error(`homepage: no line of the step starts with "${s}"`);
    return line;
  });
}

const BREAKS: Record<string, string[]> = {
  ".queue('reports').push([{ transactionId: 'report-2026-10-22', data: { day: '2026-10-22' } }])": [
    ".queue('reports')",
    ".push([{",
    "  transactionId: 'report-2026-10-22',",
    "  data: { day: '2026-10-22' },",
    "}])",
  ],
  "headers: { 'content-type': 'application/json', 'idempotency-key': msg.transactionId },": [
    "headers: {",
    "  'content-type': 'application/json',",
    "  'idempotency-key': msg.transactionId,",
    "},",
  ],
  ".kv.put('orders', `order-${orderId}`, { status: 'paid' }, { ttl: '7d' })": [
    ".kv.put('orders', `order-${orderId}`,",
    "  { status: 'paid' }, { ttl: '7d' })",
  ],
  '.kv.put("orders", f"order-{order_id}", {"status": "paid"}, ttl=timedelta(days=7))': [
    '.kv.put("orders", f"order-{order_id}", {"status": "paid"},',
    "        ttl=timedelta(days=7))",
  ],
  '.push([{"transactionId": f"ship-{order_id}", "data": {"orderId": order_id}}])': [
    '.push([{"transactionId": f"ship-{order_id}",',
    '        "data": {"orderId": order_id}}])',
  ],
  '.timer("reminders").key(f"review-{order_id}").after(timedelta(hours=24))': [
    '.timer("reminders").key(f"review-{order_id}")',
    ".after(timedelta(hours=24))",
  ],
  'Ack(msg, queen.AckStatusCompleted, queen.AckOptions{ConsumerGroup: "fulfillment"}).': [
    "Ack(msg, queen.AckStatusCompleted,",
    '    queen.AckOptions{ConsumerGroup: "fulfillment"}).',
  ],
  'map[string]interface{}{"status": "paid"}, queen.TTL(7*24*time.Hour))).': [
    'map[string]interface{}{"status": "paid"},',
    "queen.TTL(7*24*time.Hour))).",
  ],
  'Push(queen.PushItem{TransactionID: "ship-" + orderID, Payload: map[string]interface{}{"orderId": orderID}}).': [
    "Push(queen.PushItem{",
    '    TransactionID: "ship-" + orderID,',
    '    Payload:       map[string]interface{}{"orderId": orderID},',
    "}).",
  ],
  'Queue: "reminders", TimerKey: "review-" + orderID, Delay: 24 * time.Hour,': [
    'Queue: "reminders", TimerKey: "review-" + orderID,',
    "Delay: 24 * time.Hour,",
  ],
  'Payload: map[string]interface{}{"orderId": orderID, "customer": msg.Data["customer"]},': [
    "Payload: map[string]interface{}{",
    '    "orderId": orderID, "customer": msg.Data["customer"]},',
  ],
  '.kv_put("orders", &format!("order-{id}"), json!({ "status": "paid" }),': [
    '.kv_put("orders", &format!("order-{id}"),',
    '    json!({ "status": "paid" }),',
  ],
  '.schedule("reminders", &format!("review-{id}"), Duration::from_secs(86400),': [
    '.schedule("reminders", &format!("review-{id}"),',
    "    Duration::from_secs(86400),",
  ],
  'json!({ "orderId": id, "customer": msg.data["customer"] }).to_string())': [
    "json!({",
    '    "orderId": id, "customer": msg.data["customer"]',
    "}).to_string())",
  ],
  "->kv('orders')->put(\"order-{$id}\", ['status' => 'paid'], ['ttlSeconds' => 7 * 86400])": [
    "->kv('orders')->put(\"order-{$id}\", ['status' => 'paid'],",
    "    ['ttlSeconds' => 7 * 86400])",
  ],
  "->push([['transactionId' => \"ship-{$id}\", 'data' => ['orderId' => $id]]])": [
    "->push([['transactionId' => \"ship-{$id}\",",
    "    'data' => ['orderId' => $id]]])",
  ],
  "->timers('reminders')->schedule(\"review-{$id}\", 24 * 3600 * 1000,": [
    "->timers('reminders')",
    '->schedule("review-{$id}", 24 * 3600 * 1000,',
  ],
  'const std::string id = std::to_string(msg.data["orderId"].get<int>());': [
    "const std::string id =",
    '    std::to_string(msg.data["orderId"].get<int>());',
  ],
};

/** Words into lines of at most `width` characters, each after `lead`. */
function wrap(words: string, width: number, lead: string): string[] {
  const lines: string[] = [];
  for (const word of words.split(/\s+/)) {
    const last = lines.length - 1;
    if (last >= 0 && `${lines[last]} ${word}`.length <= width) lines[last] += ` ${word}`;
    else lines.push(lead + word);
  }
  return lines;
}

/**
 * A program for a panel of `width` characters. Its comments all stand at the
 * ends of their lines or, when one of them does not fit there, all above. A
 * line that is too long all the same scrolls in its panel.
 */
function fit(program: string, width: number, hashComments = false): string {
  const mark = hashComments ? /^(\s*)(\S.*?)\s+((?:\/\/|#)\s.*)$/ : /^(\s*)(\S.*?)\s+(\/\/\s.*)$/;
  let before = 0;
  const rows = program.split("\n").map((line) => {
    const m = line.match(mark);
    const code = m && !/^(\/\/|#(?!include))/.test(m[2]) ? m : null;
    let lead = code ? code[1] : (line.match(/^\s*/) ?? [""])[0];
    // Lined up under an open bracket, far to the right: one step in is enough.
    if (lead.length > before + 12) lead = " ".repeat(before + 4);
    else before = lead.length;
    const body = code ? code[2] : line.trim();
    return { lead, body: BREAKS[body] ?? [body], note: code ? code[3] : null };
  });
  const above = rows.some((r) => r.note && `${r.lead}${r.body[r.body.length - 1]}  ${r.note}`.length > width);
  const lines = rows.flatMap(({ lead, body, note }) => {
    const own = body.map((x) => (lead + x).trimEnd());
    if (!note) return own;
    return above ? [lead + note, ...own] : [...own.slice(0, -1), `${own[own.length - 1]}  ${note}`];
  });
  return lines
    .flatMap((line) => {
      const m = line.length > width ? line.match(/^(\s*(?:\/\/|#) )(.*)$/) : null;
      return m ? wrap(m[2], width, m[1]) : [line];
    })
    .join("\n");
}

// ---- one commit for the whole step -----------------------------------------------------------------

/** The step with four systems: eight lines, two for each. */
export const APART: Program = {
  lang: "javascript",
  text: [
    "// the order is paid",
    "await redis.set(`order-${orderId}`, 'paid')",
    "// tell shipping",
    "await producer.send({ topic: 'shipments', messages })",
    "// remind the customer tomorrow",
    "await db.query('INSERT INTO reminders …', [orderId])",
    "// the input is done",
    "await consumer.commitOffsets(offsets)",
  ].join("\n"),
};

/** The same step with QueenMQ: the transaction of the tutorial, without its comments. Eight lines too. */
export const TOGETHER: Program = { lang: "javascript", text: transactionAlone() };

function transactionAlone(): string {
  const lines = step("transaction", "js").split("\n").map((l) => l.replace(/\s+\/\/ .*$/, ""));
  const first = lines.findIndex((l) => l.trim() === "await queen.transaction()");
  const last = lines.findIndex((l) => l.trim() === ".commit()");
  const cut = lines.slice(first, last + 1).map((l) => l.slice(lines[first].search(/\S/)));
  if (first < 0 || cut.length !== 8) throw new Error("homepage: the transaction of the tutorial is no longer eight lines, one for each of the line's stops");
  return cut.join("\n");
}

// ---- add brokers while it runs ---------------------------------------------------------------------

/** `subClusters` of deploy/operator's QueenCluster. */
export const GROW: Program = {
  lang: "yaml",
  text: `kind: QueenCluster
spec:
  subClusters:
    - number: 1
    - number: 2  # three more brokers`,
};

/** POST /api/v1/cluster/moves, one namespace a move (server/src/rsm/facade/groups/cluster.rs). */
export const MOVE: Program = {
  lang: "bash",
  text: `curl localhost:6632/api/v1/cluster/moves \\
  --json '{"namespaces": ["billing"], "to": 2}'`,
};

// ---- less to run -----------------------------------------------------------------------------------------

/** The call of the PostgreSQL connector, as in src/content/docs/integrations/postgres.mdx. */
const POSTGRES = `curl -X PUT localhost:6632/api/v1/connectors/orders-src \\
  -H 'content-type: application/json' -d '{
  "kind": "source",
  "connection": {"host": "pg", "database": "postgres",
      "user": "postgres", "password": "secret",
      "sslMode": "disable"},
  "source": {"tables": [
    {"table": "public.orders", "queue": "orders"}]}
}'`;

const js = (code: string): Program => ({ lang: "javascript", text: fit(code, 70) });

/** What takes the place of each, by its id in home.ts (`less.items`). */
export const REPLACES = {
  broker: { lang: "ini", text: "bootstrap.servers=queen-1:9092,queen-2:9092,queen-3:9092" },
  debezium: { lang: "bash", text: POSTGRES },
  locks: js(step("lock", "js")),
  cron: js(step("uc-reminder", "js")),
  // Without the switch that ends the tutorial's program.
  retries: js(from(step("uc-webhook", "js"), "await queen").replace("  }, { signal: stop.signal })", "  })")),
  idempotency: js(step("push", "js")),
} satisfies Record<string, Program>;

// ---- start with one broker ---------------------------------------------------------------------------------

/** C++ has one header and no package manager: its command gets the header. */
const CPP_HEADER = "https://raw.githubusercontent.com/queen-mq/queen/master/clients/client-cpp/queen_client.hpp";

const SHIKI: Record<SdkId, Lang> = { js: "javascript", py: "python", go: "go", rust: "rust", php: "php", cpp: "cpp" };

/** The lines that import the client and connect it, then the transaction step. */
function whole(lang: SdkId): string {
  const connect = step("configure", lang);
  const transaction = step("transaction", lang);
  switch (lang) {
    case "js": {
      const [use, client] = pick(connect, "import { Queen }", "const queen =");
      return [use, "", client, "", transaction].join("\n");
    }
    case "py": {
      const [use, client] = pick(connect, "from queen import", "queen = Queen(");
      const [time, rest] = [transaction.split("\n")[0], from(transaction, "async def")];
      return [use, time, "", client, "", rest].join("\n");
    }
    case "go": {
      const [context, client] = pick(connect, "ctx := context.Background()", "client, err := queen.New");
      return [context, client, "if err != nil {", "    log.Fatal(err)", "}", "", transaction].join("\n");
    }
    case "rust": {
      const [client] = pick(connect, "let queen = Queen::connect");
      return [client, "", from(transaction, "let client")].join("\n");
    }
    case "php": {
      const [use, client] = pick(connect, "use Queen", "$queen = new Queen");
      return [use, "", client, "", transaction].join("\n");
    }
    case "cpp": {
      const [use, client] = pick(connect, '#include "queen_client.hpp"', "queen::Queen client");
      return [use, "", client, "", transaction].join("\n");
    }
  }
}

/** The step in the six languages, each with the command that adds its client. */
export const LANGUAGES = SDK_LANGS.map((l) => ({
  id: l.id,
  label: l.label,
  install: l.id === "cpp" ? `curl -LO ${CPP_HEADER}` : l.install.split("\n").join(" && "),
  /** What the command does not bring. */
  needs: l.id === "cpp" ? "one header that needs cpp-httplib and nlohmann/json" : undefined,
  program: { lang: SHIKI[l.id], text: fit(whole(l.id), 75, l.id === "py") } satisfies Program,
}));

/** The Kafka port, as in src/content/docs/integrations/kafka.mdx. */
export const KAFKA: Program = {
  lang: "bash",
  text: `docker run -p 6632:6632 -p 127.0.0.1:9092:9092 \\
  -e QUEEN_KAFKA_EMBEDDED=true \\
  -e QUEEN_KAFKA_ADVERTISED_ADDR=127.0.0.1:9092 \\
  ${IMAGE}

kcat -P -b 127.0.0.1:9092 -t orders -K: <<'EOF'
customer-123:{"orderId":8891,"total":42}
customer-456:{"orderId":8892,"total":17}
EOF
kcat -C -b 127.0.0.1:9092 -t orders -o beginning -e -q`,
};

// ---- the colours --------------------------------------------------------------------------------------------------

/** TextMate's names for the words of each kind. */
const KINDS: Record<string, string[]> = {
  i: ["comment", "punctuation.definition.comment"],
  k: ["keyword", "storage", "variable.language", "support.type.primitive", "punctuation.definition.directive"],
  s: ["string", "punctuation.definition.string", "constant.character", "storage.type.string.python"],
  n: ["constant.numeric", "constant.language"],
  f: ["entity.name.function", "support.function", "variable.function", "entity.name.command", "support.macro",
    "meta.function-call.generic.python"],
  a: ["entity.name.tag.yaml", "support.type.property-name", "punctuation.support.type.property-name", "constant.other.option",
    "keyword.other.definition.ini"],
  p: ["punctuation", "keyword.operator", "meta.brace", "storage.type.function.arrow", "storage.modifier.reference",
    "storage.modifier.pointer", "constant.character.escape.line-continuation", "constant.character.format.placeholder"],
  "": ["variable", "string.unquoted.argument", "string.unquoted.plain.out.yaml", "entity.name.type", "support.class",
    "meta.template.expression"],
};
/** Operators that are words: new, typeof, await. */
const WORDS = ["keyword.operator.new", "keyword.operator.expression", "keyword.operator.await"];

// Shiki gives every word a colour, so each kind has one here that stands for it.
const colour = Object.fromEntries(Object.keys(KINDS).map((k, i) => [k, `#0000${(i + 16).toString(16)}`]));
const kindOf = Object.fromEntries(Object.entries(colour).map(([k, c]) => [c, k]));
const THEME = {
  name: "home",
  type: "light" as const,
  fg: colour[""],
  bg: "#ffffff",
  settings: [
    { settings: { foreground: colour[""] } },
    ...Object.entries(KINDS).map(([k, scope]) => ({ scope, settings: { foreground: colour[k] } })),
    { scope: WORDS, settings: { foreground: colour.k } },
  ],
};

let shiki: ReturnType<typeof createHighlighter> | undefined;

interface Word {
  text: string;
  kind: string;
}

async function read(text: string, lang: Lang): Promise<Word[][]> {
  shiki ??= createHighlighter({ themes: [THEME], langs: [...new Set(Object.values(SHIKI)), "bash", "yaml", "ini", "json"] });
  const tokens = (await shiki).codeToTokensBase(text, { lang, theme: THEME });
  // Some languages leave a dot or a brace without a name of its own: with no letter and no digit in it, it is punctuation.
  const kind = (t: { content: string; color?: string }) =>
    kindOf[(t.color ?? "").toLowerCase()] || (/^[^\p{L}\p{N}]+$/u.test(t.content) ? "p" : "");
  return tokens.map((line) => line.map((t) => ({ text: t.content, kind: kind(t) })));
}

/** A command. The JSON inside a quoted argument is JSON, not one long string. */
async function readCommand(text: string): Promise<Word[][]> {
  const m = text.match(/^([\s\S]*?')(\{[\s\S]*\})('[\s\S]*)$/);
  if (!m) return read(text, "bash");
  const flat = (lines: Word[][]) => lines.flatMap((l, i) => (i ? [{ text: "\n", kind: "" }, ...l] : l));
  const command = flat(await read(m[1] + m[3], "bash"));
  const json = flat(await read(m[2], "json"));
  // The command was read without its JSON: cut it where the JSON goes.
  const head: Word[] = [];
  const tail: Word[] = [];
  let at = 0;
  for (const w of command) {
    const cut = Math.min(Math.max(m[1].length - at, 0), w.text.length);
    at += w.text.length;
    if (cut) head.push({ ...w, text: w.text.slice(0, cut) });
    if (cut < w.text.length) tail.push({ ...w, text: w.text.slice(cut) });
  }
  const lines: Word[][] = [[]];
  for (const w of [...head, ...json, ...tail]) {
    if (w.text === "\n") lines.push([]);
    else lines[lines.length - 1].push(w);
  }
  return lines;
}

async function wordsOf({ text, lang }: Program): Promise<Word[][]> {
  const lines = await (lang === "bash" ? readCommand(text) : read(text, lang));
  const back = lines.map((l) => l.map((w) => w.text).join("")).join("\n");
  if (back !== text) throw new Error(`homepage: the colours changed the code:\n${text}\n---\n${back}`);
  return lines;
}

function draw(line: Word[]): string {
  const runs: Word[] = [];
  for (const w of line) {
    const last = runs[runs.length - 1];
    const kind = w.text.trim() ? w.kind : (last?.kind ?? "");
    if (last?.kind === kind) last.text += w.text;
    else runs.push({ kind, text: w.text });
  }
  return runs
    .map(({ kind, text }) => {
      if (!kind) return escapeHtml(text);
      return kind === "i" ? `<i>${escapeHtml(text)}</i>` : `<span class="${kind}">${escapeHtml(text)}</span>`;
    })
    .join("");
}

/** A program as HTML, for `<pre><code>`. */
export async function paint(program: Program): Promise<string> {
  return (await wordsOf(program)).map(draw).join("\n");
}

/** A program as HTML with a span for every line. */
export async function paintLines(program: Program): Promise<string> {
  return (await wordsOf(program)).map((l) => `<span class="ln">${draw(l)}</span>`).join("");
}

/** A command as HTML with a span for every word: one that needs two lines breaks between words. */
export async function paintCommand(text: string): Promise<string> {
  const words: Word[][] = [];
  for (const line of await wordsOf({ lang: "bash", text })) {
    words.push([]);
    for (const w of line) {
      w.text.split(" ").forEach((part, i) => {
        if (i) words.push([]);
        if (part) words[words.length - 1].push({ ...w, text: part });
      });
    }
  }
  return words.filter((w) => w.length).map((w) => `<span>${draw(w)}</span>`).join(" ");
}
