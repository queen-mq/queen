#!/usr/bin/env node
// A windowed stream of the JS client, while its namespace moves from one
// sub-cluster to the other and back.
//
//   (cd clients/client-js && npm ci)        # once: the client's packages
//   node test/sub-clusters/streams-move.mjs server/target/debug/queen
//
// It starts six brokers on this machine, three for each of two sub-clusters,
// on free ports from 17900 up and in a temporary folder that it removes. Then:
//
// 1. A stream from a queue of sub-cluster 1 into a queue of sub-cluster 0 is
//    refused, through a node of either, and the refusal says why.
// 2. Messages go in all the time, through every node. A runner that calls a
//    node of sub-cluster 0 counts them in windows while the namespace moves
//    from 1 to 0; a second one, on a node of sub-cluster 1, while it moves
//    back. Both go on after the move and are not started again.
// 3. One message in eight goes to a partition of its own. No other message
//    comes to close its window: the runner closes it, before, during and
//    after a move.
// 4. At the end each message is in the source queue once, and in the result
//    of one window.
//
// It takes about a minute, and four at most. Exit code 0, or 1 with the reason
// and what the brokers logged last. KEEP=1 leaves the folder with their logs.

import { spawn } from 'node:child_process'
import { closeSync, openSync } from 'node:fs'
import fs from 'node:fs/promises'
import net from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'

const NAMESPACE = 'streams-move'
const SOURCE = 'streams-move-in'
const SINK = 'streams-move-out'
const HOME_QUEUE = 'streams-move-home' // in the default namespace: sub-cluster 0
const WINDOW_S = 2

/** A failure that no later try heals: `until` does not try again. */
class Wrong extends Error {}

const started = Date.now()
const elapsed = () => `${((Date.now() - started) / 1000).toFixed(1)} s`
const say = (text) => console.log(`[${elapsed()}] ${text}`)

// The first call of `fail` ends the run, whatever it is waiting for.
let fail
const failed = new Promise((_, reject) => { fail = reject })
failed.catch(() => {})

/** `fn` again and again until it answers something true, for `limit` seconds. */
async function until(what, limit, fn) {
  const end = Date.now() + limit * 1000
  for (;;) {
    let why = 'not yet'
    try {
      const out = await fn()
      if (out) return out
    } catch (e) {
      if (e instanceof Wrong) throw e
      why = e.message
    }
    if (Date.now() >= end) throw new Error(`${what}: not within ${limit} s (${why})`)
    await sleep(200)
  }
}

// ---------------------------------------------------------------- the brokers

const nodes = []
let folder = null
let ending = false

/** Whether something listens on port `port` of this machine. */
const taken = (port) => new Promise((resolve) => {
  const socket = net.connect({ host: '127.0.0.1', port })
  socket.once('connect', () => { socket.destroy(); resolve(true) })
  socket.once('error', () => resolve(false))
})

/** The six brokers, on ports nobody uses. Node ids start at 1 in each sub-cluster. */
async function plan() {
  for (let base = 17900; base < 19900; base += 20) {
    const six = []
    for (const sub of [0, 1]) {
      for (const id of [1, 2, 3]) {
        const http = base + six.length
        six.push({ name: `sc${sub}-n${id}-${process.pid}`, sub, id, http, raft: http + 10, url: `http://127.0.0.1:${http}` })
      }
    }
    const busy = await Promise.all(six.flatMap((n) => [taken(n.http), taken(n.raft)]))
    if (!busy.includes(true)) return six
  }
  throw new Error('no 12 free ports between 17900 and 19900')
}

/** The environment of `node`: none of this shell's own QUEEN_ variables. */
function settings(node) {
  const members = (sub) => nodes
    .filter((n) => n.sub === sub)
    .map((n) => `${n.id}=127.0.0.1:${n.raft}/127.0.0.1:${n.http}`)
    .join(',')
  return {
    PATH: process.env.PATH ?? '',
    HOME: folder,
    TMPDIR: folder,
    LOG_LEVEL: 'info',
    PORT: String(node.http),
    QUEEN_BIND_ADDR: '127.0.0.1',
    QUEEN_NODE_NAME: node.name,
    QUEEN_SUB_CLUSTER: String(node.sub),
    QUEEN_CATALOG_PEERS: members(0),
    QUEEN_RAFT_REPLICATOR: 'openraft',
    QUEEN_RAFT_NODE_ID: String(node.id),
    QUEEN_RAFT_PEERS: members(node.sub),
    QUEEN_RAFT_LISTEN: `127.0.0.1:${node.raft}`,
    QUEEN_RAFT_TOKEN: `streams-move-${process.pid}`,
    QUEEN_RAFT_DIR: path.join(folder, node.name),
    QUEEN_RAFT_MAP_BYTES: String(256 * 1024 * 1024),
    // A namespace comes back only once the copy it left behind is deleted:
    // after 2 seconds here, after an hour by default.
    QUEEN_MOVE_KEEP_S: '2',
    // The disk of a developer's machine is often fuller than the 85 % at
    // which a broker refuses new messages.
    QUEEN_RAFT_DISK_HIGH_PCT: '99',
    QUEEN_RAFT_DISK_LOW_PCT: '98.5',
    QUEEN_RAFT_MEMBER_HOLD_DISK_PCT: '99'
  }
}

const logOf = (node) => path.join(folder, `${node.name}.log`)

function start(node, binary) {
  const log = openSync(logOf(node), 'a')
  const child = spawn(binary, [], { env: settings(node), cwd: folder, stdio: ['ignore', log, log] })
  closeSync(log)
  node.child = child
  child.once('error', (e) => {
    node.child = null
    fail(new Error(`${binary} does not start: ${e.message}`))
  })
  child.once('exit', (code, signal) => {
    node.child = null
    if (ending) return
    // 75: the broker asks to be started again (it received a snapshot).
    if (code === 75) setTimeout(() => ending || start(node, binary), 200)
    else fail(new Error(`broker ${node.name} stopped (${signal ?? `exit code ${code}`})`))
  })
}

async function stopAll() {
  ending = true
  const running = nodes.map((n) => n.child).filter(Boolean)
  await Promise.all(running.map((child) => new Promise((resolve) => {
    child.once('exit', resolve)
    child.kill('SIGKILL')
  })))
}

/** The last warnings and errors that `node` logged, else its last lines. */
async function lastLines(node) {
  const lines = (await fs.readFile(logOf(node), 'utf8').catch(() => '')).split('\n').filter(Boolean)
  const loud = lines.filter((l) => /\b(WARN|ERROR)\b/.test(l))
  return (loud.length > 0 ? loud : lines).slice(-3).map((l) => l.slice(0, 400))
}

/** A call of the broker's API through `node`. */
async function api(node, method, route, body) {
  const res = await fetch(node.url + route, {
    method,
    headers: { 'content-type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(15_000)
  })
  const text = await res.text()
  let json
  try { json = JSON.parse(text) } catch { json = { error: text } }
  return { status: res.status, body: json ?? {} }
}

const said = ({ status, body }) => `${status} ${body.error?.message ?? body.error ?? JSON.stringify(body)}`

async function clusterIsUp() {
  const names = new Set(nodes.map((n) => n.name))
  await until('two sub-clusters of three brokers', 90, async () => {
    const out = await api(nodes[0], 'GET', '/api/v1/cluster')
    if (out.status !== 200) throw new Error(said(out))
    const up = (out.body.nodes ?? []).filter((n) => n.state === 'up' && names.has(n.name)).length
    const led = (out.body.subClusters ?? []).filter((s) => s.state === 'active' && s.leader).length
    if (up < nodes.length || led < 2) throw new Error(`${up} of ${nodes.length} brokers up, ${led} of 2 sub-clusters with a leader`)
    return true
  })
  await Promise.all(nodes.map((n) => until(`${n.name} is ready`, 60, async () => {
    const out = await api(n, 'GET', '/health')
    if (out.status !== 200) throw new Error(said(out))
    return true
  })))
}

/**
 * Moves the namespace to sub-cluster `to`, asked of `node`. A move that is
 * called off changes nothing for clients (the copy an earlier one left is not
 * deleted yet, say): it is started again.
 */
async function move(node, to) {
  await until(`the namespace moves to sub-cluster ${to}`, 90, async () => {
    const out = await api(node, 'PUT', `/api/v1/namespaces/${NAMESPACE}`, { subCluster: to })
    if (out.status === 200) return true // it lives there
    if (out.status !== 202) throw new Error(said(out))
    const id = out.body.move
    const row = await until(`move ${id} ends`, 60, async () => {
      const now = await api(node, 'GET', `/api/v1/cluster/moves/${id}`)
      if (now.status !== 200) throw new Error(said(now))
      if (!now.body.endedAt) throw new Error(`it is at step ${now.body.step}`)
      return now.body
    })
    if (row.step === 'calledOff' || row.step === 'failed') {
      throw new Error(`move ${id} ended as ${row.step}: ${row.error?.message}`)
    }
    return true
  })
}

// ----------------------------------------------------------------- the stream

/** Counts the source's messages in windows: a result has their numbers. */
const windows = (Stream, queen, sink) => Stream
  .from(queen.queue(SOURCE))
  .windowTumbling({ seconds: WINDOW_S, idleFlushMs: 250 })
  .reduce((result, message) => ({ numbers: [...result.numbers, message.n] }), { numbers: [] })
  .to(queen.queue(sink))

const silent = { info() {}, warn() {}, error() {} }

// What the runners could not do at once. They try again by themselves.
const complaints = []

/** A runner of the stream whose every call goes to `node`. */
async function run({ Queen, Stream }, node) {
  const queen = new Queen({ url: node.url, handleSignals: false })
  const runner = await until(`a runner on ${node.name} starts`, 60, () => windows(Stream, queen, SINK).run({
    queryId: 'streams-move',
    url: node.url,
    subscriptionMode: 'all',
    batchSize: 50,
    maxWaitMillis: 500,
    logger: silent,
    onError: (e, { phase }) => {
      complaints.push(`[${elapsed()}] ${node.name}, ${phase}: ${e.message}`)
      // The stream is registered and its queues always live in one
      // sub-cluster: no call of the streams API may be told otherwise.
      if (phase !== 'pop' && (e.status === 404 || e.body?.code === 'cross_namespace')) {
        fail(new Error(`a call of the running stream through ${node.name} was answered ${e.status}: ${e.message}`))
      }
    }
  }))
  return {
    counted: () => runner.metrics().messagesTotal,
    async stop() {
      await runner.stop()
      await queen.close()
    }
  }
}

/** Waits until `runner` has counted 15 messages more than now. */
async function goesOn(runner, what) {
  const before = runner.counted()
  await until(what, 60, () => {
    const more = runner.counted() - before
    if (more < 15) throw new Error(`it counted ${more} more messages`)
    return true
  })
}

/** The stream into the queue of the other sub-cluster is refused through `node`. */
async function refused({ Queen, Stream }, node) {
  const queen = new Queen({ url: node.url, handleSignals: false })
  try {
    await until(`the refusal through ${node.name}`, 60, async () => {
      let runner
      try {
        runner = await windows(Stream, queen, HOME_QUEUE).run({ queryId: 'streams-move-refused', url: node.url, logger: silent })
      } catch (e) {
        if (e.status === 400 && e.body?.code === 'cross_namespace' && e.message.includes('sub-cluster')) return true
        if (e.status >= 400 && e.status < 500) throw new Wrong(`a stream over two sub-clusters was answered ${e.status}: ${e.message}`)
        throw e
      }
      await runner.stop()
      throw new Wrong(`a stream over two sub-clusters was registered through ${node.name}`)
    })
  } finally {
    await queen.close()
  }
}

// --------------------------------------------------------------- the messages

// The numbers of the messages that the brokers took, by partition.
const pushed = new Map()

/** One message, sent until it is taken: its id makes a second copy a duplicate. */
async function push(queen, n) {
  const partition = n % 8 === 7 ? `alone-${n}` : `p${n % 6}`
  await until(`message ${n} goes in`, 60, async () => {
    await queen.queue(SOURCE).partition(partition).push([{ data: { n }, transactionId: `n-${n}` }])
    return true
  })
  if (!pushed.has(partition)) pushed.set(partition, [])
  pushed.get(partition).push(n)
}

/** What `queue` holds: the numbers by partition, and how many messages. */
async function read(queen, queue, numbersOf) {
  const answer = await queen.queue(queue).fetch([...pushed.keys()])
  const numbers = new Map()
  let messages = 0
  for (const [partition, { records }] of answer) {
    numbers.set(partition, records.flatMap((r) => numbersOf(r.payload)))
    messages += records.length
  }
  return { numbers, messages }
}

/**
 * `found` has each number of `expected` once, in its partition, and no other.
 * One that is there twice stays so; one that is missing may still come.
 */
function eachOnce(where, expected, found) {
  const twice = []
  const missing = []
  const strange = []
  for (const [partition, numbers] of expected) {
    const times = new Map()
    for (const n of found.get(partition) ?? []) times.set(n, (times.get(n) ?? 0) + 1)
    for (const n of numbers) {
      if (!times.has(n)) missing.push(n)
      else if (times.get(n) > 1) twice.push(n)
      times.delete(n)
    }
    strange.push(...times.keys())
  }
  const list = (ns) => `${ns.length} (${ns.slice(0, 10).join(', ')}${ns.length > 10 ? ', ...' : ''})`
  if (twice.length > 0) throw new Wrong(`messages ${where} more than once: ${list(twice)}`)
  if (missing.length > 0) throw new Error(`messages not ${where}: ${list(missing)}`)
  if (strange.length > 0) throw new Error(`messages ${where} of a partition they did not go to: ${list(strange)}`)
}

/** Both queues, read and compared. The sink first: what it counted is in the source by then. */
async function compared(queen) {
  const sink = await read(queen, SINK, (result) => result.numbers)
  const source = await read(queen, SOURCE, (message) => [message.n])
  eachOnce('in the source queue', pushed, source.numbers)
  eachOnce("in a window's result", source.numbers, sink.numbers)
  return { messages: source.messages, results: sink.messages }
}

// -------------------------------------------------------------------- the run

async function test(client, binary) {
  const { Queen } = client
  for (const node of nodes) start(node, binary)
  await clusterIsUp()
  say('two sub-clusters of three brokers are up')

  const [in0, in1] = [0, 1].map((sub) => nodes.find((n) => n.sub === sub && n.id === 2))
  await move(in0, 1)
  const everyNode = new Queen({ urls: nodes.map((n) => n.url), loadBalancingStrategy: 'round-robin', handleSignals: false })
  for (const [queue, namespace] of [[SOURCE, NAMESPACE], [SINK, NAMESPACE], [HOME_QUEUE, null]]) {
    await until(`queue ${queue} is made`, 60, async () => {
      await everyNode.queue(queue).namespace(namespace).config({ leaseTime: 10, retryLimit: 1_000_000 }).create()
      return true
    })
  }
  say(`namespace ${NAMESPACE} lives in sub-cluster 1, with the source and the sink of the stream`)

  for (const node of [in0, in1]) await refused(client, node)
  say('a stream from sub-cluster 1 into sub-cluster 0 is refused')

  let feeding = true
  const feed = (async () => {
    for (let n = 0; feeding; n++) {
      await push(everyNode, n)
      await sleep(40)
    }
  })()
  feed.catch(fail)

  const first = await run(client, in0)
  await goesOn(first, 'a runner on sub-cluster 0 counts messages of sub-cluster 1')
  await move(in0, 0)
  await goesOn(first, 'the first runner goes on after the move from 1 to 0')
  say('the runner on sub-cluster 0 went on while the namespace moved from 1 to 0')
  // Its open windows are left to the second one.
  await first.stop()

  const second = await run(client, in1)
  await goesOn(second, 'a runner on sub-cluster 1 counts messages of sub-cluster 0')
  await move(in1, 1)
  await goesOn(second, 'the second runner goes on after the move from 0 to 1')
  say('the runner on sub-cluster 1 went on while the namespace moved from 0 to 1')

  feeding = false
  await feed
  const last = Date.now()
  const reader = new Queen({ url: in1.url, handleSignals: false })
  // A claim on a partition that a runner could not use lasts 30 seconds.
  await until('every message is counted', 90, () => compared(reader))
  say(`every window closed within ${((Date.now() - last) / 1000).toFixed(1)} s of the last message`)
  // The runner still runs: what it would count again shows up now.
  await sleep(2 * WINDOW_S * 1000)
  const { messages, results } = await until('every message is still counted', 30, () => compared(reader))
  await second.stop()
  await Promise.all([everyNode.close(), reader.close()])
  return `${messages} messages, each in the result of one window (${results} results)`
}

async function main() {
  const file = process.argv[2] ?? process.env.QUEEN_BIN
  if (!file) throw new Error('name the broker: node test/sub-clusters/streams-move.mjs <queen binary>')
  const binary = path.resolve(file)
  await fs.access(binary, fs.constants.X_OK).catch(() => { throw new Error(`${binary} is not a program`) })
  const client = await import('../../clients/client-js/client-v2/index.js').catch((e) => {
    throw new Error(`the JS client does not load: run npm ci in clients/client-js first (${e.message})`)
  })
  nodes.push(...await plan())
  folder = await fs.mkdtemp(path.join(os.tmpdir(), 'queen-streams-move-'))
  return Promise.race([test(client, binary), failed])
}

for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => fail(new Error(`stopped by ${signal}`)))
setTimeout(() => fail(new Error('not over after 4 minutes')), 240_000).unref()
// Whatever ends this process, no broker outlives it.
process.once('exit', () => { for (const n of nodes) n.child?.kill('SIGKILL') })

let code = 0
try {
  const counted = await main()
  console.log(`OK in ${elapsed()}: ${counted}`)
} catch (e) {
  code = 1
  console.log(`FAILED after ${elapsed()}: ${e.message}`)
  if (complaints.length > 0) console.log(`the runners' last errors:\n  ${complaints.slice(-5).join('\n  ')}`)
  for (const node of folder ? nodes : []) {
    const lines = await lastLines(node)
    if (lines.length > 0) console.log(`${node.name} logged last:\n  ${lines.join('\n  ')}`)
  }
}
await stopAll()
if (folder && process.env.KEEP === '1') console.log(`the brokers' logs and data are in ${folder}`)
else if (folder) await fs.rm(folder, { recursive: true, force: true })
process.stdout.write('', () => process.exit(code))
