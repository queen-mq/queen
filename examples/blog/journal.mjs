// An app that keeps its state in memory and writes every change to
// QueenMQ first, the way a database writes its WAL. On start it reads
// the state back: the last snapshot, then the journal after it.
//
// Start a broker:  docker run -p 6632:6632 ghcr.io/queen-mq/queen
// Then:            npm install queen-mq
//                  node journal.mjs ana:1 ben:2 carla:3 --crash
//                  node journal.mjs hana:3 ivo:8

import { Queen } from 'queen-mq'

const url = process.env.QUEEN_URL ?? 'http://localhost:6632'
const queen = new Queen({ url })
const started = Date.now()
const log = (text) => {
  const s = ((Date.now() - started) / 1000).toFixed(1)
  console.log(`${s}s  ${text}`)
}

// The state: who has which seat, and the journal offset of the next
// event. It lives in memory only.
let state = { seats: {}, next: 0 }

function apply (event) {
  state.seats[event.seat] = event.name
  state.next += 1
}

// One copy of the app writes at a time. If a copy stops without
// letting go, the lock runs out after 10 seconds.
const lock = queen.lock('concert-writer', { ttl: '10s' })

async function load () {
  const saved = await queen.kv.get('snapshots', 'concert')
  if (saved.found) state = saved.value
  const from = state.next

  const read = await queen.queue('journal')
    .fetch('concert', { offsets: { concert: from } })
  const events = read.get('concert').records
  for (const record of events) apply(record.payload)

  const where = saved.found
    ? `snapshot at event ${from}` : 'no snapshot'
  const taken = Object.keys(state.seats).length
  log(`${where}, then ${events.length} events from the journal:` +
    ` ${taken} seats sold`)
}

async function book (name, seat) {
  const owner = state.seats[seat]
  if (owner) return log(`${name} wants seat ${seat}: taken by ${owner}`)

  const event = { id: `${name}-${seat}`, name, seat }

  // 1. Write the event to the journal. The answer comes when it is
  // on disk, and only while we hold the lock.
  try {
    await queen.transaction().guard(lock)
      .queue('journal').partition('concert')
      .push([{ transactionId: event.id, data: event }])
      .commit()
  } catch (err) {
    // A retry of a write that got in: it is in the journal already.
    // Any other error stops the program. The next start reads the
    // journal and knows what happened.
    if (err.reason !== 'duplicate') throw err
  }

  // 2. Change the state in memory.
  apply(event)
  log(`${name} gets seat ${seat}`)

  // 3. Every 5 events, save a snapshot, so a start reads less.
  if (state.next % 5 === 0) {
    await queen.kv.put('snapshots', 'concert', state, { forever: true })
    log(`snapshot saved at event ${state.next}`)
  }
}

const args = process.argv.slice(2)
log('waiting for the lock')
if (!(await lock.acquire({ wait: '1m' }))) {
  throw new Error('another copy still holds the lock')
}
log('got the lock')
await load()

for (const arg of args.filter((a) => a !== '--crash')) {
  const [name, seat] = arg.split(':')
  await book(name, Number(seat))
}

if (args.includes('--crash')) {
  log('crash')
  process.exit(1) // no snapshot, and the lock stays taken
}
await lock.release()
await queen.close()
