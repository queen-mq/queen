// Rate limiting with a counter in QueenMQ's key-value store. Past the limit,
// the answer is no. There is one counter for each API key and minute.
//
// Start a broker:  docker run -p 6632:6632 ghcr.io/queen-mq/queen
// Then:            npm install queen-mq && node rate-limit-counter.mjs

import { Queen } from 'queen-mq'

const queen = new Queen({ url: process.env.QUEEN_URL ?? 'http://localhost:6632' })
const LIMIT = 5 // requests a minute, for each API key

// Call it before you handle a request. One call: it counts the request and
// says no when the count would go past the limit.
async function check (apiKey) {
  const minute = Math.floor(Date.now() / 60000)
  const key = `${apiKey}:${minute}`
  return queen.kv.incr('rate-limits', key, 1, { max: LIMIT, ttl: '2m' })
}

// acme sends eight requests, one after the other. globex sends two.
for (const [apiKey, requests] of [['acme', 8], ['globex', 2]]) {
  for (let n = 1; n <= requests; n++) {
    const result = await check(apiKey)
    if (result.applied) {
      console.log(`${apiKey} request ${n}: ok, ${result.value} of ${LIMIT} this minute`)
    } else {
      console.log(`${apiKey} request ${n}: refused, try again in ${60 - new Date().getSeconds()} s`)
    }
  }
}

await queen.close()
