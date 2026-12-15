// Rate limiting with a token bucket in a QueenMQ stream. Past the limit, a
// message waits and goes out later, in order. There is one bucket for each
// customer.
//
// Start a broker:  docker run -p 6632:6632 ghcr.io/queen-mq/queen
// Then:            npm install queen-mq && node rate-limit-gate.mjs

import { Queen, Stream, tokenBucketGate } from 'queen-mq'

const url = process.env.QUEEN_URL ?? 'http://localhost:6632'
const queen = new Queen({ url })
const started = Date.now()
const log = (text) => console.log(`${((Date.now() - started) / 1000).toFixed(1)}s  ${text}`)

// The SMS provider takes five messages a second for each customer. A message
// the gate holds back comes back when its lease ends: here after one second.
await queen.queue('sms-out').config({ leaseTime: 1 }).create()

let sent = 0
async function sendSms (sms) {
  sent++ // your provider's call goes here
  log(`sent to ${sms.customer}: message ${sms.n}`)
}

// One partition per customer, and one bucket for each:
// 5 messages at once, then 5 a second.
const limiter = await Stream
  .from(queen.queue('sms-out'))
  .gate(tokenBucketGate({ capacity: 5, refillPerSec: 5 }))
  .foreach(sendSms)
  .run({ queryId: 'sms-gate', url, subscriptionMode: 'all' })

// customer-42 has twelve messages to send at once, customer-7 has two.
const messages = (customer, count) =>
  Array.from({ length: count }, (_, i) => ({ data: { customer, n: i + 1 } }))
log('customer-42 sends 12 messages, customer-7 sends 2')
await queen.queue('sms-out').partition('customer-42').push(messages('customer-42', 12))
await queen.queue('sms-out').partition('customer-7').push(messages('customer-7', 2))

while (sent < 14) await new Promise((resolve) => setTimeout(resolve, 100))
await limiter.stop()
await queen.close()
