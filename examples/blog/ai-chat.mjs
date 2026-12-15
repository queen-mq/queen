// A small AI chat backend on QueenMQ.
//
// Every chat is a partition of the "questions" queue, so a slow answer makes
// only its own chat wait. Each chat's history is kept in QueenMQ's key-value
// store, and each answer is saved in one commit together with the history and
// the "done" mark on the question.
//
// Start a broker:  docker run -p 6632:6632 ghcr.io/queen-mq/queen
// Then:            npm install queen-mq && node ai-chat.mjs

import { Queen } from 'queen-mq'
import { randomUUID } from 'node:crypto'

const queen = new Queen({ url: process.env.QUEEN_URL ?? 'http://localhost:6632' })
const started = Date.now()
const log = (text) => console.log(`${((Date.now() - started) / 1000).toFixed(1)}s  ${text}`)

// The model. This one only waits: a long question takes 8 seconds, a short
// one takes 1. Put your real model call here.
async function askModel (messages) {
  const question = messages.at(-1).content
  const seconds = question.length > 30 ? 8 : 1
  await new Promise((resolve) => setTimeout(resolve, seconds * 1000))
  return `an answer (history: ${messages.length - 1} messages)`
}

// A user writes. The chat id is the partition, and QueenMQ creates it with
// the first message. The message id comes from the user's app: if the app
// sends the same message twice, QueenMQ keeps one.
async function send (chatId, messageId, text) {
  await queen.queue('questions').partition(chatId)
    .push([{ transactionId: messageId, data: { chatId, text } }])
  log(`${chatId} asks: ${text}`)
}

// The workers. Each one holds one chat at a time, and ten run at once.
const answering = queen.queue('questions')
  .concurrency(10)
  .partitions(1)
  .each()
  .autoAck(false)
  .timeoutMillis(1000).idleMillis(10000) // only for this demo
  .consume(async (msg) => {
    const { chatId, text } = msg.data
    const saved = await queen.kv.get('history', chatId)
    const history = saved.found ? saved.value : []
    const messages = [...history, { role: 'user', content: text }]

    const answer = await askModel(messages)
    const reply = { role: 'assistant', content: answer }
    const id = `answer-${msg.transactionId}`

    // One commit: the answer goes out, the history grows, the question
    // is done. All three happen, or none of them does.
    await queen.transaction()
      .ack(msg, 'completed')
      .queue('answers').partition(chatId)
      .push([{ transactionId: id, data: { chatId, answer } }])
      .kv.put('history', chatId, [...messages, reply], { ttl: '30d' })
      .commit()
  })

// What your web server does: read the answers and send each one to its user.
const delivering = queen.queue('answers')
  .each()
  .timeoutMillis(1000).idleMillis(10000) // only for this demo
  .consume(async (msg) => {
    log(`  ${msg.data.chatId} gets ${msg.data.answer}`)
  })

await send('ana', randomUUID(), 'Can you check my rental contract?')
await send('ben', randomUUID(), 'What time is check-in?')
await send('carla', randomUUID(), 'Is breakfast included?')
await send('ben', randomUUID(), 'And check-out?')

await Promise.all([answering, delivering])
await queen.close()
