import assert from 'node:assert/strict'
import { EventEmitter } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { setImmediate as nextTurn } from 'node:timers/promises'
import test from 'node:test'

const temp = await mkdtemp(path.join(tmpdir(), 'bridge-test-'))
test.after(() => rm(temp, { recursive: true, force: true }))
const previous = process.env.BRIDGE_ENV_FILE
process.env.BRIDGE_ENV_FILE = path.join(temp, 'empty.env')
const {
  ArvinuiClient, DshRuntime, cfg, createProgressNotifier, handleMessage, queryWebSession,
  runtime, sendCard, setupBackgroundTurns, state,
} = await import('./bridge.mjs')
if (previous === undefined) delete process.env.BRIDGE_ENV_FILE
else process.env.BRIDGE_ENV_FILE = previous
Object.assign(cfg, { stateFile: path.join(temp, 'state.json'), allowedOpenIds: [], allowedChatIds: [] })

function capture() {
  const cards = []
  const client = { im: { message: {
    async create({ data }) {
      const card = JSON.parse(data.content)
      cards.push([card.header?.title.content, card.elements[0].content])
      return { code: 0 }
    },
  } } }
  return { cards, client }
}

function event(type, data) {
  return { type, data }
}
const answer = text => event('assistant/message', { message: { content: [{ type: 'text', text }] } })
const end = event('turn/end', { reason: { kind: 'completed' } })
const user = id => event('user/message', { id, source: { kind: 'user' } })

test('a duplicate receipt and a fast SDK turn produce one acknowledgement and one answer', async t => {
  const { client, cards } = capture()
  const sessionId = 'foreground'
  state.sessions[sessionId] = { id: sessionId, chatId: 'group', chatType: 'group', title: 'demo' }
  state.chats.group = { controlChatId: 'owner', activeSessionId: sessionId, sessionIds: [sessionId] }
  t.mock.method(runtime, 'start', async () => {})
  let submits = 0
  t.mock.method(runtime, 'request', async method => {
    if (method !== 'session/query') return {}
    submits++
    const events = [user('other'), answer('earlier'), end, user('receipt'), answer('final'), end]
    events.forEach((e, seq) => runtime.onNotification('session.event', { sessionId, event: { ...e, seq } }))
    return { kind: 'prompt', messageId: 'receipt' }
  })
  const input = { message: {
    message_id: 'one', chat_id: 'group', chat_type: 'group',
    message_type: 'text', content: JSON.stringify({ text: 'question' }),
  } }
  await Promise.all([handleMessage(client, input), handleMessage(client, input)])
  assert.equal(submits, 1)
  assert.deepEqual(cards, [['已收到', '收到，正在处理，请稍候。'], ['DeepSeek Harness', 'final']])
})

test('a long DSH request keeps its waiter until SDK completion, even after the deadline', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const sdk = new DshRuntime({})
  const barrier = Promise.withResolvers()
  const started = Promise.withResolvers()
  sdk.start = async () => {}
  sdk.request = async method => {
    if (method === 'session/query') return { kind: 'prompt', messageId: 'one' }
    assert.equal(method, 'session/wait')
    started.resolve()
    return barrier.promise
  }
  const progress = { overdue: t.mock.fn(), activity: t.mock.fn() }
  const task = sdk.queryPrompt('s', [], 1000, { progress })
  await started.promise
  t.mock.timers.tick(1000)
  assert.equal(progress.overdue.mock.callCount(), 1)
  assert.equal(sdk.hasWaiter('s'), true)
  await assert.rejects(sdk.queryPrompt('s', [], 1000), /正在处理/)
  for (const e of [user('one'), answer('late'), end]) sdk.routeEvent('s', e)
  barrier.resolve()
  assert.equal((await task).text, 'late')
  assert.equal(sdk.hasWaiter('s'), false)
})

test('the next prompt waits for its session and gets only one queued receipt', async t => {
  const { client, cards } = capture()
  const sessionId = 'queue'
  state.sessions[sessionId] = { id: sessionId, chatId: 'room', chatType: 'group', title: 'demo' }
  state.chats.room = { controlChatId: 'owner', activeSessionId: sessionId, sessionIds: [sessionId] }
  const barrier = Promise.withResolvers()
  const starts = []
  t.mock.method(runtime, 'queryPrompt', async (_id, blocks) => {
    const text = blocks[0].text
    starts.push(text)
    if (text === 'first') await barrier.promise
    return { ok: true, text }
  })
  const send = text => handleMessage(client, { message: {
    message_id: text, chat_id: 'room', chat_type: 'group', message_type: 'text', content: JSON.stringify({ text }),
  } })
  const first = send('first')
  const second = send('second')
  await nextTurn()
  assert.deepEqual(starts, ['first'])
  barrier.resolve()
  await Promise.all([first, second])
  assert.deepEqual(starts, ['first', 'second'])
  assert.equal(cards.length, 4)
  assert.match(cards[1][1], /按顺序执行/)
  assert.deepEqual(cards.slice(2).map(card => card[1]), ['first', 'second'])
})

test('only scheduled inputs start a background delivery and its final card settles', async t => {
  const { client, cards } = capture()
  const sessionId = 'schedule'
  state.sessions[sessionId] = { id: sessionId, chatId: 'room', chatType: 'group' }
  setupBackgroundTurns(client)
  t.after(() => runtime.setObserver(undefined))
  const deliver = event => runtime.observer({ type: 'event', sessionId, event })
  for (const e of [answer('orphan'), end, event('turn/start', { turn: 2 })]) await deliver(e)
  assert.deepEqual(cards, [])
  await deliver(event('user/message', { source: { kind: 'schedule' } }))
  await deliver(answer('report'))
  await deliver(end)
  await deliver(end)
  assert.deepEqual(cards, [['定时任务 · 处理中', '定时任务开始执行，请稍候…'], ['DeepSeek Harness · 定时推送', 'report']])
})

test('progress samples distinct stages, reports inactivity and stops with the task', async t => {
  t.mock.timers.enable({ apis: ['Date', 'setInterval'] })
  const { cards, client } = capture()
  const p = createProgressNotifier(client, 'room', '')
  p.tool('Read')
  t.mock.timers.tick(30000)
  await nextTurn()
  p.tool('Read')
  t.mock.timers.tick(30000)
  assert.equal(cards.length, 1)
  t.mock.timers.tick(270000)
  await nextTurn()
  t.mock.timers.tick(270000)
  await p.stop()
  t.mock.timers.tick(900000)
  assert.equal(cards.length, 3)
  assert.match(cards[0][1], /Read/)
  assert.match(cards[1][1], /已等待/)
  assert.match(cards[2][1], /未收到任务活动/)
})

async function arvin(t, getRun, progress, timeoutMs = 10000) {
  const api = new ArvinuiClient({ baseUrl: 'http://localhost', token: 'test' })
  const socket = new EventEmitter()
  const sent = []
  socket.readyState = 1
  socket.send = json => sent.push(JSON.parse(json))
  socket.close = () => { socket.readyState = 3 }
  t.mock.method(api, 'connect', () => socket)
  t.mock.method(api, 'login', async () => 'test')
  t.mock.method(api, 'request', getRun)
  const task = api.sendPrompt('s', 'question', { progress, timeoutMs })
  await nextTurn()
  socket.emit('open')
  let seq = 0
  const emit = (type, payload) => socket.emit('message', JSON.stringify({
    type: 'event', event: { type, sessionId: 's', seq: ++seq, runId: 'r', payload },
  }))
  emit('run.started', { requestId: sent[0].requestId })
  return { task, socket, emit, sent }
}

test('long streamed text is sent once, after tool work, with no cumulative progress', async t => {
  const { cards, client } = capture()
  const progress = createProgressNotifier(client, 'room', '')
  const { task, emit } = await arvin(t, assert.fail, progress)
  const message = blocks => ({ message: { role: 'assistant', id: 'm', blocks } })
  emit('message.complete', message([{ id: 'intro', kind: 'text', text: 'working' }]))
  emit('message.complete', message([{ id: 'tool', kind: 'tool', name: 'Read' }]))
  emit('block.start', { messageId: 'm', block: { id: 'b', kind: 'text' } })
  const chunks = ['a'.repeat(3100), 'b'.repeat(20), 'c'.repeat(10)]
  for (const delta of chunks) emit('block.delta', { messageId: 'm', blockId: 'b', delta })
  emit('message.complete', message([{ id: 'b', kind: 'text', text: chunks.join('') }]))
  emit('run.finished', { success: true })
  const result = await task
  await progress.stop()
  assert.deepEqual(cards, [])
  await sendCard(client, 'room', result.text, '', { title: 'result' })
  assert.equal(cards.length, 2)
  assert.equal(cards.map(card => card[1]).join(''), chunks.join(''))
})

test('Arvin deadline probes a live run and never aborts or retries submission', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const check = t.mock.fn(async () => ({ run: { runId: 'r', isRunning: true } }))
  const { task, sent, emit } = await arvin(t, check, undefined, 100)
  t.mock.timers.tick(100)
  await nextTurn()
  assert.equal(check.mock.callCount(), 1)
  emit('message.complete', { message: { role: 'assistant', id: 'm', blocks: [{ kind: 'text', id: 'b', text: 'done' }] } })
  emit('run.finished', { success: true })
  assert.equal((await task).text, 'done')
  assert.deepEqual(sent.map(m => m.type), ['chat.send'])
})

test('a closed socket recovers only its own completed run', async t => {
  for (const runId of ['r', 'other']) {
    const run = { runId, isRunning: false, success: true, messages: [{ role: 'assistant', blocks: [{ kind: 'text', text: 'found' }] }] }
    const { task, socket } = await arvin(t, async () => ({ run }))
    socket.close()
    socket.emit('close')
    if (runId === 'r') assert.equal((await task).text, 'found')
    else await assert.rejects(task, /无法确认/)
  }
})

test('Feishu retries reuse one UUID per chunk and never switch formats on ambiguous failure', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const attempts = []
  const client = { im: { message: { async create({ data }) {
    attempts.push(data)
    if (attempts.length < 3) throw new Error('connection reset')
    return { code: 0 }
  } } } }
  const task = sendCard(client, 'room', 'a'.repeat(3010))
  await nextTurn()
  t.mock.timers.tick(500)
  await nextTurn()
  t.mock.timers.tick(1000)
  await task
  assert.equal(attempts.length, 4)
  assert.equal(new Set(attempts.slice(0, 3).map(x => x.uuid)).size, 1)
  assert.notEqual(attempts[0].uuid, attempts[3].uuid)
  assert.ok(attempts.every(x => x.msg_type === 'interactive'))
})

test('Web fallback follows the matching prompt across pages and rejects a busy owner', async () => {
  let requestId
  const call = async (method, { request }) => {
    if (method === 'session/state') return { active: true, running: false, cursor: 10 }
    if (method === 'session/prompt') {
      requestId = request.requestId
      return { accepted: true }
    }
    if (method === 'session/wait') return { reason: 'idle', state: { cursor: 18 } }
    assert.equal(method, 'session/events')
    const prompt = event('user/message', { source: { rpcId: requestId } })
    const page = request.beforeSeq ? [prompt, answer('ours')] : [end, user('another'), answer('foreign'), end]
    const offset = request.beforeSeq ? 11 : 13
    return { hasMore: !request.beforeSeq, records: page.map((e, i) => ({ event: { ...e, seq: i + offset } })) }
  }
  assert.equal((await queryWebSession('web', [], undefined, call)).text, 'ours')
  await assert.rejects(queryWebSession('web', [], undefined, async () => ({ active: true, running: true })), /占用/)
})

test('an ambiguous delivery failure never causes a second text message', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const report = t.mock.method(console, 'error', () => {})
  const attempts = []
  const client = { im: { message: { async create({ data }) {
    attempts.push(data)
    throw new Error('lost acknowledgement')
  } } } }
  const task = sendCard(client, 'room', 'delivered?')
  await nextTurn()
  t.mock.timers.tick(500)
  await nextTurn()
  t.mock.timers.tick(1000)
  await task
  assert.equal(report.mock.callCount(), 1)
  assert.equal(attempts.length, 3)
  assert.ok(attempts.every(m => m.uuid && m.uuid === attempts[0].uuid && m.msg_type === 'interactive'))
})

test('the foreground uses a completed article once and keeps ordinary messages and incomplete responses in chat', async t => {
  const { client, cards } = capture()
  const prompts = []
  const brain = { github: {}, publishMessage: t.mock.fn(async () => {}) }
  const sessionId = 'publish'
  state.sessions[sessionId] = { id: sessionId, chatId: 'room2', chatType: 'group', title: 'test', ownerOpenId: 'reader' }
  state.chats.room2 = { controlChatId: 'control', activeSessionId: sessionId, sessionIds: [sessionId] }
  const previous = cfg.allowedOpenIds
  cfg.allowedOpenIds = ['reader', 'other']
  t.after(() => { cfg.allowedOpenIds = previous })
  let complete = true
  t.mock.method(runtime, 'queryPrompt', async (_id, blocks) => {
    prompts.push(blocks[0].text)
    return { ok: true, complete, text: '# 完整文章\n\n这是整理后的正文。' }
  })
  const receive = (id, text, openId = 'reader') => handleMessage(client, {
    message: { message_id: id, chat_id: 'room2', chat_type: 'group', message_type: 'text', content: JSON.stringify({ text }) },
    sender: { sender_id: { open_id: openId } },
  }, brain)
  await receive('save1', '帮我整理成飞书文档，同时保存到知识库')
  assert.equal(brain.publishMessage.mock.callCount(), 1)
  assert.equal(brain.publishMessage.mock.calls[0].arguments[0], 'both')
  assert.match(prompts[0], /桥接服务负责发布/)
  assert.equal(cards.length, 1)
  await receive('save1', '同一条消息')
  await receive('save2', '继续解释')
  assert.equal(prompts[1], '继续解释')
  await receive('save3', '保存到笔记', 'other')
  complete = false
  await receive('save4', '/doc')
  assert.equal(brain.publishMessage.mock.callCount(), 1)
  assert.equal(cards.at(-1)[0], '尚未发布 · 请确认内容')
})

test('mobile cards retain code, format tables vertically, shorten URLs and number continuations', async () => {
  const cards = []
  const client = { im: { message: { async create({ data }) { cards.push(JSON.parse(data.content)); return { code: 0 } } } } }
  const fence = '\x60\x60\x60'
  const long = 'https://example.org/' + 'x'.repeat(90)
  const body = ['## **概览**', '|项目|状态|说明|', '|---|---|---|', '|**同步**|可用|自动提交|',
    long + '。', fence + 'md', ('# http://example.org\n').repeat(300), fence].join('\n')
  await sendCard(client, 'room', body, 'footer')
  assert.equal(cards.length, 3)
  const text = cards[0].elements[0].content
  assert.ok(text.includes('**概览**\n\n**同步**\n- 状态：可用\n- 说明：自动提交'))
  assert.ok(text.includes('[example.org](' + long + ')。'))
  for (const card of cards) {
    const page = card.elements[0].content
    assert.ok(page.length <= 3000)
    assert.equal(page.split(fence).length, 3)
    assert.ok(page.includes('# http://example.org'))
  }
  assert.equal(cards[0].elements.at(-1).elements[0].content, '1 / 3')
  assert.equal(cards.at(-1).elements.at(-1).elements[0].content, '3 / 3 · footer')
})
