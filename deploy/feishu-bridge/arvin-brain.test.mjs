import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtemp, readdir, readFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { ArvinBrain, documentBatches, matchDelivery, newsCards } from './arvin-brain.mjs'

const routes = { a: 'news', b: 'blog', c: 'cognition', d: 'course', e: 'papers', f: 'github' }
const group = { chatId: 'oc_group', chatType: 'group' }
const content = '# Title\n\n## Heading\n\nRead [source](https://example.org/post) for details.'
const occurrence = key => ({ taskId: key, scheduledAt: '2027-01-01T17:00:00.000Z', kind: routes[key] })
const conversion = {
  first_level_block_ids: ['one'],
  blocks: [{ block_id: 'one', block_type: 2, text: { elements: [] } }],
}

async function harness(t) {
  const dir = await mkdtemp(path.join(tmpdir(), 'arvin-publish-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const calls = []
  const record = (name, data = {}) => async payload => {
    calls.push({ name, payload })
    return { code: 0, data }
  }
  const client = {
    docx: {
      document: { convert: record('convert', conversion), create: record('create', { document: { document_id: 'created' } }) },
      documentBlockDescendant: { create: record('write') },
    },
    drive: { permissionMember: { create: record('share') }, file: { delete: record('delete') } },
  }
  const options = {
    client, routes, dir, account: 'example', timeZone: 'Asia/Shanghai',
    send: async (chat, card, uuid) => calls.push({ name: 'message', chat, card, uuid }),
  }
  const brain = new ArvinBrain(options)
  await brain.start()
  const files = sub => readdir(path.join(dir, sub))
  const notes = async () => Promise.all((await files('notes')).map(file => readFile(path.join(dir, 'notes', file), 'utf8')))
  return { brain, client, options, calls, notes }
}

test('schedule input identifies a single destination before the receipt arrives, and ignores user text', () => {
  const input = { source: { kind: 'schedule' }, id: 'msg', content: [{ text: '[SCHEDULE REMINDER BATCH]\nreminders_json: [{"schedule_id":"a","occurrence_at":"2027-01-01T17:00:00.000Z"}]' }] }
  assert.deepEqual(matchDelivery([], routes, 's', input), occurrence('a'))
  assert.equal(matchDelivery([], routes, 's', { ...input, source: { kind: 'user' } }), undefined)
  const old = [{ record: { id: 'b' }, deliveryHistory: { records: [{ targetSessionId: 's', messageId: 'msg', scheduledAt: occurrence('b').scheduledAt }] } }]
  assert.deepEqual(matchDelivery(old, routes, 's', { ...input, content: [] }), occurrence('b'))
  assert.equal(matchDelivery(old, routes, 'other', { ...input, content: [] }), undefined)
})

test('news contains the original source, no document, no attachment and no duplicate', async t => {
  const { brain, notes, calls } = await harness(t)
  const publish = () => brain.publish(occurrence('a'), group, content)
  await Promise.all([publish(), publish()])
  await publish()
  assert.deepEqual(calls.map(x => x.name), ['message'])
  assert.match(calls[0].card.header.title.content, /科技早报 · 2027-01-02/)
  assert.match(calls[0].card.elements[0].content, /https:\/\/example.org/)
  assert.deepEqual(await notes(), [])
  assert.equal(newsCards('## One\n\n' + 'a'.repeat(1790) + '\n\n## Two\n\n' + 'b'.repeat(1230), 'today').length, 2)
})

test('a long news bulletin fits one card with original links from multiple sections', () => {
  const story = i => `**Story ${i}**\n${'Detail '.repeat(60)}\n[Source](https://example.org/${i})`
  const text = ['## AI', ...Array.from({length: 12}, (_, i) => story(i)), '## Systems', story(20)].join('\n\n')
  const cards = newsCards(text, 'today')
  assert.equal(cards.length, 1)
  const content = cards[0].elements[0].content
  assert.ok(content.length <= 2300)
  assert.ok(content.includes('https://example.org/20)'))
  assert.equal(content.match(/\[原文\]/g).length, 7)
})

for (const id of ['b', 'c', 'd']) {
  test(routes[id] + ' shares one view-only document with its own group, with the right archive policy', async t => {
    const { brain, calls, notes } = await harness(t)
    await brain.publish(occurrence(id), group, content)
    assert.deepEqual(calls.map(c => c.name), ['convert', 'create', 'write', 'share', 'message'])
    assert.equal(calls[3].payload.data.perm, 'view')
    assert.equal(calls[3].payload.data.member_id, group.chatId)
    assert.equal(calls[3].payload.params.need_notification, false)
    assert.match(calls[4].card.elements[1].actions[0].url, /docx\/created$/)
    assert.equal((await notes()).length, id === 'c' ? 1 : 0)
  })
}

test('weekly destinations only produce local Markdown and preserve links', async t => {
  const { brain, calls, notes } = await harness(t)
  for (const id of ['e','f']) await brain.publish(occurrence(id), group, content)
  const docs = await notes()
  assert.equal(docs.length, 2)
  assert.equal(calls.length, 0)
  for (const doc of docs) {
    assert.match(doc, /date: 2027-01-02/)
    assert.match(doc, /stream: "(github|papers)"/)
    assert.match(doc, /review_status: "pending"/)
    assert.ok(doc.includes('https://example.org/post'))
  }
})

test('native headings and links work when only the optional converter is unavailable', async t => {
  const { brain, client, calls } = await harness(t)
  client.docx.document.convert = async () => ({ code: 99991672 })
  await brain.publish(occurrence('d'), group, content)
  const blocks = calls.find(c => c.name === 'write').payload.data.descendants
  assert.equal(blocks[0].block_type, 3)
  assert.equal(blocks[1].block_type, 4)
  assert.equal(blocks[2].text.elements[1].text_run.text_element_style.link.url, 'https://example.org/post')
  assert.equal(calls.at(-1).name, 'message')
})

test('permission failures retain the cognition note, retry only missing phases and avoid duplicate notices', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2027-01-01') })
  const { brain, client, calls, notes, options } = await harness(t)
  const write = client.docx.documentBlockDescendant.create
  client.docx.documentBlockDescendant.create = async () => ({ code: 99991672 })
  await brain.publish(occurrence('c'), group, content)
  assert.equal((await notes()).length, 1)
  assert.equal(calls.at(-1).card.header.template, 'orange')
  await brain.sweep()
  t.mock.timers.tick(3600001)
  client.docx.documentBlockDescendant.create = write
  await new ArvinBrain(options).sweep()
  assert.equal(calls.filter(x => x.name === 'create').length, 1)
  assert.equal(calls.filter(x => x.name === 'message').length, 2)
  assert.equal(calls.at(-1).card.header.template, 'blue')
})

test('a lost create response does not cause blind recreation', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: 1000 })
  const { brain, client } = await harness(t)
  let requests = 0
  client.docx.document.create = async () => { requests++; throw new Error('lost response') }
  await brain.publish(occurrence('d'), group, content)
  t.mock.timers.tick(3600001)
  await brain.sweep()
  assert.equal(requests, 1)
})

test('90 day expiry starts at document creation, removes only this app’s tracked document and keeps the note', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2027-02-01') })
  const { brain, calls, notes } = await harness(t)
  await brain.publish(occurrence('c'), group, content)
  t.mock.timers.tick(90 * 86400000 - 1)
  await brain.sweep()
  assert.equal(calls.at(-1).name, 'message')
  t.mock.timers.tick(1)
  await brain.sweep()
  await brain.sweep()
  const deletes = calls.filter(c => c.name === 'delete')
  assert.equal(deletes.length, 1)
  assert.deepEqual(deletes[0].payload.path, { file_token: 'created' })
  assert.equal((await notes()).length, 1)
})

test('descendant batches preserve nested blocks and remove read-only metadata', () => {
  const roots = Array.from({length: 55}, (_, i) => String(i))
  const blocks = roots.map(block_id => ({ block_id, block_type: 2, parent_id: 'page' }))
  blocks[0].children = ['cell']
  blocks.push({ block_id: 'cell', block_type: 32 })
  const batches = documentBatches({ first_level_block_ids: roots, blocks })
  assert.deepEqual(batches.map(b => b.children_id.length), [50,5])
  assert.equal(batches[0].descendants[1].block_id, 'cell')
  assert.ok(!('parent_id' in batches[0].descendants[0]))
  assert.throws(() => documentBatches({ first_level_block_ids: ['missing'], blocks }))
})
