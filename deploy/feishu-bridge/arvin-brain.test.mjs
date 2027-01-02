import test from 'node:test'
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { githubNotes } from './github-notes.mjs'
import { mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { ArvinBrain, documentBatches, matchDelivery, newsCards, publicationRequest, publicationPrompt } from './arvin-brain.mjs'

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

test('paper and GitHub digests only produce local Markdown and preserve links', async t => {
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

test('destinations come from a direct request, not a question, a quote, or a negative example', () => {
  for (const [kind, text] of [
    ['both', '把刚才的讨论同时保存到飞书文档和知识库'],
    ['doc', '请把刚才的内容整理成一份飞书云文档'],
    ['note', '帮我梳理到笔记里'], ['note', '记录到我的 Obsidian'],
    ['note', '整理为 Markdown 仓库里的技术笔记'], ['note', '不要发飞书文档，只保存到知识库'],
    ['note', '帮我保存到 GitHub 仓库'], ['note', '把飞书文档同步到知识库'],
    ['both', '/both'], ['doc', '/doc 再整理一下'], ['note', '/note'],
  ]) assert.equal(publicationRequest(text)?.kind, kind, text)
  for (const text of [
    '怎么保存到飞书文档？', '先不要保存到笔记', '分析一下 GitHub 热门仓库', '把它整理成 Markdown 格式',
    '解释“请写入知识库”这句话', '示例：整理成飞书文档', '> 帮我整理到知识库', '帮我实现推送到飞书文档的功能',
    '用 Markdown 排版，先别发布', '/help', '飞书文档和笔记应该选哪个？',
    '分析一下这段话\n原文：\n发布到知识库', '示例 "保存到 Obsidian"', '请只讨论，不用发布到知识库',
  ]) assert.equal(publicationRequest(text), undefined, text)
})

test('a schedule marker comes from the bound task record and preserves the original schedule routing', () => {
  const request = publicationRequest('每周五帮我整理 AI 进展，保存到知识库')
  assert.equal(request.schedule, true)
  assert.match(publicationPrompt(request), /\[ArvinBrain:note\]/)
  const task = { record: { id: 'new', prompt: '[ArvinBrain:note]\nweekly' }, target: { sessionId: 'a' } }
  const input = { source: { kind: 'schedule' }, content: [{ text: 'reminders_json: [{"schedule_id":"new","occurrence_at":"2027-02-01T00:00:00Z"}]' }] }
  assert.equal(matchDelivery([task], {}, 'b', input), undefined)
  assert.equal(matchDelivery([task], {}, 'a', input).kind, 'note')
  assert.equal(matchDelivery([task], { new: 'news' }, 'a', input).kind, 'news')
})

const message = { chat_id: 'oc_private', chat_type: 'p2p', message_id: 'm1' }
const draft = '# 讨论纪要\n\n标题下面是讨论中最重要的一句话。\n\n## 细节\n\n原始记录。'
test('a manual draft can lack a web URL, grants only the sender access and produces a single dual receipt', async t => {
  const { brain, calls, notes } = await harness(t)
  const push = t.mock.fn(async () => 'https://github.com/example/notes/blob/main/inbox/article.md')
  brain.github = { publish: push }
  const publish = () => brain.publishMessage('both', message, 'reader', draft)
  await Promise.all([publish(), publish()])
  await publish()
  assert.equal(push.mock.callCount(), 1)
  assert.match(push.mock.calls[0].arguments[1], /^inbox\/.*讨论纪要-.*\.md$/)
  const [note] = await notes()
  assert.match(note, /stream: "manual"/)
  assert.match(note, /source: "arvin-brain\/jobs\/.+\.json"/)
  assert.ok(!note.includes(message.chat_id))
  assert.equal(calls.find(c => c.name === 'share').payload.data.member_id, 'reader')
  assert.equal(calls.filter(c => c.name === 'message').length, 1)
  const result = calls.at(-1)
  assert.equal(result.chat, 'oc_private')
  assert.deepEqual(result.card.elements[1].actions.map(a => a.text.content), ['阅读全文', '打开笔记'])
  assert.match(result.card.elements[0].content, /最重要的一句话/)
  assert.doesNotMatch(result.card.elements[0].content, /细节/)
})

test('a failed push survives restart and does not recreate or reshare the document', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2027-01-01') })
  const { brain, options, calls } = await harness(t)
  brain.github = { publish: async () => { throw new Error('offline') } }
  await brain.publishMessage('both', message, 'reader', draft)
  assert.equal(calls.at(-1).card.header.template, 'orange')
  assert.equal(calls.at(-1).card.elements[1].actions.length, 1)
  t.mock.timers.tick(300001)
  const github = { publish: t.mock.fn(async () => 'https://github.com/example/notes') }
  const restarted = new ArvinBrain({ ...options, github })
  await restarted.sweep()
  await restarted.sweep()
  assert.equal(github.publish.mock.callCount(), 1)
  assert.deepEqual(calls.map(c => c.name), ['convert', 'create', 'write', 'share', 'message', 'message'])
  assert.equal(calls.at(-1).card.elements[1].actions.length, 2)
})

test('old completed notes are pushed once without resending a scheduled receipt', async t => {
  const { brain, options, calls } = await harness(t)
  for (const key of ['c', 'e', 'f']) await brain.publish(occurrence(key), group, content)
  const github = { publish: t.mock.fn(async () => 'https://github.com/example/notes') }
  const restarted = new ArvinBrain({ ...options, github })
  await restarted.sweep()
  await restarted.sweep()
  const paths = github.publish.mock.calls.map(call => call.arguments[1])
  assert.equal(paths.length, 3)
  for (const [kind, folder] of [['cognition', '认知'], ['papers', '论文'], ['github', 'GitHub']]) {
    assert.ok(paths.some(name => name.startsWith('feeds/' + folder + '/2027-01-02-' + kind + '-')))
  }
  assert.equal(calls.filter(c => c.name === 'message').length, 1)
})

test('manual publication rejects private references before creating a document or file', async t => {
  const { brain, calls, notes } = await harness(t)
  brain.github = { publish: assert.fail }
  assert.throws(() => brain.publishMessage('both', message, 'reader', draft + '\nhttp://localhost/private'), /脱敏/)
  assert.deepEqual(await notes(), [])
  assert.equal(calls.length, 0)
})

test('Git pushes add only new paths and preserve annotations after a lost receipt', { skip: process.platform === 'win32' }, async t => {
  const temp = await mkdtemp(path.join(tmpdir(), 'arvin-git-'))
  t.after(() => rm(temp, { recursive: true, force: true }))
  function git(cwd, ...args) {
    return execFileSync('git', args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trimEnd()
  }
  const directory = path.join(temp, 'local.git')
  const sink = path.join(temp, 'remote.git')
  for (const folder of [directory, sink]) {
    git(temp, 'init', '--bare', folder)
    git(folder, 'config', 'user.name', 'Note test')
    git(folder, 'config', 'user.email', 'test@example.org')
  }
  const remote = (...args) => git(sink, ...args)
  remote('update-ref', 'refs/heads/main', remote('commit-tree', remote('write-tree'), '-m', 'initial'))
  // Keep the production URL parser while routing upload-pack and receive-pack to a local fixture.
  const transport = path.join(temp, 'transport')
  await writeFile(transport, [
    '#!/bin/sh',
    'case "$*" in',
    '  *git-upload-pack*) exec git-upload-pack ../remote.git ;;',
    '  *git-receive-pack*) exec git-receive-pack ../remote.git ;;',
    '  *) exit 1 ;;',
    'esac',
    '',
  ].join('\n'), { mode: 0o700 })
  git(directory, 'config', 'core.sshCommand', '../transport')
  git(directory, 'remote', 'add', 'origin', 'git@github.com:example/notes.git')
  const github = await githubNotes(directory)
  assert.equal(github.repository, 'example/notes')
  assert.equal(publicationRequest('保存到 Example/Notes', github.repository).kind, 'note')
  assert.equal(publicationRequest('保存到 other/notes', github.repository), undefined)
  const id = 'a'.repeat(32)
  const file = path.join(temp, 'draft.md')
  const original = '---\ncontent_id: "' + id + '"\n---\n\n# First draft\n'
  await writeFile(file, original)
  const relative = 'inbox/讨论.md'
  const urls = await Promise.all([relative, 'feeds/auto.md'].map(name => github.publish(file, name, id)))
  assert.ok(urls[0].endsWith(encodeURIComponent('讨论.md')))
  assert.equal(remote('rev-list', '--count', 'main'), '3')
  assert.equal(await github.publish(file, 'feeds/认知/auto.md', id), urls[1])
  assert.equal(remote('rev-list', '--count', 'main'), '3')
  await assert.rejects(github.publish(file, 'feeds/../bad.md', id), { code: 'INVALID_NOTE_PATH' })
  const nested = 'feeds/论文/monthly.md'
  const link = await github.publish(file, nested, id)
  assert.ok(link.endsWith('feeds/' + encodeURIComponent('论文') + '/monthly.md'))
  assert.equal(remote('show', 'main:' + nested), original.trimEnd())
  const base = remote('rev-parse', 'main')
  remote('read-tree', base)
  await writeFile(file, original + 'phone annotation')
  remote('update-index', '--add', '--cacheinfo', '100644', remote('hash-object', '-w', file), relative)
  const edit = remote('commit-tree', remote('write-tree'), '-p', base, '-m', 'phone edit')
  remote('update-ref', 'refs/heads/main', edit, base)
  await writeFile(file, original)
  await github.publish(file, relative, id)
  await assert.rejects(github.publish(file, relative, 'b'.repeat(32)), { code: 'NOTE_CONFLICT' })
  assert.equal(remote('rev-parse', 'main'), edit)
  assert.equal(remote('show', 'main:' + relative), original + 'phone annotation')
})
