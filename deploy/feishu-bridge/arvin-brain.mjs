/** ArvinBrain publishes scheduled results. An ordinary conversation never enters this queue. */
import { createHash, randomUUID } from 'node:crypto'
import { mkdir, readFile, readdir, rename, writeFile } from 'node:fs/promises'
import path from 'node:path'

const DAY = 86400000
const channels = {
  news: { title: '科技早报' },
  blog: { title: '一手博客', doc: true },
  cognition: { title: '每日认知', doc: true, category: 'blog', topic: 'other', channel: 'other' },
  course: { title: '深入学习', doc: true },
  papers: { title: '论文周报', category: 'paper', topic: 'storage', channel: 'conference' },
  github: { title: 'GitHub 热点', category: 'tool', topic: 'other', channel: 'github' },
}

function stableId(value) {
  return createHash('sha256').update(value).digest('hex').slice(0, 32)
}

function requestUuid(value) {
  const hex = stableId(value)
  return [hex.slice(0, 8), hex.slice(8, 12), '4' + hex.slice(13, 16), 'a' + hex.slice(17, 20), hex.slice(20)].join('-')
}

async function writeAtomic(filename, data) {
  const temp = filename + '.' + randomUUID() + '.tmp'
  await writeFile(temp, data, { mode: 0o600, flag: 'wx' })
  await rename(temp, filename)
}

function checked(res) {
  if (res?.code) {
    const error = new Error('Feishu API rejected the request')
    error.apiCode = res.code
    throw error
  }
  if (!res) throw new Error('No Feishu response')
  return res.data
}

function errorCode(error) {
  return error.response?.data?.code ?? error.apiCode ?? error.code ?? 'unconfirmed'
}

/** A scheduled input can precede persistence of its receipt. Older inputs have only an ID. */
export function matchDelivery(tasks, routes, sessionId, input) {
  if (input.source?.kind !== 'schedule') return
  const line = input.content?.[0]?.text?.match(/^reminders_json: (.+)$/m)
  if (line) {
    try {
      const entries = JSON.parse(line[1])
      const routed = entries.filter(item => Object.hasOwn(routes, item.schedule_id))
      if (!routed.length) return
      if (entries.length !== 1) return { ambiguous: true }
      const { schedule_id: taskId, occurrence_at: scheduledAt } = routed[0]
      if (Number.isFinite(Date.parse(scheduledAt))) return { kind: routes[taskId], taskId, scheduledAt }
    } catch (error) {
      console.error('ArvinBrain unreadable batch, checking receipt', error.name)
    }
  }
  if (!input.id) return
  for (const task of tasks) {
    const kind = routes[task.record.id]
    if (!Object.hasOwn(channels, kind)) continue
    const receipts = [task.lastDelivery, ...(task.deliveryHistory?.records ?? [])]
    const receipt = receipts.find(r => r?.messageId === input.id && (r.targetSessionId ?? task.target?.sessionId) === sessionId)
    if (receipt) return { kind, taskId: task.record.id, scheduledAt: receipt.scheduledAt }
  }
}

function headline(markdown, fallback) {
  const heading = /^#\s+(.+)$/m.exec(markdown)?.[1] ?? /^\*\*([^*\n]+)\*\*\s*$/m.exec(markdown)?.[1]
  return heading?.replace(/\*+/g, '').trim().slice(0, 92) || fallback
}

function cleanMarkdown(input) {
  // Agent archives sometimes append a local path. Neither remote readers nor Feishu can open it.
  return input.replace(/\r\n?/g, '\n')
    .replace(/^.*(?:\/home\/|\/Users\/|~\/|file:\/\/).*$/gm, '')
    .replace(/^\s*<!--\s*feishu-card\s*.*?-->\s*/s, '')
    .replace(/\n{4,}/g, '\n\n').trim()
}

function noteMarkdown(job) {
  const spec = channels[job.kind]
  const markdown = job.markdown
  const source = markdown.match(/https?:\/\/[^\s)>\]]+/)?.[0]
  if (!source) throw new Error('A reading note needs a public source')
  if (/(?:\b(?:oc_|ou_|cli_)[\da-z]{12,}|\.corp\.|https?:\/\/(?:localhost|127\.|10\.|192\.168\.|172\.(?:1[6-9]|2\d|3[01])\.)|(?:token|api[_-]?key|password|secret)\s*[=:]\s*\S{5})/i.test(markdown)) {
    throw new Error('Review private references before exporting')
  }
  const excerpt = markdown.replace(/^## [^\n]*(?:昨日|上期)[^\n]*\n[\s\S]*?(?=^## |(?![\s\S]))/m, '')
  const summary = excerpt.split('\n').map(l => l.replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
    .replace(/^[>\s-]+/, '').replace(/[*`]/g, '').trim()).find(l => !l.startsWith('#') && !l.includes(job.title) && l.length >= 20)
  const fields = {
    title: job.title, type: 'feed', date: job.date, topic: spec.topic, category: spec.category,
    channel: spec.channel, has_cover: false, verdict: 'later', score: 8, source,
    summary: (summary || job.title).slice(0, 110), ai: true, review_status: 'pending',
    content_id: job.id, stream: job.kind, question: '', cssclasses: ['arvin-reading'],
  }
  const frontmatter = Object.entries(fields).map(([key, value]) =>
    key + ': ' + (key === 'date' ? value : JSON.stringify(value))).join('\n')
  const article = markdown.replace(/^#\s+[^\n]+\n+/, '')
    .replace(/!\[([^\]]*)\]\((https?:\/\/[^)]+)\)/g, '[$1]($2)')
    .replace(/!\[\[/g, '[[').replace(/\]\((?:obsidian|javascript|file|data):[^)]*\)/gi, ']')
    .replace(/^```(?:dataviewjs|dataview|base|query|tasks)\b/gmi, '```text')
  return `---\n${frontmatter}\n---\n\n# ${job.title}\n\n${spec.title} · ${job.date} · [原始来源](${source})\n\n${article}\n`
}

function card(title, body, template = 'blue') {
  return {
    config: { wide_screen_mode: true },
    header: { title: { tag: 'plain_text', content: title }, template },
    elements: [{ tag: 'markdown', content: body }],
  }
}

// Long legacy prompts may include 20+ stories and several tracking URLs per item.
// Take one sourced item per section before filling spare room with further items.
function compactNews(markdown) {
  const sections = markdown.split(/^##\s+/m).map(section => {
    const [heading, ...lines] = section.trim().split('\n')
    const entries = lines.join('\n').split(/\n\s*\n|\n(?=\d+\. |[-*] )/).flatMap(item => {
      const link = item.match(/\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)/)
      if (!link) return []
      const title = item.match(/\*\*([^*\n]+)\*\*/)?.[1] || link[1]
      const text = item.replace(/\[[^\]]*\]\([^)]+\)/g, '').replace(/\*\*[^*\n]+\*\*/, '')
        .replace(/^[\d.、\s–—:：-]+/, '').split(/[\n📍🔗]/u)[0].trim()
      const sentence = text.match(/^.{8,78}?[。！？]/u)?.[0] ?? ''
      return [{ url: link[2], line: `**${title.slice(0, 58)}**　${sentence}[原文](${link[2]})` }]
    })
    return { heading: heading.replace(/^([一二三四五六七八九十]+、|#+\s*)|\s*Top\s*\d+/gi, '').trim(), entries }
  })
  const selected = new Set()
  const result = []
  let room = 2200
  for (let i = 0; i < 7; i++) {
    for (const section of sections) {
      const item = section.entries[i]
      if (!item || selected.has(item.url) || selected.size === 7) continue
      const line = `**${section.heading.slice(0, 12)}** · ${item.line}`
      if (line.length + 2 > room) continue
      result.push(line)
      room -= line.length + 2
      selected.add(item.url)
    }
  }
  return result.join('\n\n')
}

/** Keep whole sections and links together on a phone. Only oversize sections need a continuation. */
export function newsCards(text, date) {
  if (text.length > 2300) {
    const condensed = compactNews(text)
    if (condensed) return [card(`科技早报 · ${date} · 精选`, condensed, 'turquoise')]
  }
  const body = text.replace(/^#\s+[^\n]+\n+/,'').replace(/^---\s*$/gm, '')
    .replace(/^#{2,4}\s+(.+)$/gm,'**$1**').replace(/\n{3,}/g, '\n\n').trim()
  const chunks = []
  let current = ''
  const flush = () => {
    if (current) chunks.push(current)
    current = ''
  }
  for (const section of body.split(/\n\n(?=\*\*[^*\n]+\*\*\s*\n)/)) {
    if (current.length + section.length + 2 > 2300) flush()
    for (const paragraph of section.split(/\n\n+/)) {
      if (current.length + paragraph.length + 2 > 2300) flush()
      if (paragraph.length > 3000) {
        for (const line of paragraph.split('\n')) {
          if (current.length + line.length + 1 > 2800) flush()
          if (line.length > 3000) throw new Error('News item exceeds one card')
          current += (current ? '\n' : '') + line
        }
      } else current += (current ? '\n\n' : '') + paragraph
    }
  }
  flush()
  return chunks.map((chunk, index) => {
    const page = chunks.length > 1 ? ` · ${index + 1}/${chunks.length}` : ''
    return card(`科技早报 · ${date}${page}`, chunk, 'turquoise')
  })
}

// Feishu requires a tree to stay in one descendant request. Conversion IDs are local to the response.
export function documentBatches({ first_level_block_ids: roots, blocks }) {
  if (!roots?.length || !blocks?.length) throw new Error('Markdown conversion returned no document blocks')
  const byId = new Map(blocks.map(b => [b.block_id, b]))
  const batches = []
  const visited = new Set()
  function append(id, tree) {
    if (!byId.has(id) || visited.has(id)) throw new Error('Invalid document tree')
    visited.add(id)
    const block = { ...byId.get(id) }
    delete block.parent_id
    delete block.revision_id
    if (block.table?.property) {
      block.table = structuredClone(block.table)
      delete block.table.property.merge_info
    }
    tree.push(block)
    for (const child of block.children ?? []) append(child, tree)
  }
  for (const root of roots) {
    const tree = []
    append(root, tree)
    if (tree.length > 1000) throw new Error('A document section exceeds 1000 blocks')
    let batch = batches.at(-1)
    if (!batch || batch.descendants.length + tree.length > 1000 || batch.children_id.length >= 50) {
      batch = { children_id: [], descendants: [], index: -1 }
      batches.push(batch)
    }
    batch.children_id.push(root)
    batch.descendants.push(...tree)
  }
  return batches
}

// Some tenants grant Docx editing without the separate Markdown conversion permission.
function nativeBlocks(markdown) {
  const blocks = []
  let code = false
  for (const line of markdown.split('\n')) {
    if (/^\s*(```|~~~)/.test(line)) { code = !code; continue }
    if (!line.trim()) continue
    const heading = !code && /^(#{1,6})\s+/.exec(line)
    const level = heading ? heading[1].length : 0
    const type = level ? 'heading' + level : 'text'
    const value = level ? line.slice(heading[0].length) : line
    const elements = []
    const add = (content, style = {}) => {
      if (content) elements.push({ text_run: { content, text_element_style: style } })
    }
    let offset = 0
    if (!code) {
      for (const match of value.matchAll(/\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)|\*\*([^*]+)\*\*|`([^`]+)`/g)) {
        add(value.slice(offset, match.index))
        if (match[1]) add(match[1], { link: { url: encodeURI(match[2]) } })
        else if (match[3]) add(match[3], { bold: true })
        else add(match[4], { inline_code: true })
        offset = match.index + match[0].length
      }
    }
    add(value.slice(offset), code ? { inline_code: true } : {})
    blocks.push({ block_id: 'line' + blocks.length, block_type: level + 2, [type]: { elements } })
  }
  return { blocks, first_level_block_ids: blocks.map(block => block.block_id) }
}

async function publishDocument(client, job, save) {
  const { document, documentBlockDescendant } = client.docx
  if (!job.written) {
    let converted
    if (!job.native) {
      try {
        converted = checked(await document.convert({ data: { content_type: 'markdown', content: job.markdown } }))
      } catch (error) {
        if (errorCode(error) !== 99991672 || job.batches) throw error
        job.native = true
      }
    }
    if (job.native) converted = nativeBlocks(job.markdown)
    const batches = documentBatches(converted)
    if (!job.documentId) {
      // create has no idempotency token. Never blindly recreate a document after a lost receipt.
      if (job.creating) throw new Error('Document creation needs reconciliation')
      job.creating = true
      await save()
      try {
        const res = checked(await document.create({ data: { title: job.title } }))
        if (!res?.document?.document_id) throw new Error('Document creation returned no ID')
        job.documentId = res.document.document_id
        job.createdAt = Date.now()
        job.creating = false
        await save()
      } catch (error) {
        if (error.apiCode || error.response?.data?.code || error.code === 'ECONNREFUSED') job.creating = false
        throw error
      }
    }
    for (let index = job.batches ?? 0; index < batches.length; index++) {
      checked(await documentBlockDescendant.create({
        path: { document_id: job.documentId, block_id: job.documentId },
        params: { document_revision_id: -1, client_token: requestUuid(job.id + '/block/' + index) },
        data: batches[index],
      }))
      job.batches = index + 1
      await save()
    }
    job.written = true
    await save()
  }
  if (!job.shared) {
    const access = { path: { token: job.documentId }, params: { type: 'docx', need_notification: false } }
    const group = job.chatId.startsWith('oc_') && job.isGroup
    const member = group ? { member_type: 'openchat', member_id: job.chatId, type: 'chat' }
      : { member_type: 'openid', member_id: job.owner, type: 'user' }
    if (!member.member_id) throw new Error('Cannot determine the Feishu recipient')
    checked(await client.drive.permissionMember.create({ ...access, data: { ...member, perm: 'view' } }))
    job.shared = true
    await save()
  }
}

/** Delivery checkpoints are private to one bot. A retry continues at the first unfinished destination. */
export class ArvinBrain {
  constructor({ dir, routes, client, send, timeZone, account }) {
    this.dir = dir
    this.routes = routes
    this.client = client
    this.send = send
    this.timeZone = timeZone
    this.account = stableId(account)
    this.active = new Map()
    for (const kind of Object.values(routes)) {
      if (!Object.hasOwn(channels, kind)) throw new Error('Unsupported ArvinBrain route')
    }
  }

  async start() {
    for (const folder of ['jobs', 'notes']) {
      await mkdir(path.join(this.dir, folder), { recursive: true, mode: 0o700 })
    }
  }

  publish(delivery, session, markdown) {
    const { taskId, kind, scheduledAt } = delivery
    if (!Object.hasOwn(channels, kind) || this.routes[taskId] !== kind) throw new Error('Unknown schedule')
    const id = stableId([this.account, taskId, scheduledAt].join('/'))
    const date = new Intl.DateTimeFormat('sv-SE', { timeZone: this.timeZone }).format(new Date(scheduledAt))
    const content = cleanMarkdown(markdown)
    if (!content) throw new Error('Empty scheduled output')
    const title = headline(content, channels[kind].title + ' · ' + date)
    const job = {
      id, kind, date, title, markdown: content, account: this.account, taskId, scheduledAt,
      chatId: session.chatId ?? session.controlChatId, owner: session.ownerOpenId, isGroup: session.chatType === 'group',
    }
    return this.run(id, job)
  }

  run(id, initial) {
    if (!this.active.has(id)) {
      const task = this.processJob(id, initial).finally(() => this.active.delete(id))
      this.active.set(id, task)
    }
    return this.active.get(id)
  }

  async processJob(id, initial) {
    const file = path.join(this.dir, 'jobs', id + '.json')
    let job
    const save = () => writeAtomic(file, JSON.stringify(job))
    try {
      job = JSON.parse(await readFile(file, 'utf8'))
    } catch (error) {
      if (error.code !== 'ENOENT' || !initial) throw error
      job = initial
      await save()
    }
    if (job.account !== this.account || job.id !== id ||
        stableId([this.account, job.taskId, job.scheduledAt].join('/')) !== id) {
      throw new Error('Unexpected publication identity')
    }
    const spec = channels[job.kind]
    if (!spec || job.deleted) return
    const now = Date.now()
    if (spec.doc && job.documentId && Number.isFinite(job.createdAt) && now >= job.createdAt + 90 * DAY) {
      // Never enumerate Drive. The only eligible tokens came from this account's create response.
      checked(await this.client.drive.file.delete({
        path: { file_token: job.documentId }, params: { type: 'docx', async: false },
      }))
      job.deleted = true
      delete job.markdown
      await save()
      return
    }
    if (job.done || now < job.retryAt || this.routes[job.taskId] !== job.kind) return
    const notify = (message, key) =>
      this.send(job.chatId, message, requestUuid(job.id + '/notice/' + key))
    try {
      if (spec.category && !job.archived) {
        const name = `${job.date}-${job.kind}-${job.id.slice(0, 10)}.md`
        try {
          await writeAtomic(path.join(this.dir, 'notes', name), noteMarkdown(job))
          job.archived = true
          await save()
        } catch (error) {
          if (!spec.doc || job.notified) throw error
          console.error('ArvinBrain note pending', job.id, errorCode(error))
        }
      }
      if (spec.doc && !job.notified) {
        await publishDocument(this.client, job, save)
        const url = 'https://www.feishu.cn/docx/' + job.documentId
        const label = spec.title + ' · ' + job.date
        const message = card(label, '**' + job.title + '**')
        message.elements.push({ tag: 'action', actions: [{
          tag: 'button', text: { tag: 'plain_text', content: '阅读全文' }, type: 'primary', url,
        }] })
        message.elements.push({ tag: 'note', elements: [{ tag: 'plain_text', content: '文档保留 90 天，可在本群继续提问。' }] })
        await notify(message, 'document')
        job.notified = true
        await save()
      } else if (job.kind === 'news') {
        const cards = newsCards(job.markdown, job.date)
        for (let i = job.sent ?? 0; i < cards.length; i++) {
          await notify(cards[i], i)
          job.sent = i + 1
          await save()
        }
      }
      if (spec.category && !job.archived) throw new Error('Pending note')
      job.done = true
      delete job.markdown
      delete job.retryAt
      delete job.lastError
      await save()
    } catch (error) {
      job.lastError = errorCode(error)
      job.retryAt = Date.now() + (job.lastError === 99991672 ? 3600000 : 300000)
      await save()
      console.error('ArvinBrain pending', job.kind, job.id, job.lastError)
      if (spec.doc && !job.warned && !job.shared) {
        const reason = job.lastError === 99991672 ? '应用缺少飞书文档权限' : '文档暂时无法发布'
        await notify(card(spec.title + ' · ' + job.date, reason + '，内容已保留。', 'orange'), 'pending')
        job.warned = true
        await save()
      }
    }
  }

  async sweep() {
    for (const name of await readdir(path.join(this.dir, 'jobs'))) {
      if (!/^[a-f0-9]{32}\.json$/.test(name)) continue
      try {
        await this.run(name.slice(0, -5))
      } catch (error) {
        console.error('ArvinBrain retry or cleanup failed', name, errorCode(error))
      }
    }
  }
}
