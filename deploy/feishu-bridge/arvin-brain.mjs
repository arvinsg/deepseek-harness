/** ArvinBrain publishes scheduled results and explicit requests from the original chat. */
import { createHash, randomUUID } from 'node:crypto'
import { mkdir, readFile, readdir, rename, writeFile } from 'node:fs/promises'
import path from 'node:path'

const DAY = 86400000
const inbox = { title: '知识笔记', category: 'blog', topic: 'other', channel: 'other' }
const channels = {
  news: { title: '科技早报' },
  blog: { title: '一手博客', doc: true },
  cognition: { title: '每日认知', folder: '认知', doc: true, category: 'blog', topic: 'other', channel: 'other' },
  course: { title: '深入学习', doc: true },
  papers: { title: '论文月报', folder: '论文', category: 'paper', topic: 'storage', channel: 'conference' },
  github: { title: 'GitHub 周报', folder: 'GitHub', category: 'tool', topic: 'other', channel: 'github' },
  doc: { title: '飞书文档', doc: true },
  note: inbox,
  both: { ...inbox, doc: true },
}

const customKinds = new Set(['doc', 'note', 'both'])

const saveAction = /整理|梳理|生成|创建|写[入到成一]|保存|存[入到为进]|放[入到]|归档|收藏|收录|记[到录入]|发布|新建|输出|推送|推到|同步|发送|发到|转成|做[成一]|导出|沉淀|上传/
const noteTarget = /obsidian|知识库|笔记库|(?:markdown|md|github)(?:笔记)?仓库/
const writeNote = /(?:整理|梳理|保存|写|做|存|归档|收录|收藏|生成|记录|记|推送|发布|发送|放)(?:成|为|到|入|进)?(?:一[份篇条个])?(?:我的|个人|学习|知识|技术|阅读|markdown|md)?笔记/
const writeGithub = /(?:保存|推送|同步|发布|上传|存|推)(?:到|至|入)(?:我的)?github/
const negative = /不要|不用|别发|别存|别推|别写|别整理|无需|不想|禁止|暂不|不需要|不发|不存|不能|不推|不写|取消/
const discussion = /(?:怎么|如何)(?:保存|推送|整理)|能否支持|是否支持|示例|比如|例如|假如|假设|举例|仅讨论|只讨论|只分析|先分析一下|帮我实现|有没有|还是|或者|飞书文档或|能不能实现|是否可以|可以实现|实现.*功能|支持吗|的例子|请解释|先不要|不要真的/
const recurrence = /^(?:帮我|请|以后|从.+?起)?(?:每天|每日|每周|每月|定期|每隔)|(?:创建|新建|添加|设定|安排|设置).*定时任务/

function instructionOf(input) {
  const [request] = input.split(/\n\s*(?:原文|引用|以下内容|附录)[：:]/)
  const text = request.replace(/^\s*>.*$/gm, '')
    .replace(/~~~[\s\S]*?~~~|\x60{3}[\s\S]*?\x60{3}|\x60[^\x60\n]*\x60|“[^”]*”|「[^」]*」|"[^"\n]*"|https?:\/\/[^\s，。；]+/g, '')
  const lines = text.trim().split('\n').filter(Boolean)
  const edges = lines.length > 1 ? [lines[0], lines.at(-1)] : lines
  return edges.join('，').toLowerCase().replace(/\s+/g, '').replace(/(?:以下|如下|原文|内容)[：:].*$/, '')
}

/** Explicit commands override the normal language rules. Only inspect the original sender's text. */
export function publicationRequest(input, repository) {
  const command = /^\/(doc|note|both)(?:\s+|$)/i.exec(input)
  if (command) return { kind: command[1].toLowerCase(), text: input.slice(command[0].length).trim() }
  if (input.startsWith('/')) return
  const instruction = instructionOf(input)
  if (discussion.test(instruction) || /(?:先别|暂不|不要)(?:发|推送|发布|保存)(?:[，。！,]|$)/.test(instruction)) return
  if (/[?？]|(?:吗|么|呢)(?:[，。]|$)/.test(instruction) && !/(?:帮我|请你|麻烦你)/.test(instruction)) return
  const destinations = new Set()
  for (const clause of instruction.split(/[。，,；;！!？?]/)) {
    if (negative.test(clause)) continue
    const action = saveAction.exec(clause)
    if (!action) continue
    const target = clause.slice(action.index).split(/[：:]/)[0]
    if (/飞书(?:云)?文档|feishudoc/.test(target)) destinations.add('doc')
    const namedRepo = repository && target.endsWith(repository.toLowerCase())
    if (namedRepo || noteTarget.test(target) || writeGithub.test(target) || writeNote.test(target)) destinations.add('note')
  }
  if (!destinations.size) return
  const kind = destinations.size === 2 ? 'both' : [...destinations][0]
  return { kind, text: input, schedule: recurrence.test(instruction) }
}

/** The bridge owns all writes. Ask the existing session for a complete article or a clarification. */
export function publicationPrompt(request) {
  if (request.schedule) {
    return request.text + '\n\n创建定时任务时，请把标记 [ArvinBrain:' + request.kind + '] 放在任务 prompt 第一行，要求每次只输出以 # 标题 开头的完整 Markdown 正文，由桥接服务负责发布。现在只答复排期结果。'
  }
  return [
    '这是一次整理请求。桥接服务负责发布，请勿调用写文件、Git、飞书或定时任务工具来发布，也不要输出交付回执。',
    '基于当前会话和用户要求写一篇独立的 Markdown 成稿。第一行用 # 标题，接着是简短摘要和分节正文。有可靠来源时保留原始链接，区分事实和推断。不要用代码围栏包住全文。',
    '如果意图只是提问、缺少上下文或无法完成，请用普通文本澄清，不加一级标题。',
    '用户要求：' + (request.text || '请整理刚才的讨论。'),
  ].join('\n')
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
  const marked = new Map()
  for (const task of tasks) {
    if (task.target?.sessionId !== sessionId) continue
    const marker = /^\[ArvinBrain:(doc|note|both)\](?:\s|$)/.exec(task.record.prompt)
    if (marker) marked.set(task.record.id, marker[1])
  }
  function destination(taskId, scheduledAt) {
    if (Object.hasOwn(routes, taskId)) return { kind: routes[taskId], taskId, scheduledAt }
    if (marked.has(taskId)) return { kind: marked.get(taskId), taskId, scheduledAt, fromPrompt: true }
  }
  const line = input.content?.[0]?.text?.match(/^reminders_json: (.+)$/m)
  if (line) {
    try {
      const entries = JSON.parse(line[1])
      const routed = entries.filter(item => destination(item.schedule_id, item.occurrence_at))
      if (!routed.length) return
      if (entries.length !== 1) return { ambiguous: true }
      const { schedule_id: taskId, occurrence_at: scheduledAt } = routed[0]
      if (Number.isFinite(Date.parse(scheduledAt))) return destination(taskId, scheduledAt)
    } catch (error) {
      console.error('ArvinBrain unreadable batch, checking receipt', error.name)
    }
  }
  if (!input.id) return
  for (const task of tasks) {
    if (!destination(task.record.id)) continue
    const receipts = [task.lastDelivery, ...(task.deliveryHistory?.records ?? [])]
    const receipt = receipts.find(r => r?.messageId === input.id && (r.targetSessionId ?? task.target?.sessionId) === sessionId)
    if (receipt) return destination(task.record.id, receipt.scheduledAt)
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

function privateReferences(markdown) {
  return /(?:\b(?:oc_|ou_|cli_)[\da-z]{12,}|\.corp\.|https?:\/\/(?:localhost|127\.|10\.|192\.168\.|172\.(?:1[6-9]|2\d|3[01])\.)|(?:token|api[_-]?key|password|secret)\s*[=:]\s*\S{5})/i.test(markdown) ||
    /-----BEGIN [A-Z ]*PRIVATE KEY-----|\b(?:gh[pousr]_|github_pat_|sk-)[\w-]{16,}/.test(markdown)
}

function excerptOf(markdown, title) {
  const excerpt = markdown.replace(/^## [^\n]*(?:昨日|上期)[^\n]*\n[\s\S]*?(?=^## |(?![\s\S]))/m, '')
  const summary = excerpt.split('\n').map(l => l.replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
    .replace(/^[>\s-]+/, '').replace(/[*\x60]/g, '').trim()).find(l => !/^(#|\||https?:|~~~)/.test(l) && !l.includes(title) && l.length >= 12)
  if (!summary) return ''
  const first = summary.match(/^.{12,106}?[。！？]/u)?.[0] ?? summary
  return first.length > 110 ? first.slice(0, 109) + '…' : first
}

function noteMarkdown(job) {
  const spec = channels[job.kind]
  const markdown = job.markdown
  const source = markdown.match(/https?:\/\/[^\s)>\]，。；]+/)?.[0]
  const custom = customKinds.has(job.kind)
  if (!source && !custom) throw new Error('A reading note needs a public source')
  if (privateReferences(markdown)) throw new Error('Review private references before exporting')
  const summary = excerptOf(markdown, job.title)
  const fields = {
    title: job.title, type: 'feed', date: job.date, topic: spec.topic, category: spec.category,
    channel: spec.channel, has_cover: false, verdict: 'later', score: 8,
    source: source ?? 'arvin-brain/jobs/' + job.id + '.json',
    summary: (summary || job.title).slice(0, 110), ai: true, review_status: 'pending',
    content_id: job.id, stream: custom ? 'manual' : job.kind, question: '', cssclasses: ['arvin-reading'],
  }
  const frontmatter = Object.entries(fields).map(([key, value]) =>
    key + ': ' + (key === 'date' ? value : JSON.stringify(value))).join('\n')
  const article = markdown.replace(/^#\s+[^\n]+\n+/, '')
    .replace(/!\[([^\]]*)\]\((https?:\/\/[^)]+)\)/g, '[$1]($2)')
    .replace(/!\[\[/g, '[[').replace(/\]\((?:obsidian|javascript|file|data):[^)]*\)/gi, ']')
    .replace(/^```(?:dataviewjs|dataview|base|query|tasks)\b/gmi, '```text')
  const origin = source ? '[原始来源](' + source + ')' : '飞书会话整理'
  return `---\n${frontmatter}\n---\n\n# ${job.title}\n\n[[inbox/00 学习首页|返回首页]] · ${job.date} · ${origin}\n\n${article}\n`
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
      return [{ url: link[2], line: `**${title.slice(0, 58)}**\n${sentence}[原文](${link[2]})` }]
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
      const line = section.heading ? section.heading.slice(0, 12) + ' · ' + item.line : item.line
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
    .replace(/^#{2,6}[ \t]+(.+)$/gm, (_, heading) => '**' + heading.replace(/\*\*/g, '') + '**').replace(/\n{3,}/g, '\n\n').trim()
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

function publicationId(account, delivery) {
  const parts = [account, delivery.taskId]
  if (!delivery.manual) parts.push(delivery.scheduledAt)
  return stableId(parts.join('/'))
}

function notePath(job) {
  const suffix = job.id.slice(0, 10) + '.md'
  if (!customKinds.has(job.kind)) {
    const filename = job.date + '-' + job.kind + '-' + suffix
    return path.posix.join('feeds', channels[job.kind].folder, filename)
  }
  const slug = Array.from(job.title.replace(/[^\p{L}\p{N}_-]+/gu, '-')).slice(0, 42).join('').replace(/^-+|-+$/g, '')
  return 'inbox/' + job.date + '-' + (slug || 'note') + '-' + suffix
}

function publicationCard(job, pending = false) {
  const spec = channels[job.kind]
  const label = pending ? '待完成' : spec.title
  const summary = excerptOf(job.markdown ?? '', job.title)
  const body = ['**' + job.title.replace(/\*/g, '') + '**', summary].filter(Boolean)
  const actions = []
  if (job.shared && !job.deleted) {
    actions.push({ tag: 'button', text: { tag: 'plain_text', content: '阅读全文' }, type: 'primary',
      url: 'https://www.feishu.cn/docx/' + job.documentId })
  }
  if (job.githubUrl && customKinds.has(job.kind)) {
    actions.push({ tag: 'button', text: { tag: 'plain_text', content: '打开笔记' },
      type: actions.length ? 'default' : 'primary', url: job.githubUrl })
  }
  const status = []
  if (job.shared && !job.deleted) status.push('飞书文档保留 90 天')
  if (job.githubUrl) status.push('已存入 GitHub')
  if (pending) {
    if (spec.doc && !job.shared) status.push('飞书文档待发布')
    if (spec.category && !job.githubUrl) status.push('笔记待保存')
    status.push(job.creating ? '创建结果待核对' : '后台将重试')
  }
  const message = card(label + ' · ' + job.date, body.join('\n\n'), pending ? 'orange' : 'blue')
  if (actions.length) message.elements.push({ tag: 'action', actions })
  if (status.length) message.elements.push({ tag: 'note', elements: [{ tag: 'plain_text', content: status.join(' · ') }] })
  return message
}

/** Delivery checkpoints are private to one bot. A retry continues at the first unfinished destination. */
export class ArvinBrain {
  constructor({ dir, routes, client, send, timeZone, account, github }) {
    this.github = github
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
    const { taskId, kind, scheduledAt, fromPrompt } = delivery
    const marked = fromPrompt && customKinds.has(kind)
    if (!Object.hasOwn(channels, kind) || (!marked && this.routes[taskId] !== kind)) {
      throw new Error('Unknown schedule')
    }
    return this.submit({ taskId, kind, scheduledAt, fromPrompt: marked }, session, markdown)
  }

  /** Bind a request to the actual sender and chat, including private chats controlling a group session. */
  publishMessage(kind, message, sender, markdown) {
    if (!customKinds.has(kind) || !message.message_id || !message.chat_id || !sender) {
      throw new Error('无法确认发布目标，请重新发送。')
    }
    const instant = Number(message.create_time) || Date.now()
    const taskId = 'message/' + message.message_id
    const session = { chatId: message.chat_id, ownerOpenId: sender, chatType: message.chat_type }
    return this.submit({ taskId, kind, scheduledAt: new Date(instant).toISOString(), manual: true }, session, markdown)
  }

  submit(delivery, session, markdown) {
    const { kind, scheduledAt, manual } = delivery
    const id = publicationId(this.account, delivery)
    const date = new Intl.DateTimeFormat('sv-SE', { timeZone: this.timeZone }).format(new Date(scheduledAt))
    const content = cleanMarkdown(markdown)
    if (!content) throw new Error('正文为空，请补充要整理的内容。')
    if (customKinds.has(kind) && privateReferences(content)) throw new Error('正文包含私密标识或凭据，请脱敏后再保存。')
    if (manual && channels[kind].category && !this.github) throw new Error('当前机器人尚未配置笔记仓库。')
    const title = headline(content, channels[kind].title + ' · ' + date)
    const job = {
      ...delivery, id, date, title, markdown: content, account: this.account,
      requirePush: Boolean(channels[kind].category && this.github),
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
        publicationId(this.account, job) !== id) {
      throw new Error('Unexpected publication identity')
    }
    const spec = channels[job.kind]
    if (!spec) return
    const now = Date.now()
    const pendingPush = spec.category && job.archived && !job.githubUrl && this.github
    if (spec.doc && job.documentId && !job.deleted && Number.isFinite(job.createdAt) && now >= job.createdAt + 90 * DAY) {
      checked(await this.client.drive.file.delete({
        path: { file_token: job.documentId }, params: { type: 'docx', async: false },
      }))
      job.deleted = true
      job.notified = true
      if (!spec.category || job.archived) delete job.markdown
      await save()
    }
    if (now < job.retryAt || (job.done && !pendingPush)) return
    if (!job.manual && !job.fromPrompt && this.routes[job.taskId] !== job.kind) return
    const notify = (message, key) =>
      this.send(job.chatId, message, requestUuid(job.id + '/notice/' + key))
    let sendingReceipt = false
    try {
      let noteError
      if (spec.category) {
        try {
          const relative = notePath(job)
          const file = path.join(this.dir, 'notes', path.basename(relative))
          if (!job.archived) {
            await writeAtomic(file, noteMarkdown(job))
            job.archived = true
            await save()
          }
          if (job.requirePush && !this.github && !job.githubUrl) throw new Error('Notes publisher unavailable')
          if (this.github && !job.githubUrl) {
            job.githubUrl = await this.github.publish(file, relative, job.id)
            await save()
          }
        } catch (error) {
          noteError = error
        }
      }
      if (spec.doc && !job.deleted && !job.shared) {
        await publishDocument(this.client, job, save)
      }
      if (job.kind === 'news') {
        const cards = newsCards(job.markdown, job.date)
        for (let i = job.sent ?? 0; i < cards.length; i++) {
          await notify(cards[i], i)
          job.sent = i + 1
          await save()
        }
      }
      if (noteError) throw noteError
      if (!job.notified && (spec.doc || job.manual)) {
        sendingReceipt = true
        await notify(publicationCard(job), 'document')
        job.notified = true
        await save()
      }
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
      if (!sendingReceipt && !job.warned && !job.notified && (spec.doc || job.manual)) {
        await notify(publicationCard(job, true), 'pending')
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
