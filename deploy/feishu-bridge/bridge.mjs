#!/usr/bin/env node
/**
 * Feishu <-> DeepSeek Harness bridge.
 *
 * - Connects to Feishu over the official SDK's long-connection WebSocket.
 * - Spawns one persistent `dsh --profile sdk` runtime over stdio JSON-RPC.
 * - Maps each Feishu chat to one DSH session; /new starts a fresh session.
 * - Downloads image/file messages into the workspace and passes their paths to the agent.
 *
 * Environment is loaded from .env beside this file (see .env.example).
 */

import { spawn } from 'node:child_process'
import { randomBytes, randomUUID } from 'node:crypto'
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises'
import { createReadStream, existsSync, readFileSync, readdirSync, rmSync, statSync } from 'node:fs'
import { homedir } from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import readline from 'node:readline'
import WebSocket from 'ws'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const envFile = process.env.BRIDGE_ENV_FILE || path.join(HERE, '.env')
if (existsSync(envFile)) {
  const { loadEnvFile } = await import('node:process')
  try { loadEnvFile(envFile) } catch (error) { console.error('failed to load .env:', error) }
}

const cfg = {
  appId: process.env.FEISHU_APP_ID ?? '',
  appSecret: process.env.FEISHU_APP_SECRET ?? '',
  domain: process.env.FEISHU_DOMAIN || undefined,
  proxy: process.env.FEISHU_PROXY || process.env.HTTPS_PROXY || process.env.https_proxy || '',
  allowedOpenIds: (process.env.FEISHU_ALLOWED_OPEN_IDS ?? '').split(',').map(s => s.trim()).filter(Boolean),
  allowedChatIds: (process.env.FEISHU_ALLOWED_CHAT_IDS ?? '').split(',').map(s => s.trim()).filter(Boolean),
  groupRequireMention: (process.env.FEISHU_GROUP_REQUIRE_MENTION ?? '1') !== '0',
  workspace: process.env.DSH_WORKSPACE || path.join(homedir(), 'data', 'workspace', 'agent'),
  repo: process.env.DSH_REPO || path.resolve(HERE, '../..'),
  profile: process.env.DSH_PROFILE || 'sdk',
  provider: process.env.DSH_PROVIDER || 'default',
  model: process.env.DSH_MODEL || 'default',
  permissionMode: process.env.DSH_PERMISSION_MODE || 'danger-full-access',
  timeZone: process.env.DSH_TZ || 'Asia/Shanghai',
  timeoutMs: Number(process.env.DSH_TIMEOUT_MS || 900000),
  autoApprove: (process.env.DSH_AUTO_APPROVE ?? '1') !== '0',
  stateFile: process.env.BRIDGE_STATE || path.join(HERE, 'state.json'),
  noProxy: process.env.DSH_NO_PROXY || 'localhost,127.0.0.1,::1,localaddress,localdomain.com,.internal',
  arvinuiBaseUrl: (process.env.ARVINUI_BASE_URL || '').replace(/\/+$/, ''),
  arvinuiToken: process.env.ARVINUI_TOKEN || '',
  arvinuiTimeoutMs: Number(process.env.ARVINUI_TIMEOUT_MS || 1800000),
}

const log = (...args) => console.log(new Date().toISOString(), ...args)
const sleep = ms => new Promise(r => setTimeout(r, ms))
const IS_ENTRY = Boolean(process.argv[1]) && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)

// ---------------------------------------------------------------------------
// Persistent DSH SDK runtime over stdio JSON-RPC
// ---------------------------------------------------------------------------

class DshRuntime {
  constructor(options) {
    this.options = options
    this.child = undefined
    this.nextId = 1
    this.pending = new Map() // rpc id -> {resolve, reject, timer}
    this.waiters = new Map() // sessionId -> prompt waiter
    this.commandWaiters = new Map() // commandId -> waiter
    this.commandCompletions = new Map() // commandId -> payload (arrived before mux response)
    this.seqBySession = new Map()
    this.activeSessions = new Set()
    this.lastResumeErrors = new Map()
    this.observer = undefined
    this.stderrTail = []
    this.starting = undefined
  }

  get bin() {
    return path.join(this.options.repo, 'apps/cli/lib/bin.js')
  }

  runtimeEnv() {
    const env = {
      ...process.env,
      PATH: `${path.dirname(process.execPath)}:${process.env.PATH ?? ''}`,
      DSH_PERMISSION_MODE: this.options.permissionMode,
      TZ: this.options.timeZone,
    }
    if (this.options.proxy) {
      env.HTTP_PROXY = env.http_proxy = this.options.proxy
      env.HTTPS_PROXY = env.https_proxy = this.options.proxy
      env.NO_PROXY = env.no_proxy = this.options.noProxy
    }
    return env
  }

  setObserver(observer) {
    this.observer = observer
  }

  hasWaiter(sessionId) {
    return this.waiters.has(sessionId)
  }

  async start() {
    if (this.child && this.child.exitCode === null) return
    if (this.starting) return this.starting
    this.starting = (async () => {
      if (!existsSync(this.bin)) throw new Error(`dsh CLI not built at ${this.bin}`)
      log('starting dsh runtime:', this.bin)
      this.activeSessions.clear()
      const child = spawn(process.execPath, [this.bin, '--profile', this.options.profile], {
        cwd: this.options.workspace,
        env: this.runtimeEnv(),
        stdio: ['pipe', 'pipe', 'pipe'],
      })
      this.child = child
      const rl = readline.createInterface({ input: child.stdout })
      rl.on('line', line => this.onStdoutLine(line))
      const errRl = readline.createInterface({ input: child.stderr })
      errRl.on('line', line => {
        this.stderrTail.push(line)
        if (this.stderrTail.length > 200) this.stderrTail.shift()
        if (line.trim()) console.error('[dsh]', line)
      })
      child.on('exit', (code, signal) => {
        log(`dsh runtime exited code=${code} signal=${signal}`)
        if (this.child === child) this.child = undefined
        this.activeSessions.clear()
        for (const [, p] of this.pending) {
          clearTimeout(p.timer)
          p.reject(new Error(`dsh runtime exited (code=${code}, signal=${signal})`))
        }
        this.pending.clear()
      })
      child.on('error', error => console.error('[dsh spawn error]', error))
      await this.request('initialize', {
        cwd: this.options.workspace,
        provider: this.options.provider,
        model: this.options.model,
        capabilities: { userQuestions: false },
      }, 60000)
      log('dsh runtime initialized', `provider=${this.options.provider}`, `model=${this.options.model}`, `cwd=${this.options.workspace}`)
    })()
    try { await this.starting } finally { this.starting = undefined }
  }

  sendRaw(obj) {
    if (!this.child?.stdin.writable) throw new Error('dsh runtime stdin is not writable')
    this.child.stdin.write(JSON.stringify(obj) + '\n')
  }

  request(method, params, timeoutMs = 60000) {
    const id = this.nextId++
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id)
        reject(new Error(`dsh rpc timeout: ${method}`))
      }, timeoutMs)
      this.pending.set(id, { resolve, reject, timer })
      try {
        this.sendRaw({ jsonrpc: '2.0', id, method, params })
      } catch (error) {
        clearTimeout(timer)
        this.pending.delete(id)
        reject(error)
      }
    })
  }

  onStdoutLine(line) {
    if (!line.trim()) return
    let msg
    try { msg = JSON.parse(line) } catch { console.error('[dsh stdout non-json]', line.slice(0, 300)); return }
    if (msg.id !== undefined && msg.method === undefined) {
      const pending = this.pending.get(msg.id)
      if (!pending) return
      clearTimeout(pending.timer)
      this.pending.delete(msg.id)
      if (msg.error) pending.reject(new Error(msg.error.message ?? JSON.stringify(msg.error)))
      else pending.resolve(msg.result)
      return
    }
    if (msg.id !== undefined && msg.method !== undefined) {
      this.onServerRequest(msg)
      return
    }
    if (msg.method !== undefined) this.onNotification(msg.method, msg.params)
  }

  onServerRequest(msg) {
    if (msg.method === 'approval/request') {
      const outcome = this.options.autoApprove ? 'allowed-once' : 'cancelled'
      log('approval/request ->', outcome, JSON.stringify(msg.params))
      this.sendRaw({ jsonrpc: '2.0', id: msg.id, result: { outcome } })
      return
    }
    if (msg.method === 'user-question/ask') {
      log('user-question/ask -> cancelled', JSON.stringify(msg.params))
      this.sendRaw({ jsonrpc: '2.0', id: msg.id, result: { cancelled: true } })
      return
    }
    this.sendRaw({ jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: `unsupported method ${msg.method}` } })
  }

  onNotification(method, params) {
    if (method === 'session.event') {
      const { sessionId, event } = params
      const seq = event?.seq ?? 0
      const prev = this.seqBySession.get(sessionId) ?? -1
      if (seq > prev) this.seqBySession.set(sessionId, seq)
      const waiter = this.waiters.get(sessionId)
      if (waiter === undefined && this.observer !== undefined) {
        try { this.observer({ type: 'event', sessionId, event }) } catch (error) { console.error('observer event failed:', error) }
      }
      if (waiter && seq > waiter.startSeq) {
        waiter.started = true
        if (event.type === 'assistant/message') {
          const text = (event.data?.message?.content ?? [])
            .filter(b => b.type === 'text' && typeof b.text === 'string')
            .map(b => b.text)
            .join('')
            .trim()
          if (text) {
            waiter.messages.push(text)
            if (typeof waiter.onText === 'function') {
              try {
                Promise.resolve(waiter.onText(text)).catch(error => console.error('progress callback failed:', error))
              } catch (error) {
                console.error('progress callback threw:', error)
              }
            }
          }
        } else if (event.type === 'turn/end') {
          waiter.turnEnd = event.data?.reason
        } else if (event.type === 'deliverables/presented') {
          for (const file of event.data?.files ?? []) {
            if (file && typeof file.path === 'string') {
              waiter.presented.push({ path: file.path, description: file.description })
            }
          }
        }
      }
      return
    }
    if (method === 'session.status') {
      const { sessionId, status } = params
      const waiter = this.waiters.get(sessionId)
      if (waiter === undefined) {
        if (this.observer !== undefined) {
          try { this.observer({ type: 'status', sessionId, status }) } catch (error) { console.error('observer status failed:', error) }
        }
        return
      }
      if (status === 'running') waiter.started = true
      if (status === 'idle' && waiter.started) waiter.finish()
      return
    }
    if (method === 'session.query.completed') {
      const { commandId } = params
      const waiter = this.commandWaiters.get(commandId)
      if (waiter) {
        this.commandWaiters.delete(commandId)
        waiter.resolve(params)
      } else {
        this.commandCompletions.set(commandId, params)
      }
      return
    }
    if (method === 'subagent.started' || method === 'subagent.finished') {
      log(method, JSON.stringify(params).slice(0, 300))
    }
  }

  /** Register the prompt waiter BEFORE sending session/query to avoid missing events. */
  armPromptWait(sessionId, timeoutMs, onText) {
    const startSeq = this.seqBySession.get(sessionId) ?? -1
    let waiter
    const promise = new Promise((resolve) => {
      waiter = {
        startSeq,
        started: false,
        onText,
        messages: [],
        presented: [],
        turnEnd: undefined,
        settled: false,
        finish: () => {
          if (waiter.settled) return
          waiter.settled = true
          clearTimeout(waiter.timer)
          if (this.waiters.get(sessionId) === waiter) this.waiters.delete(sessionId)
          resolve({ messages: waiter.messages, presented: waiter.presented, turnEnd: waiter.turnEnd, timedOut: false })
        },
      }
      waiter.timer = setTimeout(() => {
        if (waiter.settled) return
        waiter.settled = true
        if (this.waiters.get(sessionId) === waiter) this.waiters.delete(sessionId)
        resolve({ messages: waiter.messages, presented: waiter.presented, turnEnd: waiter.turnEnd, timedOut: true })
      }, timeoutMs)
      this.waiters.set(sessionId, waiter)
    })
    const cancel = () => {
      if (waiter.settled) return
      waiter.settled = true
      clearTimeout(waiter.timer)
      if (this.waiters.get(sessionId) === waiter) this.waiters.delete(sessionId)
    }
    return { promise, cancel }
  }

  async resumeIfPersisted(sessionId) {
    if (this.activeSessions.has(sessionId)) return true
    let lastError
    for (let attempt = 1; attempt <= 2; attempt += 1) {
      try {
        await this.request('session/resume', { sessionId }, 60000)
        this.activeSessions.add(sessionId)
        this.lastResumeErrors?.delete(sessionId)
        return true
      } catch (error) {
        const message = error?.message ?? String(error)
        if (/already open or opening/i.test(message)) {
          this.activeSessions.add(sessionId)
          this.lastResumeErrors?.delete(sessionId)
          return true
        }
        if (/not open|missing|not exist|does not exist|no such session|unknown session/i.test(message)) return false
        lastError = message
        this.lastResumeErrors?.set(sessionId, message)
        log('session resume failed:', sessionId, `attempt=${attempt}`, message)
        if (attempt < 2) await sleep(500)
      }
    }
    if (lastError) this.lastResumeErrors?.set(sessionId, lastError)
    return false
  }

  async renameSession(sessionId, title) {
    await this.start()
    const res = await this.request('session/rename', { sessionId, title }, 30000)
    this.activeSessions.add(sessionId)
    return res
  }

  async listModels() {
    await this.start()
    return await this.request('models/list', {}, 30000)
  }

  async selectSessionModel(sessionId, selection) {
    await this.start()
    await this.resumeIfPersisted(sessionId)
    const res = await this.request('session/selectModel', { sessionId, ...selection }, 60000)
    this.activeSessions.add(sessionId)
    return res
  }

  async getSessionModel(sessionId) {
    await this.start()
    await this.resumeIfPersisted(sessionId)
    const res = await this.request('session/model', { sessionId }, 30000)
    this.activeSessions.add(sessionId)
    return res
  }

  async setWorkingDirectory(sessionId, dir) {
    await this.start()
    await this.resumeIfPersisted(sessionId)
    try {
      const res = await this.request('session/working-directory/set', { sessionId, path: dir }, 60000)
      this.activeSessions.add(sessionId)
      return res?.cwd ?? res
    } catch (error) {
      if (/already exists/i.test(error?.message ?? '')) {
        await this.resumeIfPersisted(sessionId)
        const res = await this.request('session/working-directory/set', { sessionId, path: dir }, 60000)
        this.activeSessions.add(sessionId)
        return res?.cwd ?? res
      }
      throw error
    }
  }

  async queryPrompt(sessionId, contentBlocks, timeoutMs = this.options.timeoutMs, options = {}, retried = false) {
    await this.start()
    await this.resumeIfPersisted(sessionId)
    const wait = this.armPromptWait(sessionId, timeoutMs, options.onProgress)
    let result
    try {
      result = await this.request('session/query', {
        sessionId,
        contentBlocks,
        timeZone: this.options.timeZone,
        ...options.cwd ? { cwd: options.cwd } : {},
      }, 60000)
    } catch (error) {
      wait.cancel()
      // A session persisted by an earlier runtime process must be resumed, not
      // recreated; session/query reports "already exists" until then.
      if (!retried && /already exists/i.test(error?.message ?? '')) {
        if (await this.resumeIfPersisted(sessionId)) {
          return this.queryPrompt(sessionId, contentBlocks, timeoutMs, options, true)
        }
        const resumeError = this.lastResumeErrors?.get(sessionId)
        if (resumeError) throw new Error(`会话已存在但恢复失败：${resumeError}`)
      }
      throw error
    }
    this.activeSessions.add(sessionId)
    if (typeof options.title === 'string' && options.title.trim()) {
      try {
        await this.request('session/rename', { sessionId, title: options.title.trim() }, 30000)
      } catch (error) {
        console.error('session title sync failed:', sessionId, error?.message ?? error)
      }
    }
    if (result.kind === 'prompt') {
      const outcome = await wait.promise
      return formatPromptOutcome(outcome)
    }
    // Native command: wait for the correlated session.query.completed notification.
    const commandId = result.execution?.commandId
    if (!commandId) {
      wait.cancel()
      return { text: formatCommandFallback(result), ok: true }
    }
    try {
      const completed = await this.waitForCommand(commandId, timeoutMs)
      wait.cancel()
      const text = completed.finalResponse?.trim() || formatCommandFallback(result)
      return { text: finishNote(text, completed.finishReason), ok: completed.finishReason === 'completed' }
    } catch {
      wait.cancel()
      return { text: '命令执行超时，会话状态未确认。', ok: false }
    }
  }

  waitForCommand(commandId, timeoutMs) {
    const buffered = this.commandCompletions.get(commandId)
    if (buffered) {
      this.commandCompletions.delete(commandId)
      return Promise.resolve(buffered)
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.commandWaiters.delete(commandId)
        reject(new Error('command completion timeout'))
      }, timeoutMs)
      this.commandWaiters.set(commandId, {
        resolve: (value) => { clearTimeout(timer); resolve(value) },
      })
    })
  }

  async shutdown() {
    try { if (this.child?.exitCode === null) await this.request('shutdown', undefined, 5000) } catch {}
    try { this.child?.kill('SIGTERM') } catch {}
  }
}

class ArvinuiClient {
  constructor(options) {
    this.baseUrl = options.baseUrl || ''
    this.token = options.token || ''
    this.timeoutMs = options.timeoutMs || 1800000
    this.cookie = ''
    this.loginPromise = undefined
  }

  get configured() {
    return Boolean(this.baseUrl && this.token)
  }

  requireConfigured() {
    if (!this.configured) throw new Error('未配置 Arvin UI：请设置 ARVINUI_BASE_URL 和 ARVINUI_TOKEN')
  }

  async login() {
    this.requireConfigured()
    if (this.cookie) return this.cookie
    if (this.loginPromise) return this.loginPromise
    this.loginPromise = (async () => {
      const res = await fetch(`${this.baseUrl}/api/auth/login`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'X-Arvin-Request': '1' },
        body: JSON.stringify({ token: this.token }),
      })
      const text = await res.text()
      let data
      try { data = text ? JSON.parse(text) : {} } catch { data = { error: text } }
      if (!res.ok) throw new Error(data?.error || `Arvin UI 登录失败 HTTP ${res.status}`)
      let cookies = []
      if (typeof res.headers.getSetCookie === 'function') cookies = res.headers.getSetCookie()
      else if (res.headers.get('set-cookie')) cookies = [res.headers.get('set-cookie')]
      const raw = cookies.find(item => item.startsWith('arvin_session_')) ?? cookies[0]
      const cookie = raw?.split(';')[0]
      if (!cookie) throw new Error('Arvin UI 登录成功但没有返回会话 Cookie')
      this.cookie = cookie
      return cookie
    })().finally(() => { this.loginPromise = undefined })
    return this.loginPromise
  }

  async request(method, apiPath, body, { timeoutMs = 30000, retry = true } = {}) {
    this.requireConfigured()
    const cookie = await this.login()
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), timeoutMs)
    try {
      const headers = { Cookie: cookie, Accept: 'application/json' }
      const jsonMethod = ['POST', 'PATCH', 'DELETE', 'PUT'].includes(method)
      if (body !== undefined || jsonMethod) headers['Content-Type'] = 'application/json'
      if (!['GET', 'HEAD'].includes(method)) headers['X-Arvin-Request'] = '1'
      const res = await fetch(`${this.baseUrl}${apiPath}`, {
        method,
        headers,
        ...(body === undefined ? (jsonMethod ? { body: '{}' } : {}) : { body: JSON.stringify(body) }),
        signal: controller.signal,
      })
      if (res.status === 401 && retry) {
        this.cookie = ''
        return this.request(method, apiPath, body, { timeoutMs, retry: false })
      }
      const text = await res.text()
      let data
      try { data = text ? JSON.parse(text) : {} } catch { data = { error: text } }
      if (!res.ok) throw new Error(data?.error || data?.message || `Arvin UI ${method} ${apiPath} HTTP ${res.status}`)
      return data
    } catch (error) {
      if (error?.name === 'AbortError') throw new Error(`Arvin UI 请求超时: ${method} ${apiPath}`)
      throw error
    } finally {
      clearTimeout(timer)
    }
  }

  async listProjects() {
    const data = await this.request('GET', '/api/projects')
    return Array.isArray(data?.projects) ? data.projects : []
  }

  async listSessions() {
    const data = await this.request('GET', '/api/sessions')
    return Array.isArray(data?.sessions) ? data.sessions : []
  }

  async createSession(projectId, title) {
    const data = await this.request('POST', `/api/projects/${encodeURIComponent(projectId)}/sessions`, { title })
    if (!data?.session) throw new Error('Arvin UI 创建会话失败：未返回会话信息')
    return data.session
  }

  async updateSessionTitle(sessionId, title) {
    const data = await this.request('PATCH', `/api/sessions/${encodeURIComponent(sessionId)}`, { title })
    return data?.session
  }

  async sendPrompt(sessionId, text, { onProgress, timeoutMs = this.timeoutMs } = {}) {
    this.requireConfigured()
    const cookie = await this.login()
    const base = new URL(this.baseUrl)
    const wsProtocol = base.protocol === 'https:' ? 'wss:' : 'ws:'
    const wsUrl = `${wsProtocol}//${base.host}/ws`
    const requestId = randomUUID()
    return await new Promise((resolve, reject) => {
      let settled = false
      let runId
      let toolNote = ''
      const streaming = new Map()
      const completed = new Map()
      const latestText = () => {
        const parts = []
        for (const textValue of completed.values()) if (textValue?.trim()) parts.push(textValue.trim())
        for (const [messageId, blocks] of streaming) {
          if (completed.has(messageId)) continue
          const value = [...blocks.values()].join('').trim()
          if (value) parts.push(value)
        }
        return parts.join('\n\n')
      }
      const emitProgress = () => {
        if (!onProgress) return
        const value = latestText() || (toolNote ? `正在执行工具：${toolNote}…` : '')
        if (value) onProgress(value)
      }
      const ws = new WebSocket(wsUrl, {
        origin: base.origin,
        headers: { Cookie: cookie },
      })
      const timer = setTimeout(() => {
        try { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify({ type: 'chat.abort', sessionId })) } catch {}
        finish(reject, new Error('Arvin UI 任务执行超时'))
      }, timeoutMs)
      const finish = (fn, value) => {
        if (settled) return
        settled = true
        clearTimeout(timer)
        try { ws.close() } catch {}
        fn(value)
      }
      const send = (obj) => {
        if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj))
      }
      ws.on('open', () => {
        send({
          type: 'chat.send',
          sessionId,
          requestId,
          text,
          permissionMode: 'bypassPermissions',
          confirmFullAccess: true,
        })
      })
      ws.on('message', raw => {
        let frame
        try { frame = JSON.parse(String(raw)) } catch { return }
        if (frame.type === 'error') {
          if (!frame.requestId || frame.requestId === requestId) {
            finish(reject, new Error(frame.message || 'Arvin UI 执行失败'))
          }
          return
        }
        if (frame.type !== 'event') return
        const ev = frame.event
        if (!ev || ev.sessionId !== sessionId) return
        if (ev.type === 'run.started') {
          if (ev.payload?.requestId && ev.payload.requestId !== requestId) return
          runId = ev.runId
          return
        }
        if (!runId || ev.runId !== runId) return
        switch (ev.type) {
          case 'block.start': {
            const payload = ev.payload || {}
            const block = payload.block || {}
            if (block.kind === 'text') {
              if (!streaming.has(payload.messageId)) streaming.set(payload.messageId, new Map())
              streaming.get(payload.messageId).set(block.id, String(block.text ?? ''))
            } else if (block.kind === 'tool') {
              toolNote = block.name || '工具'
            }
            emitProgress()
            break
          }
          case 'block.delta': {
            const payload = ev.payload || {}
            const blocks = streaming.get(payload.messageId)
            if (blocks?.has(payload.blockId)) {
              blocks.set(payload.blockId, String(blocks.get(payload.blockId) ?? '') + String(payload.delta ?? ''))
              emitProgress()
            }
            break
          }
          case 'message.complete': {
            const message = ev.payload?.message
            if (message?.role === 'assistant') {
              const textValue = (message.blocks ?? [])
                .filter(block => block?.kind === 'text' && typeof block.text === 'string')
                .map(block => block.text)
                .join('')
              completed.set(message.id || `assistant-${completed.size}`, textValue)
              if (message.id) streaming.delete(message.id)
              toolNote = ''
              emitProgress()
            }
            break
          }
          case 'permission.request': {
            const request = ev.payload?.request
            if (request?.requestId) {
              log('arvinui permission auto-allow', request.toolName ?? '', request.requestId)
              send({ type: 'permission.respond', sessionId, requestId: request.requestId, allow: true })
            }
            break
          }
          case 'run.finished': {
            const payload = ev.payload || {}
            const finalText = latestText()
            const ok = payload.success !== false && !payload.error
            if (ok) finish(resolve, { ok: true, text: finalText || '(空响应)' })
            else finish(resolve, { ok: false, text: payload.error || finalText || '(执行失败)' })
            break
          }
        }
      })
      ws.on('error', error => finish(reject, new Error(`Arvin UI WebSocket 连接失败: ${error?.message ?? error}`)))
      ws.on('close', code => {
        if (!settled) finish(reject, new Error(`Arvin UI WebSocket 已关闭 (${code})`))
      })
    })
  }
}

function formatCommandFallback(result) {
  const r = result?.execution?.result
  if (typeof r === 'string') return r
  if (r && typeof r === 'object') {
    if (typeof r.text === 'string') return r.text
    if (typeof r.message === 'string') return r.message
  }
  return '命令已执行。'
}

function formatPromptOutcome({ messages, presented, turnEnd, timedOut }) {
  const last = messages.at(-1) ?? ''
  const files = Array.isArray(presented) ? presented : []
  if (timedOut) {
    return { text: last ? `${last}\n\n(任务仍在运行，等待超时；稍后发送 /status 查看会话)` : '(任务仍在运行，等待超时)', ok: false, presented: files }
  }
  if (turnEnd?.kind === 'error') {
    const detail = turnEnd.error?.message ?? JSON.stringify(turnEnd.error ?? turnEnd)
    const prefix = last ? `${last}\n\n---\n` : ''
    return { text: `${prefix}处理失败：${detail}`, ok: false, presented: files }
  }
  if (!last) {
    if (turnEnd?.kind === 'max-tokens') return { text: '(已达到输出 token 上限，未产生文本)', ok: false, presented: files }
    if (files.length > 0) return { text: '已生成交付文件。', ok: true, presented: files }
    return { text: '(模型没有返回文本内容)', ok: false, presented: files }
  }
  return { text: finishNote(last, turnEnd?.kind), ok: true, presented: files }
}

function finishNote(text, finishKind) {
  if (finishKind === 'max-tokens') return `${text}\n\n(已达到输出 token 上限，内容被截断；可发送“继续”或 /compact)`
  return text
}

// ---------------------------------------------------------------------------
// Bridge state + Feishu helpers
// ---------------------------------------------------------------------------

const state = { sessions: {}, chats: {} }

function nowIso() {
  return new Date().toISOString()
}

function defaultSessionTitle() {
  const d = new Date()
  return `新会话 ${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`
}

function autoTitle(text) {
  let t = String(text || '')
    .replace(/\[附件\][^\n]*/g, '')
    .replace(/请处理以上内容[^\n]*/g, '')
    .trim()
  if (!t) {
    if (text.includes('图片')) return '图片处理'
    if (text.includes('文件') || text.includes('媒体文件')) return '文件处理'
    return '新会话'
  }
  t = t.replace(/\s+/g, ' ').trim()
  return t.length > 30 ? `${t.slice(0, 30)}…` : t
}

function normalizeState() {
  const sessions = {}
  const chats = {}
  const rawChats = state.chats && typeof state.chats === 'object' ? state.chats : {}
  const rawSessions = state.sessions && typeof state.sessions === 'object' ? state.sessions : {}

  for (const [id, session] of Object.entries(rawSessions)) {
    if (session && typeof session.id === 'string') sessions[id] = { ...session }
  }

  for (const [chatId, raw] of Object.entries(rawChats)) {
    if (!raw || typeof raw !== 'object') continue
    let ids = []
    if (Array.isArray(raw.sessionIds)) {
      ids = raw.sessionIds.filter(id => typeof id === 'string')
    } else if (Array.isArray(raw.sessions)) {
      for (const session of raw.sessions) {
        if (!session || typeof session.id !== 'string') continue
        sessions[session.id] = { ...(sessions[session.id] ?? {}), ...session }
        if (!ids.includes(session.id)) ids.push(session.id)
      }
    } else if (typeof raw.sessionId === 'string' && raw.sessionId) {
      const ts = raw.updatedAt ?? nowIso()
      sessions[raw.sessionId] = {
        id: raw.sessionId, title: '默认会话', createdAt: ts, updatedAt: ts, titleAuto: true,
      }
      ids = [raw.sessionId]
    }

    const controlChatId = typeof raw.controlChatId === 'string' ? raw.controlChatId : chatId
    const validIds = []
    for (const id of ids) {
      const session = sessions[id]
      if (!session) continue
      if (typeof session.title !== 'string' || !session.title) session.title = '未命名会话'
      if (session.titleAuto === undefined) session.titleAuto = false
      if (!session.createdAt) session.createdAt = session.updatedAt ?? nowIso()
      if (!session.updatedAt) session.updatedAt = session.createdAt
      if (!session.chatType) session.chatType = 'p2p'
      if (session.chatId === undefined) session.chatId = null
      if (!session.controlChatId) session.controlChatId = controlChatId
      if (!session.cwd) session.cwd = cfg.workspace
      if (session.workspaceId === undefined) session.workspaceId = null
      if (session.workspaceAttached === undefined) session.workspaceAttached = false
      if (session.engine !== 'arvinui') {
        if (!session.provider) session.provider = cfg.provider
        if (!session.model) session.model = cfg.model
      }
      validIds.push(id)
    }

    chats[chatId] = {
      activeSessionId: typeof raw.activeSessionId === 'string' && validIds.includes(raw.activeSessionId)
        ? raw.activeSessionId
        : (validIds[0] ?? null),
      sessionIds: validIds,
      ...(chatId !== controlChatId ? { controlChatId } : {}),
    }
  }

  state.sessions = sessions
  state.chats = chats
}

async function loadState() {
  try {
    const raw = await readFile(cfg.stateFile, 'utf8')
    const parsed = JSON.parse(raw)
    if (parsed?.chats && typeof parsed.chats === 'object') state.chats = parsed.chats
    if (parsed?.sessions && typeof parsed.sessions === 'object') state.sessions = parsed.sessions
  } catch (error) {
    if (error?.code !== 'ENOENT') console.error('loadState failed:', error)
  }
  normalizeState()
  // Persist migration from the earlier chat-centric state to the central schema.
  if (Object.keys(state.chats).length > 0) await saveState()
}

async function saveState() {
  const tmp = `${cfg.stateFile}.tmp`
  await writeFile(tmp, JSON.stringify(state, null, 2), { mode: 0o600 })
  await rename(tmp, cfg.stateFile)
}

function newSessionId(chatId) {
  const suffix = chatId.replace(/[^a-zA-Z0-9]/g, '').slice(-8) || 'chat'
  return `feishu-${suffix}-${Date.now().toString(36)}-${randomBytes(3).toString('hex')}`
}

function chatOf(chatId) {
  let c = state.chats[chatId]
  if (!c) {
    c = { activeSessionId: null, sessionIds: [] }
    state.chats[chatId] = c
  }
  if (!Array.isArray(c.sessionIds)) c.sessionIds = []
  return c
}

function sessionOf(id) {
  return state.sessions[id]
}

function sessionsOfChat(chatId) {
  return chatOf(chatId).sessionIds.map(id => state.sessions[id]).filter(Boolean)
}

function activeSessionOf(chatId) {
  const c = chatOf(chatId)
  let session = c.activeSessionId ? state.sessions[c.activeSessionId] : undefined
  if (!session && c.sessionIds.length > 0) {
    session = state.sessions[c.sessionIds[0]]
    c.activeSessionId = session?.id ?? null
  }
  return session
}

function controlChatIdOf(chatId) {
  const c = state.chats[chatId]
  return c?.controlChatId ?? chatId
}

function isBoundGroupChat(chatId) {
  const c = state.chats[chatId]
  if (!c?.controlChatId) return false
  const session = activeSessionOf(chatId)
  return Boolean(session && session.chatType === 'group' && session.chatId === chatId)
}

async function createSessionRecord(ownerChatId, title, options = {}) {
  const cleanTitle = typeof title === 'string' ? title.trim() : ''
  const ts = nowIso()
  const session = {
    id: newSessionId(ownerChatId),
    title: cleanTitle || defaultSessionTitle(),
    createdAt: ts,
    updatedAt: ts,
    titleAuto: cleanTitle.length === 0,
    chatType: options.chatType ?? 'p2p',
    chatId: options.chatId ?? null,
    ownerOpenId: options.ownerOpenId ?? null,
    controlChatId: options.controlChatId ?? ownerChatId,
    cwd: options.cwd ?? cfg.workspace,
    workspaceId: options.workspaceId ?? null,
    workspaceAttached: false,
    engine: options.engine ?? 'dsh',
    provider: options.engine === 'arvinui' ? null : (options.provider ?? cfg.provider),
    model: options.engine === 'arvinui' ? null : (options.model ?? cfg.model),
    modelName: options.engine === 'arvinui' ? null : (options.modelName ?? null),
    arvinuiProjectId: options.arvinuiProjectId ?? null,
    arvinuiProjectName: options.arvinuiProjectName ?? null,
    arvinuiProjectPath: options.arvinuiProjectPath ?? null,
    arvinuiSessionId: options.arvinuiSessionId ?? null,
  }
  state.sessions[session.id] = session
  const c = chatOf(ownerChatId)
  if (!c.sessionIds.includes(session.id)) c.sessionIds.push(session.id)
  c.activeSessionId = session.id
  await saveState()
  return session
}

async function ensureActiveSession(chatId) {
  let session = activeSessionOf(chatId)
  if (!session) {
    const controlChatId = controlChatIdOf(chatId)
    session = await createSessionRecord(controlChatId, undefined, { controlChatId })
  }
  return session
}

function sessionSummary(session) {
  const controlChatId = session.controlChatId ?? session.chatId ?? null
  const list = controlChatId ? chatOf(controlChatId).sessionIds : []
  const index = list.indexOf(session.id) + 1
  return { index: index > 0 ? index : 1, total: list.length || 1, title: session.title }
}

function sessionFooter(session) {
  // Group chats are already one fixed session per chat; session/new hints are noise there.
  if (!session || session.chatType === 'group') return ''
  const { index, total, title } = sessionSummary(session)
  return `会话 ${index}/${total} · ${title}`
}

function formatTimestamp(iso) {
  try {
    return new Intl.DateTimeFormat('zh-CN', {
      timeZone: cfg.timeZone, month: '2-digit', day: '2-digit',
      hour: '2-digit', minute: '2-digit', hour12: false,
    }).format(new Date(iso))
  } catch {
    return String(iso ?? '').slice(0, 16).replace('T', ' ')
  }
}

const HELP_TEXT = [
  '**DeepSeek Harness 飞书机器人**',
  '',
  '直接发消息即可开始分析。通过 `/new` 创建的会话会有独立的飞书群聊（群名 = 会话名）。',
  '发送图片/文件会下载到工作目录；生成的文件/图片会自动发回。',
  '',
  '**会话命令**',
  '- `/new [标题]` 新建一个会话群聊并切换过去',
  '- `/sessions` 列出所有会话',
  '- `/switch <编号|ID前缀>` 在主私聊中切换当前会话',
  '- `/title <新标题>` 重命名当前会话（群聊会同步修改飞书群名）',
  '- `/cwd <目录>` 切换当前会话的工作目录；`/cwd` 查看，`/cwd default` 恢复默认',
  '- `/models` 列出当前可用的 DSH 模型',
  '- `/model [编号|模型名称|模型ID]` 查看或切换当前会话模型；`/model default` 恢复默认',
  '- `/projects` 列出 DSH Web 已注册的项目',
  '- `/project new <编号|标题|路径> [| 群标题]` 为 Web 项目创建飞书会话群',
  '- `/project use <编号|标题|路径>` 把当前会话工作目录切到该项目',
  '- `/schedules` 查看当前实例的定时任务列表',
  '- `/arvinui projects` 列出 Arvin UI 项目',
  '- `/arvinui sessions <项目>` 查看 Arvin UI 项目会话',
  '- `/arvinui new <项目> [| 群标题]` 创建 Arvin UI 会话群聊',
  '- `/arvinui use <项目> <会话> [| 群标题]` 复用已有 Arvin UI 会话群聊',
  '- `/status` 查看当前会话、模型、工作目录和运行状态',
  '- `/whoami` 查看自己的 open_id / chat_id',
  '- `/compact` 压缩当前会话上下文',
  '- `/help` 显示本帮助',
  '',
  '> 在飞书群设置里直接修改群名称，也会自动同步为会话名称。',
].join('\n')

async function initFeishu() {
  const lark = await import('@larksuiteoapi/node-sdk')
  const axiosMod = await import('axios')
  const axios = axiosMod.default ?? axiosMod
  const { HttpsProxyAgent } = await import('https-proxy-agent')

  let httpInstance
  let wsAgent
  if (cfg.proxy) {
    const agent = new HttpsProxyAgent(cfg.proxy)
    wsAgent = agent
    httpInstance = axios.create({ httpAgent: agent, httpsAgent: agent, proxy: false, timeout: 60000 })
    // Match the SDK's defaultHttpInstance contract: callers expect response data,
    // not the raw AxiosResponse (except when $return_headers asks for both).
    httpInstance.interceptors.response.use(resp => {
      if (resp.config?.$return_headers) return { data: resp.data, headers: resp.headers }
      return resp.data
    })
    log('Feishu SDK using proxy', cfg.proxy)
  }
  const client = new lark.Client({
    appId: cfg.appId,
    appSecret: cfg.appSecret,
    ...(cfg.domain ? { domain: cfg.domain } : {}),
    ...(httpInstance ? { httpInstance } : {}),
  })
  return { lark, client, wsAgent, httpInstance }
}

const groupSyncErrors = new Set()

async function syncDshTitle(session, title) {
  if (!session || typeof title !== 'string' || !title.trim()) return
  if (session.engine === 'arvinui' && session.arvinuiSessionId) {
    try {
      await arvinui.updateSessionTitle(session.arvinuiSessionId, title.trim())
    } catch (error) {
      console.error('sync arvinui session title failed:', session.arvinuiSessionId, error?.message ?? error)
    }
    return
  }
  try {
    await runtime.renameSession(session.id, title.trim())
  } catch (error) {
    const message = error?.message ?? String(error)
    if (!/not open|not exist|missing|unknown method/i.test(message)) {
      console.error('sync dsh session title failed:', session.id, message)
    }
  }
}


async function createFeishuGroup(client, name, openId, description = 'DeepSeek Harness session') {
  const res = await client.im.chat.create({
    params: { user_id_type: 'open_id', set_bot_manager: true },
    data: {
      name: String(name || '新会话').slice(0, 60),
      description,
      owner_id: openId || undefined,
      user_id_list: openId ? [openId] : [],
      group_message_type: 'chat',
    },
  })
  const chatId = res?.data?.chat_id ?? res?.chat_id
  if (!chatId) throw new Error(`建群失败: ${JSON.stringify(res).slice(0, 300)}`)
  return chatId
}

async function updateFeishuGroupName(client, chatId, name) {
  const res = await client.im.chat.update({
    path: { chat_id: chatId },
    params: { user_id_type: 'open_id' },
    data: { name: String(name).slice(0, 60) },
  })
  if (res?.code !== undefined && res.code !== 0) {
    throw new Error(`修改群名失败 code=${res.code} msg=${res.msg}`)
  }
}

function cleanupSessionFiles(session) {
  const dshHome = process.env.DSH_HOME || path.join(homedir(), '.dsh')
  const sessionsRoot = path.join(dshHome, 'sessions')
  if (!existsSync(sessionsRoot)) return
  try {
    for (const entry of readdirSync(sessionsRoot, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue
      const candidate = path.join(sessionsRoot, entry.name, session.id)
      if (existsSync(candidate)) {
        rmSync(candidate, { recursive: true, force: true })
        log('removed session storage', candidate)
      }
    }
  } catch (error) {
    console.error('cleanup session files failed:', session?.id, error?.message ?? error)
  }
}

async function removeBoundGroupSession(client, chatId, reason) {
  const c = state.chats[chatId]
  if (!c?.controlChatId) return false
  const sessionId = c.activeSessionId ?? c.sessionIds?.[0]
  const session = sessionId ? state.sessions[sessionId] : undefined
  delete state.chats[chatId]
  if (sessionId) {
    delete state.sessions[sessionId]
    const controlChatId = session?.controlChatId ?? c.controlChatId
    const control = state.chats[controlChatId]
    if (control) {
      control.sessionIds = (control.sessionIds ?? []).filter(id => id !== sessionId)
      if (control.activeSessionId === sessionId) control.activeSessionId = control.sessionIds[0] ?? null
    }
  }
  await saveState()
  if (session) {
    log('removing session for deleted group', session.id, reason)
    if (session.engine === 'arvinui') {
      log('kept arvinui session after group removal', session.arvinuiSessionId)
    } else {
      const wait = sessionQueues.get(session.id)
      const finish = () => cleanupSessionFiles(session)
      if (wait) wait.then(finish, finish)
      else finish()
    }
  } else {
    log('removed group chat state', chatId, reason)
  }
  return true
}

async function refreshGroupTitle(client, session) {
  if (!session || session.chatType !== 'group' || !session.chatId) return
  try {
    const res = await client.im.chat.get({
      path: { chat_id: session.chatId },
      params: { user_id_type: 'open_id' },
    })
    const data = res?.data ?? res
    if (data?.chat_status && data.chat_status !== 'normal') {
      log('group no longer active', session.chatId, data.chat_status)
      await removeBoundGroupSession(client, session.chatId, `chat_status=${data.chat_status}`)
      return
    }
    const name = data?.name ?? res?.name
    groupSyncErrors.delete(session.chatId)
    if (typeof name === 'string' && name.trim() && name.trim() !== session.title) {
      log('group title changed', session.id, JSON.stringify(session.title), '->', JSON.stringify(name.trim()))
      session.title = name.trim()
      session.titleAuto = false
      session.updatedAt = nowIso()
      await saveState()
      await syncDshTitle(session, session.title)
    }
  } catch (error) {
    if (!groupSyncErrors.has(session.chatId)) {
      groupSyncErrors.add(session.chatId)
      console.error('refresh group title failed:', session.chatId, error?.response?.data ?? error?.message ?? error)
    }
  }
}

async function syncGroupTitles(client) {
  const groups = Object.values(state.sessions).filter(s => s && s.chatType === 'group' && s.chatId)
  await Promise.allSettled(groups.map(s => refreshGroupTitle(client, s)))
}

function dshHomeDir() {
  return process.env.DSH_HOME || path.join(homedir(), '.dsh')
}

function projectsHomeDir() {
  return process.env.BRIDGE_PROJECTS_HOME || dshHomeDir()
}

function readWebProjects() {
  try {
    const file = path.join(projectsHomeDir(), 'storages', 'workspace.json')
    const doc = JSON.parse(readFileSync(file, 'utf8'))
    const ids = Array.isArray(doc?.global?.workspaceIds) ? doc.global.workspaceIds : []
    const table = doc?.tables?.workspaces ?? {}
    return ids.map(id => {
      const record = table[id]
      if (!record || typeof record.path !== 'string') return null
      return {
        id,
        title: typeof record.title === 'string' && record.title ? record.title : path.basename(record.path),
        path: record.path,
        sessionIds: Array.isArray(record.sessionIds) ? record.sessionIds : [],
      }
    }).filter(Boolean)
  } catch {
    return []
  }
}

function resolveProjectSelector(selector, projects) {
  const value = String(selector ?? '').trim()
  if (!value) return { matches: [] }
  if (/^\d+$/.test(value)) {
    const index = Number(value) - 1
    return index >= 0 && index < projects.length ? { match: projects[index] } : { matches: [] }
  }
  const exact = projects.find(item => item.title === value || item.path === value)
  if (exact) return { match: exact }
  const resolved = path.resolve(value)
  const byPath = projects.find(item => item.path === resolved)
  if (byPath) return { match: byPath }
  const lower = value.toLowerCase()
  const matches = projects.filter(item => item.title.toLowerCase().includes(lower) || item.path.toLowerCase().includes(lower))
  return matches.length === 1 ? { match: matches[0] } : { matches }
}

function formatProjectsMarkdown(chatId) {
  const projects = readWebProjects()
  if (projects.length === 0) {
    return '还没有 Web 项目。\n\n请先在 DSH Web 左侧项目栏添加一个文件夹，然后发送 `/project new <编号>` 为项目创建飞书会话群。'
  }
  const current = activeSessionOf(chatId)
  const currentCwd = current?.cwd ?? cfg.workspace
  const lines = ['**Web 项目列表**', '']
  projects.forEach((project, index) => {
    lines.push(`${index + 1}. **${project.title}**${project.path === currentCwd ? ' **← 当前会话目录**' : ''}`)
    lines.push(`   \`${project.path}\` · ${project.sessionIds.length} 个 Web 会话`)
  })
  lines.push('', '发送 `/project new <编号> [| 群标题]` 为项目创建飞书会话群；`/project use <编号>` 切换当前会话工作目录。')
  return lines.join('\n')
}

function formatScheduleDateTime(iso) {
  try {
    return new Intl.DateTimeFormat('sv-SE', {
      timeZone: cfg.timeZone || 'Asia/Shanghai',
      year: 'numeric', month: '2-digit', day: '2-digit',
      hour: '2-digit', minute: '2-digit', hour12: false,
    }).format(new Date(iso))
  } catch {
    return String(iso ?? '').slice(0, 16).replace('T', ' ')
  }
}

function describeScheduleTiming(record) {
  const rec = record ?? {}
  const fallbackTz = cfg.timeZone || 'Asia/Shanghai'
  const shortTime = value => String(value ?? '').slice(0, 5)
  const weekdays = ['', '周一', '周二', '周三', '周四', '周五', '周六', '周日']
  const rruleDayMap = { MO: '周一', TU: '周二', WE: '周三', TH: '周四', FR: '周五', SA: '周六', SU: '周日' }
  switch (rec.kind) {
    case 'after':
      return `延迟 ${rec.afterSeconds ?? '?'} 秒`
    case 'at':
      return `指定时间 ${formatScheduleDateTime(rec.scheduledAt)}`
    case 'every': {
      const seconds = Number(rec.everySeconds || 0)
      if (seconds >= 3600 && seconds % 3600 === 0) return `每 ${seconds / 3600} 小时`
      if (seconds >= 60 && seconds % 60 === 0) return `每 ${seconds / 60} 分钟`
      return `每 ${seconds} 秒`
    }
    case 'daily':
      return `每天 ${shortTime(rec.time)}（${rec.timeZone || fallbackTz}）`
    case 'weekly': {
      const days = (rec.weekdays ?? []).map(day => weekdays[day] || `周${day}`).join('、')
      return `每${days || '周'} ${shortTime(rec.time)}（${rec.timeZone || fallbackTz}）`
    }
    case 'cron':
      return `Cron \`${rec.expression ?? '?'}\`（${rec.timeZone || fallbackTz}）`
    case 'rrule': {
      const raw = String(rec.rrule ?? '')
      const startLine = raw.split('\n').find(line => line.startsWith('DTSTART')) ?? ''
      const ruleLine = raw.split('\n').find(line => line.startsWith('RRULE:')) ?? ''
      const rule = ruleLine.replace(/^RRULE:/, '')
      const tz = /TZID=([^:;]+)/.exec(startLine)?.[1] || fallbackTz
      const dt = /:(\d{8}T\d{6})/.exec(startLine)?.[1]
      const freq = /FREQ=([A-Z]+)/.exec(rule)?.[1]
      const interval = Number(/INTERVAL=(\d+)/.exec(rule)?.[1] || 1)
      const byday = /BYDAY=([^;]+)/.exec(rule)?.[1]
      const byhour = /BYHOUR=([^;]+)/.exec(rule)?.[1]
      const byminute = /BYMINUTE=([^;]+)/.exec(rule)?.[1]
      const dtTime = dt ? `${dt.slice(9, 11)}:${dt.slice(11, 13)}` : ''
      const hour = String(byhour ?? dtTime.match(/^(\d{2})/)?.[1] ?? '').padStart(2, '0')
      const minute = String(byminute ?? dtTime.slice(3, 5)).padStart(2, '0')
      const time = hour === '00' && minute === '00' && !byhour && !byminute ? dtTime : `${hour}:${minute}`
      if (freq === 'WEEKLY') {
        const days = String(byday ?? '').split(',').map(day => rruleDayMap[day.trim()] || day.trim()).filter(Boolean).join('、')
        return `${interval > 1 ? `每 ${interval} 周` : '每'}${days} ${time}（${tz}）`
      }
      if (freq === 'DAILY') return `${interval > 1 ? `每 ${interval} 天` : '每天'} ${time}（${tz}）`
      if (freq === 'MONTHLY') return `${interval > 1 ? `每 ${interval} 个月` : '每月'} ${time}（${tz}）`
      return `RRULE: ${raw.replace(/\s+/g, ' ').trim()}`
    }
    default:
      return rec.kind ? String(rec.kind) : '未设置'
  }
}

function describeScheduleTarget(target) {
  const kind = target?.kind
  if (kind === 'session') return `会话 \`${target.sessionId ?? '?'}\``
  if (kind === 'new_once') return '新建会话并复用'
  if (kind === 'new') return '每次新建会话'
  return '默认目标'
}

function readSchedules() {
  const file = path.join(dshHomeDir(), 'storages', 'schedule.json')
  try {
    const doc = JSON.parse(readFileSync(file, 'utf8'))
    const table = doc?.tables?.tasks ?? {}
    return Object.entries(table).map(([key, task]) => ({ id: key, ...task })).filter(task => task?.record)
  } catch (error) {
    if (error?.code !== 'ENOENT') console.error('read schedules failed:', error?.message ?? error)
    return []
  }
}

function formatSchedulesMarkdown() {
  const tasks = readSchedules()
  if (tasks.length === 0) {
    return '**定时任务**\n\n当前实例还没有定时任务。\n\n可以在飞书会话里直接对 Agent 说需求（先确认时间和内容），或者用 `schedule_create` 创建。'
  }
  const statusLabel = status => ({ active: '运行中', paused: '已暂停', ended: '已结束' }[status] ?? status ?? '未知')
  const order = { active: 0, paused: 1, ended: 2 }
  tasks.sort((a, b) => {
    const sa = order[a.status ?? 'active'] ?? 3
    const sb = order[b.status ?? 'active'] ?? 3
    if (sa !== sb) return sa - sb
    return String(a.record?.scheduledAt ?? '').localeCompare(String(b.record?.scheduledAt ?? ''))
  })
  const counts = { active: 0, paused: 0, ended: 0 }
  for (const task of tasks) counts[task.status ?? 'active'] = (counts[task.status ?? 'active'] ?? 0) + 1
  const lines = [
    '**定时任务**',
    '',
    `共 ${tasks.length} 个 · 运行中 ${counts.active} · 已暂停 ${counts.paused} · 已结束 ${counts.ended}`,
    '',
  ]
  tasks.forEach((task, index) => {
    const rec = task.record ?? {}
    const status = task.status ?? 'active'
    lines.push(`${index + 1}. **${rec.title || '(无标题)'}** · ${statusLabel(status)}`)
    lines.push(`   - 计划：${describeScheduleTiming(rec)}`)
    if (rec.scheduledAt) lines.push(`   - ${status === 'ended' ? '计划时间' : '下次'}：${formatScheduleDateTime(rec.scheduledAt)}`)
    lines.push(`   - 目标：${describeScheduleTarget(task.target ?? rec.target)}`)
    const history = Array.isArray(task.deliveryHistory?.records) ? task.deliveryHistory.records : []
    const lastDelivery = task.lastDelivery ?? (history.length ? [...history].sort((a, b) => String(a.deliveredAt ?? a.at ?? a.createdAt ?? '').localeCompare(String(b.deliveredAt ?? b.at ?? b.createdAt ?? ''))).at(-1) : undefined)
    const lastAt = lastDelivery?.deliveredAt ?? lastDelivery?.at ?? lastDelivery?.createdAt
    if (lastAt) lines.push(`   - 最近投递：${formatScheduleDateTime(lastAt)}`)
    lines.push(`   - ID：\`${rec.id ?? task.id}\``)
    lines.push('')
  })
  lines.push('> 管理任务：在会话中让 Agent 使用 `schedule_list` / `schedule_view` / `schedule_edit`。')
  return lines.join('\n')
}

function sortedArvinuiSessions(sessions, projectId) {
  return (sessions ?? [])
    .filter(session => session && session.projectId === projectId)
    .sort((a, b) => String(b.updatedAt ?? '').localeCompare(String(a.updatedAt ?? '')))
}

function resolveArvinuiProjectSelector(selector, projects) {
  const value = String(selector ?? '').trim()
  if (!value) return { matches: [] }
  if (/^\d+$/.test(value)) {
    const index = Number(value) - 1
    return index >= 0 && index < projects.length ? { match: projects[index] } : { matches: [] }
  }
  const exact = projects.find(item => item.id === value || item.name === value || item.path === value)
  if (exact) return { match: exact }
  const lower = value.toLowerCase()
  const matches = projects.filter(item =>
    String(item.name ?? '').toLowerCase().includes(lower) || String(item.path ?? '').toLowerCase().includes(lower) || String(item.id ?? '').toLowerCase().includes(lower))
  return matches.length === 1 ? { match: matches[0] } : { matches }
}

function parseArvinuiProjectPrefix(input, projects) {
  const value = String(input ?? '').trim()
  if (!value) return null
  const numeric = /^(\d+)(?:\s+([\s\S]*))?$/.exec(value)
  if (numeric) {
    const project = projects[Number(numeric[1]) - 1]
    if (project) return { project, rest: (numeric[2] ?? '').trim() }
  }
  const exact = projects.find(item => item.id === value || item.name === value || item.path === value)
  if (exact) return { project: exact, rest: '' }
  let best
  for (const project of projects) {
    for (const key of [project.name, project.path, project.id]) {
      if (!key || !value.startsWith(key)) continue
      const next = value[key.length]
      if (next === undefined || /\s/.test(next)) {
        if (!best || key.length > best.length) best = { project, rest: value.slice(key.length).trim(), length: key.length }
      }
    }
  }
  return best ? { project: best.project, rest: best.rest } : null
}

function resolveArvinuiSessionSelector(selector, sessions) {
  const value = String(selector ?? '').trim()
  if (!value) return { matches: [] }
  if (/^\d+$/.test(value)) {
    const index = Number(value) - 1
    return index >= 0 && index < sessions.length ? { match: sessions[index] } : { matches: [] }
  }
  const exact = sessions.find(session => session.id === value || session.title === value)
  if (exact) return { match: exact }
  const matches = sessions.filter(session =>
    String(session.id ?? '').startsWith(value) || String(session.title ?? '').includes(value))
  return matches.length === 1 ? { match: matches[0] } : { matches }
}

function splitArvinuiPipe(text) {
  const raw = String(text ?? '').trim()
  const index = raw.indexOf('|')
  if (index < 0) return { left: raw, right: '' }
  return { left: raw.slice(0, index).trim(), right: raw.slice(index + 1).trim() }
}

function formatArvinuiProjectsMarkdown(projects, sessions) {
  if (projects.length === 0) {
    return '**Arvin UI 项目**\n\nArvin UI 当前没有登记项目。请先在 Arvin UI Web 里添加项目。'
  }
  const counts = new Map()
  for (const session of sessions ?? []) counts.set(session.projectId, (counts.get(session.projectId) ?? 0) + 1)
  const lines = ['**Arvin UI 项目**', '']
  projects.forEach((project, index) => {
    lines.push(`${index + 1}. **${project.name || project.id}**`)
    lines.push(`   \`${project.path}\` · ${counts.get(project.id) ?? 0} 个会话`)
  })
  lines.push('', '`/arvinui sessions <项目>` 查看会话；`/arvinui new <项目> [| 群标题]` 创建群聊和新会话；`/arvinui use <项目> <会话> [| 群标题]` 复用已有会话。')
  return lines.join('\n')
}

function formatArvinuiSessionsMarkdown(project, sessions) {
  const list = sortedArvinuiSessions(sessions, project.id)
  if (list.length === 0) {
    return `**Arvin UI 会话 · ${project.name || project.id}**\n\n该项目还没有会话。\n\n使用 \`/arvinui new ${project.name || project.id} [| 群标题]\` 创建新会话群聊。`
  }
  const bound = new Map()
  for (const session of Object.values(state.sessions)) {
    if (session?.engine === 'arvinui' && session.arvinuiSessionId && session.chatId) bound.set(session.arvinuiSessionId, session)
  }
  const lines = [
    `**Arvin UI 会话 · ${project.name || project.id}**`,
    '',
    `路径：\`${project.path}\``,
    '',
  ]
  list.forEach((session, index) => {
    const binding = bound.get(session.id)
    lines.push(`${index + 1}. **${session.title || '(无标题)'}**${binding ? ' · 已绑定飞书群' : ''}`)
    lines.push(`   更新于 ${formatTimestamp(session.updatedAt)} · ID \`${session.id}\`${session.lastProfile ? ` · ${session.lastProfile}` : ''}`)
  })
  lines.push('', `\`/arvinui new ${project.name || project.id} [| 群标题]\` 新建会话群；\`/arvinui use ${project.name || project.id} <编号|标题|ID前缀> [| 群标题]\` 复用已有会话。`)
  return lines.join('\n')
}

function findBoundArvinuiSession(arvinuiSessionId) {
  return Object.values(state.sessions).find(session =>
    session?.engine === 'arvinui' && session.arvinuiSessionId === arvinuiSessionId && session.chatType === 'group' && session.chatId)
}

async function bindArvinuiSessionToGroup(client, invokingChatId, openId, project, arvinSession, title) {
  const controlChatId = controlChatIdOf(invokingChatId)
  const cleanTitle = String(title || arvinSession.title || project.name || 'Arvin UI').trim().slice(0, 60) || 'Arvin UI'
  const groupChatId = await createFeishuGroup(client, cleanTitle, openId, 'Arvin UI session')
  const session = await createSessionRecord(controlChatId, cleanTitle, {
    chatType: 'group',
    chatId: groupChatId,
    ownerOpenId: openId,
    controlChatId,
    cwd: project.path,
    engine: 'arvinui',
    arvinuiProjectId: project.id,
    arvinuiProjectName: project.name || project.id,
    arvinuiProjectPath: project.path,
    arvinuiSessionId: arvinSession.id,
  })
  state.chats[groupChatId] = {
    activeSessionId: session.id,
    sessionIds: [session.id],
    controlChatId,
  }
  await saveState()
  return { session, groupChatId }
}

async function bindArvinuiSessionOrFallback(client, chatId, openId, project, arvinSession, title) {
  const cleanTitle = String(title || arvinSession.title || project.name || 'Arvin UI').trim().slice(0, 60) || 'Arvin UI'
  try {
    const { session, groupChatId } = await bindArvinuiSessionToGroup(client, chatId, openId, project, arvinSession, cleanTitle)
    await sendCard(client, groupChatId, [
      '**Arvin UI 会话群已创建**',
      '',
      `- 项目：**${project.name || project.id}**`,
      `- 目录：\`${project.path}\``,
      `- 会话：**${session.title}**`,
      `- Arvin UI 会话 ID：\`${arvinSession.id}\``,
      '',
      '直接在这个群聊里发消息即可；会话和消息会同步显示在 Arvin UI Web 中。',
    ].join('\n'), '')
    await sendCard(client, chatId, `已为 Arvin UI 项目 **${project.name || project.id}** 创建会话群聊 **${session.title}**，请在飞书聊天列表打开。\n\nArvin UI 会话 ID：\`${arvinSession.id}\`\n飞书群 ID：\`${groupChatId}\``, '')
  } catch (error) {
    console.error('create arvinui group failed:', error?.response?.data ?? error?.message ?? error)
    const controlChatId = controlChatIdOf(chatId)
    const session = await createSessionRecord(controlChatId, cleanTitle, {
      chatType: 'p2p',
      ownerOpenId: openId,
      controlChatId,
      cwd: project.path,
      engine: 'arvinui',
      arvinuiProjectId: project.id,
      arvinuiProjectName: project.name || project.id,
      arvinuiProjectPath: project.path,
      arvinuiSessionId: arvinSession.id,
    })
    await sendCard(client, chatId, `建群失败（${error?.message ?? error}），已在当前聊天绑定 Arvin UI 会话 **${session.title}**（Arvin UI 会话 ID：\`${arvinSession.id}\`）。`, sessionFooter(session))
  }
}

async function createArvinuiNewSession(client, chatId, openId, project, customTitle) {
  const title = String(customTitle || project.name || project.id || 'Arvin UI').trim().slice(0, 60) || 'Arvin UI'
  let arvinSession
  try {
    arvinSession = await arvinui.createSession(project.id, title)
  } catch (error) {
    console.error('create arvinui session failed:', error?.message ?? error)
    await sendCard(client, chatId, `创建 Arvin UI 会话失败：${error?.message ?? error}`)
    return
  }
  await bindArvinuiSessionOrFallback(client, chatId, openId, project, arvinSession, customTitle || title)
}

async function useArvinuiSession(client, chatId, openId, project, sessions, selector, customTitle) {
  const list = sortedArvinuiSessions(sessions, project.id)
  const resolved = resolveArvinuiSessionSelector(selector, list)
  if (!resolved.match) {
    const hint = resolved.matches?.length > 1
      ? `匹配到多个会话，请用编号或更完整的 ID：\n\n${resolved.matches.map(item => `- ${list.indexOf(item) + 1}. ${item.title}（\`${item.id}\`）`).join('\n')}`
      : `没找到 Arvin UI 会话 "${selector}"，发送 \`/arvinui sessions ${project.name || project.id}\` 查看列表。`
    await sendCard(client, chatId, hint)
    return
  }
  const target = resolved.match
  const existing = findBoundArvinuiSession(target.id)
  if (existing) {
    await sendCard(client, chatId, `该 Arvin UI 会话已经绑定飞书群聊 **${existing.title}**（\`${existing.chatId}\`）。\n\n请直接打开该群聊；如需重新绑定，请先解散原群后再试。`)
    return
  }
  await bindArvinuiSessionOrFallback(client, chatId, openId, project, target, customTitle || target.title)
}

async function handleArvinuiCommand(client, chatId, openId, args) {
  if (!arvinui.configured) {
    await sendCard(client, chatId, 'Arvin UI 尚未配置。请在 Bridge 环境变量中设置 `ARVINUI_BASE_URL` 和 `ARVINUI_TOKEN` 后重启。')
    return
  }
  const text = String(args ?? '').trim()
  let projects
  let sessions
  try {
    ;[projects, sessions] = await Promise.all([arvinui.listProjects(), arvinui.listSessions()])
  } catch (error) {
    console.error('arvinui list failed:', error?.message ?? error)
    await sendCard(client, chatId, `连接 Arvin UI 失败：${error?.message ?? error}`)
    return
  }
  if (!text || ['projects', 'list', 'ls'].includes(text.toLowerCase())) {
    await sendCard(client, chatId, formatArvinuiProjectsMarkdown(projects, sessions))
    return
  }
  const firstSpace = text.search(/\s/)
  const head = (firstSpace < 0 ? text : text.slice(0, firstSpace)).toLowerCase()
  const tail = firstSpace < 0 ? '' : text.slice(firstSpace).trim()

  if (head === 'sessions') {
    if (!tail) {
      await sendCard(client, chatId, '用法：`/arvinui sessions <项目>`')
      return
    }
    const parsed = parseArvinuiProjectPrefix(tail, projects)
    if (!parsed) {
      await sendCard(client, chatId, `没找到 Arvin UI 项目 "${tail}"，发送 \`/arvinui projects\` 查看列表。`)
      return
    }
    if (!parsed.rest) {
      await sendCard(client, chatId, formatArvinuiSessionsMarkdown(parsed.project, sessions))
      return
    }
    if (/^new(?:\s|$)/i.test(parsed.rest)) {
      const parts = splitArvinuiPipe(parsed.rest.replace(/^new\b/i, '').trim())
      const customTitle = parts.left || parts.right
      await createArvinuiNewSession(client, chatId, openId, parsed.project, customTitle)
      return
    }
    const parts = splitArvinuiPipe(parsed.rest)
    await useArvinuiSession(client, chatId, openId, parsed.project, sessions, parts.left, parts.right)
    return
  }

  if (head === 'new') {
    const parts = splitArvinuiPipe(tail)
    if (!parts.left) {
      await sendCard(client, chatId, '用法：`/arvinui new <项目> [| 群标题]`，先用 `/arvinui projects` 查看项目。')
      return
    }
    const resolved = resolveArvinuiProjectSelector(parts.left, projects)
    if (!resolved.match) {
      const hint = resolved.matches?.length > 1
        ? `匹配到多个项目，请用编号或更完整的路径：\n\n${resolved.matches.map(item => `- ${projects.indexOf(item) + 1}. ${item.name || item.id}`).join('\n')}`
        : `没找到 Arvin UI 项目 "${parts.left}"，发送 \`/arvinui projects\` 查看列表。`
      await sendCard(client, chatId, hint)
      return
    }
    await createArvinuiNewSession(client, chatId, openId, resolved.match, parts.right)
    return
  }

  if (head === 'use') {
    const parts = splitArvinuiPipe(tail)
    const parsed = parseArvinuiProjectPrefix(parts.left, projects)
    if (!parsed) {
      await sendCard(client, chatId, '用法：`/arvinui use <项目> <会话编号|标题|ID前缀> [| 群标题]`，先用 `/arvinui sessions <项目>` 查看会话。')
      return
    }
    if (!parsed.rest) {
      await sendCard(client, chatId, '请提供要复用的会话编号/标题/ID 前缀，先用 `/arvinui sessions <项目>` 查看列表。')
      return
    }
    await useArvinuiSession(client, chatId, openId, parsed.project, sessions, parsed.rest, parts.right)
    return
  }

  const parsed = parseArvinuiProjectPrefix(text, projects)
  if (parsed && !parsed.rest) {
    await sendCard(client, chatId, formatArvinuiSessionsMarkdown(parsed.project, sessions))
    return
  }
  await sendCard(client, chatId, [
    '**Arvin UI 命令**',
    '',
    '- `/arvinui projects` 列出项目',
    '- `/arvinui sessions <项目>` 列出项目会话',
    '- `/arvinui new <项目> [| 群标题]` 创建群聊和新会话',
    '- `/arvinui use <项目> <会话编号|标题|ID前缀> [| 群标题]` 创建群聊并复用已有会话',
    '- `/arvinui sessions <项目> new [| 群标题]` 创建新会话群',
    '- `/arvinui sessions <项目> <会话编号> [| 群标题]` 复用已有会话群',
  ].join('\n'))
}

function modelLabel(entry) {
  if (!entry) return ''
  const name = entry.name || entry.id || ''
  const id = entry.id || ''
  if (name && id && name !== id) return `${name}（\`${id}\`）`
  return `\`${id || name}\``
}

function modelRouteLabel(entry) {
  if (!entry) return ''
  return `\`${entry.provider || cfg.provider}/${entry.id || ''}\``
}

function resolveModelSelector(selector, models) {
  const value = String(selector ?? '').trim()
  if (!value) return { matches: [] }
  if (/^\d+$/.test(value)) {
    const index = Number(value) - 1
    return index >= 0 && index < models.length ? { match: models[index] } : { matches: [] }
  }
  const routeOf = model => `${model.provider}/${model.id}`
  const exact = models.find(model =>
    model.id === value || model.name === value || routeOf(model) === value || `${model.provider}/${model.name}` === value)
  if (exact) return { match: exact }
  const lower = value.toLowerCase()
  const exactLower = models.find(model =>
    [model.id, model.name, routeOf(model), `${model.provider}/${model.name}`]
      .some(candidate => String(candidate ?? '').toLowerCase() === lower))
  if (exactLower) return { match: exactLower }
  const matches = models.filter(model =>
    [model.id, model.name, model.provider, model.providerName, routeOf(model)]
      .some(candidate => String(candidate ?? '').toLowerCase().includes(lower)))
  return matches.length === 1 ? { match: matches[0] } : { matches }
}

function selectableModels(catalog) {
  const models = Array.isArray(catalog?.models) ? catalog.models : []
  const defaultProvider = catalog?.defaultProvider || cfg.provider
  const preferred = models.filter(model => model.provider === defaultProvider)
  return preferred.length > 0 ? preferred : models
}

function formatModelsMarkdown(catalog, session) {
  const models = selectableModels(catalog)
  const defaultProvider = catalog?.defaultProvider || cfg.provider
  const defaultModel = catalog?.defaultModel || cfg.model
  const currentProvider = session && session.engine !== 'arvinui' ? (session.provider || cfg.provider) : defaultProvider
  const currentModel = session && session.engine !== 'arvinui' ? (session.model || cfg.model) : defaultModel
  const defaultEntry = models.find(model => model.provider === defaultProvider && model.id === defaultModel)
  const lines = [
    '**可用模型**',
    '',
    `默认：${defaultEntry ? modelLabel(defaultEntry) : `\`${defaultProvider}/${defaultModel}\``}`,
    '',
  ]
  if (models.length === 0) {
    lines.push('当前没有可用模型。')
  } else {
    models.forEach((model, index) => {
      const marks = []
      if (model.provider === defaultProvider && model.id === defaultModel) marks.push('默认')
      if (model.provider === currentProvider && model.id === currentModel) marks.push('当前')
      const caps = Array.isArray(model.inputModalities) && model.inputModalities.includes('image') ? ' · 支持图片' : ''
      const providerName = model.providerName && model.providerName !== model.provider ? ` · ${model.providerName}` : ''
      lines.push(`${index + 1}. **${model.name || model.id}**${marks.length ? ` · ${marks.join(' / ')}` : ''}`)
      lines.push(`   ${modelRouteLabel(model)}${providerName}${caps}`)
    })
  }
  lines.push('', '`/model <编号|模型名称|模型ID>` 切换当前会话模型；`/model default` 恢复默认。')
  return lines.join('\n')
}

async function handleModelCommand(client, chatId, selector) {
  const session = activeSessionOf(chatId)
  if (!session) {
    await sendCard(client, chatId, '当前还没有会话，请先发消息或 `/new` 创建会话后再选择模型。')
    return
  }
  if (session.engine === 'arvinui') {
    await sendCard(client, chatId, '当前是 Arvin UI 会话，模型由 Arvin UI 自己的配置管理；`/models` 和 `/model` 只对 DSH 会话生效。', sessionFooter(session))
    return
  }
  let catalog
  try {
    catalog = await runtime.listModels()
  } catch (error) {
    console.error('list models failed:', error?.message ?? error)
    await sendCard(client, chatId, `读取模型列表失败：${error?.message ?? error}`, sessionFooter(session))
    return
  }
  const models = selectableModels(catalog)
  const raw = String(selector ?? '').trim()
  if (!raw) {
    const currentProvider = session.provider || cfg.provider
    const currentModel = session.model || cfg.model
    const current = models.find(model => model.provider === currentProvider && model.id === currentModel)
    await sendCard(client, chatId, [
      '**当前模型**',
      '',
      `- 会话：**${session.title}**`,
      `- 模型：${current ? (current.name || current.id) : `\`${currentModel}\``}`,
      `- 路由：${modelRouteLabel(current ?? { provider: currentProvider, id: currentModel })}`,
      ...(session.modelName && !current ? [`- 名称：${session.modelName}`] : []),
      '',
      '发送 `/models` 查看可用模型；`/model <编号|模型名称|模型ID>` 切换；`/model default` 恢复默认。',
    ].join('\n'), sessionFooter(session))
    return
  }
  let target
  if (['default', '默认'].includes(raw.toLowerCase())) {
    const defaultProvider = catalog?.defaultProvider || cfg.provider
    const defaultModel = catalog?.defaultModel || cfg.model
    target = models.find(model => model.provider === defaultProvider && model.id === defaultModel)
      ?? { provider: defaultProvider, id: defaultModel, name: defaultModel }
  } else {
    const resolved = resolveModelSelector(raw, models)
    if (!resolved.match) {
      const hint = resolved.matches?.length > 1
        ? `匹配到多个模型，请用编号或更完整名称：\n\n${resolved.matches.map(model => `- ${models.indexOf(model) + 1}. ${model.name || model.id}（\`${model.provider}/${model.id}\`）`).join('\n')}`
        : `没找到模型 "${raw}"，发送 \`/models\` 查看可用列表。`
      await sendCard(client, chatId, hint, sessionFooter(session))
      return
    }
    target = resolved.match
  }
  try {
    const selected = await runtime.selectSessionModel(session.id, { provider: target.provider, model: target.id })
    session.provider = selected?.provider || target.provider
    session.model = selected?.model || target.id
    session.modelName = target.name || target.id
    session.updatedAt = nowIso()
    await saveState()
    const effect = sessionQueues.has(session.id)
      ? '当前会话正在处理上一条消息，新模型将在下一轮生效。'
      : '新模型将从下一轮请求开始生效。'
    await sendCard(client, chatId, [
      '**模型已切换**',
      '',
      `- 会话：**${session.title}**`,
      `- 模型：${target.name || target.id}`,
      `- 路由：${modelRouteLabel(target)}`,
      '',
      effect,
    ].join('\n'), sessionFooter(session))
  } catch (error) {
    console.error('select model failed:', error?.message ?? error)
    await sendCard(client, chatId, `切换模型失败：${error?.message ?? error}`, sessionFooter(session))
  }
}

function webLogPath() {
  return process.env.DSH_WEB_LOG || path.join(cfg.repo, 'deploy', 'remote-web', 'web.log')
}

async function callWebRemote(method, args) {
  const logText = readFileSync(webLogPath(), 'utf8')
  const tokenRe = /dsh web: (https?:\/\/[^\s]+\/\?token=([A-Za-z0-9_-]+))/g
  let match
  for (const item of logText.matchAll(tokenRe)) match = item
  if (!match) throw new Error(`no launch token URL in ${webLogPath()}`)
  const parsed = new URL(match[1])
  const origin = parsed.origin
  const token = match[2]
  const login = await fetch(`${origin}/?token=${encodeURIComponent(token)}`, { redirect: 'manual' })
  const cookie = (login.headers.get('set-cookie') ?? '').split(';')[0]
  if (!cookie) throw new Error(`web login failed (HTTP ${login.status})`)
  const rpcId = randomUUID()
  const response = await fetch(`${origin}/api/${method}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', cookie },
    body: JSON.stringify({ type: 'client-request', rpcId, method, payload: { args } }),
  })
  if (!response.ok) throw new Error(`web API ${method} HTTP ${response.status}`)
  const body = await response.json()
  if (body?.result?.ok === false) {
    throw new Error(`${method}: ${body.result.error?.code ?? 'error'} ${body.result.error?.message ?? ''}`.trim())
  }
  return body?.result?.value
}

async function attachSessionToWorkspace(session) {
  if (!session || !session.workspaceId || session.workspaceAttached) return
  if (session.engine === 'arvinui') return
  if (path.resolve(projectsHomeDir()) !== path.resolve(dshHomeDir())) {
    log('skip workspace attach: projects home differs from session home', session.id)
    return
  }
  try {
    await callWebRemote('workspace/attachSession', {
      request: { workspaceId: session.workspaceId, sessionId: session.id },
    })
    session.workspaceAttached = true
    session.updatedAt = nowIso()
    await saveState()
    log('attached session to workspace', session.id, session.workspaceId)
  } catch (error) {
    console.error('attach session to workspace failed:', session.id, error?.message ?? error)
  }
}

const backgroundTurns = new Map()

function chatIdForSession(session) {
  if (!session) return undefined
  if (session.chatType === 'group' && session.chatId) return session.chatId
  return session.controlChatId ?? session.chatId ?? undefined
}

function ensureBackgroundTurn(client, sessionId) {
  let bg = backgroundTurns.get(sessionId)
  if (bg) return bg
  const session = state.sessions[sessionId]
  if (!session) return undefined
  const chatId = chatIdForSession(session)
  if (!chatId) return undefined
  const footer = sessionFooter(session)
  bg = {
    session,
    chatId,
    footer,
    messages: [],
    presented: [],
    progress: createProgressNotifier(client, chatId, footer, '定时任务 · 进度'),
    chain: Promise.resolve(),
  }
  backgroundTurns.set(sessionId, bg)
  bg.chain = sendCard(client, chatId, '定时任务开始执行，请稍候…', footer, { title: '定时任务 · 处理中', template: 'grey' })
    .catch(error => console.error('background card init failed:', error))
  return bg
}

async function finalizeBackgroundTurn(client, bg, turnEnd) {
  const result = formatPromptOutcome({
    messages: bg.messages,
    presented: bg.presented,
    turnEnd,
    timedOut: false,
  })
  const deliverables = collectDeliverables(result, result.text ?? '')
  const parsedFinal = extractCardDirective(prettifyLocalImageLinks(
    result.text || (deliverables.length > 0 ? '已生成交付文件。' : '(空响应)'),
  ))
  const finalText = prepareFeishuMarkdown(parsedFinal.markdown)
  const header = result.ok
    ? {
        title: parsedFinal.header?.title || 'DeepSeek Harness · 定时推送',
        template: parsedFinal.header?.template || 'blue',
      }
    : { title: '定时任务 · 处理失败', template: 'red' }
  await bg.progress.stop()
  await bg.chain.catch(() => {})
  await sendCard(client, bg.chatId, finalText, bg.footer, header)
  if (deliverables.length > 0) await sendDeliverables(client, bg.chatId, deliverables, bg.footer)
  bg.session.updatedAt = nowIso()
  await saveState()
}

function setupBackgroundTurns(client) {
  runtime.setObserver((message) => {
    if (message.type !== 'event') return
    const { sessionId, event } = message
    if (!event) return
    if (event.type === 'turn/start') {
      ensureBackgroundTurn(client, sessionId)
      return
    }
    if (event.type === 'assistant/message') {
      const bg = ensureBackgroundTurn(client, sessionId)
      if (!bg) return
      const text = (event.data?.message?.content ?? [])
        .filter(block => block.type === 'text' && typeof block.text === 'string')
        .map(block => block.text)
        .join('')
        .trim()
      if (!text) return
      bg.messages.push(text)
      bg.progress.update(text)
      return
    }
    if (event.type === 'deliverables/presented') {
      const bg = ensureBackgroundTurn(client, sessionId)
      if (!bg) return
      for (const file of event.data?.files ?? []) {
        if (file && typeof file.path === 'string') bg.presented.push({ path: file.path, description: file.description })
      }
      return
    }
    if (event.type === 'turn/end') {
      const bg = backgroundTurns.get(sessionId)
      if (!bg) return
      backgroundTurns.delete(sessionId)
      bg.chain = bg.chain
        .then(() => finalizeBackgroundTurn(client, bg, event.data?.reason))
        .catch(error => console.error('background finalize failed:', error))
    }
  })
}

async function renameSession(client, session, title) {
  const clean = String(title ?? '').trim().slice(0, 60)
  if (!clean) throw new Error('标题不能为空')
  if (session.chatType === 'group' && session.chatId) {
    await updateFeishuGroupName(client, session.chatId, clean)
  }
  session.title = clean
  session.titleAuto = false
  session.updatedAt = nowIso()
  await saveState()
  await syncDshTitle(session, clean)
}

async function createSessionWithGroup(client, invokingChatId, openId, title, options = {}) {
  const controlChatId = controlChatIdOf(invokingChatId)
  const cleanTitle = typeof title === 'string' ? title.trim().slice(0, 60) : ''
  const initialTitle = cleanTitle || defaultSessionTitle()
  const groupChatId = await createFeishuGroup(client, initialTitle, openId)
  const session = await createSessionRecord(controlChatId, initialTitle, {
    chatType: 'group',
    chatId: groupChatId,
    ownerOpenId: openId,
    controlChatId,
    cwd: options.cwd,
    workspaceId: options.workspaceId,
  })
  state.chats[groupChatId] = {
    activeSessionId: session.id,
    sessionIds: [session.id],
    controlChatId,
  }
  await saveState()
  return { session, groupChatId }
}

function isAllowed(openId, chatId) {
  if (cfg.allowedOpenIds.length > 0 && !cfg.allowedOpenIds.includes(openId)) return false
  if (cfg.allowedChatIds.length > 0 && !cfg.allowedChatIds.includes(chatId)) return false
  return true
}

async function sendText(client, chatId, text) {
  const chunks = splitText(text, 3000)
  for (const chunk of chunks) {
    let lastError
    for (let attempt = 1; attempt <= 3; attempt += 1) {
      try {
        const res = await client.im.message.create({
          params: { receive_id_type: 'chat_id' },
          data: { receive_id: chatId, msg_type: 'text', content: JSON.stringify({ text: chunk }) },
        })
        if (res?.code !== undefined && res.code !== 0) {
          lastError = new Error(`feishu send error code=${res.code} msg=${res.msg}`)
        } else {
          lastError = undefined
          break
        }
      } catch (error) {
        lastError = error
      }
      if (attempt < 3) await sleep(attempt * 500)
    }
    if (lastError) console.error('[feishu send failed]', chatId, lastError.message)
  }
}

function errorDetailOf(error) {
  const data = error?.response?.data
  return data ? `${error?.message ?? error}: ${JSON.stringify(data).slice(0, 300)}` : String(error?.message ?? error)
}

/** Wrap bare http(s) URLs in Markdown links while leaving fenced code blocks untouched. */
function linkifyBareUrls(markdown) {
  return String(markdown ?? '').split(/(```[\s\S]*?```)/g).map((part, index) => {
    if (index % 2 === 1) return part
    return part.replace(/(^|[^(!\["'<])(https?:\/\/[^\s<>()\]]+)/g, (match, prefix, url) => `${prefix}[${url}](${url})`)
  }).join('')
}

function splitTableRow(line) {
  let text = String(line ?? '').trim()
  if (text.startsWith('|')) text = text.slice(1)
  if (text.endsWith('|')) text = text.slice(0, -1)
  return text.split(/(?<!\\)\|/).map(cell => cell.replace(/\\\|/g, '|').trim())
}

function isMarkdownTableSeparator(line) {
  return /^\s*\|?\s*:?-{3,}:?\s*(\|\s*:?-{3,}:?\s*)+\|?\s*$/.test(line)
}

function isMarkdownTableRow(line) {
  return /^\s*\|.*\|\s*$/.test(line)
}

function formatMarkdownTable(lines) {
  const rows = lines.filter((_, index) => index !== 1).map(splitTableRow)
  if (rows.length < 2) return lines
  const header = rows[0]
  const data = rows.slice(1)
  const out = []
  for (const cells of data) {
    if (!cells.some(Boolean)) continue
    const first = cells[0] || ''
    const rest = cells.slice(1).map((cell, index) => {
      const key = header[index + 1]?.trim()
      return key ? `${key}：${cell}` : cell
    }).filter(Boolean)
    if (first && rest.length) out.push(`- **${first}**：${rest.join('；')}`)
    else if (first) out.push(`- **${first}**`)
    else if (rest.length) out.push(`- ${rest.join('；')}`)
  }
  return out.length ? out : lines
}

/**
 * Adapt Markdown for Feishu card markdown: headings are rendered as bold
 * section markers and GFM tables are flattened to lists because card markdown
 * does not reliably render ATX headings or tables.
 */
function formatFeishuMarkdown(markdown) {
  const input = String(markdown ?? '').replace(/\r\n?/g, '\n')
  const lines = input.split('\n')
  const out = []
  let inCode = false
  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i]
    if (/^\s*(```+|~~~+)/.test(line)) {
      inCode = !inCode
      out.push(line)
      continue
    }
    if (inCode) {
      out.push(line)
      continue
    }
    if (isMarkdownTableRow(line) && i + 1 < lines.length && isMarkdownTableSeparator(lines[i + 1])) {
      const tableLines = [line, lines[i + 1]]
      i += 2
      while (i < lines.length && isMarkdownTableRow(lines[i])) {
        tableLines.push(lines[i])
        i += 1
      }
      i -= 1
      if (out.length && out[out.length - 1].trim() !== '') out.push('')
      out.push(...formatMarkdownTable(tableLines))
      if (i + 1 < lines.length && lines[i + 1].trim() !== '') out.push('')
      continue
    }
    const heading = /^\s{0,3}(#{1,6})\s+(.+?)\s*#*\s*$/.exec(line)
    if (heading) {
      const level = heading[1].length
      const title = heading[2].trim()
      if (!title) {
        out.push('')
        continue
      }
      const prefix = level <= 1 ? '▊ ' : level === 2 ? '▍ ' : '· '
      if (out.length && out[out.length - 1].trim() !== '') out.push('')
      out.push(`**${prefix}${title}**`)
      if (i + 1 < lines.length && lines[i + 1].trim() !== '') out.push('')
      continue
    }
    out.push(line)
  }
  return out.join('\n').replace(/\n{3,}/g, '\n\n').trim()
}

const CARD_TEMPLATES = new Set([
  'blue', 'wathet', 'turquoise', 'green', 'yellow',
  'orange', 'red', 'carmine', 'violet', 'indigo',
  'purple', 'grey',
])

/** Optional AI card directive: <!-- feishu-card {"title":"...","template":"blue"} --> */
function extractCardDirective(markdown) {
  const raw = String(markdown ?? '')
  const match = /^\s*<!--\s*feishu-card\s*(\{[\s\S]*?\})\s*-->\s*/i.exec(raw)
  if (!match) return { markdown: raw }
  try {
    const parsed = JSON.parse(match[1])
    const header = {}
    if (typeof parsed?.title === 'string' && parsed.title.trim()) {
      header.title = parsed.title.trim().slice(0, 60)
    }
    if (typeof parsed?.template === 'string' && CARD_TEMPLATES.has(parsed.template)) {
      header.template = parsed.template
    }
    return {
      markdown: raw.slice(match[0].length),
      ...(Object.keys(header).length ? { header } : {}),
    }
  } catch {
    return { markdown: raw }
  }
}

function prepareFeishuMarkdown(markdown) {
  return linkifyBareUrls(formatFeishuMarkdown(markdown))
}

function buildCard({ markdown, footer, header }) {
  const content = prepareFeishuMarkdown(String(markdown ?? '').trim() || '(空响应)')
  const elements = [{ tag: 'markdown', content }]
  if (footer) elements.push({ tag: 'note', elements: [{ tag: 'plain_text', content: footer }] })
  const card = { config: { wide_screen_mode: true }, elements }
  if (header) {
    card.header = {
      title: { tag: 'plain_text', content: header.title || 'DeepSeek Harness' },
      template: header.template || 'blue',
    }
  }
  return card
}

async function sendInteractiveCard(client, chatId, card, label = 'card') {
  let lastError
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    try {
      const res = await client.im.message.create({
        params: { receive_id_type: 'chat_id' },
        data: { receive_id: chatId, msg_type: 'interactive', content: JSON.stringify(card) },
      })
      if (res?.code !== undefined && res.code !== 0) {
        lastError = new Error(`feishu ${label} error code=${res.code} msg=${res.msg}`)
      } else {
        const messageId = res?.data?.message_id ?? res?.message_id ?? null
        return { ok: true, messageId }
      }
    } catch (error) {
      lastError = error
    }
    if (attempt < 3) await sleep(attempt * 500)
  }
  console.error(`[feishu ${label} send failed]`, chatId, errorDetailOf(lastError))
  return { ok: false, messageId: null }
}

async function patchInteractiveCard(client, messageId, card) {
  let lastError
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    try {
      const res = await client.im.message.patch({
        path: { message_id: messageId },
        data: { content: JSON.stringify(card) },
      })
      if (res?.code !== undefined && res.code !== 0) {
        lastError = new Error(`feishu card patch error code=${res.code} msg=${res.msg}`)
      } else {
        return true
      }
    } catch (error) {
      lastError = error
    }
    if (attempt < 3) await sleep(attempt * 500)
  }
  console.error('[feishu card patch failed]', messageId, errorDetailOf(lastError))
  return false
}

/** Send markdown text as a Feishu interactive card; falls back to plain text on failure. */
async function sendCard(client, chatId, markdown, footer, header) {
  const source = prepareFeishuMarkdown(String(markdown ?? '').trim() || '(空响应)')
  const chunks = splitText(source, 3000)
  for (let index = 0; index < chunks.length; index += 1) {
    const chunk = chunks[index]
    const footerText = footer && index === chunks.length - 1 ? footer : ''
    const card = buildCard({ markdown: chunk, footer: footerText, header })
    const sent = await sendInteractiveCard(client, chatId, card, 'card')
    if (!sent.ok) {
      await sendText(client, chatId, footerText ? `${chunk}\n\n${footerText}` : chunk)
    }
  }
}

/**
 * One evolving bot card per query: grey "处理中" status -> progress updates ->
 * blue final answer, patched in place via im.message.patch. Falls back to
 * separate cards if creation or patching fails.
 */
function createProgressNotifier(client, chatId, footer, title = '进度更新') {
  let lastSentText = ''
  let pendingText = ''
  let lastSentAt = 0
  let timer = null
  let chain = Promise.resolve()

  const flush = () => {
    if (timer) {
      clearTimeout(timer)
      timer = null
    }
    if (!pendingText) return chain
    const text = pendingText
    pendingText = ''
    if (!text || text === lastSentText) return chain
    lastSentText = text
    lastSentAt = Date.now()
    chain = chain
      .then(() => sendCard(client, chatId, text.slice(0, 3000), footer, { title, template: 'grey' }))
      .catch(error => console.error('progress send failed:', error))
    return chain
  }

  return {
    update(progressText) {
      const shown = prettifyLocalImageLinks(progressText).trim()
      if (!shown || shown === lastSentText) return
      pendingText = shown
      const wait = Math.max(0, 2500 - (Date.now() - lastSentAt))
      if (wait === 0) {
        void flush()
      } else if (!timer) {
        timer = setTimeout(() => { timer = null; void flush() }, wait)
      }
    },
    stop() {
      if (timer) {
        clearTimeout(timer)
        timer = null
      }
      pendingText = ''
      return chain
    },
  }
}

function createLiveCard(client, chatId, footer) {
  let messageId = null
  let creationAttempted = false
  let lastKey = ''
  let chain = Promise.resolve()

  function update({ title, template, markdown, footerText = footer }) {
    const source = prepareFeishuMarkdown(String(markdown ?? '').trim() || '(空响应)')
    const chunks = splitText(source, 3000)
    const shown = chunks.length > 1 ? `${chunks[0]}\n…` : chunks[0]
    const key = JSON.stringify([title, template, shown, footerText])
    if (key === lastKey) return chain
    lastKey = key
    chain = chain.then(async () => {
      const card = buildCard({ markdown: shown, footer: footerText, header: { title, template } })
      if (messageId) {
        if (await patchInteractiveCard(client, messageId, card)) return
        messageId = null
      }
      if (!creationAttempted) {
        creationAttempted = true
        const sent = await sendInteractiveCard(client, chatId, card, 'status card')
        if (sent.ok && sent.messageId) {
          messageId = sent.messageId
          return
        }
      }
      await sendCard(client, chatId, shown, footerText, { title, template })
    }).catch(error => console.error('live card update failed:', error))
    return chain
  }

  return { update }
}

/** Rewrite absolute local Markdown links into plain text, since Feishu cannot load them. */
function prettifyLocalImageLinks(markdown) {
  let text = String(markdown ?? '').replace(/!\[([^\]]*)\]\(\s*<?(\/[^)\n>]+)>?\s*\)/g, (match, alt, rawPath) => {
    const filePath = rawPath.trim()
    if (!filePath.startsWith('/') || !existsSync(filePath)) return match
    return `**${alt || '图片'}** _（图片已随消息发送）_`
  })
  text = text.replace(/(^|[^!])\[([^\]]+)\]\(\s*<?(\/[^)\n>]+)>?\s*\)/g, (match, prefix, label, rawPath) => {
    const filePath = rawPath.trim()
    if (!filePath.startsWith('/') || !existsSync(filePath)) return match
    return `${prefix}**${label}**`
  })
  return text
}

/** Collect deliverables declared via present, plus local links to deliverable files. */
const IMAGE_EXTENSIONS = new Set(['.jpg', '.jpeg', '.png', '.webp', '.gif', '.bmp', '.ico', '.tif', '.tiff', '.heic'])
const DELIVERABLE_FILE_EXTENSIONS = new Set([
  '.pdf', '.md', '.txt', '.csv', '.json', '.yaml', '.yml', '.xml', '.html', '.rtf',
  '.doc', '.docx', '.odt', '.xls', '.xlsx', '.ods', '.ppt', '.pptx', '.odp',
  '.zip', '.tar', '.gz', '.7z', '.mp3', '.wav', '.m4a', '.mp4', '.mov', '.webm', '.log',
])

function isDeliverablePath(filePath) {
  const ext = path.extname(filePath).toLowerCase()
  return IMAGE_EXTENSIONS.has(ext) || DELIVERABLE_FILE_EXTENSIONS.has(ext)
}

function collectDeliverables(result, finalText) {
  const items = new Map()
  for (const file of result?.presented ?? []) {
    if (!file?.path) continue
    const resolved = path.resolve(file.path)
    items.set(resolved, { path: resolved, description: file.description })
  }
  const linkRe = /(!?)\[([^\]]*)\]\(\s*<?(\/[^)\n>]+)>?\s*\)/g
  let match
  while ((match = linkRe.exec(finalText ?? '')) !== null) {
    const resolved = path.resolve(match[3].trim())
    if (!items.has(resolved) && existsSync(resolved) && isDeliverablePath(resolved)) {
      items.set(resolved, { path: resolved, description: match[2] || undefined })
    }
  }
  return [...items.values()].filter(file => existsSync(file.path))
}

function feishuFileType(filePath) {
  const ext = path.extname(filePath).toLowerCase()
  if (ext === '.pdf') return 'pdf'
  if (ext === '.doc' || ext === '.docx') return 'doc'
  if (ext === '.xls' || ext === '.xlsx') return 'xls'
  if (ext === '.ppt' || ext === '.pptx') return 'ppt'
  if (ext === '.mp4') return 'mp4'
  if (ext === '.opus' || ext === '.ogg') return 'opus'
  return 'stream'
}

function feishuFileMessageType(filePath) {
  const type = feishuFileType(filePath)
  if (type === 'mp4') return 'media'
  if (type === 'opus') return 'audio'
  return 'file'
}

async function sendOneDeliverable(client, chatId, file) {
  const info = statSync(file.path)
  if (!info.isFile()) return
  const ext = path.extname(file.path).toLowerCase()
  if (IMAGE_EXTENSIONS.has(ext) && info.size <= 10 * 1024 * 1024) {
    try {
      const upload = await client.im.image.create({
        data: { image_type: 'message', image: createReadStream(file.path) },
      })
      const key = upload?.image_key ?? upload?.data?.image_key
      if (!key) throw new Error(`no image_key: ${JSON.stringify(upload).slice(0, 200)}`)
      const sent = await client.im.message.create({
        params: { receive_id_type: 'chat_id' },
        data: { receive_id: chatId, msg_type: 'image', content: JSON.stringify({ image_key: key }) },
      })
      if (sent?.code !== undefined && sent.code !== 0) {
        throw new Error(`feishu image send error code=${sent.code} msg=${sent.msg}`)
      }
      log('sent image deliverable', file.path)
      return
    } catch (error) {
      console.error('image deliverable failed, falling back to file upload:', file.path, error?.message ?? error)
    }
  }
  const upload = await client.im.file.create({
    data: { file_type: feishuFileType(file.path), file_name: path.basename(file.path), file: createReadStream(file.path) },
  })
  const key = upload?.file_key ?? upload?.data?.file_key
  if (!key) throw new Error(`no file_key: ${JSON.stringify(upload).slice(0, 200)}`)
  const msgType = feishuFileMessageType(file.path)
  const sent = await client.im.message.create({
    params: { receive_id_type: 'chat_id' },
    data: { receive_id: chatId, msg_type: msgType, content: JSON.stringify({ file_key: key }) },
  })
  if (sent?.code !== undefined && sent.code !== 0) {
    throw new Error(`feishu ${msgType} send error code=${sent.code} msg=${sent.msg}`)
  }
  log(`sent ${msgType} deliverable`, file.path)
}

async function sendDeliverables(client, chatId, files, footer) {
  const seen = new Set()
  for (const file of files ?? []) {
    if (!file?.path || seen.has(file.path)) continue
    seen.add(file.path)
    try {
      if (!existsSync(file.path)) {
        log('presented file missing:', file.path)
        continue
      }
      await sendOneDeliverable(client, chatId, file)
    } catch (error) {
      console.error('send deliverable failed:', file.path, errorDetailOf(error))
      await sendCard(client, chatId, `交付文件发送失败：\`${file.path}\`\n${errorDetailOf(error).slice(0, 500)}`, footer).catch(() => {})
    }
  }
}

function splitText(text, size) {
  const out = []
  let s = String(text ?? '')
  if (!s) return ['']
  while (s.length > size) {
    let cut = s.lastIndexOf('\n', size)
    if (cut < size * 0.5) cut = size
    out.push(s.slice(0, cut))
    s = s.slice(cut).replace(/^\n+/, '')
  }
  out.push(s)
  return out
}

function extractPostText(contentObj) {
  const parts = []
  if (typeof contentObj?.title === 'string' && contentObj.title.trim()) parts.push(contentObj.title.trim())
  for (const line of contentObj?.content ?? []) {
    if (!Array.isArray(line)) continue
    const lineText = line.map(el => {
      if (el?.tag === 'text' || el?.tag === 'a') return el.text ?? el.href ?? ''
      if (el?.tag === 'at') return el.user_id ? `@${el.user_id}` : ''
      return ''
    }).join('')
    if (lineText.trim()) parts.push(lineText)
  }
  return parts.join('\n')
}

function sanitizeFilePath(name) {
  const base = path.basename(String(name || 'file')).replace(/[^\w.\-]+/g, '_')
  return base.slice(0, 120) || 'file'
}

async function downloadResource(client, messageId, fileKey, type, destPath) {
  await mkdir(path.dirname(destPath), { recursive: true })
  const res = await client.im.messageResource.get({
    path: { message_id: messageId, file_key: fileKey },
    params: { type },
  })
  await res.writeFile(destPath)
  return destPath
}

async function buildPromptInput(client, message) {
  const messageId = message.message_id
  const msgType = message.message_type
  const raw = message.content ?? '{}'
  let contentObj = {}
  try { contentObj = JSON.parse(raw) } catch {}
  const attachments = []
  let text = ''

  if (msgType === 'text') {
    text = contentObj.text ?? ''
  } else if (msgType === 'post') {
    text = extractPostText(contentObj)
  } else if (msgType === 'image') {
    const key = contentObj.image_key
    if (key) {
      const dest = path.join(cfg.workspace, 'inbox', 'feishu', messageId, key)
      await downloadResource(client, messageId, key, 'image', dest)
      attachments.push(`图片已保存到本机: ${dest}`)
    }
  } else if (msgType === 'file') {
    const key = contentObj.file_key
    const name = sanitizeFilePath(contentObj.file_name || key)
    if (key) {
      const dest = path.join(cfg.workspace, 'inbox', 'feishu', messageId, name)
      await downloadResource(client, messageId, key, 'file', dest)
      attachments.push(`文件已保存到本机: ${dest}`)
    }
  } else if (msgType === 'media') {
    const key = contentObj.file_key
    const name = sanitizeFilePath(contentObj.file_name || key)
    if (key) {
      const dest = path.join(cfg.workspace, 'inbox', 'feishu', messageId, name)
      await downloadResource(client, messageId, key, 'file', dest)
      attachments.push(`媒体文件已保存到本机: ${dest}`)
    }
  } else if (msgType === 'audio') {
    text = '（用户发来语音消息；当前未启用语音识别，请用手机输入法转文字后发送）'
  } else {
    text = `[暂不支持的消息类型: ${msgType}]`
  }

  // Strip Feishu mention placeholders like @_user_1.
  for (const m of message.mentions ?? []) {
    if (m?.key) text = text.split(m.key).join('')
  }
  text = text.trim()
  if (attachments.length > 0) {
    text = [text, ...attachments.map(a => `[附件] ${a}`)].filter(Boolean).join('\n')
    text += '\n\n请处理以上内容；如需读取图片，请使用 read_image 工具读取上面的本机路径。'
  }
  return text
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

const runtime = new DshRuntime({
  repo: cfg.repo,
  workspace: cfg.workspace,
  profile: cfg.profile,
  provider: cfg.provider,
  model: cfg.model,
  permissionMode: cfg.permissionMode,
  timeZone: cfg.timeZone,
  timeoutMs: cfg.timeoutMs,
  autoApprove: cfg.autoApprove,
  proxy: cfg.proxy,
  noProxy: cfg.noProxy,
})

const arvinui = new ArvinuiClient({
  baseUrl: cfg.arvinuiBaseUrl,
  token: cfg.arvinuiToken,
  timeoutMs: cfg.arvinuiTimeoutMs,
})

const sessionQueues = new Map()
function enqueue(sessionId, fn) {
  const prev = sessionQueues.get(sessionId) ?? Promise.resolve()
  const next = prev.catch(() => {}).then(fn)
  sessionQueues.set(sessionId, next)
  next.finally(() => {
    if (sessionQueues.get(sessionId) === next) sessionQueues.delete(sessionId)
  }).catch(() => {})
  return next
}

const seenMessages = new Set()
function rememberMessage(id) {
  if (seenMessages.has(id)) return false
  seenMessages.add(id)
  if (seenMessages.size > 2000) {
    const first = seenMessages.values().next().value
    seenMessages.delete(first)
  }
  return true
}

async function handleImmediateCommand(client, chatId, text, openId) {
  const trimmed = text.trim()
  const lower = trimmed.toLowerCase()

  if (lower === '/help' || lower === 'help') {
    await sendCard(client, chatId, HELP_TEXT)
    return true
  }

  if (lower === '/whoami') {
    const session = activeSessionOf(chatId)
    await sendCard(client, chatId, [
      '**当前身份**',
      `- open_id: \`${openId || '(unknown)'}\``,
      `- chat_id: \`${chatId}\``,
      `- 聊天类型: ${isBoundGroupChat(chatId) ? '独立会话群聊' : '控制/私聊'}`,
      session ? `- 当前会话: ${session.title}（\`${session.id}\`）` : '- 当前会话: 无',
    ].join('\n'))
    return true
  }

  if (lower === '/projects') {
    await sendCard(client, chatId, formatProjectsMarkdown(chatId))
    return true
  }

  if (lower === '/schedules' || lower === '/schedule list') {
    await sendCard(client, chatId, formatSchedulesMarkdown())
    return true
  }

  if (lower === '/models' || lower === '/model list' || lower === '/model models') {
    const session = activeSessionOf(chatId)
    if (session?.engine === 'arvinui') {
      await sendCard(client, chatId, '当前是 Arvin UI 会话，模型由 Arvin UI 自己的配置管理；`/models` 只对 DSH 会话生效。', sessionFooter(session))
      return true
    }
    try {
      const catalog = await runtime.listModels()
      await sendCard(client, chatId, formatModelsMarkdown(catalog, session), sessionFooter(session))
    } catch (error) {
      console.error('list models failed:', error?.message ?? error)
      await sendCard(client, chatId, `读取模型列表失败：${error?.message ?? error}`)
    }
    return true
  }

  const modelMatch = /^\/model(?:\s+([\s\S]+))?$/i.exec(trimmed)
  if (modelMatch) {
    await handleModelCommand(client, chatId, (modelMatch[1] ?? '').trim())
    return true
  }

  const arvinuiMatch = /^\/arvinui(?:\s+([\s\S]+))?$/i.exec(trimmed)
  if (arvinuiMatch) {
    await handleArvinuiCommand(client, chatId, openId, (arvinuiMatch[1] ?? '').trim())
    return true
  }

  const projectMatch = /^\/project(?:\s+([\s\S]+))?$/i.exec(trimmed)
  if (projectMatch) {
    const rest = (projectMatch[1] ?? '').trim()
    if (!rest || rest === 'list' || rest === 'ls') {
      await sendCard(client, chatId, formatProjectsMarkdown(chatId))
      return true
    }
    const projects = readWebProjects()
    const newProjectMatch = /^new(?:\s+([\s\S]+))?$/i.exec(rest)
    if (newProjectMatch) {
      let arg = (newProjectMatch[1] ?? '').trim()
      let customTitle
      const pipe = arg.indexOf('|')
      if (pipe >= 0) {
        customTitle = arg.slice(pipe + 1).trim()
        arg = arg.slice(0, pipe).trim()
      }
      if (!arg) {
        await sendCard(client, chatId, '用法：`/project new <编号|标题|路径> [| 群标题]`，先用 `/projects` 查看列表。')
        return true
      }
      const resolved = resolveProjectSelector(arg, projects)
      if (!resolved.match) {
        const hint = resolved.matches?.length > 1
          ? `匹配到多个项目，请用编号或更完整的路径：\n${resolved.matches.map((item, i) => `- ${projects.indexOf(item) + 1}. ${item.title}`).join('\n')}`
          : `没找到项目 "${arg}"，发送 /projects 查看列表。`
        await sendCard(client, chatId, hint)
        return true
      }
      const project = resolved.match
      if (!existsSync(project.path) || !statSync(project.path).isDirectory()) {
        await sendCard(client, chatId, `项目目录不存在或不是目录：\`${project.path}\``)
        return true
      }
      const title = customTitle || project.title
      try {
        const { session, groupChatId } = await createSessionWithGroup(client, chatId, openId, title, {
          cwd: project.path,
          workspaceId: project.id,
        })
        const footer = sessionFooter(session)
        await sendCard(client, groupChatId, [
          '**项目会话群已创建**',
          '',
          `- 项目：**${project.title}**`,
          `- 目录：\`${project.path}\``,
          `- 会话：**${session.title}**（\`${session.id}\`）`,
          '',
          path.resolve(projectsHomeDir()) === path.resolve(dshHomeDir())
            ? '直接在这个群聊里处理该项目；首次对话后会自动挂到 DSH Web 的对应项目下。'
            : '直接在这个群聊里处理该项目；当前是旧账号独立实例，会话不会出现在 DSH Web 项目下。',
        ].join('\n'), footer)
        await sendCard(client, chatId, `已为项目 **${project.title}** 创建会话群聊 **${session.title}**，请在飞书聊天列表打开。\n\n目录：\`${project.path}\`\n群 ID：\`${groupChatId}\``, footer)
      } catch (error) {
        console.error('create project group failed:', error?.response?.data ?? error?.message ?? error)
        const controlChatId = controlChatIdOf(chatId)
        const session = await createSessionRecord(controlChatId, title, {
          ownerOpenId: openId,
          cwd: project.path,
          workspaceId: project.id,
        })
        await sendCard(client, chatId, `建群失败（${error?.message ?? error}），已在当前聊天创建项目会话 **${session.title}**（目录 \`${project.path}\`）。`, sessionFooter(session))
      }
      return true
    }
    const useMatch = /^use\s+([\s\S]+)$/i.exec(rest)
    const selector = (useMatch ? useMatch[1] : rest).trim()
    const resolved = resolveProjectSelector(selector, projects)
    if (!resolved.match) {
      const hint = resolved.matches?.length > 1
        ? `匹配到多个项目，请用编号或更完整的路径：\n${resolved.matches.map((item, i) => `- ${projects.indexOf(item) + 1}. ${item.title}`).join('\n')}`
        : `没找到项目 "${selector}"，发送 /projects 查看列表。`
      await sendCard(client, chatId, hint)
      return true
    }
    const session = activeSessionOf(chatId)
    if (!session) {
      await sendCard(client, chatId, '当前还没有会话，请先发消息或 `/new` 创建会话。')
      return true
    }
    if (session.engine === 'arvinui') {
      await sendCard(client, chatId, `这是 Arvin UI 会话，工作目录由 Arvin UI 项目决定：\n\n**${session.arvinuiProjectName || '(未知项目)'}**\n\`${session.arvinuiProjectPath || session.cwd || ''}\`\n\nArvin UI 会话不支持在飞书里用 \`/project use\` 切换目录。`, sessionFooter(session))
      return true
    }
    const project = resolved.match
    if (!existsSync(project.path) || !statSync(project.path).isDirectory()) {
      await sendCard(client, chatId, `项目目录不存在或不是目录：\`${project.path}\``)
      return true
    }
    try {
      const actual = await runtime.setWorkingDirectory(session.id, project.path)
      const resolvedPath = typeof actual === 'string' && actual ? actual : project.path
      session.cwd = resolvedPath
      session.updatedAt = nowIso()
      await saveState()
      await sendCard(client, chatId, `当前会话工作目录已切换到项目 **${project.title}**\n\`${resolvedPath}\`\n\n提示：已有会话的 Web 项目归属以创建时目录为准；如需在 Web 项目下显示独立会话，请用 \`/project new ${selector}\` 创建新的群聊会话。`, sessionFooter(session))
    } catch (error) {
      console.error('project use failed:', error?.message ?? error)
      await sendCard(client, chatId, `切换工作目录失败：${error?.message ?? error}`, sessionFooter(session))
    }
    return true
  }

  const newMatch = /^\/(?:new|reset)(?:\s+([\s\S]+))?$/i.exec(trimmed)
  if (newMatch) {
    let title = (newMatch[1] ?? '').trim()
    let modelTarget
    const modelFlag = /(?:^|\s+)--model(?:=|\s+)(\S+)\s*$/i.exec(title)
    if (modelFlag) {
      const selector = modelFlag[1]
      title = title.slice(0, modelFlag.index).trim()
      try {
        const catalog = await runtime.listModels()
        const models = selectableModels(catalog)
        if (['default', '默认'].includes(selector.toLowerCase())) {
          const defaultProvider = catalog?.defaultProvider || cfg.provider
          const defaultModel = catalog?.defaultModel || cfg.model
          modelTarget = models.find(model => model.provider === defaultProvider && model.id === defaultModel)
            ?? { provider: defaultProvider, id: defaultModel, name: defaultModel }
        } else {
          const resolved = resolveModelSelector(selector, models)
          if (!resolved.match) {
            const hint = resolved.matches?.length > 1
              ? `匹配到多个模型，请用编号或更完整名称：\n\n${resolved.matches.map(model => `- ${models.indexOf(model) + 1}. ${model.name || model.id}（\`${model.provider}/${model.id}\`）`).join('\n')}`
              : `没找到模型 "${selector}"，发送 \`/models\` 查看可用列表。`
            await sendCard(client, chatId, hint)
            return true
          }
          modelTarget = resolved.match
        }
      } catch (error) {
        console.error('resolve model for new session failed:', error?.message ?? error)
        await sendCard(client, chatId, `读取模型列表失败：${error?.message ?? error}`)
        return true
      }
    }
    try {
      const { session, groupChatId } = await createSessionWithGroup(client, chatId, openId, title)
      let modelLine = ''
      if (modelTarget) {
        try {
          const selected = await runtime.selectSessionModel(session.id, { provider: modelTarget.provider, model: modelTarget.id })
          session.provider = selected?.provider || modelTarget.provider
          session.model = selected?.model || modelTarget.id
          session.modelName = modelTarget.name || modelTarget.id
          session.updatedAt = nowIso()
          await saveState()
          modelLine = `\n- 模型：${modelTarget.name || modelTarget.id}（\`${session.provider}/${session.model}\`）`
        } catch (error) {
          console.error('apply model to new session failed:', error?.message ?? error)
          await sendCard(client, groupChatId, `会话已创建，但设置模型失败：${error?.message ?? error}`)
        }
      }
      const footer = sessionFooter(session)
      await sendCard(client, groupChatId, [
        '**新会话已创建**',
        '',
        `- 标题：**${session.title}**`,
        `- ID：\`${session.id}\`${modelLine}`,
        '',
        '直接在这个群聊里发消息即可。',
        '在飞书群设置里修改群名称会自动同步为会话名；也可以发送 `/title <新标题>`。',
      ].join('\n'), footer)
      await sendCard(client, chatId, `已创建新会话群聊 **${session.title}**，请在飞书聊天列表打开这个群聊开始对话。\n\n群 ID：\`${groupChatId}\`${modelLine}`, footer)
    } catch (error) {
      console.error('create session group failed:', error?.response?.data ?? error?.message ?? error)
      const controlChatId = controlChatIdOf(chatId)
      const session = await createSessionRecord(controlChatId, title, { ownerOpenId: openId })
      let modelLine = ''
      if (modelTarget) {
        try {
          const selected = await runtime.selectSessionModel(session.id, { provider: modelTarget.provider, model: modelTarget.id })
          session.provider = selected?.provider || modelTarget.provider
          session.model = selected?.model || modelTarget.id
          session.modelName = modelTarget.name || modelTarget.id
          session.updatedAt = nowIso()
          await saveState()
          modelLine = `\n模型：${modelTarget.name || modelTarget.id}（\`${session.provider}/${session.model}\`）`
        } catch (modelError) {
          console.error('apply model to fallback session failed:', modelError?.message ?? modelError)
          modelLine = `\n模型设置失败：${modelError?.message ?? modelError}`
        }
      }
      await sendCard(client, chatId, `建群失败（${error?.message ?? error}），已在当前聊天创建会话 **${session.title}**。${modelLine}`, sessionFooter(session))
    }
    return true
  }

  if (lower === '/sessions' || lower === '/list') {
    const controlChatId = controlChatIdOf(chatId)
    const list = sessionsOfChat(controlChatId)
    await Promise.allSettled(list.filter(s => s.chatType === 'group' && s.chatId).map(s => refreshGroupTitle(client, s)))
    if (list.length === 0) {
      await sendCard(client, chatId, '还没有会话。直接发一条消息会自动创建，或发送 `/new [标题]` 新建会话群聊。')
      return true
    }
    const current = activeSessionOf(chatId)
    const lines = ['**会话列表**', '']
    list.forEach((s, i) => {
      const active = s.id === current?.id ? ' **← 当前**' : ''
      const kind = s.chatType === 'group' ? '群聊' : '私聊'
      const engine = s.engine === 'arvinui' ? `Arvin UI${s.arvinuiProjectName ? ` · ${s.arvinuiProjectName}` : ''}` : 'DSH'
      lines.push(`${i + 1}. **${s.title}**${active}`)
      const modelInfo = s.engine === 'arvinui' ? '' : ` · 模型 ${s.modelName || s.model || cfg.model}`
      lines.push(`   ${kind} · ${engine}${modelInfo} · \`${s.id}\` · 更新于 ${formatTimestamp(s.updatedAt)}`)
    })
    lines.push('', '`/new [标题]` 新建会话群聊；在主私聊可用 `/switch <编号>` 切换当前会话。')
    await sendCard(client, chatId, lines.join('\n'))
    return true
  }

  if (lower === '/status' || lower === '/current') {
    const session = activeSessionOf(chatId)
    if (!session) {
      await sendCard(client, chatId, '当前还没有会话。直接发一条消息会自动创建，或发送 `/new [标题]` 新建会话群聊。')
      return true
    }
    if (session.chatType === 'group' && session.chatId) await refreshGroupTitle(client, session).catch(() => {})
    const { index, total } = sessionSummary(session)
    const running = [...sessionQueues.keys()].length
    const totalSessions = sessionsOfChat(controlChatIdOf(chatId)).length
    const isArvinui = session.engine === 'arvinui'
    const lines = [
      `**当前会话**：${session.title}（${index}/${total}）`,
      `- ID：\`${session.id}\``,
      `- 类型：${session.chatType === 'group' ? `群聊（\`${session.chatId}\`）` : '私聊'}`,
      `- 当前聊天：${isBoundGroupChat(chatId) ? '独立会话群聊' : '控制/私聊'}`,
      `- 状态：${sessionQueues.has(session.id) ? '处理中' : '空闲'}`,
      `- 会话总数：${totalSessions}（运行中 ${running} 个）`,
      `- 引擎：${isArvinui ? 'Arvin UI' : 'DeepSeek Harness'}`,
    ]
    if (isArvinui) {
      lines.push(
        `- Arvin UI 项目：**${session.arvinuiProjectName || '(未知)'}**`,
        `- Arvin UI 会话：\`${session.arvinuiSessionId || '(未知)'}\``,
        `- 项目目录：\`${session.arvinuiProjectPath || session.cwd || ''}\``,
        '- 权限：完全访问（bypassPermissions）',
      )
    } else {
      const modelRoute = `${session.provider || cfg.provider} / ${session.model || cfg.model}`
      lines.push(
        `- 模型：${session.modelName ? `${session.modelName}（${modelRoute}）` : modelRoute}`,
        `- 工作目录：${session.cwd ?? cfg.workspace}`,
        `- 权限：${cfg.permissionMode}`,
      )
    }
    await sendCard(client, chatId, lines.join('\n'), sessionFooter(session))
    return true
  }

  const switchMatch = /^\/(?:switch|use)\s+([\s\S]+)$/i.exec(trimmed)
  if (switchMatch) {
    if (isBoundGroupChat(chatId)) {
      await sendCard(client, chatId, '这是独立会话群聊，一个群聊对应一个会话。\n\n请在飞书聊天列表直接切换其他会话群；在主私聊里可以用 `/sessions` 和 `/switch` 管理。')
      return true
    }
    const arg = switchMatch[1].trim()
    const controlChatId = controlChatIdOf(chatId)
    const list = sessionsOfChat(controlChatId)
    if (list.length === 0) {
      await sendCard(client, chatId, '还没有会话，无法切换。')
      return true
    }
    let target
    if (/^\d+$/.test(arg)) target = list[Number(arg) - 1]
    if (!target) {
      const matches = list.filter(s =>
        s.id === arg || s.id.startsWith(arg) || s.title === arg || s.title.includes(arg))
      if (matches.length === 1) target = matches[0]
      else if (matches.length > 1) {
        const matchList = matches.map(s => `- ${list.indexOf(s) + 1}. ${s.title}（\`${s.id}\`）`).join('\n')
        await sendCard(client, chatId, `匹配到多个会话，请用编号或更完整的 ID：\n\n${matchList}`)
        return true
      }
    }
    if (!target) {
      await sendCard(client, chatId, `没找到会话 "${arg}"。发送 /sessions 查看列表。`)
      return true
    }
    if (target.chatType === 'group' && target.chatId) await refreshGroupTitle(client, target).catch(() => {})
    chatOf(controlChatId).activeSessionId = target.id
    await saveState()
    const { index, total } = sessionSummary(target)
    const note = target.chatType === 'group' && target.chatId
      ? `\n\n该会话绑定群聊 \`${target.chatId}\`，也可以直接在飞书打开该群聊。`
      : ''
    await sendCard(client, chatId, `已切换到会话 **${target.title}**（${index}/${total}）\n\nID: \`${target.id}\`${note}`, sessionFooter(target))
    return true
  }

  const cwdMatch = /^\/(?:cwd|cd|dir)(?:\s+([\s\S]+))?$/i.exec(trimmed)
  if (cwdMatch) {
    const session = activeSessionOf(chatId)
    if (!session) {
      await sendCard(client, chatId, '当前还没有会话，请先发消息或 `/new` 创建会话。')
      return true
    }
    const arg = (cwdMatch[1] ?? '').trim()
    const currentCwd = session.cwd ?? cfg.workspace
    if (session.engine === 'arvinui') {
      await sendCard(client, chatId, `**Arvin UI 项目目录**\n\`${session.arvinuiProjectPath || currentCwd}\`\n\nArvin UI 会话不支持在飞书里用 \`/cwd\` 切换目录。`, sessionFooter(session))
      return true
    }
    if (!arg) {
      await sendCard(client, chatId, [
        '**当前工作目录**',
        `\`${currentCwd}\``,
        '',
        `用法：\`/cwd <目录路径>\`（绝对路径或相对当前目录），\`/cwd default\` 恢复默认目录 \`${cfg.workspace}\`。`,
      ].join('\n'), sessionFooter(session))
      return true
    }
    let target = (arg === 'default' || arg === 'reset') ? cfg.workspace : arg
    if (target === '~' || target.startsWith('~/')) target = path.join(homedir(), target.slice(1))
    if (!path.isAbsolute(target)) target = path.resolve(currentCwd, target)
    target = path.resolve(target)
    if (!existsSync(target) || !statSync(target).isDirectory()) {
      await sendCard(client, chatId, `目录不存在或不是目录：\`${target}\``, sessionFooter(session))
      return true
    }
    try {
      const actual = await runtime.setWorkingDirectory(session.id, target)
      const resolved = typeof actual === 'string' && actual ? actual : target
      session.cwd = resolved
      session.updatedAt = nowIso()
      await saveState()
      await sendCard(client, chatId, `工作目录已切换为 \`${resolved}\`\n\n后续该会话的工具调用和文件读写将以此为工作目录。`, sessionFooter(session))
    } catch (error) {
      console.error('set working directory failed:', error?.message ?? error)
      await sendCard(client, chatId, `切换工作目录失败：${error?.message ?? error}`, sessionFooter(session))
    }
    return true
  }

  const titleMatch = /^\/(?:title|rename)\s+([\s\S]+)$/i.exec(trimmed)
  if (titleMatch) {
    const session = activeSessionOf(chatId)
    if (!session) {
      await sendCard(client, chatId, '当前还没有会话。')
      return true
    }
    const title = titleMatch[1].trim()
    if (!title) {
      await sendCard(client, chatId, '用法：`/title <新标题>`')
      return true
    }
    try {
      await renameSession(client, session, title)
      const suffix = session.chatId ? '，并已同步修改飞书群名称' : ''
      await sendCard(client, chatId, `会话已重命名为 **${session.title}**${suffix}`, sessionFooter(session))
    } catch (error) {
      console.error('rename failed:', error?.response?.data ?? error?.message ?? error)
      await sendCard(client, chatId, `重命名失败：${error?.message ?? error}`, sessionFooter(session))
    }
    return true
  }

  return false
}

async function handleMessage(client, data) {
  const message = data?.message
  const sender = data?.sender
  log('feishu event received', JSON.stringify({
    message_id: message?.message_id,
    chat_id: message?.chat_id,
    chat_type: message?.chat_type,
    message_type: message?.message_type,
    open_id: sender?.sender_id?.open_id,
    text: typeof message?.content === 'string' ? message.content.slice(0, 120) : undefined,
  }))
  if (!message?.message_id || !message?.chat_id) {
    log('ignored malformed message event')
    return
  }
  const messageId = message.message_id
  const chatId = message.chat_id
  const openId = sender?.sender_id?.open_id ?? ''
  if (!rememberMessage(messageId)) return
  if (!isAllowed(openId, chatId)) {
    log('ignored message from unauthorized sender/chat', openId, chatId)
    return
  }
  const chatType = message.chat_type ?? 'p2p'
  if (chatType !== 'p2p' && cfg.groupRequireMention && !isBoundGroupChat(chatId)) {
    const mentioned = Array.isArray(message.mentions) && message.mentions.length > 0
    log('group message mention check', { chatType, mentioned })
    if (!mentioned) return
  }

  let text
  try {
    text = await buildPromptInput(client, message)
  } catch (error) {
    console.error('parse/download message failed:', error)
    await sendCard(client, chatId, `消息解析失败：${error?.message ?? error}`)
    return
  }
  if (!text) return

  if (await handleImmediateCommand(client, chatId, text, openId)) return

  const boundGroup = isBoundGroupChat(chatId)
  let session
  if (boundGroup) {
    session = activeSessionOf(chatId)
    if (!session) {
      await sendCard(client, chatId, '当前群聊没有绑定会话，请发送 /new 新建会话。')
      return
    }
    await refreshGroupTitle(client, session).catch(() => {})
  } else {
    session = await ensureActiveSession(chatId)
  }

  const trimmed = text.trim()
  const isArvinui = session.engine === 'arvinui'
  const isCommand = trimmed.startsWith('/') && !isArvinui
  if (session.titleAuto && !isCommand) {
    const title = autoTitle(text)
    if (title) {
      try {
        await renameSession(client, session, title)
      } catch (error) {
        console.error('auto rename failed:', error?.response?.data ?? error?.message ?? error)
        session.title = title
        session.titleAuto = false
        session.updatedAt = nowIso()
        await saveState()
      }
    }
  }
  const footer = sessionFooter(session)
  if (sessionQueues.has(session.id)) {
    await sendCard(client, chatId, '当前会话还在处理上一条消息，这条消息已加入该会话队列，稍后按顺序处理。', footer)
  }

  await enqueue(session.id, async () => {
    let progress
    try {
      const blocks = [{ type: 'text', text }]
      if (!isCommand) {
        await sendCard(client, chatId, '收到，正在处理，请稍候。', footer, {
          title: isArvinui ? 'Arvin UI · 已收到' : '已收到',
          template: 'grey',
        })
      }
      log('query', chatId, session.id, isArvinui ? '[arvinui]' : '', isCommand ? trimmed : trimmed.slice(0, 120))

      progress = createProgressNotifier(client, chatId, footer, isArvinui ? 'Arvin UI · 进度更新' : '进度更新')
      const onProgress = (progressText) => progress.update(progressText)

      const result = isArvinui
        ? await arvinui.sendPrompt(session.arvinuiSessionId, text, {
            onProgress,
            timeoutMs: cfg.arvinuiTimeoutMs,
          })
        : await runtime.queryPrompt(session.id, blocks, cfg.timeoutMs, {
            onProgress,
            title: session.title,
            cwd: session.cwd,
          })
      await progress.stop()
      session.updatedAt = nowIso()
      await saveState()
      if (!isArvinui) await attachSessionToWorkspace(session)
      const deliverables = isArvinui ? [] : collectDeliverables(result, result.text ?? '')
      const parsedFinal = extractCardDirective(prettifyLocalImageLinks(
        result.text || (deliverables.length > 0 ? '已生成交付文件。' : '(空响应)'),
      ))
      const finalText = prepareFeishuMarkdown(parsedFinal.markdown)
      const arvinuiTitle = `Arvin UI · ${session.title}`.slice(0, 60)
      const defaultTitle = isArvinui
        ? (result.ok ? arvinuiTitle : 'Arvin UI · 处理失败')
        : (result.ok ? 'DeepSeek Harness' : '处理失败')
      const finalHeader = {
        title: parsedFinal.header?.title || defaultTitle,
        template: parsedFinal.header?.template || (result.ok ? 'blue' : 'red'),
      }
      await sendCard(client, chatId, finalText, footer, finalHeader)
      if (deliverables.length > 0) {
        await sendDeliverables(client, chatId, deliverables, footer)
      }
    } catch (error) {
      console.error('handle message failed:', error)
      const message = `处理失败：${error?.message ?? error}`
      if (progress) await progress.stop().catch(() => {})
      await sendCard(client, chatId, message, footer, { title: '处理失败', template: 'red' }).catch(() => {})
    }
  })
}

async function main() {
  if (!cfg.appId || !cfg.appSecret) {
    console.error('FEISHU_APP_ID / FEISHU_APP_SECRET not configured. Put them in', envFile)
    process.exit(1)
  }
  await loadState()
  await mkdir(cfg.workspace, { recursive: true })
  await mkdir(path.join(cfg.workspace, 'inbox', 'feishu'), { recursive: true })

  const { lark, client, wsAgent, httpInstance } = await initFeishu()
  setupBackgroundTurns(client)

  const eventDispatcher = new lark.EventDispatcher({}).register({
    'im.message.receive_v1': async (data) => {
      // Do not await long-running work here: return immediately so the SDK acks the event.
      handleMessage(client, data).catch(error => console.error('event handler error:', error))
    },
    'im.chat.updated_v1': async (data) => {
      const chatId = data?.chat_id
      if (!chatId || !isBoundGroupChat(chatId)) return
      const session = activeSessionOf(chatId)
      if (session) await refreshGroupTitle(client, session).catch(error => console.error('chat updated refresh failed:', error))
    },
    'im.chat.disbanded_v1': async (data) => {
      if (data?.chat_id) await removeBoundGroupSession(client, data.chat_id, 'disbanded event').catch(error => console.error('disband cleanup failed:', error))
    },
    'im.chat.member.bot.deleted_v1': async (data) => {
      if (data?.chat_id) await removeBoundGroupSession(client, data.chat_id, 'bot removed event').catch(error => console.error('bot removed cleanup failed:', error))
    },
  })

  const wsClient = new lark.WSClient({
    appId: cfg.appId,
    appSecret: cfg.appSecret,
    ...(cfg.domain ? { domain: cfg.domain } : {}),
    ...(httpInstance ? { httpInstance } : {}),
    ...(wsAgent ? { agent: wsAgent } : {}),
    loggerLevel: lark.LoggerLevel?.[process.env.FEISHU_LOG_LEVEL || 'info'] ?? lark.LoggerLevel?.info ?? 3,
    autoReconnect: true,
    handshakeTimeoutMs: 30000,
    onReady: () => log('feishu websocket ready'),
    onError: (error) => console.error('feishu websocket error:', error),
    onReconnecting: () => log('feishu websocket reconnecting'),
    onReconnected: () => log('feishu websocket reconnected'),
  })
  wsClient.start({ eventDispatcher })
  log('bridge started;', 'app=' + cfg.appId, 'workspace=', cfg.workspace, 'model=', `${cfg.provider}/${cfg.model}`)

  // Warm the runtime so the first message is fast; failures are logged per request.
  runtime.start().catch(error => console.error('dsh runtime warmup failed:', error))

  // Keep session titles in sync when the user renames a Feishu session group.
  const titleTimer = setInterval(() => {
    syncGroupTitles(client).catch(error => console.error('syncGroupTitles failed:', error))
  }, 60000)
  titleTimer.unref?.()

  const shutdown = async (signal) => {
    log('shutting down on', signal)
    clearInterval(titleTimer)
    try { wsClient.close?.() } catch {}
    await runtime.shutdown().catch(() => {})
    process.exit(0)
  }
  process.on('SIGINT', () => { shutdown('SIGINT') })
  process.on('SIGTERM', () => { shutdown('SIGTERM') })
}

if (IS_ENTRY) {
  main().catch(error => {
    console.error('bridge fatal:', error)
    process.exit(1)
  })
}

export { DshRuntime, ArvinuiClient, cfg }
