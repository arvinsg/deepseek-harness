/** Publish one new note against the current remote tree without checking out the vault. */
import { execFile } from 'node:child_process'
import { lstat, mkdtemp, rm } from 'node:fs/promises'
import path from 'node:path'
import { promisify } from 'node:util'

const execute = promisify(execFile)

function failure(code) {
  return Object.assign(new Error(code), { code })
}

function gitClient(directory, index) {
  const env = {
    HOME: process.env.HOME, PATH: process.env.PATH, GIT_TERMINAL_PROMPT: '0',
    GIT_LITERAL_PATHSPECS: '1',
  }
  if (index) env.GIT_INDEX_FILE = index
  return async function git(...args) {
    const { stdout } = await execute('git', args, { cwd: directory, env, timeout: 60000 })
    return stdout.trimEnd()
  }
}

/**
 * Keep Git credentials and transport in the private bare repository's config.
 * Each temporary index starts at the fetched main branch, including edits from other devices.
 * @param {string} directory Absolute path to a dedicated bare repository.
 * @returns A publisher serializing pushes to origin/main.
 */
export async function githubNotes(directory) {
  if (!path.isAbsolute(directory)) throw failure('INVALID_GIT_DIR')
  const git = gitClient(directory)
  async function readOrigin() {
    const remote = await git('remote', 'get-url', '--push', '--all', 'origin')
    const match = /^(?:git@github\.com:|https:\/\/github\.com\/)([\w.-]+\/[\w.-]+?)\.git$/.exec(remote)
    if (!match || remote !== await git('remote', 'get-url', 'origin')) throw failure('INVALID_NOTES_REMOTE')
    return match[1]
  }
  const repository = await readOrigin()
  let queue = Promise.resolve()

  async function publish(file, relative, contentId) {
    if (!/^(?:feeds\/(?:[\p{L}\p{N}_-]+\/)?|inbox\/)[^/\\\0\r\n]+\.md$/u.test(relative)) {
      throw failure('INVALID_NOTE_PATH')
    }
    if (!(await lstat(file)).isFile()) throw failure('INVALID_NOTE_FILE')
    const temp = await mkdtemp(path.join(directory, 'publish-'))
    try {
      if (await git('rev-parse', '--is-bare-repository') !== 'true') throw failure('INVALID_GIT_DIR')
      if (await readOrigin() !== repository) throw failure('NOTES_REMOTE_CHANGED')
      const url = name => 'https://github.com/' + repository + '/blob/main/' + name.split('/').map(encodeURIComponent).join('/')
      await git('fetch', '--no-tags', 'origin', 'refs/heads/main:refs/remotes/origin/main')
      const base = await git('rev-parse', 'refs/remotes/origin/main')
      const parts = relative.split('/')
      for (let depth = 1; depth < parts.length; depth++) {
        const parent = await git('ls-tree', base, '--', parts.slice(0, depth).join('/'))
        if (parent && !parent.startsWith('040000 tree ')) throw failure('NOTE_CONFLICT')
      }
      // A push may have succeeded under the old flat path before a restart.
      const candidates = [relative]
      if (parts.length === 3) candidates.push('feeds/' + parts[2])
      for (const candidate of candidates) {
        const entry = await git('ls-tree', base, '--', candidate)
        if (!entry) continue
        if (!entry.startsWith('100644 blob ')) throw failure('NOTE_CONFLICT')
        const current = await git('cat-file', 'blob', base + ':' + candidate)
        // A peer can annotate the file between a successful push and our receipt.
        const id = /^content_id:\s*["']?([a-f0-9]{32})["']?\s*$/m.exec(current.split('\n---\n')[0])?.[1]
        if (id !== contentId) throw failure('NOTE_CONFLICT')
        return url(candidate)
      }
      const indexed = gitClient(directory, path.join(temp, 'index'))
      const blob = await git('hash-object', '-w', '--no-filters', file)
      await indexed('read-tree', base)
      await indexed('update-index', '--add', '--cacheinfo', '100644', blob, relative)
      const tree = await indexed('write-tree')
      const commit = await git('commit-tree', tree, '-p', base, '-m', 'ai: add ' + relative)
      // A concurrent update rejects this push. The durable job retries from the new tip.
      await git('push', 'origin', commit + ':refs/heads/main')
      return url(relative)
    } finally {
      await rm(temp, { recursive: true, force: true })
    }
  }

  return {
    repository,
    publish(file, relative, contentId) {
      const result = queue.then(() => publish(file, relative, contentId))
      queue = result.catch(() => undefined)
      return result
    },
  }
}
