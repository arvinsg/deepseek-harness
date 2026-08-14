// Secure-context fill: installs a getRandomValues-backed randomUUID only
// where the browser omits it (plain-HTTP LAN/cloud origins), never replaces
// a native one, and no-ops without a crypto global.
import { afterEach, describe, expect, it, vi } from 'vitest'

const cryptoDescriptor = Object.getOwnPropertyDescriptor(globalThis, 'crypto') as PropertyDescriptor

afterEach(() => {
  Object.defineProperty(globalThis, 'crypto', cryptoDescriptor)
})

/** Evaluate the fill fresh against the currently installed crypto global. */
async function importFill(): Promise<void> {
  vi.resetModules()
  await import('@deepseek-ai/dsh-client-web/src/secure-context.ts')
}

describe('secure-context randomUUID fill', () => {
  it('installs a v4 generator where the context omits randomUUID', async () => {
    // An insecure origin's crypto: getRandomValues without randomUUID.
    const insecure = {
      getRandomValues: globalThis.crypto.getRandomValues.bind(globalThis.crypto),
    } as unknown as Crypto
    Object.defineProperty(globalThis, 'crypto', { configurable: true, enumerable: true, get: () => insecure })
    await importFill()
    expect(typeof insecure.randomUUID).toBe('function')
    expect(insecure.randomUUID()).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/)
    expect(insecure.randomUUID()).not.toBe(insecure.randomUUID())
  })

  it('leaves a native randomUUID untouched', async () => {
    const native = globalThis.crypto.randomUUID
    await importFill()
    expect(globalThis.crypto.randomUUID).toBe(native)
  })

  it('does nothing without a crypto global', async () => {
    Object.defineProperty(globalThis, 'crypto', { configurable: true, enumerable: true, get: () => undefined })
    await importFill()
    expect(globalThis.crypto).toBeUndefined()
  })
})
