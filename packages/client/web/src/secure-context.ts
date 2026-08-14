/**
 * Secure-context fill for `crypto.randomUUID`, imported first by the boot
 * kernel. Browsers expose `randomUUID` only in secure contexts (HTTPS or a
 * loopback origin), so a page served over plain HTTP on a LAN or cloud
 * origin has `crypto` without it while the bundle mints RPC and attachment
 * ids through it. `getRandomValues` remains available on insecure origins,
 * so the fill derives RFC 4122 version 4 bytes from it. A native
 * `randomUUID` is never replaced, and with no `crypto` at all there is
 * nothing to build on.
 */

const cryptoRef: Crypto | undefined = globalThis.crypto

if (cryptoRef !== undefined && typeof cryptoRef.randomUUID !== 'function') {
  cryptoRef.randomUUID = () => {
    let hex = ''
    for (const [index, byte] of cryptoRef.getRandomValues(new Uint8Array(16)).entries()) {
      const value = index === 6 ? (byte & 0x0f) | 0x40 : index === 8 ? (byte & 0x3f) | 0x80 : byte
      hex += value.toString(16).padStart(2, '0')
    }
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}` as ReturnType<Crypto['randomUUID']>
  }
}
