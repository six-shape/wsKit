// 平台适配层统一类型：核心协议与平台 API 解耦。
export type Platform =
  | 'auto'
  | 'web'
  | 'weapp'
  | 'tt'
  | 'ks'
  | 'alipay'
  | 'baidu'
  | 'qq'
  | 'harmony'
  | 'native'

export interface SocketOptions {
  protocols: string[]
  headers?: Record<string, string>
  binaryType?: 'arraybuffer'
}

export interface RawSocket {
  send(data: ArrayBuffer | string): void
  close(code?: number, reason?: string): void
  onOpen(cb: () => void): void
  onMessage(cb: (data: ArrayBuffer | string) => void): void
  onClose(cb: (code: number, reason: string) => void): void
  onError(cb: (err: unknown) => void): void
}

export type SocketFactory = (url: string, opts: SocketOptions, headers?: Record<string, string>) => RawSocket

const registry = new Map<Platform, SocketFactory>()

export function registerAdapter(platform: Platform, factory: SocketFactory): void {
  registry.set(platform, factory)
}

export function hasAdapter(platform: Platform): boolean {
  return registry.has(platform)
}

export function detectPlatform(): Platform {
  const g = globalThis as any
  if (g.wx && g.wx.connectSocket) return 'weapp'
  if (g.tt && g.tt.connectSocket) return 'tt'
  if (g.ks && g.ks.connectSocket) return 'ks'
  if (g.my && g.my.connectSocket) return 'alipay'
  if (g.swan && g.swan.connectSocket) return 'baidu'
  if (g.qq && g.qq.connectSocket) return 'qq'
  if (typeof g.WebSocket === 'function') return 'web'
  return 'native'
}

export function createSocket(platform: Platform, url: string, opts: SocketOptions): RawSocket {
  const key = platform === 'auto' ? detectPlatform() : platform
  const factory = registry.get(key)
  if (!factory) {
    throw new Error(`ws client: no socket adapter registered for platform ${key}`)
  }
  return factory(url, opts, opts.headers)
}
