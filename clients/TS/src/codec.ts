// 应用层压缩：none 内置；flate/gzip 依赖可选包 fflate；zstd/s2 由外部注册。
import { CODEC_FLATE, CODEC_GZIP, CODEC_NONE, CODEC_S2, CODEC_ZSTD, codecName } from './envelope.js'

/** 压缩算法接口。 */
export interface Codec {
  readonly id: number // 对应 Flags.Codec 的枚举值
  readonly name: string // 算法名称
  compress(src: Uint8Array): Promise<Uint8Array> // 压缩
  decompress(src: Uint8Array, limit: number): Promise<Uint8Array> // 解压，limit<=0 不限制
}

const registry = new Map<string, Codec>()

/** 注册压缩算法（同名覆盖）。 */
export function registerCodec(codec: Codec): void {
  registry.set(codec.name, codec)
}

/** 按名称查找压缩算法。 */
export function getCodec(name: string): Codec | undefined {
  return registry.get(name)
}

/** 判断名称是否已注册。 */
export function hasCodec(name: string): boolean {
  return registry.has(name)
}

const noneCodec: Codec = {
  id: CODEC_NONE,
  name: 'none',
  async compress(src) {
    return src
  },
  async decompress(src, limit) {
    if (limit > 0 && src.length > limit) throw new Error('ws protocol: decompressed size exceeds limit')
    return src
  },
}

async function loadFFlate(): Promise<any> {
  // fflate 为可选依赖；未安装时会在调用时抛错
  // @ts-ignore
  return await import('fflate')
}

const flateCodec: Codec = {
  id: CODEC_FLATE,
  name: 'flate',
  async compress(src) {
    const f = await loadFFlate()
    return f.deflateSync(src)
  },
  async decompress(src, limit) {
    const f = await loadFFlate()
    const out: Uint8Array = f.inflateSync(src)
    checkLimit(out, limit)
    return out
  },
}

const gzipCodec: Codec = {
  id: CODEC_GZIP,
  name: 'gzip',
  async compress(src) {
    const f = await loadFFlate()
    return f.gzipSync(src)
  },
  async decompress(src, limit) {
    const f = await loadFFlate()
    const out: Uint8Array = f.gunzipSync(src)
    checkLimit(out, limit)
    return out
  },
}

async function loadZstd(): Promise<any> {
  // zstd 压缩依赖可选包 @bokuweb/zstd-wasm
  // @ts-ignore
  const mod = await import('@bokuweb/zstd-wasm')
  if (typeof mod.init === 'function') await mod.init()
  return mod
}

async function loadFzstd(): Promise<any> {
  // 解压使用 fzstd（无需预先知道解压后长度）
  // @ts-ignore
  return await import('fzstd')
}

const zstdCodec: Codec = {
  id: CODEC_ZSTD,
  name: 'zstd',
  async compress(src) {
    const z = await loadZstd()
    return z.compress(src)
  },
  async decompress(src, limit) {
    const z = await loadFzstd()
    const out: Uint8Array = z.decompress(src)
    checkLimit(out, limit)
    return out
  },
}

const unsupported = (name: string): Codec => ({
  id: name === 'zstd' ? CODEC_ZSTD : CODEC_S2,
  name,
  async compress() {
    throw new Error(`ws client: codec ${name} requires registerCodec (zstd-wasm / 自定义实现)`)
  },
  async decompress() {
    throw new Error(`ws client: codec ${name} requires registerCodec (zstd-wasm / 自定义实现)`)
  },
})

function checkLimit(out: Uint8Array, limit: number): void {
  if (limit > 0 && out.length > limit) {
    throw new Error('ws protocol: decompressed size exceeds limit')
  }
}

registerCodec(noneCodec)
registerCodec(flateCodec)
registerCodec(gzipCodec)
registerCodec(zstdCodec)
registerCodec(unsupported('s2'))

/** 按名称压缩；none/空名称直接返回原文。 */
export async function compressWith(name: string, src: Uint8Array): Promise<Uint8Array> {
  if (!name || name === 'none') return src
  const codec = getCodec(name)
  if (!codec) throw new Error(`ws client: codec ${name} not registered`)
  return codec.compress(src)
}

/** 按 codec 枚举值解压。 */
export async function decompressWith(id: number, src: Uint8Array, limit: number): Promise<Uint8Array> {
  if (id === CODEC_NONE) return noneCodec.decompress(src, limit)
  const codec = getCodec(codecName(id))
  if (!codec) throw new Error(`ws client: codec ${codecName(id)} not registered`)
  return codec.decompress(src, limit)
}
