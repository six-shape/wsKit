// 分片重组 + CRC32（与 Go 端 IEEE CRC32 一致）。
import { Envelope, chunkCount, isFragmented, newEnvelope } from './envelope.js'

const CRC_TABLE = (() => {
  const table = new Uint32Array(256)
  for (let i = 0; i < 256; i++) {
    let c = i
    for (let k = 0; k < 8; k++) {
      c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1
    }
    table[i] = c >>> 0
  }
  return table
})()

export function crc32(bytes: Uint8Array): number {
  let crc = 0xffffffff
  for (let i = 0; i < bytes.length; i++) {
    crc = CRC_TABLE[(crc ^ bytes[i]) & 0xff] ^ (crc >>> 8)
  }
  return (crc ^ 0xffffffff) >>> 0
}

/** 单个分片消息的组装上下文。 */
interface FragmentItem {
  first: Envelope // 首个分片（保存头部元数据）
  chunks: Uint8Array[] // 各分片数据
  received: boolean[] // 各分片是否已收到
  count: number // 分片总数
  createdAt: number // 创建时间，用于超时回收
}

/** 分片组装器：按 (msgType, routeId, seq) 归并分片并校验 CRC。 */
export class FragmentAssembler {
  private items = new Map<string, FragmentItem>()

  constructor(
    private maxPayloadBytes = 16 << 20, // 重组后最大字节数
    private timeoutMs = 30_000, // 分片超时时间
    private maxInFlight = 8, // 在途分片消息上限
    private maxChunkSize = 64 * 1024, // 单片大小上限
  ) {}

  /** 接收一个分片；收齐且 CRC 通过时返回完整消息，否则返回 null。 */
  add(env: Envelope, now = Date.now()): Envelope | null {
    if (!isFragmented(env)) {
      throw new Error('ws protocol: message is not fragmented')
    }
    if (env.payload.length > this.maxChunkSize) {
      throw new Error('ws protocol: chunk exceeds max chunk size')
    }
    this.sweep(now)

    const key = `${env.msgType}:${env.routeId}:${env.seq}`
    let item = this.items.get(key)
    if (!item) {
      if (env.totalSize > this.maxPayloadBytes) {
        throw new Error('ws protocol: fragmented payload exceeds limit')
      }
      if (this.items.size >= this.maxInFlight) {
        throw new Error('ws protocol: too many in-flight fragmented messages')
      }
      const count = chunkCount(env)
      item = {
        first: { ...env, payload: new Uint8Array(0) },
        chunks: new Array(count),
        received: new Array(count).fill(false),
        count,
        createdAt: now,
      }
      this.items.set(key, item)
    } else {
      this.checkConsistent(item.first, env)
    }

    const idx = env.chunkIndex
    if (idx >= item.chunks.length) {
      this.items.delete(key)
      throw new Error('ws protocol: chunkIndex out of range')
    }
    if (item.received[idx]) return null

    item.chunks[idx] = env.payload.slice()
    item.received[idx] = true
    const receivedCount = item.received.filter(Boolean).length
    if (receivedCount < item.chunks.length) return null

    let total = 0
    for (const chunk of item.chunks) total += chunk.length
    if (total !== item.first.totalSize) {
      this.items.delete(key)
      throw new Error('ws protocol: total size mismatch')
    }
    const data = new Uint8Array(total)
    let offset = 0
    for (const chunk of item.chunks) {
      data.set(chunk, offset)
      offset += chunk.length
    }
    if (crc32(data) !== (item.first.crc32 >>> 0)) {
      this.items.delete(key)
      throw new Error('ws protocol: fragment crc mismatch')
    }

    this.items.delete(key)
    return newEnvelope({
      ...item.first,
      chunkIndex: 0,
      chunkTotal: 0,
      chunkSize: 0,
      totalSize: 0,
      crc32: 0,
      payload: data,
    })
  }

  private checkConsistent(first: Envelope, cur: Envelope): void {
    if (
      first.chunkTotal !== cur.chunkTotal ||
      first.totalSize !== cur.totalSize ||
      first.crc32 !== cur.crc32 ||
      first.format !== cur.format ||
      first.codec !== cur.codec ||
      first.requestSeq !== cur.requestSeq
    ) {
      throw new Error('ws protocol: inconsistent fragment metadata')
    }
  }

  /** 回收超时未收齐的分片上下文，返回回收数量。 */
  sweep(now = Date.now()): number {
    let removed = 0
    for (const [key, item] of this.items) {
      if (now - item.createdAt > this.timeoutMs) {
        this.items.delete(key)
        removed++
      }
    }
    return removed
  }

  /** 当前在途分片消息数。 */
  get inFlight(): number {
    return this.items.size
  }

  /** 清空全部在途上下文。 */
  clear(): void {
    this.items.clear()
  }
}
