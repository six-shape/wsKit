// Envelope：与 Go 端 pkg/ws/protocol 一致的头部 / 位域 / binary 与 JSON wire 编解码，
// 同时包含 Result 响应体编解码与字节工具。
import { deserialize, serialize } from 'bson'

/** 消息类型：请求。 */
export const MSG_REQUEST = 0
/** 消息类型：响应。 */
export const MSG_RESPONSE = 1
/** 消息类型：单向通知。 */
export const MSG_NOTIFY = 2

/** payload 格式：JSON。 */
export const FORMAT_JSON = 0
/** payload 格式：Protobuf。 */
export const FORMAT_PROTOBUF = 1
/** payload 格式：BSON。 */
export const FORMAT_BSON = 2

/** 压缩算法：无。 */
export const CODEC_NONE = 0
/** 压缩算法：flate。 */
export const CODEC_FLATE = 1
/** 压缩算法：gzip。 */
export const CODEC_GZIP = 2
/** 压缩算法：zstd。 */
export const CODEC_ZSTD = 3
/** 压缩算法：s2。 */
export const CODEC_S2 = 4

/** 框架路由：心跳。 */
export const ROUTE_HEARTBEAT = 0
/** 框架路由：断开通知。 */
export const ROUTE_DISCONNECT = 1
/** 框架路由：ack。 */
export const ROUTE_ACK = 2
/** 框架路由：重定向到其它节点。 */
export const ROUTE_REDIRECT = 3
/** 框架路由：预留。 */
export const ROUTE_RESERVED = 4
/** 框架路由：背压信号。 */
export const ROUTE_FLOW_CONTROL = 5
/** 框架保留区间下界（不含已命名路由）。 */
export const ROUTE_FRAMEWORK_MIN = 6
/** 框架保留区间上界。 */
export const ROUTE_FRAMEWORK_MAX = 999
/** 业务路由起始值。 */
export const ROUTE_BUSINESS_MIN = 1000

/** 是否为框架保留路由（<1000）。 */
export function isFrameworkRoute(id: number): boolean {
  return id < ROUTE_BUSINESS_MIN
}

/** 是否为业务路由（>=1000）。 */
export function isBusinessRoute(id: number): boolean {
  return id >= ROUTE_BUSINESS_MIN
}

/** 框架路由的预期消息类型；第二个返回值表示是否已约定。 */
export function routeMsgType(id: number): [number, boolean] {
  switch (id) {
    case ROUTE_HEARTBEAT:
    case ROUTE_DISCONNECT:
    case ROUTE_ACK:
    case ROUTE_REDIRECT:
    case ROUTE_FLOW_CONTROL:
      return [MSG_NOTIFY, true]
    default:
      return [MSG_REQUEST, false]
  }
}

/** 内部错误码（Result.code）。 */
export const CODE_OK = 0
/** 未知错误。 */
export const CODE_UNKNOWN = 1
/** 心跳超时。 */
export const CODE_HEARTBEAT_TIMEOUT = 2
/** 读超时。 */
export const CODE_READ_TIMEOUT = 3
/** 写超时。 */
export const CODE_WRITE_TIMEOUT = 4
/** 连接数已满。 */
export const CODE_CONNECTIONS_FULL = 5
/** 未认证。 */
export const CODE_UNAUTHENTICATED = 6
/** 慢客户端。 */
export const CODE_SLOW_CLIENT = 7
/** 服务端关停。 */
export const CODE_SERVER_SHUTDOWN = 8
/** 协议错误。 */
export const CODE_PROTOCOL_ERROR = 9
/** 分片不完整。 */
export const CODE_FRAGMENT_INCOMPLETE = 10
/** 队列已满（预留）。 */
export const CODE_QUEUE_FULL = 11
/** 路由不存在。 */
export const CODE_ROUTE_NOT_FOUND = 12
/** 参数非法。 */
export const CODE_PARAM_INVALID = 13
/** 处理器超时。 */
export const CODE_HANDLER_TIMEOUT = 14
/** 内部错误。 */
export const CODE_INTERNAL_ERROR = 15
/** 分片 CRC 校验失败。 */
export const CODE_FRAGMENT_CRC = 16

/** Close 分类码：正常关闭。 */
export const CLOSE_NORMAL = 1000
/** Close 分类码：服务端关停。 */
export const CLOSE_GOING_AWAY = 1001
/** Close 分类码：协议错误。 */
export const CLOSE_PROTOCOL_ERROR = 1002
/** Close 分类码：未鉴权/策略违规。 */
export const CLOSE_POLICY_VIOLATION = 1008
/** Close 分类码：内部错误。 */
export const CLOSE_INTERNAL_ERROR = 1011

/** 基础头长度（非 response、未分片）。 */
export const BASE_HEADER_LEN = 10
/** 响应头长度（response、未分片）。 */
export const RESPONSE_HEADER_LEN = 14
/** 分片扩展头长度。 */
export const FRAGMENT_EXT_LEN = 12

/** 默认单帧最大字节数（128KiB）。 */
export const DEFAULT_MAX_FRAME_SIZE = 128 << 10
/** 默认单条消息（重组后）最大字节数（16MiB）。 */
export const DEFAULT_MAX_PAYLOAD_BYTES = 16 << 20
/** 默认分片大小上限（64KiB）。 */
export const DEFAULT_MAX_CHUNK_SIZE = 64 << 10

/** 错误码注册项：错误码、名称、Close 分类与默认消息。 */
export interface Reason {
  code: number // 应用错误码
  name: string // 错误码名称
  closeCode: number // Close 分类码
  message: string // 默认消息模板
}

const reasons = new Map<number, Reason>([
  [CODE_OK, { code: CODE_OK, name: 'OK', closeCode: CLOSE_NORMAL, message: '' }],
  [CODE_UNKNOWN, { code: CODE_UNKNOWN, name: 'UNKNOWN', closeCode: CLOSE_INTERNAL_ERROR, message: 'unknown error' }],
  [CODE_HEARTBEAT_TIMEOUT, { code: CODE_HEARTBEAT_TIMEOUT, name: 'HEARTBEAT_TIMEOUT', closeCode: CLOSE_INTERNAL_ERROR, message: 'heartbeat timeout' }],
  [CODE_READ_TIMEOUT, { code: CODE_READ_TIMEOUT, name: 'READ_TIMEOUT', closeCode: CLOSE_INTERNAL_ERROR, message: 'read timeout' }],
  [CODE_WRITE_TIMEOUT, { code: CODE_WRITE_TIMEOUT, name: 'WRITE_TIMEOUT', closeCode: CLOSE_INTERNAL_ERROR, message: 'write timeout' }],
  [CODE_CONNECTIONS_FULL, { code: CODE_CONNECTIONS_FULL, name: 'CONNECTIONS_FULL', closeCode: CLOSE_INTERNAL_ERROR, message: 'connections full' }],
  [CODE_UNAUTHENTICATED, { code: CODE_UNAUTHENTICATED, name: 'UNAUTHENTICATED', closeCode: CLOSE_POLICY_VIOLATION, message: 'unauthenticated' }],
  [CODE_SLOW_CLIENT, { code: CODE_SLOW_CLIENT, name: 'SLOW_CLIENT', closeCode: CLOSE_GOING_AWAY, message: 'slow client' }],
  [CODE_SERVER_SHUTDOWN, { code: CODE_SERVER_SHUTDOWN, name: 'SERVER_SHUTDOWN', closeCode: CLOSE_GOING_AWAY, message: 'server shutdown' }],
  [CODE_PROTOCOL_ERROR, { code: CODE_PROTOCOL_ERROR, name: 'PROTOCOL_ERROR', closeCode: CLOSE_PROTOCOL_ERROR, message: 'protocol error' }],
  [CODE_FRAGMENT_INCOMPLETE, { code: CODE_FRAGMENT_INCOMPLETE, name: 'FRAGMENT_INCOMPLETE', closeCode: CLOSE_PROTOCOL_ERROR, message: 'fragment incomplete' }],
  [CODE_QUEUE_FULL, { code: CODE_QUEUE_FULL, name: 'QUEUE_FULL', closeCode: CLOSE_INTERNAL_ERROR, message: 'queue full' }],
  [CODE_ROUTE_NOT_FOUND, { code: CODE_ROUTE_NOT_FOUND, name: 'ROUTE_NOT_FOUND', closeCode: CLOSE_INTERNAL_ERROR, message: 'route not found' }],
  [CODE_PARAM_INVALID, { code: CODE_PARAM_INVALID, name: 'PARAM_INVALID', closeCode: CLOSE_INTERNAL_ERROR, message: 'invalid parameter' }],
  [CODE_HANDLER_TIMEOUT, { code: CODE_HANDLER_TIMEOUT, name: 'HANDLER_TIMEOUT', closeCode: CLOSE_INTERNAL_ERROR, message: 'handler timeout' }],
  [CODE_INTERNAL_ERROR, { code: CODE_INTERNAL_ERROR, name: 'INTERNAL_ERROR', closeCode: CLOSE_INTERNAL_ERROR, message: 'internal error' }],
  [CODE_FRAGMENT_CRC, { code: CODE_FRAGMENT_CRC, name: 'FRAGMENT_CRC_ERROR', closeCode: CLOSE_PROTOCOL_ERROR, message: 'fragment crc mismatch' }],
])

/** 注册/覆盖业务错误码及其 Close 分类。 */
export function registerReason(code: number, name: string, closeCategory: number, messageTemplate: string): void {
  reasons.set(code, { code, name, closeCode: closeCategory, message: messageTemplate })
}

/** 查询错误码注册项。 */
export function reasonOf(code: number): Reason | undefined {
  return reasons.get(code)
}

/** 返回错误码对应的 Close 分类码；未注册时兜底 1011。 */
export function closeCodeFor(code: number): number {
  return reasons.get(code)?.closeCode ?? CLOSE_INTERNAL_ERROR
}

/** 返回错误码默认消息；未注册时返回空串。 */
export function messageFor(code: number): string {
  return reasons.get(code)?.message ?? ''
}

/** wire 承载方式。 */
export type Wire = 'binary' | 'json'
/** payload 格式名称。 */
export type FormatName = 'json' | 'protobuf' | 'bson'
/** 压缩算法名称。 */
export type CodecName = 'none' | 'flate' | 'gzip' | 'zstd' | 's2'

/** 一条协议消息的完整字段。 */
export interface Envelope {
  msgType: number // 消息类型
  format: number // payload 格式
  codec: number // 压缩算法
  routeId: number // 路由 ID
  seq: number // 消息序号
  chunkIndex: number // 分片索引
  chunkTotal: number // 实际片数 - 1
  requestSeq: number // 仅 response
  chunkSize: number // 本片字节数
  totalSize: number // 完整业务包字节数
  crc32: number // 完整业务包 CRC32
  payload: Uint8Array // 业务载荷
}

/** 解析 wire 名称。 */
export function parseWire(v: string | undefined): Wire {
  if (!v || v === 'binary') return 'binary'
  if (v === 'json') return 'json'
  throw new Error(`ws client: unknown wire ${v}`)
}

/** 解析 format 名称并返回枚举值。 */
export function parseFormat(v: string | undefined): number {
  switch (v || 'json') {
    case 'json':
      return FORMAT_JSON
    case 'protobuf':
    case 'pb':
      return FORMAT_PROTOBUF
    case 'bson':
      return FORMAT_BSON
    default:
      throw new Error(`ws client: unknown format ${v}`)
  }
}

/** 解析 codec 名称并返回枚举值。 */
export function parseCodec(v: string | undefined): number {
  switch (v || 'none') {
    case 'none':
      return CODEC_NONE
    case 'flate':
      return CODEC_FLATE
    case 'gzip':
      return CODEC_GZIP
    case 'zstd':
      return CODEC_ZSTD
    case 's2':
      return CODEC_S2
    default:
      throw new Error(`ws client: unknown codec ${v}`)
  }
}

/** 将 codec 枚举值转回名称。 */
export function codecName(id: number): string {
  switch (id) {
    case CODEC_FLATE:
      return 'flate'
    case CODEC_GZIP:
      return 'gzip'
    case CODEC_ZSTD:
      return 'zstd'
    case CODEC_S2:
      return 's2'
    default:
      return 'none'
  }
}

/** 将 Envelope 的 msgType/format/codec 打包为 16 位标志位。 */
export function flagsOf(env: Pick<Envelope, 'msgType' | 'format' | 'codec'>): number {
  return (env.msgType & 0x7) | ((env.format & 0x7) << 3) | ((env.codec & 0x7) << 6)
}

/** 校验 Envelope 的序号、分片与 requestSeq 约束。 */
export function validateEnvelope(env: Envelope): void {
  if (env.seq === 0) throw new Error('ws protocol: seq must not be 0')
  if (env.chunkIndex > env.chunkTotal) throw new Error('ws protocol: chunkIndex > chunkTotal')
  if (env.msgType === MSG_RESPONSE && env.requestSeq === 0) {
    throw new Error('ws protocol: response requires requestSeq >= 1')
  }
  if (env.msgType !== MSG_RESPONSE && env.requestSeq !== 0) {
    throw new Error('ws protocol: requestSeq only allowed on response')
  }
  if (env.chunkTotal > 0) {
    if (env.chunkSize === 0) throw new Error('ws protocol: chunkSize must not be 0')
    if (env.chunkSize !== env.payload.length) throw new Error('ws protocol: chunkSize mismatch')
    if (env.totalSize === 0) throw new Error('ws protocol: totalSize must not be 0')
  } else if (env.chunkSize !== 0 || env.totalSize !== 0 || env.crc32 !== 0) {
    throw new Error('ws protocol: fragment meta must be empty when not fragmented')
  }
}

/** 返回实际分片数。 */
export function chunkCount(env: Envelope): number {
  return env.chunkTotal + 1
}

/** 是否为分片消息。 */
export function isFragmented(env: Envelope): boolean {
  return env.chunkTotal > 0
}

/** 创建 Envelope 并填充默认字段。 */
export function newEnvelope(partial: Partial<Envelope> = {}): Envelope {
  return {
    msgType: MSG_REQUEST,
    format: FORMAT_JSON,
    codec: CODEC_NONE,
    routeId: 0,
    seq: 0,
    chunkIndex: 0,
    chunkTotal: 0,
    requestSeq: 0,
    chunkSize: 0,
    totalSize: 0,
    crc32: 0,
    payload: new Uint8Array(0),
    ...partial,
  }
}

/** encodeBinary 编码为 binary wire（大端、packed）。 */
export function encodeBinary(env: Envelope): Uint8Array {
  validateEnvelope(env)
  const headerLen = env.msgType === MSG_RESPONSE ? RESPONSE_HEADER_LEN : BASE_HEADER_LEN
  const extLen = env.chunkTotal > 0 ? FRAGMENT_EXT_LEN : 0
  const buf = new Uint8Array(headerLen + extLen + env.payload.length)
  const view = new DataView(buf.buffer)

  view.setUint16(0, flagsOf(env), false)
  view.setUint16(2, env.routeId & 0xffff, false)
  view.setUint32(4, env.seq >>> 0, false)
  view.setUint8(8, env.chunkIndex)
  view.setUint8(9, env.chunkTotal)
  if (env.msgType === MSG_RESPONSE) {
    view.setUint32(10, env.requestSeq >>> 0, false)
  }
  if (env.chunkTotal > 0) {
    view.setUint32(headerLen, env.chunkSize >>> 0, false)
    view.setUint32(headerLen + 4, env.totalSize >>> 0, false)
    view.setUint32(headerLen + 8, env.crc32 >>> 0, false)
  }
  buf.set(env.payload, headerLen + extLen)
  return buf
}

/** decodeBinary 解码 binary wire。 */
export function decodeBinary(input: ArrayBuffer | Uint8Array): Envelope {
  const buf = input instanceof Uint8Array ? input : new Uint8Array(input)
  if (buf.length < BASE_HEADER_LEN) throw new Error('ws protocol: frame too short')
  const view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength)

  const flags = view.getUint16(0, false)
  if ((flags & 0xfe00) !== 0) throw new Error('ws protocol: reserved flags set')
  const msgType = flags & 0x7
  const format = (flags >> 3) & 0x7
  const codec = (flags >> 6) & 0x7
  if (msgType > MSG_NOTIFY || format > FORMAT_BSON || codec > CODEC_S2) {
    throw new Error('ws protocol: unknown enum in flags')
  }

  const env = newEnvelope({
    msgType,
    format,
    codec,
    routeId: view.getUint16(2, false),
    seq: view.getUint32(4, false),
    chunkIndex: view.getUint8(8),
    chunkTotal: view.getUint8(9),
  })

  const headerLen = msgType === MSG_RESPONSE ? RESPONSE_HEADER_LEN : BASE_HEADER_LEN
  if (buf.length < headerLen) throw new Error('ws protocol: response header too short')
  if (msgType === MSG_RESPONSE) env.requestSeq = view.getUint32(10, false)

  let offset = headerLen
  if (env.chunkTotal > 0) {
    if (buf.length < headerLen + FRAGMENT_EXT_LEN) throw new Error('ws protocol: fragment header too short')
    env.chunkSize = view.getUint32(headerLen, false)
    env.totalSize = view.getUint32(headerLen + 4, false)
    env.crc32 = view.getUint32(headerLen + 8, false)
    offset += FRAGMENT_EXT_LEN
    if (env.chunkSize !== buf.length - offset) {
      throw new Error('ws protocol: chunkSize mismatch')
    }
  }
  env.payload = buf.slice(offset)
  validateEnvelope(env)
  return env
}

/** encodeJSONWire 编码为 wire=json（TextMessage，整包 JSON）。 */
export function encodeJSONWire(env: Envelope): string {
  validateEnvelope(env)
  const out: Record<string, unknown> = {
    msgType: env.msgType,
    format: env.format,
    codec: env.codec,
    routeId: env.routeId,
    seq: env.seq,
    chunkIndex: env.chunkIndex,
    chunkTotal: env.chunkTotal,
    payload: payloadToJSONValue(env),
  }
  if (env.msgType === MSG_RESPONSE) out.requestSeq = env.requestSeq
  if (env.chunkTotal > 0) {
    out.chunkSize = env.chunkSize
    out.totalSize = env.totalSize
    out.crc32 = env.crc32
  }
  return JSON.stringify(out)
}

function payloadToJSONValue(env: Envelope): unknown {
  if (env.payload.length === 0) return null
  if (env.format === FORMAT_JSON) {
    const text = utf8Decode(env.payload).trimStart()
    // 仅对象/数组内嵌；标量走 base64，避免与 base64 字符串歧义
    if (text.startsWith('{') || text.startsWith('[')) {
      try {
        return JSON.parse(text)
      } catch {
        return bytesToBase64(env.payload)
      }
    }
  }
  return bytesToBase64(env.payload)
}

/** decodeJSONWire 解码 wire=json。 */
export function decodeJSONWire(text: string): Envelope {
  const raw = JSON.parse(text) as Record<string, unknown>
  const env = newEnvelope({
    msgType: Number(raw.msgType) || 0,
    format: Number(raw.format) || 0,
    codec: Number(raw.codec) || 0,
    routeId: Number(raw.routeId) || 0,
    seq: Number(raw.seq) || 0,
    chunkIndex: Number(raw.chunkIndex) || 0,
    chunkTotal: Number(raw.chunkTotal) || 0,
    requestSeq: Number(raw.requestSeq) || 0,
    chunkSize: Number(raw.chunkSize) || 0,
    totalSize: Number(raw.totalSize) || 0,
    crc32: Number(raw.crc32) || 0,
  })
  const payload = raw.payload
  if (typeof payload === 'string') {
    env.payload = base64ToBytes(payload)
  } else if (payload !== null && payload !== undefined) {
    env.payload = utf8Encode(JSON.stringify(payload))
  }
  validateEnvelope(env)
  return env
}

// ---------- Result ----------

/** 统一响应体：code=0 成功，data 为业务响应字节。 */
export interface ResultBody {
  code: number
  message: string
  data: Uint8Array
}

/** 自定义 Result 编解码器。 */
export type ResultCodec = {
  encode(result: ResultBody): Uint8Array
  decode(bytes: Uint8Array): ResultBody
}

const resultCodecs = new Map<number, ResultCodec>()

/** 注册指定 format 的 Result 编解码器。 */
export function registerResultCodec(format: number, codec: ResultCodec): void {
  resultCodecs.set(format, codec)
}

// 内置 BSON Result 编解码（与 Go 侧 Result{code,message,data} 对齐）。
registerResultCodec(FORMAT_BSON, {
  encode(result) {
    return serialize({ code: result.code, message: result.message, data: result.data })
  },
  decode(bytes) {
    const doc = deserialize(bytes) as any
    let data: Uint8Array = new Uint8Array(0)
    if (doc.data instanceof Uint8Array) {
      data = doc.data
    } else if (doc.data && doc.data.buffer instanceof Uint8Array) {
      data = doc.data.buffer
    } else if (typeof doc.data === 'string') {
      data = base64ToBytes(doc.data)
    } else if (doc.data && doc.data.data) {
      data = Uint8Array.from(doc.data.data)
    }
    return { code: Number(doc.code ?? 0), message: String(doc.message ?? ''), data }
  },
})

/** 按 format 编码 Result。 */
export function encodeResult(format: number, result: ResultBody): Uint8Array {
  const custom = resultCodecs.get(format)
  if (custom) return custom.encode(result)
  if (format === FORMAT_JSON) return utf8Encode(JSON.stringify(resultToJSON(result)))
  if (format === FORMAT_PROTOBUF) return encodeResultProtobuf(result)
  throw new Error(`ws client: result format ${format} requires registerResultCodec`)
}

/** 按 format 解码 Result。 */
export function decodeResult(format: number, bytes: Uint8Array): ResultBody {
  const custom = resultCodecs.get(format)
  if (custom) return custom.decode(bytes)
  if (format === FORMAT_JSON) return resultFromJSON(JSON.parse(utf8Decode(bytes)))
  if (format === FORMAT_PROTOBUF) return decodeResultProtobuf(bytes)
  throw new Error(`ws client: result format ${format} requires registerResultCodec`)
}

/** 按 format 序列化业务对象为 payload 字节；Uint8Array/ArrayBuffer 直接透传。 */
export function marshalPayload(format: number, body: unknown): Uint8Array {
  if (body === undefined || body === null) return new Uint8Array(0)
  if (body instanceof Uint8Array) return body
  if (body instanceof ArrayBuffer) return new Uint8Array(body)
  if (format === FORMAT_JSON) {
    return typeof body === 'string' ? utf8Encode(body) : utf8Encode(JSON.stringify(body))
  }
  if (format === FORMAT_BSON) return serialize(body)
  throw new Error('ws client: protobuf payload must be Uint8Array')
}

/** 按 format 反序列化 payload 字节；protobuf 需业务提供 decode 函数。 */
export function unmarshalPayload(format: number, bytes: Uint8Array): unknown {
  if (bytes.length === 0) return undefined
  if (format === FORMAT_JSON) return JSON.parse(utf8Decode(bytes))
  if (format === FORMAT_BSON) return deserialize(bytes)
  throw new Error('ws client: protobuf payload requires decode()')
}

function resultToJSON(result: ResultBody): Record<string, unknown> {
  const out: Record<string, unknown> = { code: result.code, message: result.message }
  if (result.data.length > 0) {
    try {
      out.data = JSON.parse(utf8Decode(result.data))
    } catch {
      out.data = bytesToBase64(result.data)
    }
  }
  return out
}

function resultFromJSON(raw: any): ResultBody {
  const out: ResultBody = {
    code: Number(raw?.code ?? 0),
    message: String(raw?.message ?? ''),
    data: new Uint8Array(0),
  }
  if (raw?.data !== undefined && raw?.data !== null) {
    // Go 端 Result.Data 为 json.RawMessage：JSON 值原样序列化（字符串保留引号）
    out.data = utf8Encode(JSON.stringify(raw.data))
  }
  return out
}

function encodeResultProtobuf(result: ResultBody): Uint8Array {
  const parts: Uint8Array[] = []
  if (result.code !== 0) {
    parts.push(encodeVarintField(1, result.code >>> 0))
  }
  if (result.message !== '') {
    parts.push(encodeBytesField(2, utf8Encode(result.message)))
  }
  if (result.data.length > 0) {
    parts.push(encodeBytesField(3, result.data))
  }
  return concatBytes(parts)
}

function encodeVarintField(field: number, value: number): Uint8Array {
  const tag = encodeVarint((field << 3) | 0)
  return concatBytes([tag, encodeVarint(value)])
}

function encodeBytesField(field: number, data: Uint8Array): Uint8Array {
  const tag = encodeVarint((field << 3) | 2)
  return concatBytes([tag, encodeVarint(data.length), data])
}

function encodeVarint(value: number): Uint8Array {
  const out: number[] = []
  let v = value >>> 0
  while (v > 0x7f) {
    out.push((v & 0x7f) | 0x80)
    v = v >>> 7
  }
  out.push(v)
  return new Uint8Array(out)
}

function decodeResultProtobuf(bytes: Uint8Array): ResultBody {
  const out: ResultBody = { code: 0, message: '', data: new Uint8Array(0) }
  let offset = 0
  while (offset < bytes.length) {
    const [tag, tagLen] = readVarint(bytes, offset)
    offset += tagLen
    const field = tag >>> 3
    const wireType = tag & 0x7
    if (wireType === 0) {
      const [v, n] = readVarint(bytes, offset)
      offset += n
      if (field === 1) out.code = v | 0
    } else if (wireType === 2) {
      const [len, n] = readVarint(bytes, offset)
      offset += n
      const slice = bytes.slice(offset, offset + len)
      offset += len
      if (field === 2) out.message = utf8Decode(slice)
      if (field === 3) out.data = slice
    } else if (wireType === 1) {
      offset += 8
    } else if (wireType === 5) {
      offset += 4
    } else {
      throw new Error('ws protocol: unsupported protobuf wire type')
    }
  }
  return out
}

function readVarint(bytes: Uint8Array, offset: number): [number, number] {
  let result = 0
  let shift = 0
  let i = offset
  while (i < bytes.length) {
    const b = bytes[i++]
    result |= (b & 0x7f) << shift
    if ((b & 0x80) === 0) return [result >>> 0, i - offset]
    shift += 7
    if (shift > 35) throw new Error('ws protocol: varint overflow')
  }
  throw new Error('ws protocol: varint truncated')
}

// ---------- bytes helpers ----------

/** UTF-8 编码字符串为字节；优先使用 TextEncoder。 */
export function utf8Encode(text: string): Uint8Array {
  if (typeof TextEncoder !== 'undefined') return new TextEncoder().encode(text)
  const out: number[] = []
  for (let i = 0; i < text.length; i++) {
    let code = text.charCodeAt(i)
    if (code < 0x80) {
      out.push(code)
    } else if (code < 0x800) {
      out.push(0xc0 | (code >> 6), 0x80 | (code & 0x3f))
    } else {
      out.push(0xe0 | (code >> 12), 0x80 | ((code >> 6) & 0x3f), 0x80 | (code & 0x3f))
    }
  }
  return new Uint8Array(out)
}

/** UTF-8 解码字节为字符串；优先使用 TextDecoder。 */
export function utf8Decode(bytes: Uint8Array): string {
  if (typeof TextDecoder !== 'undefined') return new TextDecoder().decode(bytes)
  let out = ''
  for (let i = 0; i < bytes.length; i++) {
    out += String.fromCharCode(bytes[i])
  }
  return out
}

const B64_CHARS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'

/** 字节数组编码为 Base64 字符串。 */
export function bytesToBase64(bytes: Uint8Array): string {
  let out = ''
  for (let i = 0; i < bytes.length; i += 3) {
    const b0 = bytes[i]
    const b1 = i + 1 < bytes.length ? bytes[i + 1] : 0
    const b2 = i + 2 < bytes.length ? bytes[i + 2] : 0
    out += B64_CHARS[b0 >> 2]
    out += B64_CHARS[((b0 & 0x3) << 4) | (b1 >> 4)]
    out += i + 1 < bytes.length ? B64_CHARS[((b1 & 0xf) << 2) | (b2 >> 6)] : '='
    out += i + 2 < bytes.length ? B64_CHARS[b2 & 0x3f] : '='
  }
  return out
}

/** Base64 字符串解码为字节数组；忽略非法字符。 */
export function base64ToBytes(text: string): Uint8Array {
  const clean = text.replace(/[^A-Za-z0-9+/=]/g, '')
  const out: number[] = []
  for (let i = 0; i < clean.length; i += 4) {
    const c0 = B64_CHARS.indexOf(clean[i])
    const c1 = B64_CHARS.indexOf(clean[i + 1])
    const c2 = clean[i + 2] === '=' ? -1 : B64_CHARS.indexOf(clean[i + 2])
    const c3 = clean[i + 3] === '=' ? -1 : B64_CHARS.indexOf(clean[i + 3])
    if (c0 < 0 || c1 < 0) break
    out.push((c0 << 2) | (c1 >> 4))
    if (c2 >= 0) out.push(((c1 & 0xf) << 4) | (c2 >> 2))
    if (c3 >= 0) out.push(((c2 & 0x3) << 6) | c3)
  }
  return new Uint8Array(out)
}

/** 顺序拼接多个字节数组。 */
export function concatBytes(parts: Uint8Array[]): Uint8Array {
  let total = 0
  for (const p of parts) total += p.length
  const out = new Uint8Array(total)
  let offset = 0
  for (const p of parts) {
    out.set(p, offset)
    offset += p.length
  }
  return out
}
