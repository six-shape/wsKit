// WS 客户端主实现：连接/重连/心跳/req-resp/notify/分片/压缩。
import './adapters/index.js'
import { Platform, RawSocket, SocketFactory, createSocket } from './adapters/types.js'
import {
  CLOSE_INTERNAL_ERROR,
  CLOSE_NORMAL,
  CODEC_NONE,
  CODE_INTERNAL_ERROR,
  CODE_ROUTE_NOT_FOUND,
  CodecName,
  DEFAULT_MAX_PAYLOAD_BYTES,
  Envelope,
  FormatName,
  MSG_NOTIFY,
  MSG_REQUEST,
  MSG_RESPONSE,
  ROUTE_DISCONNECT,
  ROUTE_HEARTBEAT,
  ResultBody,
  Wire,
  bytesToBase64,
  codecName,
  decodeBinary,
  decodeJSONWire,
  decodeResult,
  encodeBinary,
  encodeJSONWire,
  encodeResult,
  marshalPayload,
  newEnvelope,
  parseCodec,
  parseFormat,
  parseWire,
  unmarshalPayload,
  utf8Decode,
} from './envelope.js'
import { FragmentAssembler, crc32 } from './fragment.js'
import { compressWith, decompressWith, hasCodec } from './codec.js'

// 客户端配置默认值，集中定义便于调整与复用。
const DEFAULT_SUB_PROTOCOL = 'ws.v1' // 握身子协议
const DEFAULT_WIRE: Wire = 'binary' // 默认 wire
const DEFAULT_FORMAT: FormatName = 'protobuf' // 默认 payload 格式
const DEFAULT_CODEC: CodecName = 'none' // 默认压缩算法
const DEFAULT_HEARTBEAT = 30_000 // 心跳间隔（ms）
const DEFAULT_RECONNECT = true // 默认自动重连
const DEFAULT_MIN_BACKOFF = 500 // 最小重连退避（ms）
const DEFAULT_MAX_BACKOFF = 30_000 // 最大重连退避（ms）
const DEFAULT_MAX_CHUNK_SIZE = 64 * 1024 // 分片大小上限
const DEFAULT_MAX_DECOMPRESS_SIZE = 128 * 1024 * 1024 // 解压上限
const DEFAULT_REQUEST_TIMEOUT = 5000 // 请求默认超时（ms）
const DEFAULT_PLATFORM: Platform = 'auto' // 默认平台适配
const DEFAULT_MESSAGE_TIMEOUT = 30_000 // 分片消息超时（ms）
const DEFAULT_MAX_IN_FLIGHT = 8 // 在途分片消息上限

/** 响应体：ResultBody 的别名。 */
export interface Response extends ResultBody {}

/** 未决请求。 */
interface Pending {
  resolve: (resp: Response) => void // 成功回调
  reject: (err: Error) => void // 失败回调
  timer: ReturnType<typeof setTimeout> // 超时定时器
}

/** 按请求序号管理未决请求（Promise 化 req-resp）。 */
class RequestManager {
  private pending = new Map<number, Pending>()

  /** 创建未决请求并在超时后自动失败。 */
  create(seq: number, timeoutMs: number): Promise<Response> {
    return new Promise<Response>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(seq)
        reject(new Error(`ws client: request ${seq} timeout`))
      }, timeoutMs)

      this.pending.set(seq, { resolve, reject, timer })
    })
  }

  /** 用响应结算指定序号。 */
  settle(seq: number, resp: Response): void {
    const p = this.pending.get(seq)
    if (!p) return
    clearTimeout(p.timer)
    this.pending.delete(seq)
    p.resolve(resp)
  }

  /** 用错误失败指定序号。 */
  fail(seq: number, err: Error): void {
    const p = this.pending.get(seq)
    if (!p) return
    clearTimeout(p.timer)
    this.pending.delete(seq)
    p.reject(err)
  }

  /** 失败全部未决请求（断开/关闭时调用）。 */
  failAll(reason: Error): void {
    for (const [seq, p] of this.pending) {
      clearTimeout(p.timer)
      p.reject(reason)
      this.pending.delete(seq)
    }
  }

  /** 未决请求数量。 */
  get size(): number {
    return this.pending.size
  }
}

/** 通知处理器：接收原始 payload 字节。 */
export type NotifyHandler = (payload: Uint8Array) => void

/** 服务端反向请求处理器：返回业务对象或已序列化字节。 */
export type RequestHandler = (payload: Uint8Array) => unknown | Promise<unknown>

/** 按 RouteID 分发业务通知。 */
class NotifyRouter {
  private handlers = new Map<number, NotifyHandler>()

  /** 注册通知回调。 */
  on(routeId: number, handler: NotifyHandler): void {
    this.handlers.set(routeId, handler)
  }

  /** 取消通知回调。 */
  off(routeId: number): void {
    this.handlers.delete(routeId)
  }

  /** 分发通知；业务回调异常不影响读循环。 */
  dispatch(routeId: number, payload: Uint8Array): void {
    const handler = this.handlers.get(routeId)
    if (handler) {
      try {
        handler(payload)
      } catch {
        // 业务回调异常不影响读循环
      }
    }
  }

  /** 清空全部通知回调。 */
  clear(): void {
    this.handlers.clear()
  }
}

// ApiError 服务端返回的非 0 Result.code；request/requestDecode 抛出。
export class ApiError extends Error {
  readonly code: number

  constructor(code: number, message: string) {
    super(message || `ws api error: code=${code}`)
    this.name = 'ApiError'
    this.code = code
  }
}

/** 将非 0 Result.code 转为 ApiError；code=0 返回 undefined（对应 Go 的 Response.Error）。 */
export function apiErrorOf(resp: Response): ApiError | undefined {
  return resp.code === 0 ? undefined : new ApiError(resp.code, resp.message)
}

export interface WsClientOptions {
  url: string // 服务端 WebSocket 地址
  token?: string // 通过 query 传递，业务可自行校验
  subProtocol?: string // 握身子协议，默认 ws.v1
  wire?: Wire // 承载方式，默认 binary
  format?: FormatName // payload 格式，默认 protobuf
  codec?: CodecName // 应用层压缩，默认 none
  heartbeat?: number // 心跳间隔（ms），默认 30000
  reconnect?: boolean // 是否自动重连，默认 true
  minBackoff?: number // 最小重连退避（ms），默认 500
  maxBackoff?: number // 最大重连退避（ms），默认 30000
  maxChunkSize?: number // 分片大小上限，默认 64KiB
  maxDecompressSize?: number // 解压上限，默认 128MiB
  requestTimeout?: number // 默认请求超时（ms），默认 5000
  platform?: Platform // 平台适配，默认 auto
  adapter?: SocketFactory // 自定义 Socket 工厂
  headers?: Record<string, string> // 握手附加 header
}

/** 配置片段：对应 Go 侧的 Option，可组合后创建客户端。 */
export type Option = Partial<WsClientOptions>

/** 设置服务端地址（必填）。 */
export function withUrl(url: string): Option {
  return { url }
}

/** 设置 query 令牌。 */
export function withToken(token: string): Option {
  return { token }
}

/** 设置握手附加 header。 */
export function withHeaders(headers: Record<string, string>): Option {
  return { headers }
}

/** 设置握身子协议。 */
export function withSubProtocol(protocol: string): Option {
  return { subProtocol: protocol }
}

/** 设置 wire（binary/json）。 */
export function withWire(wire: Wire): Option {
  return { wire }
}

/** 设置 payload 格式（protobuf/json/bson）。 */
export function withFormat(format: FormatName): Option {
  return { format }
}

/** 设置应用层压缩算法。 */
export function withCodec(codec: CodecName): Option {
  return { codec }
}

/** 设置心跳间隔（ms）。 */
export function withHeartbeat(ms: number): Option {
  return { heartbeat: ms }
}

/** 设置是否自动重连。 */
export function withReconnect(v: boolean): Option {
  return { reconnect: v }
}

/** 设置重连退避区间（ms）。 */
export function withBackoff(minMs: number, maxMs: number): Option {
  return { minBackoff: minMs, maxBackoff: maxMs }
}

/** 设置默认请求超时（ms）。 */
export function withRequestTimeout(ms: number): Option {
  return { requestTimeout: ms }
}

/** 设置分片大小上限。 */
export function withMaxChunkSize(n: number): Option {
  return { maxChunkSize: n }
}

/** 设置解压上限。 */
export function withMaxDecompressSize(n: number): Option {
  return { maxDecompressSize: n }
}

/** 设置平台适配。 */
export function withPlatform(platform: Platform): Option {
  return { platform }
}

/** 设置自定义 Socket 工厂。 */
export function withAdapter(adapter: SocketFactory): Option {
  return { adapter }
}

/** 以函数式配置创建客户端，对应 Go 的 Dial(ctx, WithXxx...)。 */
export function createClient(...opts: Option[]): WsClient {
  return new WsClient(...opts)
}

export interface DisconnectInfo {
  code: number // 应用层原因码（Result.code）
  message: string // 应用层原因消息
  reason: string // Close 帧 reason
  closeCode: number // Close 分类码
  error?: Error // 底层错误
}

interface NormalizedOptions {
  url: string
  token: string
  subProtocol: string
  wire: Wire
  format: FormatName
  formatId: number
  codec: CodecName
  heartbeat: number
  reconnect: boolean
  minBackoff: number
  maxBackoff: number
  maxChunkSize: number
  maxDecompressSize: number
  requestTimeout: number
  platform: Platform
  adapter?: SocketFactory
  headers?: Record<string, string>
}

export class WsClient {
  private opts: NormalizedOptions
  private socket?: RawSocket
  private socketGen = 0
  private connected = false
  private manualClosed = false

  private seq = 0
  private readonly pending = new RequestManager()
  private readonly notifier = new NotifyRouter()
  private readonly requestHandlers = new Map<number, RequestHandler>()
  private readonly assembler: FragmentAssembler

  private disconnectHandler?: (info: DisconnectInfo) => void
  private connectHandler?: () => void

  private heartbeatTimer?: ReturnType<typeof setInterval>
  private lastDisconnect: DisconnectInfo = { code: 0, message: '', reason: '', closeCode: 0 }

  private writeChain: Promise<void> = Promise.resolve()
  private readChain: Promise<void> = Promise.resolve()

  constructor(...opts: Option[]) {
    const options = Object.assign({}, ...opts) as WsClientOptions
    if (!options.url) throw new Error('ws client: url is empty')
    const format = options.format ?? DEFAULT_FORMAT
    this.opts = {
      url: options.url,
      token: options.token ?? '',
      subProtocol: options.subProtocol ?? DEFAULT_SUB_PROTOCOL,
      wire: parseWire(options.wire ?? DEFAULT_WIRE),
      format,
      formatId: parseFormat(format),
      codec: options.codec ?? DEFAULT_CODEC,
      heartbeat: options.heartbeat ?? DEFAULT_HEARTBEAT,
      reconnect: options.reconnect ?? DEFAULT_RECONNECT,
      minBackoff: options.minBackoff ?? DEFAULT_MIN_BACKOFF,
      maxBackoff: options.maxBackoff ?? DEFAULT_MAX_BACKOFF,
      maxChunkSize: options.maxChunkSize ?? DEFAULT_MAX_CHUNK_SIZE,
      maxDecompressSize: options.maxDecompressSize ?? DEFAULT_MAX_DECOMPRESS_SIZE,
      requestTimeout: options.requestTimeout ?? DEFAULT_REQUEST_TIMEOUT,
      platform: options.platform ?? DEFAULT_PLATFORM,
      adapter: options.adapter,
      headers: options.headers,
    }
    // 启动即校验 codec 名称
    parseCodec(this.opts.codec)
    // 未注册的 codec 直接降级为 none（与服务端协商规则一致）
    if (!hasCodec(this.opts.codec)) {
      this.opts.codec = DEFAULT_CODEC
    }
    this.assembler = new FragmentAssembler(
      DEFAULT_MAX_PAYLOAD_BYTES,
      DEFAULT_MESSAGE_TIMEOUT,
      DEFAULT_MAX_IN_FLIGHT,
      this.opts.maxChunkSize,
    )
  }

  /** 当前是否已连接。 */
  get isConnected(): boolean {
    return this.connected
  }

  /** 协商的 payload 格式。 */
  get format(): FormatName {
    return this.opts.format
  }

  /** 注册业务通知回调（按 RouteID）。 */
  on(routeId: number, handler: NotifyHandler): void {
    this.notifier.on(routeId, handler)
  }

  /** 取消某 RouteID 的通知回调。 */
  off(routeId: number): void {
    this.notifier.off(routeId)
  }

  // onRequest 注册服务端反向 Request 处理器；handler 返回业务对象或 Uint8Array。
  onRequest(routeId: number, handler?: RequestHandler): void {
    if (!handler) {
      this.requestHandlers.delete(routeId)
      return
    }
    this.requestHandlers.set(routeId, handler)
  }

  /** 注册断开回调。 */
  onDisconnect(handler: (info: DisconnectInfo) => void): void {
    this.disconnectHandler = handler
  }

  /** 注册（重）连接成功回调。 */
  onConnect(handler: () => void): void {
    this.connectHandler = handler
  }

  /** 建立连接并启动心跳。 */
  async connect(): Promise<void> {
    this.manualClosed = false
    await this.ensureCodec()
    await this.openSocket()
    this.connected = true
    this.startHeartbeat()
    if (this.connectHandler) this.connectHandler()
  }

  /** 关闭客户端并失败全部未决请求。 */
  close(): void {
    this.manualClosed = true
    this.socketGen++
    this.stopHeartbeat()
    this.connected = false
    this.pending.failAll(new Error('ws client: closed'))
    this.assembler.clear()
    if (this.socket) {
      try {
        this.socket.close(CLOSE_NORMAL, 'client close')
      } catch {
        // ignore
      }
      this.socket = undefined
    }
  }

  /** 发送 request 并等待 response。 */
  async request(routeId: number, body: unknown, options?: { timeout?: number }): Promise<Response> {
    if (!this.connected) throw new Error('ws client: not connected')
    const seq = this.nextSeq()
    const timeout = options?.timeout ?? this.opts.requestTimeout
    const promise = this.pending.create(seq, timeout)
    try {
      await this.sendMessage(MSG_REQUEST, routeId, body, seq)
    } catch (err) {
      this.pending.fail(seq, err instanceof Error ? err : new Error(String(err)))
      throw err
    }
    return promise
  }

  // requestDecode 发送请求并返回解码后的业务数据；code!=0 抛 ApiError。
  // JSON/BSON 可自动反序列化；protobuf 需通过 options.decode 提供反序列化函数。
  async requestDecode<T = unknown>(
    routeId: number,
    body: unknown,
    options?: { timeout?: number; decode?: (bytes: Uint8Array) => T },
  ): Promise<T> {
    const resp = await this.request(routeId, body, options)
    if (resp.code !== 0) throw new ApiError(resp.code, resp.message)
    if (options?.decode) return options.decode(resp.data)
    return unmarshalPayload(this.opts.formatId, resp.data) as T
  }

  /** 发送单向通知。 */
  async notify(routeId: number, body?: unknown): Promise<void> {
    if (!this.connected) throw new Error('ws client: not connected')
    await this.sendMessage(MSG_NOTIFY, routeId, body, 0)
  }

  // ---------- 连接管理 ----------

  private buildURL(): string {
    const params: string[] = [
      `wire=${encodeURIComponent(this.opts.wire)}`,
      `format=${encodeURIComponent(this.opts.format)}`,
      `codec=${encodeURIComponent(this.opts.codec)}`,
    ]
    if (this.opts.token) params.push(`token=${encodeURIComponent(this.opts.token)}`)
    const sep = this.opts.url.includes('?') ? '&' : '?'
    return `${this.opts.url}${sep}${params.join('&')}`
  }

  private openSocket(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const gen = ++this.socketGen
      let settled = false

      let socket: RawSocket
      try {
        const url = this.buildURL()
        socket =
          this.opts.adapter !== undefined
            ? this.opts.adapter(url, {
                protocols: [this.opts.subProtocol],
                headers: this.opts.headers,
                binaryType: 'arraybuffer',
              })
            : createSocket(this.opts.platform, url, {
                protocols: [this.opts.subProtocol],
                headers: this.opts.headers,
                binaryType: 'arraybuffer',
              })
      } catch (err) {
        reject(err instanceof Error ? err : new Error(String(err)))
        return
      }

      this.socket = socket
      socket.onOpen(() => {
        if (settled) return
        settled = true
        resolve()
      })
      socket.onMessage((data) => this.enqueueRead(gen, data))
      socket.onClose((code, reason) => {
        if (!settled) {
          settled = true
          reject(new Error(`ws client: closed before open (code=${code}, reason=${reason})`))
        }
        this.handleDisconnect(gen, code, reason)
      })
      socket.onError((err) => {
        if (!settled) {
          settled = true
          reject(err instanceof Error ? err : new Error(String(err)))
        }
      })
    })
  }

  private handleDisconnect(gen: number, closeCode: number, reason: string, err?: unknown): void {
    if (gen !== this.socketGen) return
    this.socketGen++
    this.connected = false
    this.stopHeartbeat()
    this.socket = undefined

    const info: DisconnectInfo = {
      code: this.lastDisconnect.code,
      message: this.lastDisconnect.message,
      reason,
      closeCode,
      error: err instanceof Error ? err : undefined,
    }
    this.lastDisconnect = { code: 0, message: '', reason: '', closeCode: 0 }

    this.pending.failAll(new Error('ws client: disconnected'))
    this.assembler.clear()

    if (this.disconnectHandler) this.disconnectHandler(info)

    if (!this.manualClosed && this.opts.reconnect) {
      void this.reconnectLoop()
    }
  }

  private async reconnectLoop(): Promise<void> {
    let backoff = this.opts.minBackoff
    while (!this.manualClosed) {
      await sleep(backoff)
      if (this.manualClosed) return
      try {
        await this.ensureCodec()
        await this.openSocket()
        this.connected = true
        this.startHeartbeat()
        if (this.connectHandler) this.connectHandler()
        return
      } catch {
        backoff = Math.min(backoff * 2, this.opts.maxBackoff)
      }
    }
  }

  private failCurrent(err: unknown): void {
    const gen = this.socketGen
    if (this.socket) {
      try {
        this.socket.close(CLOSE_INTERNAL_ERROR, String(err))
      } catch {
        // ignore
      }
    }
    this.handleDisconnect(gen, CLOSE_INTERNAL_ERROR, err instanceof Error ? err.message : String(err), err)
  }

  private async ensureCodec(): Promise<void> {
    if (this.opts.codec === 'none') return
    try {
      // 触发可选依赖加载（如 zstd wasm），失败则降级为 none
      await compressWith(this.opts.codec, new Uint8Array(0))
    } catch {
      this.opts.codec = 'none'
    }
  }

  // ---------- 读写 ----------

  private startHeartbeat(): void {
    this.stopHeartbeat()
    this.heartbeatTimer = setInterval(() => {
      if (!this.connected) return
      void this.sendMessage(MSG_NOTIFY, ROUTE_HEARTBEAT, undefined, 0).catch(() => undefined)
    }, this.opts.heartbeat)
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer !== undefined) {
      clearInterval(this.heartbeatTimer)
      this.heartbeatTimer = undefined
    }
  }

  private enqueueRead(gen: number, data: ArrayBuffer | string): void {
    this.readChain = this.readChain
      .then(async () => {
        if (gen !== this.socketGen) return
        await this.handleRaw(data)
      })
      .catch((err) => {
        if (gen === this.socketGen) {
          this.failCurrent(err)
        }
      })
  }

  private async handleRaw(data: ArrayBuffer | string): Promise<void> {
    let env: Envelope
    if (this.opts.wire === 'json') {
      if (typeof data !== 'string') throw new Error('ws client: expected text frame')
      env = decodeJSONWire(data)
    } else {
      if (typeof data === 'string') throw new Error('ws client: expected binary frame')
      env = decodeBinary(data)
    }

    if (env.chunkTotal > 0) {
      const done = this.assembler.add(env)
      if (!done) return
      env = done
    }

    let payload = env.payload
    if (env.codec !== CODEC_NONE) {
      payload = await decompressWith(env.codec, payload, this.opts.maxDecompressSize)
    }

    switch (env.msgType) {
      case MSG_RESPONSE: {
        const resp = decodeResult(env.format, payload)
        this.pending.settle(env.requestSeq, resp)
        break
      }
      case MSG_REQUEST:
        void this.handleRequest(env.routeId, env.seq, payload)
        break
      case MSG_NOTIFY:
        this.handleNotify(env.routeId, payload)
        break
      default:
        // 服务端反向请求一期不支持
        break
    }
  }

  private handleNotify(routeId: number, payload: Uint8Array): void {
    if (routeId === ROUTE_HEARTBEAT) return
    if (routeId === ROUTE_DISCONNECT) {
      try {
        const result = decodeResult(this.opts.formatId, payload)
        this.lastDisconnect = {
          ...this.lastDisconnect,
          code: result.code,
          message: result.message,
        }
      } catch {
        // 忽略断开载荷解析失败
      }
      return
    }
    this.notifier.dispatch(routeId, payload)
  }

  // handleRequest 处理服务端反向 Request 并回 response。
  private async handleRequest(routeId: number, requestSeq: number, payload: Uint8Array): Promise<void> {
    let code = 0
    let message = ''
    let data: Uint8Array = new Uint8Array(0)
    const handler = this.requestHandlers.get(routeId)
    if (!handler) {
      code = CODE_ROUTE_NOT_FOUND
      message = 'route not found'
    } else {
      try {
        data = marshalPayload(this.opts.formatId, await handler(payload))
      } catch (err) {
        if (err instanceof ApiError) {
          code = err.code
          message = err.message
        } else {
          code = CODE_INTERNAL_ERROR
          message = err instanceof Error ? err.message : String(err)
        }
      }
    }
    const encoded = encodeResult(this.opts.formatId, { code, message, data })
    await this.sendMessage(MSG_RESPONSE, routeId, encoded, 0, requestSeq)
  }

  private nextSeq(): number {
    do {
      this.seq = (this.seq + 1) >>> 0
    } while (this.seq === 0)
    return this.seq
  }

  private async sendMessage(
    msgType: number,
    routeId: number,
    body: unknown,
    seq: number,
    reqSeq = 0,
  ): Promise<void> {
    if (!this.connected) throw new Error('ws client: not connected')
    if (seq === 0) seq = this.nextSeq()

    let payload = marshalPayload(this.opts.formatId, body)
    let codec = parseCodec(this.opts.codec)
    if (codec !== CODEC_NONE) {
      const compressed = await compressWith(this.opts.codec, payload)
      if (compressed.length < payload.length) {
        payload = compressed
      } else {
        codec = CODEC_NONE
      }
    }

    const envs = this.buildFrames(msgType, routeId, seq, codec, payload, reqSeq)
    await this.enqueueFrames(envs)
  }

  private buildFrames(
    msgType: number,
    routeId: number,
    seq: number,
    codec: number,
    payload: Uint8Array,
    reqSeq: number,
  ): Envelope[] {
    const base = newEnvelope({
      msgType,
      format: this.opts.formatId,
      codec,
      routeId,
      seq,
      requestSeq: reqSeq,
      payload,
    })

    if (payload.length <= this.opts.maxChunkSize) {
      return [base]
    }

    const chunkSize = this.opts.maxChunkSize
    const count = Math.ceil(payload.length / chunkSize)
    if (count > 256) throw new Error(`ws client: payload needs ${count} chunks, max 256`)
    const crc = crc32(payload)

    const frames: Envelope[] = []
    for (let i = 0; i < count; i++) {
      const start = i * chunkSize
      const end = Math.min(start + chunkSize, payload.length)
      const chunk = payload.slice(start, end)
      frames.push(
        newEnvelope({
          msgType,
          format: this.opts.formatId,
          codec,
          routeId,
          seq,
          requestSeq: reqSeq,
          chunkIndex: i,
          chunkTotal: count - 1,
          chunkSize: chunk.length,
          totalSize: payload.length,
          crc32: crc,
          payload: chunk,
        }),
      )
    }
    return frames
  }

  private enqueueFrames(frames: Envelope[]): Promise<void> {
    const encoded = frames.map((env) => this.encodeFrame(env))

    const task = this.writeChain.then(async () => {
      for (const frame of encoded) {
        if (!this.socket || !this.connected) throw new Error('ws client: disconnected')
        this.socket.send(frame)
      }
    })
    this.writeChain = task.catch(() => undefined)
    return task
  }

  private encodeFrame(env: Envelope): ArrayBuffer | string {
    if (this.opts.wire === 'json') return encodeJSONWire(env)
    const bytes = encodeBinary(env)
    return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

// 便于业务在 JSON 格式下直接解析
export function decodeJSONResponse<T>(resp: Response): T {
  return JSON.parse(utf8Decode(resp.data)) as T
}

export type { Platform } from './adapters/types.js'
// 协议层（头部/位域/错误码/路由/Result）统一对外导出，便于业务复用。
export * from './envelope.js'
