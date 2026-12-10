# 四期：客户端 SDK 支持

> 四期目标：提供 Golang 与 TypeScript 两套客户端 SDK，与一~三期协议完全一致，覆盖连接/重连、Envelope 编解码、分片重组、req-resp、notify、压缩。
> 前置：一~三期协议与服务端能力。

---

## 一、统一客户端能力

两套 SDK 必须实现同一组能力，保证行为一致：

| 能力 | 说明 |
|------|------|
| 连接 | `wss://` 握手，携带**可配置子协议**（默认 `ws.v1`）与协商 query（`wire`/`format`/`codec`） |
| 重连 | 指数退避；重连后触发业务 resync（快照/追帧），传输层不做 resume |
| Envelope 编解码 | `wire` 默认 `binary`（10/14 字节头，分片 22/26），`json` 仅调试；`format` 默认 `protobuf`，`json`/`bson` 可选；6 种组合全支持 |
| 分片重组 | 按 `(MsgType, RouteID, Seq)` 收齐 + CRC32 校验 + 解压 |
| req-resp | 请求 → 按响应头 `RequestSeq` 匹配响应（Promise / Future） |
| notify | 按 `RouteID` 注册回调 |
| 断开 | 暴露 `{code, message, closeCode, reason}` |
| 压缩 | 按 `Flags.Codec` 解压；默认 `none`，显式开启后按协商 `Codec` 压缩 |
| 心跳 | 客户端发送 `notify` 心跳（`RouteID=0`），服务端不回包 |

---

## 二、Golang 客户端（`pkg/ws/clients/go`）

### 2.1 目录

```
pkg/ws/clients/go/
├── client.go      # Dial / 连接管理 / 读循环
├── request.go     # req-resp（pending map + 超时）
├── notify.go      # notify 回调注册
├── fragment.go    # 分片重组
├── codec.go       # 压缩/解压（复用 klauspost）
└── envelope.go    # 复用 pkg/ws/protocol 编解码
```

> package 名：`wsclient`；**直接复用 `pkg/ws/protocol`**，不重复实现协议。

### 2.2 API 草案

```go
type Options struct {
    URL         string
    Token       string        // 通过 query 传递
    Header      http.Header   // 支持自定义握手头
    SubProtocol string        // 握身子协议，默认 ws.v1（与服务端配置一致）
    Wire        string        // 默认 binary；json 仅调试
    Format      string        // protobuf（默认，依赖构建期 pb.go）| json | bson
    Codec       string        // none（默认）| flate | gzip | zstd | s2

    Heartbeat         time.Duration // 默认 30s
    Reconnect         bool          // 是否自动重连
    MinBackoff        time.Duration // 默认 500ms
    MaxBackoff        time.Duration // 默认 30s
    DialTimeout       time.Duration // 默认 10s
    RequestTimeout    time.Duration // 请求默认超时，ctx 无 deadline 时生效，默认 5s
    SendQueueSize     int           // 默认 256
    MaxChunkSize      int           // 默认 64KiB
    MaxDecompressSize int           // 默认 128MiB
}

// DisconnectInfo 断开原因
type DisconnectInfo struct {
    Code      int32
    Message   string
    Reason    string // Close 帧 reason
    CloseCode int
    Err       error
}

c, err := wsclient.Dial(ctx, Options{...})
defer c.Close()

// req-resp（超时通过 ctx 控制）
resp, err := c.Request(ctx, 1001, &demo.ListReq{Page: 1})

// 接收服务端消息（request/notify/广播统一注册，SDK 按消息类型决定是否回包）
c.ReqRegister(&demo.PushMsg{}, func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
    return nil, nil
})

// 断开
c.OnDisconnect(func(d wsclient.DisconnectInfo) { /* code/message/closeCode */ })
```

### 2.3 要点

- 底层用 `gorilla/websocket` 的 `Dialer`；
- 单写者：内部一个写协程消费发送队列，与心跳共用一个写者，避免帧交错；
- 复用协议：`protocol.DecodeHeader` / `protocol.EncodeMessage`；
- 分片：收到 `ChunkTotal>0`（解码后实际片数 >1）时进入重组，收齐校验 CRC 后再交给上层；
- 适用：内部服务压测、后端互调、联调工具。

---

## 三、TypeScript 客户端（`pkg/ws/clients/TS`）

### 3.1 目录

```
pkg/ws/clients/TS/
├── src/
│   ├── client.ts        # 连接/重连/主循环
│   ├── envelope.ts      # 头/位域 编解码（DataView）
│   ├── fragment.ts      # 分片重组 + CRC32
│   ├── codec.ts         # 压缩（fflate / zstd-wasm）
│   ├── request.ts       # Promise 化 req-resp
│   ├── notify.ts        # 事件回调
│   └── adapters/        # 平台适配
│       ├── web.ts       # 浏览器 WebSocket
│       ├── wx.ts        # wx.connectSocket
│       ├── tt.ts        # tt.connectSocket
│       ├── ks.ts        # ks.connectSocket
│       ├── my.ts        # my.connectSocket
│       ├── swan.ts      # swan.connectSocket
│       ├── qq.ts        # qq.connectSocket
│       ├── harmony.ts   # @ohos.net.webSocket
│       └── native.ts    # Android/iOS JSBridge 注入
├── package.json
└── tsconfig.json
```

### 3.2 API 草案

```ts
const c = new WsClient({
  url: 'wss://host/ws',
  token: 'xxx',
  subProtocol: 'ws.v1', // 与服务端配置一致
  wire: 'binary',       // 默认；json 仅调试
  format: 'protobuf',   // 默认（依赖构建期 pb.go）；或 'json' / 'bson'
  codec: 'none',        // 默认不压缩；显式开启后可选 zstd/gzip/flate/s2
  heartbeat: 30000,
  reconnect: true,
  minBackoff: 500,
  maxBackoff: 30000,
  maxChunkSize: 65536,
  maxDecompressSize: 134217728,
  requestTimeout: 30000,
  headers: { Authorization: 'Bearer xxx' },
  platform: 'auto',    // auto|web|weapp|tt|ks|alipay|baidu|qq|harmony|native
  adapter: undefined,  // 自定义 SocketFactory（可选，用于私有运行时）
})

await c.connect()
const resp = await c.request(1001, { page: 1 }, { timeout: 5000 })
c.on(2001, (payload) => { /* notify */ })
c.onDisconnect((info: { code: number; message: string; closeCode: number }) => {})
```

> 实现补充：TS 侧 `DisconnectInfo` 为 `{code, message, closeCode}`，Close 帧 reason 会并入 `message`（无独立 `reason` 字段）；`reconnect/minBackoff/maxBackoff/requestTimeout/headers` 均为实际支持项。

> `format=protobuf` 需构建期生成 TS 类型（`protoc`/`buf` + `protobufjs` 或 `@bufbuild/protobuf`）；`format=bson` 需 `bson` 包；没有生成类型时用 `json`。C/C++ 当前只提供 packed 头文件兼容，不提供完整 SDK。

### 3.3 二进制头解析（关键）

用 `DataView` 按大端解析：

```ts
const view = new DataView(buf)
const flags    = view.getUint16(0)          // 大端
const msgType  = flags & 0x7                // bit0~2
const format   = (flags >> 3) & 0x7         // bit3~5
const codec    = (flags >> 6) & 0x7         // bit6~8
const routeId  = view.getUint16(2)
const seq      = view.getUint32(4)           // uint32，发送方自增，从 1 起
const chunkIdx = view.getUint8(8)
const chunkTot = view.getUint8(9)                    // 实际片数 - 1
const chunkCount = chunkTot + 1                      // 实际片数 1~256
const headerLen = 10 + (msgType === 1 ? 4 : 0)          // response 多 4 字节 RequestSeq
const requestSeq = msgType === 1 ? view.getUint32(10) : 0
// chunkCount>1 时：ChunkSize@headerLen, TotalSize@headerLen+4, CRC32@headerLen+8, payload@headerLen+12
```

> 头部为 packed 紧凑布局：`requestSeq` 在 offset 10，未按 4 字节对齐；`DataView` 按字节读取，无性能影响。禁止把二进制头直接映射为带对齐填充的语言结构体。

### 3.4 平台适配

**结论**：无法用字面上的"一种创建 API"覆盖所有平台（浏览器、各家小程序、鸿蒙、Android/iOS 原生 API 完全不同）；但可以统一为 **一套 SDK 入口 + 薄适配器**，协议核心零平台分支。

#### 3.4.1 统一创建模型

```ts
export type Platform =
  | 'auto' | 'web' | 'weapp' | 'tt' | 'ks' | 'alipay'
  | 'baidu' | 'qq' | 'harmony' | 'native'

export interface SocketOptions {
  protocols: string[]                  // 子协议，如 ['ws.v1']
  headers?: Record<string, string>     // 支持 header 的平台透传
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

export type SocketFactory = (url: string, opts: SocketOptions) => RawSocket

const registry = new Map<Platform, SocketFactory>()
export function registerAdapter(p: Platform, f: SocketFactory) { registry.set(p, f) }

export function createSocket(p: Platform, url: string, opts: SocketOptions): RawSocket {
  const key = p === 'auto' ? detectPlatform() : p
  const factory = registry.get(key)
  if (!factory) throw new Error(`no ws adapter for ${key}`)
  return factory(url, opts)
}
```

- `client.ts` 只依赖 `createSocket`；编解码、分片重组、重连、心跳、`requestSeq` 匹配全部共用。
- `adapters/*` 每个平台只做四件事：创建、发送、关闭、事件归一化（`addEventListener` / `onXxx` / `SocketTask` 统一成 `RawSocket`）。
- 新增平台 = 注册一个 `SocketFactory`，不改核心代码。
- `detectPlatform()` 按全局对象识别：`wx` / `tt` / `ks` / `my` / `swan` / `qq` 优先，其次标准 `WebSocket`；鸿蒙与原生由入口显式指定。

#### 3.4.2 平台清单

| 平台 / 运行时 | 创建 API | 二进制形态 | 自定义 Header | 备注 |
|---|---|---|---|---|
| 浏览器 / H5 | `new WebSocket(url, protocols)` | `ArrayBuffer` / `Blob` | 不支持 | token 走 query 或子协议 |
| 微信小程序 / 小游戏 | `wx.connectSocket({url, protocols, header})` | `ArrayBuffer` | 支持 | 必须 `wss` + 域名白名单 |
| 抖音小程序 / 小游戏 | `tt.connectSocket({url, protocols, header})` | `ArrayBuffer` | 支持 | 同上 |
| 快手小程序 / 小游戏 | `ks.connectSocket({url, protocols, header})` | `ArrayBuffer` | 支持 | 单实例最多 5 个 WebSocket |
| 支付宝小程序 / 小游戏 | `my.connectSocket({url, protocols, header})` | `ArrayBuffer` | 支持 | 同上 |
| 百度智能小程序 / 小游戏 | `swan.connectSocket({url, protocols, header})` | `ArrayBuffer` | 支持 | 同上 |
| QQ 小程序 | `qq.connectSocket({url, protocols, header})` | `ArrayBuffer` | 支持 | 同上 |
| 鸿蒙 HarmonyOS（ArkTS） | `@ohos.net.webSocket` → `createWebSocket()` + `connect(url, {header, protocol})` | `ArrayBuffer` | 支持 | `protocol` 即 `Sec-WebSocket-Protocol` |
| C / C++（原生/嵌入式） | 按 packed 头文件解析：`#pragma pack(1)` + `ntohs/ntohl` | 字节数组 | 支持 | 自然对齐结构体会多 2 字节，禁止直接映射 |
| Android 原生（Kotlin/Java） | OkHttp `newWebSocket(Request, WebSocketListener)` | `ByteString` | 支持 | 也可用 Java-WebSocket |
| iOS 原生（Swift/ObjC） | `URLSessionWebSocketTask`（iOS 13+）或 Starscream | `Data` | 支持 | 低版本用 Starscream |
| Cocos Creator / LayaAir / Egret | 运行时 `WebSocket`（原生由引擎桥接） | `ArrayBuffer` | 视引擎 | 直接复用 web 适配器 |

#### 3.4.3 跨端统一约定

- **鉴权**：统一把短期票据放 query（所有平台可用）；支持 header 的平台可额外放 `Authorization`；子协议固定携带 `ws.v1`（可配置）。
- **二进制**：SDK 内部统一 `ArrayBuffer`；适配器把 `Blob`/`ByteString`/`Data` 归一化。
- **心跳**：WS Ping/Pong 并非所有平台可控（浏览器和小游戏没有 Ping API），跨端统一由客户端发送 `MsgType=notify`、`RouteID=0` 的空 payload 心跳；服务端不回包，超过 `2×HeartbeatInterval` 未收到任何消息即超时。
- **关闭码**：统一映射为 `onClose(code, reason)`；不支持自定义关闭码的平台只保证关闭事件可触发。
- **连接数**：快手小游戏单实例最多 5 个 WebSocket，其余平台按各自限制做连接复用。
- **原生 App**：纯 Android/iOS 原生使用对应原生 SDK（Kotlin/Swift），复用同一协议定义与一致性向量；若使用 Cocos/Unity/React Native，则走运行时 WebSocket + 本适配层。
- **小程序与小游戏**：同一平台两者 WebSocket API 一致，共用一个适配器。

### 3.5 压缩（TS 侧）

| 算法 | 库 | 备注 |
|------|----|------|
| none | — | 默认 |
| flate/gzip | `fflate` | 体积小、速度快 |
| zstd | zstd wasm | 体积较大，按需引入 |
| s2/snappy | 不推荐在 TS 实现 | 建议 TS 端走 flate 或 none |

> 若服务端配置 `Mode=zstd` 而客户端不支持，协商时应降级为 `none` 或 `flate`。

---

## 四、协议一致性

- 客户端与服务端**共用同一份协议定义**：`Envelope` 字段、`Flags` 位分配、`RouteID` 分区、`Result{code,message,data}`、响应头 `RequestSeq`、码空间；
- 版本：握手指带**可配置子协议**（默认 `ws.v1`），不匹配拒绝；
- 建议客户端联调用 **Go SDK 的协议测试向量**做交叉验证（同一 payload，两端编解码结果一致）。

### 4.1 一致性测试向量（示例）

| 用例 | 输入 | 期望 |
|------|------|------|
| 头编码 | `MsgType=1,Format=0,Codec=0,RouteID=1001,Seq=8,RequestSeq=7,ChunkTotal=0` | 14 字节（response），`Flags` 值 `0x0001`，**大端**上线为 `0x00 0x01`（`ChunkTotal=0` 表示未分片，实际 1 片） |
| 分片 | `TotalSize=150000, ChunkIndex=0, ChunkTotal=2` | 实际 3 片；扩展头 12 字节，CRC32 一致 |
| 响应体 | `Result{code:0,message:"",data:{...}}` | json/protobuf/bson 互解一致 |
| 响应关联 | `MsgType=1, Seq=8, RequestSeq=7` | 客户端用 `RequestSeq=7` 命中 pending，`Seq=8` 仅作流序号 |

---

## 五、目录清单

| 路径 | 语言 | 说明 |
|------|------|------|
| `pkg/ws/clients/go/*.go` | Go | `wsclient` 包，复用 `pkg/ws/protocol` |
| `pkg/ws/clients/TS/src/**` | TS | Cocos/小程序客户端 |
| `pkg/ws/clients/TS/package.json` | — | 依赖 `fflate`、`protobufjs`（或等价 protobuf 运行时）、`bson`、`zstd-wasm` |

> `clients/TS` 为非 Go 目录，Go 构建时忽略；`go.work` 不包含它。

---

## 六、任务拆解

| # | 任务 | 依赖 | 产出 |
|---|------|------|------|
| 1 | Go SDK：Dial + 读循环 + 写队列 | 一~三期协议 | 可连接 |
| 2 | Go SDK：req-resp（pending + 超时）+ notify | 1 | 请求响应 |
| 3 | Go SDK：分片重组 + CRC + 压缩 | 1 | 大包可用 |
| 4 | TS SDK：头/位域解析（DataView） | 协议 | 可解包 |
| 5 | TS SDK：连接/重连/req-resp/notify | 4 | 浏览器可用 |
| 6 | TS SDK：平台适配（web/wx/tt/ks/my/swan/qq/harmony/native） | 5 | 多端可用 |
| 7 | TS SDK：压缩（fflate / zstd-wasm） | 5 | 压缩互解 |
| 8 | 一致性测试向量交叉验证 | Go+TS | 双端一致 |

---

## 七、验收标准

1. Go SDK 连接 `wss://.../ws`，`Request(1001)` 5s 内拿到统一响应（`Result`）。
2. TS SDK 在浏览器、微信小游戏、快手小游戏、鸿蒙（模拟器/真机）均能连接并收发；其余小程序适配器通过同一接口的冒烟测试。
3. notify 回调按 `RouteID` 正确分发。
4. 分片大包（> `MaxChunkSize`）双端重组正确、CRC 校验通过。
5. 压缩：服务端 `zstd`，客户端能解压；客户端不支持时协商降级。
6. 断开时拿到 `{code, message, closeCode}`。
7. 一致性向量：同一 payload 双端编解码字节一致。

---

## 八、风险与应对

| 风险 | 应对 |
|------|------|
| 小游戏不支持某些压缩 | 默认 `none`，需显式开启；不支持时协商降级并提示 |
| 浏览器不能自定义请求头 | token 放 query 或子协议 |
| zstd wasm 体积大 | 按需引入，或小游戏统一用 flate |
| 二进制头大小端错误 | 统一大端；提供一致性向量测试 |
| 平台 API 差异 | 适配器注册表 + 统一 `SocketFactory`；核心零平台分支 |
| 重连丢消息 | 业务 resync（快照/追帧重同步）；传输层不缓存补发 |

---

## 九、实现补充：SDK 防御措施与会话细节

### 9.1 Go SDK（`wsclient`）

| # | 措施 | 说明 |
|---|------|------|
| 1 | `seq` 原子自增、回绕跳 0 | 与协议一致，`0` 永不出现 |
| 2 | `pending map[requestSeq]chan` | 响应按 `RequestSeq` 匹配；断线时统一 `failPending` 释放等待者 |
| 3 | 单写者 `writeLoop` | 请求、通知、心跳共用一个写队列，帧不交错；队列满返回 `ErrSendQueueFull` |
| 4 | 重连指数退避 | `MinBackoff` 起翻倍至 `MaxBackoff`，连接成功归零；重连后触发业务 resync |
| 5 | 分片重组 | 每连接独立 `Assembler`，带 `MaxChunkSize/MaxDecompressSize`，收齐后 CRC 校验再解压 |
| 6 | 压缩 | 出站按协商 `Codec` 压缩（压缩后更小才发送），入站按帧头 `Codec` 解压 |
| 7 | 断开信息 | `DisconnectInfo{Code, Message, Reason, CloseCode, Err}` 完整暴露 |
| 8 | Token | 通过 query 拼接；需要 header 的平台用 `Header` 透传 |

### 9.2 TS SDK

| # | 措施 | 说明 |
|---|------|------|
| 1 | 统一 `ArrayBuffer` | 适配器把 `Blob`/`ByteString`/`Data` 归一化后再进协议层 |
| 2 | 连接代际 `socketGen` | 每次重连递增，旧连接迟到的事件被丢弃，避免串包 |
| 3 | Codec 探测降级 | 连接前 `ensureCodec` 探测可用性，不可用降级 `none`，不阻断连接 |
| 4 | 分片重组 | `FragmentAssembler(maxChunkSize*256, 30000, 8, maxChunkSize)`，块超限直接抛错 |
| 5 | 平台注册表 | 核心零平台分支；新增平台只注册 `SocketFactory` |
| 6 | 依赖可选 | `zstd` 依赖 `@bokuweb/zstd-wasm` + `fzstd`（optionalDependencies）；`s2` 仅保留自定义注册位 |
| 7 | 一致性向量 | `npm run vector` 与服务端头/分片/JSON wire 对齐 |

### 9.3 尚未提供

| 项 | 说明 |
|----|------|
| C/C++ 头文件 | 仓库未提供 `.h`；按 01 文档 4.2 的 packed 布局自行声明（`#pragma pack(1)` + 大端转换） |
| TS `DisconnectInfo.reason` | 无独立字段，Close reason 并入 `message` |
| 原生 Android/iOS SDK | 仅有适配器接口约定，未提供 Kotlin/Swift 实现 |