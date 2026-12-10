# wsKit

基于 Go 的 WebSocket 通信框架，提供服务端、Go 客户端 SDK 与自定义二进制协议，零框架依赖，可直接嵌入任意 HTTP 服务。

## 特性

- **双入口服务端**：`ListenAndServe` 独立监听，或实现 `http.Handler` 挂载到现有 HTTP 服务
- **类型化路由**：`ReqRegister` / `RegisterHandler` 按 `RouteID` 注册；handler 返回 `(any, error)`，框架自动生成三段式响应
- **双向请求**：客户端 → 服务端 `Request`，服务端也可通过 `Server.Request` 反向请求客户端
- **分片与重组**：超过 `MaxChunkSize`（默认 64KiB）自动分片，CRC32 校验，重组上限默认 16MiB
- **应用层压缩**：`none` / `flate` / `gzip` / `zstd` / `s2`，支持按 `RouteID` 覆盖策略与解压上限
- **有序分发**：`global` / `route` / `none` 三级有序，worker 池可配置
- **会话管理**：UID 绑定、分级标签、自定义 KV、频道（Channel）成员管理、单 UID 连接数限制与踢旧
- **广播**：本地广播 + 基于 Redis Pub/Sub 的跨节点广播（去重、定向节点、降级）
- **可观测性**：可注入 `Metrics` 与 `Logger`，默认 Noop
- **可调试**：`binary`（生产）/ `json`（调试）两种 wire，`protobuf` / `json` / `bson` 三种 payload 格式

## 目录结构

```
wsKit/
├── message.go                  # 根包 ws：业务消息接口 Message
├── protocol/                   # 协议层：帧编解码、分片、压缩、payload 序列化
├── server/                     # 服务端：升级、会话、路由分发、压缩、广播
│   └── broadcast/redis/        # Redis Pub/Sub 跨节点广播
├── clients/go/                 # Go 客户端 SDK
├── clients/TS/                 # TS 客户端 SDK（浏览器/小程序/鸿蒙）
├── demo/                       # 可运行示例
└── LICENSE
```

## 快速开始

要求 Go 1.26.5+（见 [go.mod](go.mod)）。模块路径为 `wsKit`，从其他仓库引用时需在 `go.mod` 中用 `replace` 指向本仓库路径。

### 服务端（独立进程）

完整可运行示例见 [demo/standalone/server](demo/standalone/server/main.go)，按 `svc`（依赖装配）/ `routes`（路由定义：RouteID 与消息原型）/ `handlers`（路由注册与处理器适配）/ `logic`（业务逻辑）分层。核心代码：

```go
srv := server.New(server.WithFormat(consts.FormatProtobuf))
srv.ReqRegister(LoginReq{}, handleLogin) // handler 签名见示例
log.Fatal(srv.ListenAndServe(":8080"))
```

运行：

```bash
go run ./demo/standalone/server
```

挂载到已有 HTTP 服务：

```go
mux := http.NewServeMux()
mux.Handle("/ws", srv) // Server 实现了 http.Handler
```

### 客户端

完整可运行示例见 [demo/standalone/client/main.go](demo/standalone/client/main.go)：同一进程启动 3 个客户端（tom / jerry / spike）分别登录，演示通知、全局广播、定向广播、频道广播与反向请求。核心代码：

```go
c, err := wsclient.Dial(ctx,
	wsclient.WithURL("ws://127.0.0.1:8080/ws"),
	wsclient.WithFormat(consts.FormatProtobuf),
	wsclient.WithReconnect(true),
)

// 启动前声明响应结构（示例见 demo/standalone/client/routes）；重复或非法注册会 panic
c.RespRegister(LoginResp{})

reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
defer cancel()
resp, err := c.Request(reqCtx, api.ClientLogin, &api.LoginReq{Name: "tom"})
if err != nil {
    log.Fatal(err) // 仅传输/超时/关闭等 SDK 层错误
}
if err := resp.Error(); err != nil {
    log.Printf("business error: %v", err) // 应用层错误码由业务自行处理
}
out := resp.Object.(*LoginResp)
```

客户端请求默认超时可通过 `wsclient.WithRequestTimeout(d)` 或 `Options.RequestTimeout` 配置，仅在 ctx 无 deadline 时生效，未配置时默认 5s。

运行（先启动服务端）：

```bash
go run ./demo/standalone/server  # 终端 1
go run ./demo/standalone/client  # 终端 2（同一进程内启动 tom / jerry / spike 三个连接）
```

### 服务端推送与广播

```go
srv.Notify(sessionID, 2001, map[string]any{"event": "notice"})   // 单连接推送
srv.Broadcast(2001, data)                                        // 全部已登录连接
srv.BroadcastToUID("u1", 2001, data)                             // 指定 UID 的全部连接
srv.BroadcastToChannel("room-1", 2001, data, "u1")               // 频道广播，排除 u1
srv.BroadcastFilter(func(s *server.Session) bool {               // 自定义过滤
	return s.Tier() == "vip"
}, 2001, data)
```

### 跨节点广播（Redis）

广播触发放在业务逻辑侧：业务只发布**业务 JSON**（`server.Broadcast`），不需要知道各 WS 网关的 payload format。
WS 网关订阅后按 `BroadcastRegister` 注册的原型解码，再按本机会话 format 编码并本地投递。

```go
import (
	redisbcast "wsKit/server/broadcast/redis"
	"wsKit/server"
)

// 业务逻辑（任意进程）：触发广播
pub, err := redisbcast.New(redisbcast.Options{Addr: "127.0.0.1:6379", NodeID: "game-1"})
if err != nil {
	log.Fatal(err)
}
defer pub.Close()

msg, err := server.NewBroadcast(
	server.Target{Kind: server.TargetChannel, Value: "room-1"},
	2001,
	&Notice{Text: "hello"}, // protobuf 用 protojson，其余用 encoding/json
)
if err != nil {
	log.Fatal(err)
}
_ = pub.Publish(ctx, msg)

// WS 网关：订阅并本地分发
sub, err := redisbcast.New(redisbcast.Options{Addr: "127.0.0.1:6379", NodeID: "ws-node-1"})
if err != nil {
	log.Fatal(err)
}
defer sub.Close()
srv := server.New(server.WithBroadcaster(sub))
srv.BroadcastRegister(&Notice{}) // 声明 RouteID 2001 的业务体原型
```

- 触发广播不经过 `srv.Broadcast*`；`Server` 只在注入 `WithBroadcaster` 时订阅。
- 网关收到后按 `Target.Kind` 本地分发：Global/Channel/UID/Tier/Shard/Session 分别对应 `Broadcast*` / `Notify`。
- 未通过 `BroadcastRegister` 注册的 RouteID 会记录告警并丢弃。
- Redis 发布失败时回调 `OnError`；可配置 `Options.Fallback`（通常为 `server.NewLocalBroadcaster(srv)`）降级本地。

广播目标类型：`TargetGlobal` / `TargetChannel` / `TargetUID` / `TargetTier` / `TargetSession` / `TargetShard`，支持 `ExcludeUID` / `ExcludeSessionID` 排除发起者。

## 示例（demo）

| 示例 | 说明 |
| --- | --- |
| [demo/standalone/server](demo/standalone/server/main.go) | 独立进程启动服务端（binary wire + protobuf）：`svc` / `routes`（RouteID 与消息原型）/ `handlers`（注册与适配）/ `logic` 分层，含登录、单向通知、登录后主动下发通知与全局/定向/频道广播 |
| [demo/standalone/client](demo/standalone/client/main.go) | Go 客户端（protobuf），`conn`（连接与登录信息缓存）/ `routes`（RouteID 与推送消息原型）/ `handlers`（注册与适配）/ `logic` 分层：同一进程启动 tom / jerry / spike 三个客户端，演示登录、单向通知、接收通知/三类广播/反向请求；服务端定向广播只选 tom、jerry |
| [demo/standalone/api](demo/standalone/api/messages.proto) | 示例 protobuf 消息定义；`messages.pb.go` 已生成并提交 |

重新生成 protobuf 代码：

```bash
protoc -I . --go_out=. --go_opt=module=wsKit demo/standalone/api/messages.proto
```

## 协议要点

| 维度     | 可选值                                          | 默认         |
| ------ | -------------------------------------------- | ---------- |
| wire   | `binary`（二进制头 + payload）、`json`（整包 JSON，仅调试） | `binary`   |
| format | `protobuf` / `json` / `bson`                 | `protobuf` |
| codec  | `none` / `flate` / `gzip` / `zstd` / `s2`    | `none`     |
| 消息类型   | `request` / `response` / `notify`            | -          |
| 子协议    | `ws.v1`                                      | `ws.v1`    |

- 帧头大端 packed 编码，基础头 10 字节，响应额外携带 `RequestSeq`（14 字节）
- 分片消息追加 12 字节扩展头（ChunkSize / TotalSize / CRC32）
- `RouteID < 1000` 由框架保留，业务路由请从 1000 起
- 响应统一三段式 `code / message / data`，可通过 `WithOkResponse` / `WithErrorResponse` 定制
- 表中枚举值统一在 `consts` 包定义（如 `consts.WireBinary`、`consts.FormatJSON`、`consts.CodecGzip`），业务侧直接引用常量，避免手写字符串；服务端 `Config` 与客户端 `Options` 均在启动时校验非法值

## 主要配置

服务端通过 `server.WithXxx` 选项或 `server.WithConfig(server.Config{...})` 配置，未设置项自动填充默认值：

| 配置                                           | 默认值            | 说明                                  |
| -------------------------------------------- | -------------- | ----------------------------------- |
| `MaxConnections`                             | 10000          | 最大连接数                               |
| `HeartbeatInterval`                          | 30s            | 心跳间隔，读超时为其 2 倍                      |
| `MessageTimeout`                             | 30s            | 单条消息处理超时                            |
| `MaxFrameSize`                               | 128KiB         | 单帧上限                                |
| `MaxPayloadBytes`                            | 16MiB          | 重组后消息上限                             |
| `MaxChunkSize`                               | 64KiB          | 分片大小上限                              |
| `MaxDecompressSize`                          | 128MiB         | 解压后上限                               |
| `WorkerPoolSize`                             | CPU × 2        | 分发 worker 数                         |
| `Ordering`                                   | `global`       | 未显式声明路由的默认有序级别              |
| `LoginTimeout`                               | 30s            | 未登录超时，默认踢出                          |
| `RequestTimeout`                             | 5s             | 反向请求默认超时，ctx 无 deadline 时生效        |
| `MaxConnsPerUID`                             | 3              | 单 UID 连接上限，默认踢旧                     |
| `FragmentDropPolicy`                         | `silent`       | 分片异常策略：`silent` / `error` / `close` |
| `Compression.MinSize`                        | 1024           | 小于该字节数不压缩                           |
| `Broadcast.BatchSize/Concurrency/RatePerSec` | 100 / 4 / 2000 | 广播批量与限速                             |

## 消息流

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    participant H as Handler
    C->>S: request(RouteID, Seq, payload)
    S->>S: 分片重组 / 解压 / 反序列化
    S->>H: Handler(ctx, session, req)
    H-->>S: (resp, err)
    S-->>C: response(RouteID, RequestSeq, code/message/data)
```

## 测试

```bash
go build ./...
go vet ./...
go test ./...
```

Redis 广播测试使用 [miniredis](https://github.com/alicebob/miniredis)，无需本地 Redis。

## License

[MIT](LICENSE) © 2026 SixShape
