# AGENTS.md

面向 AI 编码代理的项目说明与协作约定。修改代码前请先阅读本文件与 `.trae/rules/common/` 下的规范。

## 项目定位

wsKit 是一套可复用、可独立运行的 WebSocket 通信能力：自定义二进制协议 + 服务端 + Go/TS 客户端 SDK，协议与服务端均不依赖 go-zero，可挂载到任意 `net/http` 服务。

- 模块路径：`wsKit`（Go 1.26.5），仓库：<https://gitee.com/six-shape/wsKit>
- 设计文档（协议与分期设计的权威来源）：`docs/ws设计/`
- 使用说明：`README.md`

## 目录结构

```
message.go                 根包 ws：Message 业务消息接口（RouteID + Instance）
protocol/                  协议层：帧编解码、Flags 位域、分片/CRC32、压缩、payload 序列化、码表
server/                    服务端：升级握手、Session、Registry、Dispatcher、Channel、广播
server/broadcast/redis/    Redis Pub/Sub 跨节点广播
clients/go/                Go 客户端 SDK（package wsclient）
clients/TS/                TS 客户端 SDK（浏览器/小程序/鸿蒙/原生适配）
docs/ws设计/               四期设计文档
```

依赖方向必须保持单向：`protocol` ← `server` ← `clients`；`protocol` 不得反向依赖 `server`。

## 常用命令

```bash
go build ./...
go vet ./...
go test ./...
```

TS 客户端（在 `clients/TS` 下）：

```bash
npm run typecheck   # 类型检查
npm run build       # 输出 dist/
npm run vector      # 协议一致性测试向量
```

涉及协议变更时，Go 与 TS 两端及 `vector` 向量必须同步修改并全部通过。

## 代码规范

完整规范见 `.trae/rules/common/codeStyle.md`，关键要求：

- 注释、文档、提交信息使用中文；配置字段、接口、结构体、常量、枚举必须有语义说明
- Go 使用 `gofmt` 格式化；导出标识符使用 `PascalCase`，缩略词保持全大写（`UID`、`RouteID`、`APIKey`）
- 文件名小写 + 下划线；包名小写单词
- 错误用 `fmt.Errorf("ws ...: %w", err)` 包装，保留错误链
- 导入分组保持现状：标准库 → `wsKit/...` 内部包 → 第三方库
- 不要引入 go-zero 到 `protocol` 与 `server`；服务端只允许 `gorilla/websocket` 等轻量依赖

## 架构约束

- `RouteID < 1000` 由框架保留，业务路由从 1000 起
- 协议帧布局、Flags 位域、码表一旦变更属于破坏性改动：必须同步 `protocol/`、`clients/go/`、`clients/TS/` 与设计文档
- 新增 wire/format/codec 时需实现两端编解码并补充往返测试
- 配置项集中在 `server/config.go`，新增字段必须同时更新 `WithDefaults()`、`Validate()`、`options.go` 与 README 配置表
- 广播通过 `Broadcaster` 接口抽象；本地用 `Server.PublishTarget`，跨节点用 `server/broadcast/redis`
- 不要在 handler 或协议热路径中做阻塞 I/O；发送走每连接队列，遵循现有丢弃/错误策略

## 测试约定

- 表驱动测试优先；测试文件与被测文件同包（`package server`）
- Redis 广播测试使用 `miniredis`，不得依赖本地 Redis
- 并发相关改动建议加 `-race` 验证
- 修复缺陷时先补能复现问题的测试，再改实现

## Git 提交

遵循 Conventional Commits，主题使用中文、现在时、小写开头、不超过 50 字符，例如：

```
feat(server): 新增频道广播排除发起者
fix(protocol): 修复分片 CRC32 校验失败
```

## 修改清单

1. `go build ./... && go vet ./... && go test ./...` 全部通过
2. 协议/配置/公开 API 变更同步更新 README 与 `docs/ws设计/`
3. 新增导出符号有中文注释
4. 不提交调试代码、临时文件与本地配置