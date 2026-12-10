// 本文件定义服务端配置：默认值常量、配置结构、子配置与默认值填充。

package server

import (
	"runtime"
	"time"

	"wsKit/consts"
	"wsKit/protocol"
)

// 服务端配置默认值，集中定义便于调整与复用。
const (
	DefaultMaxConnections       = 10000                     // 最大连接数
	DefaultReadBufferSize       = 4096                      // 读缓冲区大小
	DefaultWriteBufferSize      = 4096                      // 写缓冲区大小
	DefaultSubProtocol          = consts.SubProtocolV1      // 握身子协议
	DefaultWire                 = consts.WireBinary         // 默认 wire
	DefaultFormat               = consts.FormatProtobuf     // 默认 payload 格式
	DefaultHeartbeatInterval    = 30 * time.Second          // 心跳间隔
	DefaultWriteWait            = 10 * time.Second          // 单次写超时
	DefaultMessageTimeout       = 30 * time.Second          // 单条消息处理超时
	DefaultMaxInFlightMessages  = 8                         // 在途分片消息上限
	DefaultFragmentDropPolicy   = consts.FragmentDropSilent // 分片异常丢弃策略
	DefaultMaxDecompressSize    = 128 << 20                 // 解压后最大字节数
	DefaultSendQueueSize        = 256                       // 单连接发送队列长度
	DefaultDispatchQueueSize    = 1024                      // 分发队列长度
	DefaultWorkerPoolFactor     = 2                         // worker 数 = CPU × 该系数
	DefaultOrdering             = consts.OrderingGlobal     // 默认有序级别
	DefaultLoginTimeout         = 30 * time.Second          // 未登录超时
	DefaultRequestTimeout       = 5 * time.Second           // 反向请求默认超时
	DefaultKickUnauthenticated  = true                      // 未登录超时踢出
	DefaultKickOldOnNew         = true                      // 超限踢旧连接
	DefaultMaxConnsPerUID       = 3                         // 单 UID 最大连接数
	DefaultCompressionMinSize   = 1024                      // 压缩触发最小字节数
	DefaultBroadcastBatchSize   = 100                       // 广播每批会话数
	DefaultBroadcastConcurrency = 4                         // 广播并发批次数
	DefaultBroadcastRatePerSec  = 2000                      // 广播每秒批次数
)

// Config 是 WS 服务端配置，与服务端框架无关。
type Config struct {
	// 连接
	MaxConnections  int      // 最大连接数，<=0 用默认 10000
	ReadBufferSize  int      // 读缓冲区大小
	WriteBufferSize int      // 写缓冲区大小
	AllowedOrigins  []string // 允许的 Origin；空=拒绝跨域；* 仅开发放行
	SubProtocol     string   // 握身子协议，默认 ws.v1
	Wire            string   // wire 承载方式：binary（默认）| json（仅调试）
	Format          string   // payload 格式：protobuf（默认）| json | bson

	// 协议常量
	MaxFrameSize        int64         // 单帧最大字节数
	MaxPayloadBytes     int64         // 单条消息（重组后）最大字节数
	MaxChunkSize        int64         // 分片大小上限
	HeartbeatInterval   time.Duration // 心跳间隔；服务端读超时 = 2 ×
	WriteWait           time.Duration // 单次写操作超时
	MessageTimeout      time.Duration // 单条消息处理超时
	MaxInFlightMessages int           // 单连接在途分片消息数上限
	MaxDecompressSize   int64         // 解压后最大字节数
	// FragmentDropPolicy 分片异常丢弃策略：silent（默认）/ error（仅 request 回错误）/ close（断开）
	FragmentDropPolicy string

	// 会话与分发
	SendQueueSize       int           // 单连接发送队列长度
	DispatchQueueSize   int           // 分发队列长度
	WorkerPoolSize      int           // worker 池大小，<=0 用 CPU*2
	Ordering            string        // 未显式声明路由的默认有序级别：global | route | none
	KickUnauthenticated *bool         // 未登录超时是否踢出；nil=默认 true
	LoginTimeout        time.Duration // 未登录超时时间
	RequestTimeout      time.Duration // 反向请求默认超时；<=0 用默认 5s
	MaxConnsPerUID      int           // 单 UID 最大连接数
	KickOldOnNew        *bool         // 超限时是否踢掉旧连接；nil=默认 true

	// 压缩
	Compression CompressionConfig

	// 广播
	Broadcast BroadcastConfig

	// Broadcaster 分布式广播订阅器；nil 表示只做本地广播。
	// 注入后 Server 自动订阅，收到业务广播按 BroadcastRegister 解码并本地投递；
	// 触发广播由业务逻辑调用 Broadcaster.Publish 完成。
	Broadcaster Broadcaster

	// 指标/日志
	Metrics Metrics // 指标上报，未注入时使用 NoopMetrics
	Logger  Logger  // 日志实现，未注入时丢弃日志

	// 响应格式（可选，未注册时使用默认三段式）
	OkResponse    OkResponseBuilder    // 成功响应三段式；nil 时使用 DefaultOkResponse
	ErrorResponse ErrorResponseBuilder // 失败响应三段式；nil 时使用 DefaultErrorResponse

	// Now 便于测试注入时钟
	Now func() time.Time
}

// CompressionConfig 应用层压缩配置。
type CompressionConfig struct {
	Enable   bool                        // 是否启用应用层压缩
	Mode     string                      // none|flate|gzip|zstd|s2 及自定义注册名
	Level    int                         // 压缩级别，<=0 使用算法默认级别
	MinSize  int64                       // 小于该字节数不压缩；0 视为默认 1024
	PerRoute map[uint16]RouteCompression // 按 RouteID 覆盖策略
}

// RouteCompression 按 RouteID 覆盖策略。
type RouteCompression struct {
	Mode              string // 压缩算法，空表示继承全局
	Level             int    // 压缩级别，<=0 表示继承全局
	MinSize           *int64 // nil=继承全局；显式 0 表示强制不压缩
	MaxDecompressSize int64  // 解压上限；0=继承全局
	NoFragment        bool   // 是否禁止分片发送
	MergeKey          string // 合并发送分组键（预留给批量合并）
}

// BroadcastConfig 广播批量与限速参数。
type BroadcastConfig struct {
	BatchSize   int // 每批投递的会话数，<=0 用默认 100
	Concurrency int // 并发投递批次数，<=0 用默认 4
	RatePerSec  int // 每秒最大批次数，<=0 用默认 2000
}

// WithDefaults 填充默认值。
func (c Config) WithDefaults() Config {
	if c.MaxConnections <= 0 {
		c.MaxConnections = DefaultMaxConnections
	}
	if c.ReadBufferSize <= 0 {
		c.ReadBufferSize = DefaultReadBufferSize
	}
	if c.WriteBufferSize <= 0 {
		c.WriteBufferSize = DefaultWriteBufferSize
	}
	if c.SubProtocol == "" {
		c.SubProtocol = DefaultSubProtocol
	}
	if c.Wire == "" {
		c.Wire = DefaultWire
	}
	if c.Format == "" {
		c.Format = DefaultFormat
	}
	if c.MaxFrameSize <= 0 {
		c.MaxFrameSize = protocol.DefaultMaxFrameSize
	}
	if c.MaxPayloadBytes <= 0 {
		c.MaxPayloadBytes = protocol.DefaultMaxPayloadBytes
	}
	if c.MaxChunkSize <= 0 {
		c.MaxChunkSize = protocol.DefaultMaxChunkSize
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if c.WriteWait <= 0 {
		c.WriteWait = DefaultWriteWait
	}
	if c.MessageTimeout <= 0 {
		c.MessageTimeout = DefaultMessageTimeout
	}
	if c.MaxInFlightMessages <= 0 {
		c.MaxInFlightMessages = DefaultMaxInFlightMessages
	}
	if c.FragmentDropPolicy == "" {
		c.FragmentDropPolicy = DefaultFragmentDropPolicy
	}
	if c.MaxDecompressSize <= 0 {
		c.MaxDecompressSize = DefaultMaxDecompressSize
	}
	if c.SendQueueSize <= 0 {
		c.SendQueueSize = DefaultSendQueueSize
	}
	if c.DispatchQueueSize <= 0 {
		c.DispatchQueueSize = DefaultDispatchQueueSize
	}
	if c.WorkerPoolSize <= 0 {
		c.WorkerPoolSize = runtime.NumCPU() * DefaultWorkerPoolFactor
	}
	if c.Ordering == "" {
		c.Ordering = DefaultOrdering
	}
	if c.LoginTimeout <= 0 {
		c.LoginTimeout = DefaultLoginTimeout
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = DefaultRequestTimeout
	}
	if c.KickUnauthenticated == nil {
		v := DefaultKickUnauthenticated
		c.KickUnauthenticated = &v
	}
	if c.KickOldOnNew == nil {
		v := DefaultKickOldOnNew
		c.KickOldOnNew = &v
	}
	if c.MaxConnsPerUID <= 0 {
		c.MaxConnsPerUID = DefaultMaxConnsPerUID
	}
	if c.Compression.MinSize <= 0 {
		c.Compression.MinSize = DefaultCompressionMinSize
	}
	if c.Broadcast.BatchSize <= 0 {
		c.Broadcast.BatchSize = DefaultBroadcastBatchSize
	}
	if c.Broadcast.Concurrency <= 0 {
		c.Broadcast.Concurrency = DefaultBroadcastConcurrency
	}
	if c.Broadcast.RatePerSec <= 0 {
		c.Broadcast.RatePerSec = DefaultBroadcastRatePerSec
	}
	if c.Metrics == nil {
		c.Metrics = NoopMetrics{}
	}
	if c.Logger == nil {
		c.Logger = nopLogger{}
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c
}
