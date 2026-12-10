// 本文件定义服务端配置的函数式选项（Option / WithXxx），供 New 动态入参使用。

package server

import "time"

// Option 服务端配置选项，作用于 Config。
type Option func(*Config)

// WithConfig 以完整 Config 作为选项，便于从配置文件映射后整体传入。
func WithConfig(cfg Config) Option {
	return func(c *Config) { *c = cfg }
}

// WithMaxConnections 设置最大连接数。
func WithMaxConnections(n int) Option {
	return func(c *Config) { c.MaxConnections = n }
}

// WithBufferSize 同时设置读写缓冲区大小。
func WithBufferSize(read, write int) Option {
	return func(c *Config) {
		c.ReadBufferSize = read
		c.WriteBufferSize = write
	}
}

// WithAllowedOrigins 设置允许的 Origin 列表。
func WithAllowedOrigins(origins ...string) Option {
	return func(c *Config) { c.AllowedOrigins = origins }
}

// WithSubProtocol 设置握身子协议。
func WithSubProtocol(p string) Option {
	return func(c *Config) { c.SubProtocol = p }
}

// WithWire 设置默认 wire（binary/json）。
func WithWire(w string) Option {
	return func(c *Config) { c.Wire = w }
}

// WithFormat 设置默认 payload 格式（protobuf/json/bson）。
func WithFormat(f string) Option {
	return func(c *Config) { c.Format = f }
}

// WithMaxFrameSize 设置单帧最大字节数。
func WithMaxFrameSize(n int64) Option {
	return func(c *Config) { c.MaxFrameSize = n }
}

// WithMaxPayloadBytes 设置单条消息（重组后）最大字节数。
func WithMaxPayloadBytes(n int64) Option {
	return func(c *Config) { c.MaxPayloadBytes = n }
}

// WithMaxChunkSize 设置分片大小上限。
func WithMaxChunkSize(n int64) Option {
	return func(c *Config) { c.MaxChunkSize = n }
}

// WithHeartbeatInterval 设置心跳间隔。
func WithHeartbeatInterval(d time.Duration) Option {
	return func(c *Config) { c.HeartbeatInterval = d }
}

// WithWriteWait 设置单次写操作超时。
func WithWriteWait(d time.Duration) Option {
	return func(c *Config) { c.WriteWait = d }
}

// WithMessageTimeout 设置单条消息处理超时。
func WithMessageTimeout(d time.Duration) Option {
	return func(c *Config) { c.MessageTimeout = d }
}

// WithMaxInFlightMessages 设置单连接在途分片消息数上限。
func WithMaxInFlightMessages(n int) Option {
	return func(c *Config) { c.MaxInFlightMessages = n }
}

// WithMaxDecompressSize 设置解压后最大字节数。
func WithMaxDecompressSize(n int64) Option {
	return func(c *Config) { c.MaxDecompressSize = n }
}

// WithFragmentDropPolicy 设置分片异常丢弃策略（silent/error/close）。
func WithFragmentDropPolicy(policy string) Option {
	return func(c *Config) { c.FragmentDropPolicy = policy }
}

// WithSendQueueSize 设置单连接发送队列长度。
func WithSendQueueSize(n int) Option {
	return func(c *Config) { c.SendQueueSize = n }
}

// WithDispatchQueueSize 设置分发队列长度。
func WithDispatchQueueSize(n int) Option {
	return func(c *Config) { c.DispatchQueueSize = n }
}

// WithWorkerPoolSize 设置 worker 池大小。
func WithWorkerPoolSize(n int) Option {
	return func(c *Config) { c.WorkerPoolSize = n }
}

// WithDefaultOrdering 设置默认有序级别（global/route/none）。
func WithDefaultOrdering(ordering string) Option {
	return func(c *Config) { c.Ordering = ordering }
}

// WithKickUnauthenticated 设置未登录超时是否踢出。
func WithKickUnauthenticated(v bool) Option {
	return func(c *Config) { c.KickUnauthenticated = &v }
}

// WithLoginTimeout 设置未登录超时时间。
func WithLoginTimeout(d time.Duration) Option {
	return func(c *Config) { c.LoginTimeout = d }
}

// WithRequestTimeout 设置反向请求默认超时，ctx 无 deadline 时生效。
func WithRequestTimeout(d time.Duration) Option {
	return func(c *Config) { c.RequestTimeout = d }
}

// WithMaxConnsPerUID 设置单 UID 最大连接数。
func WithMaxConnsPerUID(n int) Option {
	return func(c *Config) { c.MaxConnsPerUID = n }
}

// WithKickOldOnNew 设置超限时是否踢掉旧连接。
func WithKickOldOnNew(v bool) Option {
	return func(c *Config) { c.KickOldOnNew = &v }
}

// WithCompression 设置应用层压缩配置。
func WithCompression(cfg CompressionConfig) Option {
	return func(c *Config) { c.Compression = cfg }
}

// WithBroadcast 设置广播批量与限速配置。
func WithBroadcast(cfg BroadcastConfig) Option {
	return func(c *Config) { c.Broadcast = cfg }
}

// WithBroadcaster 设置分布式广播订阅器（如 server/broadcast/redis 实现）。
// Server 启动时自动订阅：收到业务广播后按 BroadcastRegister 注册的原型解码，
// 再经本地 Broadcast* 按各会话 format 编码下发。
//
// 触发广播不经过 Server：由业务逻辑调用 Broadcaster.Publish 发布业务 JSON。
func WithBroadcaster(b Broadcaster) Option {
	return func(c *Config) { c.Broadcaster = b }
}

// WithMetrics 设置指标实现。
func WithMetrics(m Metrics) Option {
	return func(c *Config) { c.Metrics = m }
}

// WithOkResponse 设置成功响应三段式构建器。
func WithOkResponse(fn OkResponseBuilder) Option {
	return func(c *Config) { c.OkResponse = fn }
}

// WithErrorResponse 设置失败响应三段式构建器。
func WithErrorResponse(fn ErrorResponseBuilder) Option {
	return func(c *Config) { c.ErrorResponse = fn }
}

// WithLogger 设置日志实现。
func WithLogger(l Logger) Option {
	return func(c *Config) { c.Logger = l }
}

// WithClock 注入时钟，便于测试。
func WithClock(now func() time.Time) Option {
	return func(c *Config) { c.Now = now }
}
