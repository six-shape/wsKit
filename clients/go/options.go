// 本文件定义客户端配置的函数式选项（WithXxx），供 Dial 动态入参使用。

package wsclient

import (
	"net/http"
	"time"
)

// Option 客户端配置选项，作用于 Options。
type Option func(*Options)

// WithOptions 以完整 Options 作为选项，便于从外部配置映射后整体传入。
func WithOptions(opts Options) Option {
	return func(o *Options) { *o = opts }
}

// WithURL 设置服务端 WebSocket 地址（必填）。
func WithURL(url string) Option {
	return func(o *Options) { o.URL = url }
}

// WithToken 设置通过 query 传递的令牌。
func WithToken(token string) Option {
	return func(o *Options) { o.Token = token }
}

// WithHeader 设置握手附加 header。
func WithHeader(header http.Header) Option {
	return func(o *Options) { o.Header = header }
}

// WithSubProtocol 设置握身子协议，默认 ws.v1。
func WithSubProtocol(p string) Option {
	return func(o *Options) { o.SubProtocol = p }
}

// WithWire 设置 wire（binary/json）。
func WithWire(w string) Option {
	return func(o *Options) { o.Wire = w }
}

// WithFormat 设置 payload 格式（protobuf/json/bson）。
func WithFormat(f string) Option {
	return func(o *Options) { o.Format = f }
}

// WithCodec 设置应用层压缩算法（none/flate/gzip/zstd/s2）。
func WithCodec(c string) Option {
	return func(o *Options) { o.Codec = c }
}

// WithHeartbeat 设置心跳间隔。
func WithHeartbeat(d time.Duration) Option {
	return func(o *Options) { o.Heartbeat = d }
}

// WithReconnect 设置是否自动重连。
func WithReconnect(v bool) Option {
	return func(o *Options) { o.Reconnect = v }
}

// WithBackoff 设置重连退避区间。
func WithBackoff(min, max time.Duration) Option {
	return func(o *Options) {
		o.MinBackoff = min
		o.MaxBackoff = max
	}
}

// WithDialTimeout 设置拨号超时。
func WithDialTimeout(d time.Duration) Option {
	return func(o *Options) { o.DialTimeout = d }
}

// WithRequestTimeout 设置请求默认超时，ctx 无 deadline 时生效。
func WithRequestTimeout(d time.Duration) Option {
	return func(o *Options) { o.RequestTimeout = d }
}

// WithSendQueueSize 设置发送队列长度。
func WithSendQueueSize(n int) Option {
	return func(o *Options) { o.SendQueueSize = n }
}

// WithMaxChunkSize 设置分片大小上限。
func WithMaxChunkSize(n int) Option {
	return func(o *Options) { o.MaxChunkSize = n }
}

// WithMaxDecompressSize 设置解压上限。
func WithMaxDecompressSize(n int) Option {
	return func(o *Options) { o.MaxDecompressSize = n }
}

// WithOkResponse 设置成功回包三段式构建器。
func WithOkResponse(fn OkResponseBuilder) Option {
	return func(o *Options) { o.OkResponse = fn }
}

// WithErrorResponse 设置失败回包三段式构建器。
func WithErrorResponse(fn ErrorResponseBuilder) Option {
	return func(o *Options) { o.ErrorResponse = fn }
}
