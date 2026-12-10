// Package consts 汇总配置与协议中的枚举字符串值。
// 业务侧直接引用本包常量，避免手写字符串导致拼写错误或拼错协议名称。
package consts

// 握身子协议。
const (
	SubProtocolV1 = "ws.v1" // 默认握身子协议
)

// Wire 承载方式。
const (
	WireBinary = "binary" // 二进制头 + payload（生产默认）
	WireJSON   = "json"   // 整包 JSON 文本（仅调试）
)

// payload 序列化格式。
const (
	FormatProtobuf = "protobuf" // protobuf 二进制（默认）
	FormatJSON     = "json"     // JSON 文本
	FormatBSON     = "bson"     // BSON 文档
)

// 分发有序级别。
const (
	OrderingGlobal = "global" // 全局有序（默认）
	OrderingRoute  = "route"  // 同 RouteID 内有序
	OrderingNone   = "none"   // 无序，可并发
)

// 分片异常丢弃策略。
const (
	FragmentDropSilent = "silent" // 静默丢弃（默认）
	FragmentDropError  = "error"  // request 回错误，其余丢弃
	FragmentDropClose  = "close"  // 直接断开连接
)

// 应用层压缩算法。
const (
	CodecNone  = "none"  // 不压缩（默认）
	CodecFlate = "flate" // DEFLATE
	CodecGzip  = "gzip"  // gzip
	CodecZstd  = "zstd"  // zstd
	CodecS2    = "s2"    // s2
)
