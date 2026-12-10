// 本文件定义应用错误码、Close 分类码、错误码注册表，以及框架/业务路由分区约定。

package protocol

import "sync"

// ---------------------------------------------------------------------------
// 应用错误码（Result.code）
// ---------------------------------------------------------------------------

// Code 内部错误码（Result.code，1~999）。
type Code int32

const (
	CodeOK                 Code = 0  // 成功
	CodeUnknown            Code = 1  // 未知错误
	CodeHeartbeatTimeout   Code = 2  // 心跳超时
	CodeReadTimeout        Code = 3  // 读超时
	CodeWriteTimeout       Code = 4  // 写超时
	CodeConnectionsFull    Code = 5  // 连接数已满
	CodeUnauthenticated    Code = 6  // 未认证
	CodeSlowClient         Code = 7  // 慢客户端
	CodeServerShutdown     Code = 8  // 服务端关停
	CodeProtocolError      Code = 9  // 协议错误
	CodeFragmentIncomplete Code = 10 // 分片不完整
	CodeQueueFull          Code = 11 // 预留：队列满直接丢弃，不回 11
	CodeRouteNotFound      Code = 12 // 路由不存在
	CodeParamInvalid       Code = 13 // 参数非法
	CodeHandlerTimeout     Code = 14 // 处理器超时
	CodeInternalError      Code = 15 // 内部错误
	CodeFragmentCRC        Code = 16 // 分片 CRC 校验失败
)

// Close 分类码（RFC 6455）。
const (
	CloseNormal          = 1000 // 正常关闭
	CloseGoingAway       = 1001 // 服务端关停
	CloseProtocolError   = 1002 // 协议错误
	ClosePolicyViolation = 1008 // 未鉴权/策略违规
	CloseInternalError   = 1011 // 内部错误
)

// Reason 错误码注册项。
type Reason struct {
	Code      int32  // 应用错误码
	Name      string // 错误码名称
	CloseCode int    // 对应的 Close 分类码
	Message   string // 默认消息模板
}

var (
	reasonMu sync.RWMutex         // 保护 reasons
	reasons  = map[int32]Reason{} // 错误码 -> 注册项
)

// init 预注册内部错误码，保证 Close 分类稳定。
func init() {
	internal := []Reason{
		{int32(CodeOK), "OK", CloseNormal, ""},
		{int32(CodeUnknown), "UNKNOWN", CloseInternalError, "unknown error"},
		{int32(CodeHeartbeatTimeout), "HEARTBEAT_TIMEOUT", CloseInternalError, "heartbeat timeout"},
		{int32(CodeReadTimeout), "READ_TIMEOUT", CloseInternalError, "read timeout"},
		{int32(CodeWriteTimeout), "WRITE_TIMEOUT", CloseInternalError, "write timeout"},
		{int32(CodeConnectionsFull), "CONNECTIONS_FULL", CloseInternalError, "connections full"},
		{int32(CodeUnauthenticated), "UNAUTHENTICATED", ClosePolicyViolation, "unauthenticated"},
		{int32(CodeSlowClient), "SLOW_CLIENT", CloseGoingAway, "slow client"},
		{int32(CodeServerShutdown), "SERVER_SHUTDOWN", CloseGoingAway, "server shutdown"},
		{int32(CodeProtocolError), "PROTOCOL_ERROR", CloseProtocolError, "protocol error"},
		{int32(CodeFragmentIncomplete), "FRAGMENT_INCOMPLETE", CloseProtocolError, "fragment incomplete"},
		{int32(CodeQueueFull), "QUEUE_FULL", CloseInternalError, "queue full"},
		{int32(CodeRouteNotFound), "ROUTE_NOT_FOUND", CloseInternalError, "route not found"},
		{int32(CodeParamInvalid), "PARAM_INVALID", CloseInternalError, "invalid parameter"},
		{int32(CodeHandlerTimeout), "HANDLER_TIMEOUT", CloseInternalError, "handler timeout"},
		{int32(CodeInternalError), "INTERNAL_ERROR", CloseInternalError, "internal error"},
		{int32(CodeFragmentCRC), "FRAGMENT_CRC_ERROR", CloseProtocolError, "fragment crc mismatch"},
	}
	for _, r := range internal {
		reasons[r.Code] = r
	}
}

// RegisterReason 注册业务错误码及其 Close 分类码；未注册码按 CloseInternalError 兜底。
func RegisterReason(code int32, name string, closeCategory int, messageTemplate string) {
	reasonMu.Lock()
	defer reasonMu.Unlock()
	reasons[code] = Reason{
		Code:      code,
		Name:      name,
		CloseCode: closeCategory,
		Message:   messageTemplate,
	}
}

// ReasonOf 查询错误码注册项。
func ReasonOf(code int32) (Reason, bool) {
	reasonMu.RLock()
	defer reasonMu.RUnlock()
	r, ok := reasons[code]
	return r, ok
}

// CloseCodeFor 返回内部码/业务码对应的 Close 分类码。
func CloseCodeFor(code int32) int {
	if r, ok := ReasonOf(code); ok && r.CloseCode != 0 {
		return r.CloseCode
	}
	return CloseInternalError
}

// MessageFor 返回错误码的默认消息模板。
func MessageFor(code int32) string {
	if r, ok := ReasonOf(code); ok {
		return r.Message
	}
	return ""
}

// ---------------------------------------------------------------------------
// 路由分区约定
// ---------------------------------------------------------------------------

const (
	// RouteHeartbeat 心跳（notify，payload 空，客户端发起，服务端不回包）
	RouteHeartbeat uint16 = 0
	// RouteDisconnect 断开通知（notify，payload 为 Result）
	RouteDisconnect uint16 = 1
	// RouteAck 可选 ack（notify，payload 为被确认的 seq）
	RouteAck uint16 = 2
	// RouteRedirect 重定向到其它节点
	RouteRedirect uint16 = 3
	// RouteReserved 预留（不做传输层 resume）
	RouteReserved uint16 = 4
	// RouteFlowControl 背压信号
	RouteFlowControl uint16 = 5

	// RouteFrameworkMin / RouteFrameworkMax 其它框架控制保留区间
	RouteFrameworkMin uint16 = 6
	RouteFrameworkMax uint16 = 999
	// RouteBusinessMin 业务路由起始值
	RouteBusinessMin uint16 = 1000
)

// IsFrameworkRoute 是否为框架保留路由（<1000）。
func IsFrameworkRoute(id uint16) bool {
	return id < RouteBusinessMin
}

// IsBusinessRoute 是否为业务路由（>=1000）。
func IsBusinessRoute(id uint16) bool {
	return id >= RouteBusinessMin
}

// RouteMsgType 返回框架路由的预期消息类型。
// 第二个返回值表示该路由是否已约定消息类型。
func RouteMsgType(id uint16) (MsgType, bool) {
	switch id {
	case RouteHeartbeat, RouteDisconnect, RouteAck, RouteRedirect, RouteFlowControl:
		return MsgTypeNotify, true
	default:
		return MsgTypeRequest, false
	}
}
