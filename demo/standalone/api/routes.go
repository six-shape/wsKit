// 本文件定义演示用例的 RouteID 契约：服务端与客户端共用同一份定义，避免两侧字面量漂移。

package api

import "wsKit/protocol"

// 客户端 → 服务端方向的业务路由。
const (
	RouteLogin     uint16 = protocol.RouteBusinessMin     // 1000 登录请求/响应
	RouteNotify    uint16 = protocol.RouteBusinessMin + 1 // 1001 单向通知
	RouteBroadcast uint16 = protocol.RouteBusinessMin + 2 // 1002 发起广播
)

// 服务端 → 客户端方向的业务路由。
const (
	RouteBroadcastPush uint16 = 2001 // 广播推送
	RouteReverse       uint16 = 3001 // 反向请求
)
