package routes

import "wsKit/demo/standalone/api"

// RouteID 契约统一定义在 api 包，这里按客户端视角导出别名。
const (
	RouteLogin         = api.RouteLogin         // 登录请求/响应
	RouteNotify        = api.RouteNotify        // 单向通知
	RouteBroadcast     = api.RouteBroadcast     // 发起广播
	RouteBroadcastPush = api.RouteBroadcastPush // 广播推送
	RouteReverse       = api.RouteReverse       // 反向请求
)
