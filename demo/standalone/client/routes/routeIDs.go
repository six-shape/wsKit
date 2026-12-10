package routes

// 与 demo/standalone/server 的路由约定保持一致。
const (
	RouteLogin     uint16 = 1000 // 登录请求/响应
	RouteNotify    uint16 = 1001 // 单向通知
	RouteBroadcast uint16 = 1002 // 发起广播
)

// 服务端 → 客户端方向的推送与反向请求。
const (
	RouteBroadcastPush uint16 = 2001 // 广播推送
	RouteReverse       uint16 = 3001 // 反向请求
)
