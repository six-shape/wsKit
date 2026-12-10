package routes

// 考虑大部分应用路由在1w以下，底层路由类型uint16节省内存带宽；框架保留 <1000，业务1000<=RouteID<=65535
const (
	RouteLogin     uint16 = iota + 1000 // 登录请求/响应
	RouteNotify                         // 客户端单向通知
	RouteBroadcast                      // 客户端发起广播
)

// RouteBroadcastPush 服务端广播推送（服务端 → 客户端）。
const RouteBroadcastPush uint16 = 2001
