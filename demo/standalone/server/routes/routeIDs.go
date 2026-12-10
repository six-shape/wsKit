package routes

import "wsKit/demo/standalone/api"

// RouteID 契约统一定义在 api 包，这里按服务端视角导出别名。
const (
	ClientLogin        = api.ClientLogin        // 登录请求/响应
	ClientNotify       = api.ClientNotify       // 单向通知
	ServerBroadcastAll = api.ServerBroadcastAll // 广播推送（服务端发起）
)
