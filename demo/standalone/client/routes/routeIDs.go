package routes

import "wsKit/demo/standalone/api"

// RouteID 契约统一定义在 api 包，这里按客户端视角导出别名。
const (
	ClientLogin        = api.ClientLogin        // 客户端登录请求/响应
	ClientNotify       = api.ClientNotify       // 客户端单向通知
	ServerRequst       = api.ServerRequst       // 服务端反向请求
	ServerNotify       = api.ServerNotify       // 服务端单向通知
	ServerBroadcastAll = api.ServerBroadcastAll // 服务端向所有客户端广播
)
