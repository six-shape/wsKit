package routes

import (
	ws "wsKit"
	"wsKit/demo/standalone/api"
)

// ServerRequest 服务端反向请求的请求体原型（演示复用 NotifyReq 的 text 字段）。
type ServerRequest struct{ *api.NotifyReq }

// RouteID 实现 ws.Message。
func (ServerRequest) RouteID() uint16 { return api.ServerRequst }

// Instance 返回可反序列化的新实例。
func (ServerRequest) Instance() ws.Message { return &ServerRequest{NotifyReq: &api.NotifyReq{}} }
