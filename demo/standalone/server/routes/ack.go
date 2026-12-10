package routes

import (
	ws "wsKit"
	"wsKit/demo/standalone/api"
)

// AckResp 服务端反向请求（ServerRequst）的响应原型。
type AckResp struct{ *api.Ack }

// RouteID 实现 ws.Message；响应 RouteID 与请求一致。
func (AckResp) RouteID() uint16 { return api.ServerRequst }

// Instance 返回可反序列化的新实例。
func (AckResp) Instance() ws.Message { return &AckResp{Ack: &api.Ack{}} }
