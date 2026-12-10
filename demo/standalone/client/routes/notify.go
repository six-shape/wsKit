package routes

import (
	ws "wsKit"
	"wsKit/demo/standalone/api"
)

// NotifyMsg 服务端单向通知的接收原型（protobuf 消息）。
type NotifyMsg struct{ *api.NotifyReq }

// RouteID 实现 ws.Message。
func (NotifyMsg) RouteID() uint16 { return api.ServerNotify }

// Instance 返回可反序列化的新实例。
func (NotifyMsg) Instance() ws.Message { return &NotifyMsg{NotifyReq: &api.NotifyReq{}} }
