package routes

import (
	"wsKit"
	"wsKit/demo/standalone/api"
)

// NotifyReq 客户端单向通知（protobuf 消息原型）。
type NotifyReq struct{ *api.NotifyReq }

// RouteID 实现 ws.Message。
func (NotifyReq) RouteID() uint16 { return RouteNotify }

// Instance 返回可反序列化的新实例。
func (NotifyReq) Instance() ws.Message { return &NotifyReq{NotifyReq: &api.NotifyReq{}} }
