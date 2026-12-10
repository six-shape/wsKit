package routes

import (
	"wsKit"
	"wsKit/demo/standalone/api"
)

// BroadcastReq 客户端发起广播的请求（protobuf 消息原型）。
type BroadcastReq struct{ *api.BroadcastReq }

// RouteID 实现 ws.Message。
func (BroadcastReq) RouteID() uint16 { return RouteBroadcast }

// Instance 返回可反序列化的新实例。
func (BroadcastReq) Instance() ws.Message { return &BroadcastReq{BroadcastReq: &api.BroadcastReq{}} }
