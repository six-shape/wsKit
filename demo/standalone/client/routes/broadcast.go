package routes

import (
	"wsKit"
	"wsKit/demo/standalone/api"
)

// BroadcastMsg 服务端广播推送的接收原型（protobuf 消息）。
type BroadcastMsg struct{ *api.BroadcastMsg }

// RouteID 实现 ws.Message。
func (BroadcastMsg) RouteID() uint16 { return ServerBroadcastAll }

// Instance 返回可反序列化的新实例。
func (BroadcastMsg) Instance() ws.Message { return &BroadcastMsg{BroadcastMsg: &api.BroadcastMsg{}} }
