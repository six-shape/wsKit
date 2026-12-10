package routes

import (
	"wsKit"
	"wsKit/demo/standalone/api"
)

// BroadcastMsg 服务端广播推送的接收原型（protobuf 消息）。
type BroadcastMsg struct{ *api.BroadcastMsg }

// RouteID 实现 ws.Message。
func (BroadcastMsg) RouteID() uint16 { return api.ServerBroadcastAll }

// Instance 返回可反序列化的新实例。
func (BroadcastMsg) Instance() ws.Message { return &BroadcastMsg{BroadcastMsg: &api.BroadcastMsg{}} }

// BroadcastToUidsMsg 服务端向指定 UID 列表广播的接收原型（protobuf 消息）。
type BroadcastToUidsMsg struct{ *api.BroadcastMsg }

// RouteID 实现 ws.Message。
func (BroadcastToUidsMsg) RouteID() uint16 { return api.ServerBroadcastToUids }

// Instance 返回可反序列化的新实例。
func (BroadcastToUidsMsg) Instance() ws.Message {
	return &BroadcastToUidsMsg{BroadcastMsg: &api.BroadcastMsg{}}
}

// BroadcastToChannelMsg 服务端频道广播的接收原型（protobuf 消息）。
type BroadcastToChannelMsg struct{ *api.BroadcastMsg }

// RouteID 实现 ws.Message。
func (BroadcastToChannelMsg) RouteID() uint16 { return api.ServerBroadcastToChannel }

// Instance 返回可反序列化的新实例。
func (BroadcastToChannelMsg) Instance() ws.Message {
	return &BroadcastToChannelMsg{BroadcastMsg: &api.BroadcastMsg{}}
}
