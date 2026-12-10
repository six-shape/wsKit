// Package ws 定义服务端与客户端共享的业务消息约定。
package ws

// Message 业务消息原型：携带 RouteID，并能创建新实例用于反序列化。
// 业务消息体与 RouteID 都定义在业务包内，注册时传入零值原型即可。
//
// 示例：
//
//	type ListReq struct{ Page int }
//	func (ListReq) RouteID() uint16       { return 1001 }
//	func (ListReq) Instance() ws.Message  { return &ListReq{} }
type Message interface {
	// RouteID 返回业务路由 ID。
	RouteID() uint16
	// Instance 返回一个可反序列化的新实例（通常为指针）。
	Instance() Message
}
