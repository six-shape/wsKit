package routes

import (
	ws "wsKit"
	"wsKit/demo/standalone/api"
)

// LoginResp 登录响应（protobuf 消息原型），用于 RespRegister 声明响应结构。
type LoginResp struct{ *api.LoginResp }

// RouteID 实现 ws.Message。
func (LoginResp) RouteID() uint16 { return api.ClientLogin }

// Instance 返回可反序列化的新实例。
func (LoginResp) Instance() ws.Message { return &LoginResp{LoginResp: &api.LoginResp{}} }
