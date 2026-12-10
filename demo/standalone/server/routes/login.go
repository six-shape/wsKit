// Package routes 定义 WS 路由：RouteID 与请求/响应消息原型。
package routes

import (
	ws "wsKit"
	"wsKit/demo/standalone/api"
)

// LoginReq 登录请求（protobuf 消息原型）。
type LoginReq struct{ *api.LoginReq }

// RouteID 实现 ws.Message。
func (LoginReq) RouteID() uint16 { return api.ClientLogin }

// Instance 返回可反序列化的新实例。
func (LoginReq) Instance() ws.Message { return &LoginReq{LoginReq: &api.LoginReq{}} }

// LoginResp 登录响应（protobuf 消息原型）。
type LoginResp struct{ *api.LoginResp }

// RouteID 实现 ws.Message。
func (LoginResp) RouteID() uint16 { return api.ClientLogin }

// Instance 返回可反序列化的新实例。
func (LoginResp) Instance() ws.Message { return &LoginResp{LoginResp: &api.LoginResp{}} }
