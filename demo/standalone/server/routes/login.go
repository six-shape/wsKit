// Package routes 定义 WS 路由：RouteID 与请求/响应消息原型。
package routes

import "wsKit"

// RouteLogin 登录路由；框架保留 <1000，业务 RouteID 从 1000 起。
const RouteLogin uint16 = 1001

// LoginReq 登录请求。
type LoginReq struct {
	Name string `json:"name"` // 用户名，同时作为 UID
}

// RouteID 实现 ws.Message。
func (LoginReq) RouteID() uint16 { return RouteLogin }

// Instance 返回可反序列化的新实例。
func (LoginReq) Instance() ws.Message { return &LoginReq{} }

// LoginResp 登录响应。
type LoginResp struct {
	Greeting string `json:"greeting"` // 问候语
}

// RouteID 实现 ws.Message。
func (LoginResp) RouteID() uint16 { return RouteLogin }

// Instance 返回可反序列化的新实例。
func (LoginResp) Instance() ws.Message { return &LoginResp{} }
