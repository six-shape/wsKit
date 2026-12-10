// Package handlers 负责把客户端生命周期回调与消息路由注册到客户端实例。
package handlers

import (
	"fmt"
	"log"

	"wsKit/demo/standalone/client/logic"
	"wsKit/demo/standalone/client/routes"
	"wsKit/demo/standalone/client/svc"

	wsclient "wsKit/clients/go"
)

// RegisterHandlers 注册连接生命周期回调、推送路由与反向请求处理器。
func RegisterHandlers(svcCtx *svc.ServiceContext) error {
	/*** 连接生命周期回调（仅启动前注册一次） ***/
	svcCtx.Cli.OnConnect(OnConnect)
	svcCtx.Cli.OnDisconnect(OnDisconnect)

	// 声明登录响应结构：Request 依赖该注册自动解码到 resp.Object
	if err := svcCtx.Cli.RespRegister(routes.LoginResp{}); err != nil {
		return fmt.Errorf("register login response route %d: %w", routes.RouteLogin, err)
	}

	// 服务端广播推送（按消息原型自动解码）
	if err := svcCtx.Cli.ReqRegister(routes.BroadcastMsg{}, logic.BroadcastHandler); err != nil {
		return fmt.Errorf("register broadcast push route %d: %w", routes.RouteBroadcastPush, err)
	}

	// 服务端反向请求
	svcCtx.Cli.OnRequest(routes.RouteReverse, logic.ReverseHandler)

	return nil
}

// OnConnect 连接建立回调。
func OnConnect() {
	log.Println("connected")
}

// OnDisconnect 连接断开回调。
func OnDisconnect(info wsclient.DisconnectInfo) {
	log.Printf("disconnected: code=%d message=%s", info.Code, info.Message)
}
