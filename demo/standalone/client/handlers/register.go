// Package handlers 负责把客户端生命周期回调与消息路由注册到客户端实例。
package handlers

import (
	"log"

	"wsKit/demo/standalone/client/logic"
	"wsKit/demo/standalone/client/routes"
	"wsKit/demo/standalone/client/svc"

	wsclient "wsKit/clients/go"
)

// RegisterHandlers 注册连接生命周期回调、推送路由与反向请求处理器；
// 非法或重复注册会 panic（启动期即暴露）。
func RegisterHandlers(svcCtx *svc.ServiceContext) {
	/*** 连接生命周期回调（仅启动前注册一次） ***/
	svcCtx.Cli.OnConnect(OnConnect)
	svcCtx.Cli.OnDisconnect(OnDisconnect)

	/************** 注册响应结构 **************/
	// 声明登录响应结构：Request 依赖该注册自动解码到 resp.Object
	svcCtx.Cli.RespRegister(routes.LoginResp{})

	/************** 注册服务端request/notify/broadcast结构 **************/
	svcCtx.Cli.ReqRegister(routes.ServerRequest{}, logic.ReverseHandler)
	svcCtx.Cli.ReqRegister(routes.NotifyMsg{}, logic.NotifyHandler)
	svcCtx.Cli.ReqRegister(routes.BroadcastMsg{}, logic.BroadcastHandler)
	svcCtx.Cli.ReqRegister(routes.BroadcastToUidsMsg{}, logic.BroadcastToUidsHandler)
	svcCtx.Cli.ReqRegister(routes.BroadcastToChannelMsg{}, logic.BroadcastToChannelHandler)

}

// OnConnect 连接建立回调。
func OnConnect() {
	log.Println("connected")
}

// OnDisconnect 连接断开回调。
func OnDisconnect(info wsclient.DisconnectInfo) {
	log.Printf("disconnected: code=%d message=%s", info.Code, info.Message)
}
