// Package handlers 负责把路由定义与业务处理器注册到服务端。
package handlers

import (
	"fmt"
	"log"

	"wsKit/demo/standalone/server/logic"
	"wsKit/demo/standalone/server/routes"
	"wsKit/demo/standalone/server/svc"
	"wsKit/server"
)

// RegisterHandlers 注册连接生命周期回调与全部业务路由；非法注册会 panic（启动期即暴露）。
func RegisterHandlers(svcCtx *svc.ServiceContext) {
	/*** 连接生命周期回调（仅启动前注册一次） ***/
	svcCtx.Srv.SetOnConnect(OnConnect)
	svcCtx.Srv.SetOnDisconnect(OnDisconnect)
	svcCtx.Srv.SetOnError(OnError)

	/*** 演示频道（登录后自动加入并接收频道广播） ***/
	if err := svcCtx.Srv.CreateChannel(logic.DemoChannel, nil); err != nil {
		panic(fmt.Sprintf("create demo channel: %v", err))
	}

	// 请求消息（客户端向服务端发送的请求类型）
	svcCtx.Srv.ReqRegister(routes.LoginReq{}, logic.LoginHandler(svcCtx))
	svcCtx.Srv.ReqRegister(routes.NotifyReq{}, logic.NotifyHandler)

	// 回包消息（服务端反向请求的响应类型）
	svcCtx.Srv.RespRegister(routes.AckResp{})
}

// OnConnect 连接建立回调。
func OnConnect(s *server.Session) {
	log.Println("connected:", s.ID())
}

// OnDisconnect 连接断开回调。
func OnDisconnect(s *server.Session, info server.DisconnectInfo) {
	log.Printf("disconnected: %s code=%d message=%s", s.ID(), info.Code, info.Message)
}

// OnError 入站帧处理错误回调。
func OnError(s *server.Session, err error) {
	log.Printf("error: session=%s %v", s.ID(), err)
}
