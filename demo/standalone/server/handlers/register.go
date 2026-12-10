// Package handlers 负责把路由定义与业务处理器注册到服务端。
package handlers

import (
	"fmt"
	"log"

	"wsKit/demo/standalone/server/routes"
	"wsKit/demo/standalone/server/svc"
	"wsKit/server"
)

// RegisterHandlers 注册连接生命周期回调与全部业务路由。
func RegisterHandlers(svcCtx *svc.ServiceContext) error {
	/*** 连接生命周期回调（仅启动前注册一次） ***/
	svcCtx.Srv.SetOnConnect(OnConnect)
	svcCtx.Srv.SetOnDisconnect(OnDisconnect)
	svcCtx.Srv.SetOnError(OnError)

	// 请求消息
	if err := svcCtx.Srv.ReqRegister(routes.LoginReq{}, loginHandler(svcCtx)); err != nil {
		return fmt.Errorf("register login route %d: %w", routes.RouteLogin, err)
	}

	// 回包消息（服务端反向请求的响应类型）按需在此注册

	return nil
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
