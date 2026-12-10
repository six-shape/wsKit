// Package logic 实现 WS 路由的业务逻辑，不感知路由注册与协议编解码。
package logic

import (
	"context"
	"errors"
	"log"
	"time"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/server/routes"
	"wsKit/demo/standalone/server/svc"
	"wsKit/server"
)

// LoginHandler 返回登录处理器：校验请求类型、绑定 UID，
// 并由服务端主动下发通知/广播，再发起一次反向请求。
func LoginHandler(svcCtx *svc.ServiceContext) server.Handler {
	return func(ctx context.Context, sess *server.Session, req any) (any, error) {
		loginReq, ok := req.(*routes.LoginReq)
		if !ok || loginReq == nil {
			return nil, errors.New("login: invalid request type")
		}
		if err := sess.BindUID(loginReq.Name); err != nil {
			return nil, err
		}

		// 广播/通知是服务端能力：登录成功后由服务端主动下发。
		if err := PushOnLogin(svcCtx, sess); err != nil {
			log.Printf("push on login: %v", err)
		}

		// 反向请求：服务端向客户端发起 request 并等待 response。
		go requestClient(svcCtx, sess.ID())

		return &routes.LoginResp{LoginResp: &api.LoginResp{
			Greeting: "hello " + loginReq.Name,
		}}, nil
	}
}

// requestClient 服务端向客户端发起反向请求，演示 ServerRequst 双向交互。
func requestClient(svcCtx *svc.ServiceContext, sessionID string) {
	reqCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := svcCtx.Srv.Request(reqCtx, sessionID, api.ServerRequst, &api.NotifyReq{Text: "ping from server"})
	if err != nil {
		log.Printf("reverse request: %v", err)
		return
	}
	ack, _ := resp.Object.(*routes.AckResp)
	log.Printf("reverse response code=%d ack=%v", resp.Code, ack != nil && ack.Ok)
}
