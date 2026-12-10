// Package logic 实现 WS 路由的业务逻辑，不感知路由注册与协议编解码。
package logic

import (
	"context"
	"errors"
	"log"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/server/routes"
	"wsKit/demo/standalone/server/svc"
	"wsKit/server"
)

// LoginHandler 返回登录处理器：校验请求类型、绑定 UID，并由服务端主动广播上线通知。
func LoginHandler(svcCtx *svc.ServiceContext) server.Handler {
	return func(ctx context.Context, sess *server.Session, req any) (any, error) {
		loginReq, ok := req.(*routes.LoginReq)
		if !ok || loginReq == nil {
			return nil, errors.New("login: invalid request type")
		}
		if err := sess.BindUID(loginReq.Name); err != nil {
			return nil, err
		}
		// 广播是服务端能力：登录成功后由服务端主动推送给全部已登录连接。
		if err := BroadcastWelcome(svcCtx, sess); err != nil {
			log.Printf("broadcast welcome: %v", err)
		}
		return &routes.LoginResp{LoginResp: &api.LoginResp{
			Greeting: "hello " + loginReq.Name,
		}}, nil
	}
}
