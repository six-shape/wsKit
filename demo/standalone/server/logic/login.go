// Package logic 实现 WS 路由的业务逻辑，不感知路由注册与协议编解码。
package logic

import (
	"context"
	"errors"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/server/routes"
	"wsKit/server"
)

// LoginHandler 处理登录请求：校验请求类型并绑定 UID。
func LoginHandler(ctx context.Context, sess *server.Session, req any) (any, error) {
	loginReq, ok := req.(*routes.LoginReq)
	if !ok || loginReq == nil {
		return nil, errors.New("login: invalid request type")
	}
	if err := sess.BindUID(loginReq.Name); err != nil {
		return nil, err
	}
	return &routes.LoginResp{LoginResp: &api.LoginResp{
		Greeting: "hello " + loginReq.Name,
	}}, nil
}
