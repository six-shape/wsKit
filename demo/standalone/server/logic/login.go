// Package logic 实现 WS 路由的业务逻辑，不感知路由注册与协议编解码。
package logic

import (
	"context"
	"errors"
	"wsKit/demo/standalone/server/routes"
	"wsKit/server"
)

// loginHandler 返回登录处理器：只做请求类型校验与结果映射，
// 业务处理委托给 logic 层。
func LoginHandler(ctx context.Context, sess *server.Session, req any) (any, error) {
	loginReq, ok := req.(*routes.LoginReq)
	if !ok || loginReq == nil {
		return nil, errors.New("login: invalid request type")
	}
	// 处理业务逻辑

	resp := &routes.LoginResp{
		Greeting: "received: " + loginReq.Name,
	}
	return resp, nil
}
