package handlers

import (
	"context"
	"errors"

	"wsKit/demo/standalone/server/logic"
	"wsKit/demo/standalone/server/routes"
	"wsKit/demo/standalone/server/svc"
	"wsKit/server"
)

// loginHandler 返回登录处理器：只做请求类型校验与结果映射，
// 业务处理委托给 logic 层。
func loginHandler(svcCtx *svc.ServiceContext) server.Handler {
	return func(ctx context.Context, sess *server.Session, req any) (any, error) {
		in, ok := req.(*routes.LoginReq)
		if !ok || in == nil {
			return nil, errors.New("login: invalid request type")
		}
		greeting, err := logic.NewLoginLogic(ctx, svcCtx, sess).Login(in.Name)
		if err != nil {
			return nil, err
		}
		return &routes.LoginResp{Greeting: greeting}, nil
	}
}
