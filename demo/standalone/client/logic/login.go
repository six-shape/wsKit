// Package logic 实现演示客户端的业务动作，不感知路由注册与协议编解码。
package logic

import (
	"context"
	"fmt"
	"log"
	"time"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/client/routes"
	"wsKit/demo/standalone/client/svc"
)

// Login 发送 protobuf 登录请求，响应自动解码后输出问候语。
func Login(ctx context.Context, svcCtx *svc.ServiceContext) error {
	var out api.LoginResp
	if err := svcCtx.Cli.RequestDecode(ctx, routes.RouteLogin, &api.LoginReq{Name: "tom"}, 3*time.Second, &out); err != nil {
		return fmt.Errorf("login: %w", err)
	}
	log.Println("login ok:", out.Greeting)
	return nil
}
