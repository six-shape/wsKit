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

// Login 发送 protobuf 登录请求，按已注册的响应结构解码并输出问候语。
func Login(ctx context.Context, svcCtx *svc.ServiceContext) error {
	resp, err := svcCtx.Cli.Request(ctx, routes.RouteLogin, &api.LoginReq{Name: "tom"}, 3*time.Second)
	if err != nil {
		return fmt.Errorf("login: %w", err)
	}
	out, ok := resp.Object.(*routes.LoginResp)
	if !ok || out == nil {
		return fmt.Errorf("login: unexpected response object %T", resp.Object)
	}
	log.Println("login ok:", out.Greeting)
	return nil
}
