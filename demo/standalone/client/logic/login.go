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
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	resp, err := svcCtx.Cli.Request(reqCtx, routes.ClientLogin, &api.LoginReq{Name: "tom"})
	if err != nil {
		return fmt.Errorf("login: %w", err)
	}
	// SDK 不拦截应用层错误码，由业务自行判断。
	if err := resp.Error(); err != nil {
		return fmt.Errorf("login: %w", err)
	}
	out, ok := resp.Object.(*routes.LoginResp)
	if !ok || out == nil {
		return fmt.Errorf("login: unexpected response object %T", resp.Object)
	}
	log.Println("login ok:", out.Greeting)
	return nil
}
