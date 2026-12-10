package logic

import (
	"context"
	"fmt"
	"log"
	"time"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/client/conn"
	"wsKit/demo/standalone/client/routes"
)

// Login 以缓存中的客户端名称发送 protobuf 登录请求，按已注册的响应结构解码并输出问候语。
func Login(ctx context.Context, cctx *conn.Client) error {
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	resp, err := cctx.Cli.Request(reqCtx, api.ClientLogin, &api.LoginReq{Name: cctx.Name})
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
	log.Printf("[%s] login ok: %s", cctx.Name, out.Greeting)
	return nil
}
