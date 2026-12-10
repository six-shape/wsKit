package logic

import (
	"context"
	"errors"
	"fmt"
	"log"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/client/conn"
	"wsKit/demo/standalone/client/routes"

	wsclient "wsKit/clients/go"
)

// SendNotify 以缓存中的客户端名称发送单向通知（服务端不回复）。
func SendNotify(ctx context.Context, cctx *conn.Client) error {
	if err := cctx.Cli.Notify(ctx, api.ClientNotify, &api.NotifyReq{Text: "hi from " + cctx.Name}); err != nil {
		return fmt.Errorf("notify: %w", err)
	}
	return nil
}

// NotifyHandler 返回服务端单向通知处理器，日志使用连接上下文缓存的客户端名称。
func NotifyHandler(cctx *conn.Client) wsclient.Handler {
	return func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
		in, ok := req.(*routes.NotifyMsg)
		if !ok || in == nil {
			return nil, errors.New("server notify: invalid message type")
		}
		log.Printf("[%s] server notify: %s", cctx.Name, in.Text)
		return nil, nil
	}
}
