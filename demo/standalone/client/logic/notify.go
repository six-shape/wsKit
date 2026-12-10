package logic

import (
	"context"
	"errors"
	"fmt"
	"log"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/client/routes"
	"wsKit/demo/standalone/client/svc"

	wsclient "wsKit/clients/go"
)

// SendNotify 发送单向通知（服务端不回复）。
func SendNotify(ctx context.Context, svcCtx *svc.ServiceContext) error {
	if err := svcCtx.Cli.Notify(ctx, api.ClientNotify, &api.NotifyReq{Text: "hi"}); err != nil {
		return fmt.Errorf("notify: %w", err)
	}
	return nil
}

// NotifyHandler 处理服务端单向通知。
func NotifyHandler(ctx context.Context, c *wsclient.Client, req any) (any, error) {
	in, ok := req.(*routes.NotifyMsg)
	if !ok || in == nil {
		return nil, errors.New("server notify: invalid message type")
	}
	log.Printf("server notify: %s", in.Text)
	return nil, nil
}
