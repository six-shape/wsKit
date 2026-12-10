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

// SendBroadcast 发起广播：服务端推送给全部已登录连接（含自己）。
func SendBroadcast(ctx context.Context, svcCtx *svc.ServiceContext) error {
	if err := svcCtx.Cli.Notify(ctx, routes.RouteBroadcast, &api.BroadcastReq{Text: "hello everyone"}); err != nil {
		return fmt.Errorf("broadcast: %w", err)
	}
	return nil
}

// BroadcastHandler 处理服务端广播推送。
func BroadcastHandler(ctx context.Context, c *wsclient.Client, req any) (any, error) {
	in, ok := req.(*routes.BroadcastMsg)
	if !ok || in == nil {
		return nil, errors.New("broadcast push: invalid message type")
	}
	log.Printf("broadcast from=%s at=%d text=%s", in.FromUid, in.SentUnix, in.Text)
	return nil, nil
}
