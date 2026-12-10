package logic

import (
	"context"
	"fmt"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/client/routes"
	"wsKit/demo/standalone/client/svc"
)

// SendNotify 发送单向通知（服务端不回复）。
func SendNotify(ctx context.Context, svcCtx *svc.ServiceContext) error {
	if err := svcCtx.Cli.Notify(ctx, routes.ClientNotify, &api.NotifyReq{Text: "hi"}); err != nil {
		return fmt.Errorf("notify: %w", err)
	}
	return nil
}
