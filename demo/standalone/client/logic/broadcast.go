package logic

import (
	"context"
	"errors"
	"log"

	wsclient "wsKit/clients/go"
	"wsKit/demo/standalone/client/routes"
)

// BroadcastHandler 处理服务端广播推送。
func BroadcastHandler(ctx context.Context, c *wsclient.Client, req any) (any, error) {
	in, ok := req.(*routes.BroadcastMsg)
	if !ok || in == nil {
		return nil, errors.New("broadcast push: invalid message type")
	}
	log.Printf("broadcast from=%s at=%d text=%s", in.FromUid, in.SentUnix, in.Text)
	return nil, nil
}
