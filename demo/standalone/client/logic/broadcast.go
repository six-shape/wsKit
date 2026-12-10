package logic

import (
	"context"
	"errors"
	"log"

	wsclient "wsKit/clients/go"
	"wsKit/demo/standalone/client/routes"
)

// BroadcastHandler 处理服务端全局广播。
func BroadcastHandler(ctx context.Context, c *wsclient.Client, req any) (any, error) {
	in, ok := req.(*routes.BroadcastMsg)
	if !ok || in == nil {
		return nil, errors.New("broadcast: invalid message type")
	}
	log.Printf("broadcast from=%s at=%d text=%s", in.FromUid, in.SentUnix, in.Text)
	return nil, nil
}

// BroadcastToUidsHandler 处理服务端向指定 UID 列表的广播。
func BroadcastToUidsHandler(ctx context.Context, c *wsclient.Client, req any) (any, error) {
	in, ok := req.(*routes.BroadcastToUidsMsg)
	if !ok || in == nil {
		return nil, errors.New("broadcast to uids: invalid message type")
	}
	log.Printf("broadcast to uids from=%s at=%d text=%s", in.FromUid, in.SentUnix, in.Text)
	return nil, nil
}

// BroadcastToChannelHandler 处理服务端频道广播。
func BroadcastToChannelHandler(ctx context.Context, c *wsclient.Client, req any) (any, error) {
	in, ok := req.(*routes.BroadcastToChannelMsg)
	if !ok || in == nil {
		return nil, errors.New("broadcast to channel: invalid message type")
	}
	log.Printf("broadcast to channel from=%s at=%d text=%s", in.FromUid, in.SentUnix, in.Text)
	return nil, nil
}
