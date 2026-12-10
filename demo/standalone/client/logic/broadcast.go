package logic

import (
	"context"
	"errors"
	"log"

	wsclient "wsKit/clients/go"
	"wsKit/demo/standalone/client/conn"
	"wsKit/demo/standalone/client/routes"
)

// BroadcastHandler 返回全局广播处理器，日志使用连接上下文缓存的客户端名称。
func BroadcastHandler(cctx *conn.Client) wsclient.Handler {
	return func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
		in, ok := req.(*routes.BroadcastMsg)
		if !ok || in == nil {
			return nil, errors.New("broadcast: invalid message type")
		}
		log.Printf("[%s] broadcast from=%s at=%d text=%s", cctx.Name, in.FromUid, in.SentUnix, in.Text)
		return nil, nil
	}
}

// BroadcastToUidsHandler 返回定向 UID 广播处理器，日志使用连接上下文缓存的客户端名称。
func BroadcastToUidsHandler(cctx *conn.Client) wsclient.Handler {
	return func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
		in, ok := req.(*routes.BroadcastToUidsMsg)
		if !ok || in == nil {
			return nil, errors.New("broadcast to uids: invalid message type")
		}
		log.Printf("[%s] broadcast to uids from=%s at=%d text=%s", cctx.Name, in.FromUid, in.SentUnix, in.Text)
		return nil, nil
	}
}

// BroadcastToChannelHandler 返回频道广播处理器，日志使用连接上下文缓存的客户端名称。
func BroadcastToChannelHandler(cctx *conn.Client) wsclient.Handler {
	return func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
		in, ok := req.(*routes.BroadcastToChannelMsg)
		if !ok || in == nil {
			return nil, errors.New("broadcast to channel: invalid message type")
		}
		log.Printf("[%s] broadcast to channel from=%s at=%d text=%s", cctx.Name, in.FromUid, in.SentUnix, in.Text)
		return nil, nil
	}
}
