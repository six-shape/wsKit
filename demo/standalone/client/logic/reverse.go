package logic

import (
	"context"
	"errors"
	"log"

	wsclient "wsKit/clients/go"
	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/client/conn"
	"wsKit/demo/standalone/client/routes"
)

// ReverseHandler 返回服务端反向请求处理器，日志使用连接上下文缓存的客户端名称。
func ReverseHandler(cctx *conn.Client) wsclient.Handler {
	return func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
		in, ok := req.(*routes.ServerRequest)
		if !ok || in == nil {
			return nil, errors.New("server request: invalid request type")
		}
		log.Printf("[%s] server request text=%s", cctx.Name, in.Text)
		return &api.Ack{Ok: true}, nil
	}
}
