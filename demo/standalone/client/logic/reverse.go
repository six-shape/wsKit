package logic

import (
	"context"
	"errors"
	"log"

	wsclient "wsKit/clients/go"
	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/client/routes"
)

// ReverseHandler 处理服务端反向请求，返回 protobuf 确认消息写入 Result.data。
func ReverseHandler(ctx context.Context, c *wsclient.Client, req any) (any, error) {
	in, ok := req.(*routes.ServerRequest)
	if !ok || in == nil {
		return nil, errors.New("server request: invalid request type")
	}
	log.Printf("server request text=%s", in.Text)
	return &api.Ack{Ok: true}, nil
}
