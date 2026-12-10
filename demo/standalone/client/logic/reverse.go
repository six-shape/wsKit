package logic

import (
	"context"
	"log"

	"wsKit/demo/standalone/api"
)

// ReverseHandler 处理服务端反向请求，返回 protobuf 确认消息写入 Result.data。
func ReverseHandler(ctx context.Context, payload []byte) (any, error) {
	log.Printf("server request bytes=%d", len(payload))
	return &api.Ack{Ok: true}, nil
}
