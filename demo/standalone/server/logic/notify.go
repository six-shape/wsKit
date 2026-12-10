package logic

import (
	"context"
	"errors"
	"log"

	"wsKit/demo/standalone/server/routes"
	"wsKit/server"
)

// NotifyHandler 处理客户端单向通知：记录日志，不回复。
func NotifyHandler(ctx context.Context, sess *server.Session, req any) (any, error) {
	in, ok := req.(*routes.NotifyReq)
	if !ok || in == nil {
		return nil, errors.New("notify: invalid request type")
	}
	log.Printf("notify from uid=%s: %s", sess.UID(), in.Text)
	return nil, nil
}
