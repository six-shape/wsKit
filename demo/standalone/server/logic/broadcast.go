package logic

import (
	"context"
	"errors"
	"log"
	"time"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/server/routes"
	"wsKit/demo/standalone/server/svc"
	"wsKit/server"
)

// BroadcastHandler 返回广播处理器：把消息推送给全部已登录连接（含发起者）。
func BroadcastHandler(svcCtx *svc.ServiceContext) server.Handler {
	return func(ctx context.Context, sess *server.Session, req any) (any, error) {
		in, ok := req.(*routes.BroadcastReq)
		if !ok || in == nil {
			return nil, errors.New("broadcast: invalid request type")
		}
		msg := &api.BroadcastMsg{
			FromUid:  sess.UID(),
			Text:     in.Text,
			SentUnix: time.Now().Unix(),
		}
		n, err := svcCtx.Srv.Broadcast(routes.RouteBroadcastPush, msg)
		if err != nil {
			return nil, err
		}
		log.Printf("broadcast from uid=%s: %q -> %d sessions", sess.UID(), in.Text, n)
		return nil, nil
	}
}
