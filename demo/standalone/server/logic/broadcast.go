// Package logic 实现 WS 路由的业务逻辑，不感知路由注册与协议编解码。
package logic

import (
	"errors"
	"fmt"
	"log"
	"time"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/server/svc"
	"wsKit/server"
)

// DemoChannel 演示用频道 ID，服务启动时创建，登录后自动加入。
const DemoChannel = "demo-room"

// selectiveUIDs 演示定向广播的选中目标：只推给其中两个客户端。
var selectiveUIDs = []string{"tom", "jerry"}

// PushOnLogin 登录后由服务端主动下发各类消息：单向通知、全局广播、定向广播、频道广播。
func PushOnLogin(svcCtx *svc.ServiceContext, sess *server.Session) error {
	uid := sess.UID()
	now := time.Now().Unix()

	// 单连接通知
	if _, err := svcCtx.Srv.Notify(sess.ID(), api.ServerNotify, &api.NotifyReq{Text: "hello " + uid}); err != nil {
		return fmt.Errorf("notify: %w", err)
	}

	// 全局广播
	allMsg := &api.BroadcastMsg{FromUid: uid, Text: "welcome " + uid, SentUnix: now}
	n, err := svcCtx.Srv.Broadcast(api.ServerBroadcastAll, allMsg)
	if err != nil {
		return fmt.Errorf("broadcast all: %w", err)
	}
	log.Printf("broadcast all uid=%s text=%q -> %d sessions", uid, allMsg.Text, n)

	// 定向 UID 广播：只选其中两个客户端
	total := 0
	for _, target := range selectiveUIDs {
		uidMsg := &api.BroadcastMsg{FromUid: uid, Text: "hi " + target, SentUnix: now}
		n, err := svcCtx.Srv.BroadcastToUID(target, api.ServerBroadcastToUids, uidMsg)
		if err != nil {
			return fmt.Errorf("broadcast to uids: %w", err)
		}
		total += n
	}
	log.Printf("broadcast to uids %v -> %d sessions", selectiveUIDs, total)

	// 频道广播：先加入演示频道
	if err := svcCtx.Srv.JoinChannel(DemoChannel, sess); err != nil && !errors.Is(err, server.ErrChannelNotFound) {
		return fmt.Errorf("join channel: %w", err)
	}
	chMsg := &api.BroadcastMsg{FromUid: uid, Text: "welcome to " + DemoChannel, SentUnix: now}
	n, err = svcCtx.Srv.BroadcastToChannel(DemoChannel, api.ServerBroadcastToChannel, chMsg, "")
	if err != nil {
		return fmt.Errorf("broadcast to channel: %w", err)
	}
	log.Printf("broadcast to channel %s uid=%s -> %d sessions", DemoChannel, uid, n)
	return nil
}
