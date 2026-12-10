/*
 * @Author: DESKTOP-FOGPJ7C\Alisheng fusheng.zhu@sucheon.com
 * @Date: 2026-12-10 12:08:45
 * @LastEditors: DESKTOP-FOGPJ7C\Alisheng fusheng.zhu@sucheon.com
 * @LastEditTime: 2026-12-10 16:03:08
 * @FilePath: \wsKit\demo\standalone\server\logic\broadcast.go
 * @Description: file content
 */
package logic

import (
	"fmt"
	"log"
	"time"

	"wsKit/demo/standalone/api"
	"wsKit/demo/standalone/server/routes"
	"wsKit/demo/standalone/server/svc"
	"wsKit/server"
)

// BroadcastWelcome 服务端主动广播：向全部已登录连接推送新用户上线消息。
func BroadcastWelcome(svcCtx *svc.ServiceContext, sess *server.Session) error {
	msg := &api.BroadcastMsg{
		FromUid:  sess.UID(),
		Text:     "welcome " + sess.UID(),
		SentUnix: time.Now().Unix(),
	}
	n, err := svcCtx.Srv.Broadcast(routes.ServerBroadcastAll, msg)
	if err != nil {
		return fmt.Errorf("broadcast welcome: %w", err)
	}
	log.Printf("broadcast uid=%s text=%q -> %d sessions", sess.UID(), msg.Text, n)
	return nil
}
