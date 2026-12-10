// Package main 演示 wsKit Go 客户端：连接独立进程服务端，完成登录、通知、
// 推送接收与服务端反向请求处理。
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	wsclient "wsKit/clients/go"
	"wsKit/consts"
)

// 与 demo/standalone/server 的路由约定保持一致。
const (
	routeLogin   uint16 = 1001 // 登录请求/响应
	routeNotify  uint16 = 1002 // 单向通知
	routePush    uint16 = 2001 // 服务端推送
	routeReverse uint16 = 3001 // 服务端反向请求
)

// loginReq 与服务端 LoginReq 的 JSON 结构保持一致。
type loginReq struct {
	Name string `json:"name"` // 用户名，同时作为 UID
}

// loginResp 与服务端 LoginResp 的 JSON 结构保持一致。
type loginResp struct {
	Greeting string `json:"greeting"` // 问候语
}

func main() {
	// Ctrl+C 或 SIGTERM 时退出并关闭连接
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c, err := wsclient.Dial(ctx,
		wsclient.WithURL("ws://127.0.0.1:8080/ws"),
		wsclient.WithFormat(consts.FormatJSON), // 与服务端 Format 保持一致
		wsclient.WithReconnect(true),           // 断线自动重连（指数退避）
		wsclient.WithHeartbeat(30*time.Second),
	)
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer c.Close()

	c.OnConnect(func() {
		log.Println("connected")
	})
	c.OnDisconnect(func(info wsclient.DisconnectInfo) {
		log.Printf("disconnected: code=%d message=%s", info.Code, info.Message)
	})

	// 接收服务端推送（原始 payload）
	c.On(routePush, func(payload []byte) {
		log.Printf("push: %s", payload)
	})

	// 处理服务端反向请求，返回值会写入 Result.data
	c.OnRequest(routeReverse, func(ctx context.Context, payload []byte) (any, error) {
		log.Printf("server request: %s", payload)
		return map[string]any{"ok": true}, nil
	})

	// 请求 / 响应：data 自动解码到 out
	var out loginResp
	if err := c.RequestDecode(ctx, routeLogin, &loginReq{Name: "tom"}, 3*time.Second, &out); err != nil {
		log.Fatalf("login: %v", err)
	}
	log.Println("login ok:", out.Greeting)

	// 单向通知（未注册的路由会被服务端静默丢弃）
	if err := c.Notify(ctx, routeNotify, map[string]any{"msg": "hi"}); err != nil {
		log.Printf("notify: %v", err)
	}

	<-ctx.Done()
	log.Println("client exited")
}
