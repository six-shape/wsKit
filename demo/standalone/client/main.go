// Package main 演示 wsKit Go 客户端（protobuf）：连接独立进程服务端，完成登录、
// 单向通知、广播发起与广播推送接收。
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"wsKit"
	"wsKit/consts"

	wsclient "wsKit/clients/go"
	"wsKit/demo/standalone/api"
)

// 与 demo/standalone/server 的路由约定保持一致。
const (
	routeLogin     uint16 = 1000 // 登录请求/响应
	routeNotify    uint16 = 1001 // 单向通知
	routeBroadcast uint16 = 1002 // 发起广播
	routePush      uint16 = 2001 // 服务端广播推送
	routeReverse   uint16 = 3001 // 服务端反向请求
)

// broadcastMsg 客户端接收广播推送的消息原型（payload 自动解码到 api.BroadcastMsg）。
type broadcastMsg struct{ *api.BroadcastMsg }

// RouteID 实现 ws.Message。
func (broadcastMsg) RouteID() uint16 { return routePush }

// Instance 返回可反序列化的新实例。
func (broadcastMsg) Instance() ws.Message {
	return &broadcastMsg{BroadcastMsg: &api.BroadcastMsg{}}
}

func main() {
	// Ctrl+C 或 SIGTERM 时退出并关闭连接
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	c, err := wsclient.Dial(ctx,
		wsclient.WithURL("ws://127.0.0.1:8080/ws"),
		wsclient.WithFormat(consts.FormatProtobuf), // 与服务端 Format 保持一致
		wsclient.WithReconnect(true),               // 断线自动重连（指数退避）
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

	// 接收服务端广播推送（按注册的消息原型自动解码）
	if err := c.ReqRegister(broadcastMsg{}, func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
		m := req.(*broadcastMsg)
		log.Printf("broadcast from=%s at=%d text=%s", m.FromUid, m.SentUnix, m.Text)
		return nil, nil
	}); err != nil {
		log.Fatalf("register broadcast route: %v", err)
	}

	// 处理服务端反向请求，返回 protobuf 消息写入 Result.data
	c.OnRequest(routeReverse, func(ctx context.Context, payload []byte) (any, error) {
		log.Printf("server request bytes=%d", len(payload))
		return &api.Ack{Ok: true}, nil
	})

	// 请求 / 响应：data 自动解码到 out（protobuf）
	var out api.LoginResp
	if err := c.RequestDecode(ctx, routeLogin, &api.LoginReq{Name: "tom"}, 3*time.Second, &out); err != nil {
		log.Fatalf("login: %v", err)
	}
	log.Println("login ok:", out.Greeting)

	// 单向通知
	if err := c.Notify(ctx, routeNotify, &api.NotifyReq{Text: "hi"}); err != nil {
		log.Printf("notify: %v", err)
	}

	// 发起广播：服务端推送给全部已登录连接（含自己）
	if err := c.Notify(ctx, routeBroadcast, &api.BroadcastReq{Text: "hello everyone"}); err != nil {
		log.Printf("broadcast: %v", err)
	}

	<-ctx.Done()
	log.Println("client exited")
}
