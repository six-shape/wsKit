// Package main 演示 wsKit Go 客户端（protobuf）：连接独立进程服务端，完成登录、
// 单向通知、广播发起与广播推送接收。
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"wsKit/demo/standalone/client/handlers"
	"wsKit/demo/standalone/client/logic"
	"wsKit/demo/standalone/client/svc"
)

func main() {
	// Ctrl+C 或 SIGTERM 时退出并关闭连接
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	svcCtx, err := svc.NewServiceContext(ctx)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer svcCtx.Close()

	// 注册生命周期回调、推送路由与反向请求处理器
	if err := handlers.RegisterHandlers(svcCtx); err != nil {
		log.Fatalf("register handlers: %v", err)
	}

	// 业务动作：登录 -> 单向通知 -> 发起广播
	if err := logic.Login(ctx, svcCtx); err != nil {
		log.Fatalf("login: %v", err)
	}
	if err := logic.SendNotify(ctx, svcCtx); err != nil {
		log.Printf("notify: %v", err)
	}
	if err := logic.SendBroadcast(ctx, svcCtx); err != nil {
		log.Printf("broadcast: %v", err)
	}

	<-ctx.Done()
	log.Println("client exited")
}
