// Package main 演示 wsKit Go 客户端（protobuf）：同时启动 3 个客户端分别以
// tom / jerry / spike 登录，演示通知、全局广播、定向广播、频道广播与反向请求。
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"wsKit/demo/standalone/client/conn"
	"wsKit/demo/standalone/client/handlers"
	"wsKit/demo/standalone/client/logic"
)

// clientNames 演示用客户端登录名称；服务端定向广播只会选中其中两个。
var clientNames = []string{"tom", "jerry", "spike"}

func main() {
	// 日志时间精确到毫秒级（标准库仅有微秒 flag，显示位数更细）
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	// Ctrl+C 或 SIGTERM 时退出并关闭连接
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 依次建立 3 个客户端连接并登录，全部保持在线直到进程退出
	clients := make([]*conn.Client, 0, len(clientNames))
	defer func() {
		for _, c := range clients {
			_ = c.Close()
		}
	}()
	for _, name := range clientNames {
		cctx, err := conn.New(ctx, name)
		if err != nil {
			log.Fatalf("[%s] connect: %v", name, err)
		}
		clients = append(clients, cctx)

		// 注册生命周期回调、推送路由与反向请求处理器（非法/重复注册会 panic）
		handlers.RegisterHandlers(cctx)

		// 业务动作：登录 -> 单向通知（广播由服务端在登录后主动推送）
		if err := logic.Login(ctx, cctx); err != nil {
			log.Fatalf("[%s] login: %v", name, err)
		}
		if err := logic.SendNotify(ctx, cctx); err != nil {
			log.Printf("[%s] notify: %v", name, err)
		}
	}

	<-ctx.Done()
	log.Println("client exited")
}
