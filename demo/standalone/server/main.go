// Package main 演示以独立进程方式启动 wsKit 服务端（不挂载到已有 HTTP 服务）。
//
// 分层职责：
//   - svc：装配 ServiceContext（Server 实例等共享依赖）
//   - routes：路由定义（RouteID 与消息原型）
//   - handlers：路由注册、生命周期回调与 server.Handler 适配
//   - logic：业务逻辑
package main

import (
	"log"

	"wsKit/demo/standalone/server/handlers"
	"wsKit/demo/standalone/server/svc"
)

// Addr 服务监听地址。
const Addr = ":8080"

func main() {
	// 日志时间精确到毫秒级（标准库仅有微秒 flag，显示位数更细）
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)

	// 初始化服务上下文
	svcCtx := svc.NewServiceContext()

	// 注册生命周期回调与业务路由
	handlers.RegisterHandlers(svcCtx)

	// 启动服务（监听地址日志由框架输出）
	if err := svcCtx.Srv.ListenAndServe(Addr); err != nil {
		log.Fatalf("listen: %v", err)
	}
}
