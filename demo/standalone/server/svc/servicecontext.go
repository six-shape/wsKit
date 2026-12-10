// Package svc 装配演示服务的共享依赖（ServiceContext）。
package svc

import (
	"wsKit/consts"
	"wsKit/server"
)

// ServiceContext 业务依赖容器：路由与逻辑层通过它访问服务端实例。
type ServiceContext struct {
	Srv *server.Server // wsKit 服务端
}

// NewServiceContext 创建服务端实例与业务上下文。
func NewServiceContext() *ServiceContext {
	return &ServiceContext{
		Srv: server.New(
			server.WithAllowedOrigins("*"),           // 仅演示；生产请配置具体域名
			server.WithWire(consts.WireBinary),       // 默认 consts.WireBinary
			server.WithFormat(consts.FormatProtobuf), // 默认 consts.FormatProtobuf
			server.WithLogger(server.StdLogger{}),    // 演示：输出框架内部日志（沿用标准库 log 格式）
		),
	}
}
