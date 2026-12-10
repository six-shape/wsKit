// Package svc 装配演示客户端的共享依赖（ServiceContext）。
package svc

import (
	"context"
	"time"

	"wsKit/consts"

	wsclient "wsKit/clients/go"
)

// ServiceContext 客户端依赖容器：路由与逻辑层通过它访问客户端实例。
type ServiceContext struct {
	Cli *wsclient.Client // wsKit 客户端
}

// NewServiceContext 建立与服务端的连接。
func NewServiceContext(ctx context.Context) (*ServiceContext, error) {
	c, err := wsclient.Dial(ctx,
		wsclient.WithURL("ws://127.0.0.1:8080/ws"),
		wsclient.WithFormat(consts.FormatProtobuf), // 与服务端 Format 保持一致
		wsclient.WithReconnect(true),               // 断线自动重连（指数退避）
		wsclient.WithHeartbeat(30*time.Second),
	)
	if err != nil {
		return nil, err
	}
	return &ServiceContext{Cli: c}, nil
}

// Close 关闭客户端连接。
func (s *ServiceContext) Close() error { return s.Cli.Close() }
