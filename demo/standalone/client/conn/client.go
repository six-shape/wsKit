// Package conn 缓存客户端的连接与登录信息。
package conn

import (
	"context"
	"time"

	"wsKit/consts"

	wsclient "wsKit/clients/go"
)

// Client 客户端连接上下文：连接实例与登录信息，供 handlers / logic 使用。
type Client struct {
	Cli  *wsclient.Client // wsKit 客户端连接
	Name string           // 登录名，供请求与日志标识使用
}

// New 建立与服务端的连接，并缓存客户端登录信息。
func New(ctx context.Context, name string) (*Client, error) {
	c, err := wsclient.Dial(ctx,
		wsclient.WithURL("ws://127.0.0.1:8080/ws"),
		wsclient.WithFormat(consts.FormatProtobuf), // 与服务端 Format 保持一致
		wsclient.WithReconnect(true),               // 断线自动重连（指数退避）
		wsclient.WithHeartbeat(30*time.Second),
	)
	if err != nil {
		return nil, err
	}
	return &Client{Cli: c, Name: name}, nil
}

// Close 关闭客户端连接。
func (c *Client) Close() error { return c.Cli.Close() }
