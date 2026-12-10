// Package logic 实现 WS 路由的业务逻辑，不感知路由注册与协议编解码。
package logic

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"wsKit/demo/standalone/server/svc"
	"wsKit/server"
)

// LoginLogic 登录业务。
type LoginLogic struct {
	ctx    context.Context     // 请求上下文
	svcCtx *svc.ServiceContext // 业务依赖
	sess   *server.Session     // 当前会话
}

// NewLoginLogic 创建登录逻辑实例。
func NewLoginLogic(ctx context.Context, svcCtx *svc.ServiceContext, sess *server.Session) *LoginLogic {
	return &LoginLogic{ctx: ctx, svcCtx: svcCtx, sess: sess}
}

// Login 校验用户名、绑定 UID 并返回问候语。
func (l *LoginLogic) Login(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", errors.New("login: name is required")
	}
	if err := l.sess.BindUID(name); err != nil { // 绑定后即视为已登录
		return "", err
	}
	return fmt.Sprintf("hello %s, online=%d", name, l.svcCtx.Srv.Count()), nil
}
