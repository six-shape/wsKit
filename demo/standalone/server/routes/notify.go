/*
 * @Author: DESKTOP-FOGPJ7C\Alisheng fusheng.zhu@sucheon.com
 * @Date: 2026-12-10 12:08:40
 * @LastEditors: DESKTOP-FOGPJ7C\Alisheng fusheng.zhu@sucheon.com
 * @LastEditTime: 2026-12-10 16:02:46
 * @FilePath: \wsKit\demo\standalone\server\routes\notify.go
 * @Description: file content
 */
package routes

import (
	ws "wsKit"
	"wsKit/demo/standalone/api"
)

// NotifyReq 客户端单向通知（protobuf 消息原型）。
type NotifyReq struct{ *api.NotifyReq }

// RouteID 实现 ws.Message。
func (NotifyReq) RouteID() uint16 { return api.ClientNotify }

// Instance 返回可反序列化的新实例。
func (NotifyReq) Instance() ws.Message { return &NotifyReq{NotifyReq: &api.NotifyReq{}} }
