// 本文件定义统一响应三段式（code/message/data）的构建器与默认实现。
//
// 业务创建 Server 时可通过 WithOkResponse / WithErrorResponse 注册自定义格式；
// 未注册时使用 DefaultOkResponse / DefaultErrorResponse。
package server

import (
	"context"

	"mircoServer/pkg/ws/protocol"
)

// OkResponseBuilder 自定义成功响应的三段式。
// data 会按会话协商的 format 序列化后写入 Result.Data。
type OkResponseBuilder func(ctx context.Context, s *Session, resp any) (code int32, message string, data any)

// ErrorResponseBuilder 自定义失败响应的三段式。
// resp 为 handler 的返回值，err 为 handler 返回的原始错误。
type ErrorResponseBuilder func(ctx context.Context, s *Session, resp any, err error) (code int32, message string, data any)

// DefaultOkResponse 默认成功响应：code=0，message 为空，data 为 handler 返回值。
func DefaultOkResponse(ctx context.Context, s *Session, resp any) (int32, string, any) {
	return int32(protocol.CodeOK), "", resp
}

// DefaultErrorResponse 默认失败响应：按 codedError / 超时映射错误码，data 为 handler 返回值。
func DefaultErrorResponse(ctx context.Context, s *Session, resp any, err error) (int32, string, any) {
	code, text := mapError(err)
	return int32(code), text, resp
}
