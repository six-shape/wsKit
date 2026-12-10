// 本文件定义客户端回包的三段式构建器与默认实现。
//
// 服务端向客户端发起 request 时，客户端通过 ReqRegister 注册的 handler
// 返回结果，由这里的构建器转换为 code/message/data 三段式回包。
package wsclient

import (
	"context"
	"errors"

	"mircoServer/pkg/ws/protocol"
)

// OkResponseBuilder 自定义成功回包的三段式。
// data 会按客户端协商的 format 序列化后写入 Result.Data。
type OkResponseBuilder func(ctx context.Context, c *Client, resp any) (code int32, message string, data any)

// ErrorResponseBuilder 自定义失败回包的三段式。
// resp 为 handler 的返回值，err 为 handler 返回的原始错误。
type ErrorResponseBuilder func(ctx context.Context, c *Client, resp any, err error) (code int32, message string, data any)

// DefaultOkResponse 默认成功回包：code=0，message 为空，data 为 handler 返回值。
func DefaultOkResponse(ctx context.Context, c *Client, resp any) (int32, string, any) {
	return int32(protocol.CodeOK), "", resp
}

// DefaultErrorResponse 默认失败回包：*APIError 使用其 code/message，其它错误使用内部错误码。
func DefaultErrorResponse(ctx context.Context, c *Client, resp any, err error) (int32, string, any) {
	code := int32(protocol.CodeInternalError)
	message := err.Error()
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		code, message = apiErr.Code, apiErr.Message
	}
	return code, message, resp
}
