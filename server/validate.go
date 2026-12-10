// 本文件负责配置校验、布尔配置默认值判断与 Origin 校验。

package server

import (
	"fmt"
	"net/http"

	"wsKit/consts"
	"wsKit/protocol"

	"github.com/gorilla/websocket"
)

// Validate 启动期配置校验；不满足直接返回错误。
func (c Config) Validate() error {
	if c.MaxChunkSize > c.MaxFrameSize-protocol.ResponseHeaderLen-protocol.FragmentExtLen {
		return fmt.Errorf("ws: MaxChunkSize(%d) must be <= MaxFrameSize(%d) - %d",
			c.MaxChunkSize, c.MaxFrameSize, protocol.ResponseHeaderLen+protocol.FragmentExtLen)
	}
	if c.MaxPayloadBytes > 256*c.MaxChunkSize {
		return fmt.Errorf("ws: MaxPayloadBytes(%d) must be <= 256 × MaxChunkSize(%d)", c.MaxPayloadBytes, c.MaxChunkSize)
	}
	if c.MaxDecompressSize < c.MaxPayloadBytes {
		return fmt.Errorf("ws: MaxDecompressSize(%d) must be >= MaxPayloadBytes(%d)", c.MaxDecompressSize, c.MaxPayloadBytes)
	}
	if _, err := protocol.ParseWire(c.Wire); err != nil {
		return err
	}
	if _, err := protocol.ParseFormat(c.Format); err != nil {
		return err
	}
	if _, err := ParseOrdering(c.Ordering); err != nil {
		return err
	}
	switch c.FragmentDropPolicy {
	case consts.FragmentDropSilent, consts.FragmentDropError, consts.FragmentDropClose:
	default:
		return fmt.Errorf("ws: unknown FragmentDropPolicy %q (silent|error|close)", c.FragmentDropPolicy)
	}
	for id, pol := range c.Compression.PerRoute {
		if pol.MaxDecompressSize > 0 && pol.MaxDecompressSize < c.MaxPayloadBytes {
			return fmt.Errorf("ws: PerRoute[%d].MaxDecompressSize(%d) must be >= MaxPayloadBytes(%d)",
				id, pol.MaxDecompressSize, c.MaxPayloadBytes)
		}
	}
	return nil
}

// kickUnauthenticated 未登录超时是否踢出（默认 true）。
func (c Config) kickUnauthenticated() bool {
	return c.KickUnauthenticated == nil || *c.KickUnauthenticated
}

// kickOldOnNew 新登录是否踢掉旧连接（默认 true）。
func (c Config) kickOldOnNew() bool {
	return c.KickOldOnNew == nil || *c.KickOldOnNew
}

// frameMessageType 返回 wire 对应的 WebSocket 帧类型（1=Text，2=Binary）。
func (c Config) frameMessageType(w protocol.Wire) int {
	if w == protocol.WireJSON {
		return websocket.TextMessage
	}
	return websocket.BinaryMessage
}

// originChecker 构造 Origin 校验函数：
// allowed 为空时允许无 Origin 的非浏览器客户端、拒绝跨域；包含 * 时放行全部。
func originChecker(allowed []string) func(*http.Request) bool {
	if len(allowed) == 0 {
		// 空配置：允许非浏览器客户端（无 Origin），拒绝跨域浏览器请求
		return func(r *http.Request) bool {
			return r.Header.Get("Origin") == ""
		}
	}
	allowAll := false
	set := make(map[string]struct{}, len(allowed))
	for _, o := range allowed {
		if o == "*" {
			allowAll = true
			continue
		}
		set[o] = struct{}{}
	}
	return func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		if origin == "" {
			return true
		}
		if allowAll {
			return true
		}
		_, ok := set[origin]
		return ok
	}
}
