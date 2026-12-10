// 本文件负责客户端启动前配置校验，尽早暴露常见的非法配置。

package wsclient

import (
	"errors"
	"fmt"
	"net/url"

	"wsKit/protocol"
)

// Validate 校验客户端配置，Dial 会在建立连接前自动调用，也可单独用于预检。
func (o Options) Validate() error {
	if o.URL == "" {
		return errors.New("ws client: url is required")
	}
	u, err := url.Parse(o.URL)
	if err != nil {
		return fmt.Errorf("ws client: parse url %q: %w", o.URL, err)
	}
	if u.Scheme != "ws" && u.Scheme != "wss" {
		return fmt.Errorf("ws client: unsupported url scheme %q (want ws or wss)", u.Scheme)
	}
	if u.Host == "" {
		return errors.New("ws client: url host is empty")
	}
	if _, err := protocol.ParseWire(o.Wire); err != nil {
		return err
	}
	if _, err := protocol.ParseFormat(o.Format); err != nil {
		return err
	}
	if _, ok := protocol.CodecTypeFor(o.Codec); !ok {
		return fmt.Errorf("ws client: unknown codec %q", o.Codec)
	}
	if o.MaxBackoff < o.MinBackoff {
		return fmt.Errorf("ws client: MaxBackoff(%s) must be >= MinBackoff(%s)", o.MaxBackoff, o.MinBackoff)
	}
	if o.MaxChunkSize <= 0 {
		return fmt.Errorf("ws client: MaxChunkSize(%d) must be > 0", o.MaxChunkSize)
	}
	if int64(o.MaxChunkSize) > protocol.DefaultMaxFrameSize-protocol.ResponseHeaderLen-protocol.FragmentExtLen {
		return fmt.Errorf("ws client: MaxChunkSize(%d) must be <= MaxFrameSize - %d",
			o.MaxChunkSize, protocol.ResponseHeaderLen+protocol.FragmentExtLen)
	}
	if o.MaxDecompressSize < o.MaxChunkSize {
		return fmt.Errorf("ws client: MaxDecompressSize(%d) must be >= MaxChunkSize(%d)",
			o.MaxDecompressSize, o.MaxChunkSize)
	}
	return nil
}
