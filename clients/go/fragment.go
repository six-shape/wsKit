// 本文件负责客户端分片重组：重建组装器与组装入站分片。

package wsclient

import (
	"mircoServer/pkg/ws/protocol"
)

const defaultMaxPayloadBytes = 16 << 20

// resetAssembler 重建分片组装器（连接重置后清空半包状态）。
func (c *Client) resetAssembler() {
	c.assemblerMu.Lock()
	c.assembler = protocol.NewAssembler(protocol.FragmentConfig{
		MaxPayloadBytes: defaultMaxPayloadBytes,
		MaxChunkSize:    int64(c.opts.MaxChunkSize),
		MaxInFlight:     8,
	})
	c.assemblerMu.Unlock()
}

// assembleFragment 处理分片；ready=false 表示还在等待后续分片。
func (c *Client) assembleFragment(msg *protocol.Message) (bool, error) {
	if !msg.Fragmented() {
		return true, nil
	}
	c.assemblerMu.Lock()
	done, err := c.assembler.Add(msg)
	c.assemblerMu.Unlock()
	if err != nil {
		return false, err
	}
	if done == nil {
		return false, nil
	}
	*msg = *done
	return true, nil
}
