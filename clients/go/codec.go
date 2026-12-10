// 本文件负责客户端 payload 压缩/解压与请求序列化辅助。

package wsclient

import (
	"mircoServer/pkg/ws/protocol"
)

// compressPayload 压缩后更大或算法为 none 时不压缩。
func compressPayload(codec protocol.CodecType, payload []byte) (protocol.CodecType, []byte) {
	if codec == protocol.CodecNone || len(payload) == 0 {
		return protocol.CodecNone, payload
	}
	compressed, err := protocol.Compress(codec, payload)
	if err != nil || len(compressed) >= len(payload) {
		return protocol.CodecNone, payload
	}
	return codec, compressed
}

// decompressPayload 按 Flags.Codec 解压。
func decompressPayload(codec protocol.CodecType, payload []byte, limit int) ([]byte, error) {
	if codec == protocol.CodecNone {
		return payload, nil
	}
	return protocol.Decompress(codec, payload, limit)
}

// marshalRequest 支持已序列化字节或按 format 序列化结构体。
func marshalRequest(format protocol.Format, v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	if b, ok := v.([]byte); ok {
		return b, nil
	}
	return protocol.MarshalPayload(format, v)
}
