// 本文件定义业务 payload 的序列化/反序列化、可插拔编解码注册，以及统一响应体 Result 的各 format 编解码。

package protocol

import (
	"encoding/json"
	"fmt"
	"sync"

	"go.mongodb.org/mongo-driver/bson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ---------------------------------------------------------------------------
// 业务 payload 编解码
// ---------------------------------------------------------------------------

// PayloadCodec 负责把业务对象序列化/反序列化为 payload 字节，与 wire 无关。
type PayloadCodec interface {
	Marshal(format Format, v any) ([]byte, error)
	Unmarshal(format Format, b []byte, v any) error
}

// bsonMarshal / bsonUnmarshal 便于替换与测试。
var (
	bsonMarshal   = func(v any) ([]byte, error) { return bson.Marshal(v) }
	bsonUnmarshal = func(b []byte, v any) error { return bson.Unmarshal(b, v) }
)

// builtinPayloadCodec 内置 JSON/Protobuf/BSON 编解码实现。
type builtinPayloadCodec struct{}

// Marshal 按 format 序列化业务对象；[]byte 直接透传。
func (builtinPayloadCodec) Marshal(format Format, v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	switch format {
	case FormatJSON:
		if raw, ok := v.(json.RawMessage); ok {
			return raw, nil
		}
		if b, ok := v.([]byte); ok {
			return b, nil
		}
		return json.Marshal(v)
	case FormatProtobuf:
		if b, ok := v.([]byte); ok {
			return b, nil
		}
		pm, ok := v.(proto.Message)
		if !ok {
			return nil, fmt.Errorf("ws protocol: protobuf payload requires proto.Message, got %T", v)
		}
		return proto.Marshal(pm)
	case FormatBSON:
		if b, ok := v.([]byte); ok {
			return b, nil
		}
		return bsonMarshal(v)
	default:
		return nil, fmt.Errorf("ws protocol: unsupported payload format %s", format)
	}
}

// Unmarshal 按 format 反序列化 payload；*[]byte 直接透传。
func (builtinPayloadCodec) Unmarshal(format Format, b []byte, v any) error {
	if v == nil {
		return nil
	}
	switch format {
	case FormatJSON:
		if p, ok := v.(*[]byte); ok {
			*p = append([]byte(nil), b...)
			return nil
		}
		if p, ok := v.(*json.RawMessage); ok {
			*p = append(json.RawMessage(nil), b...)
			return nil
		}
		return json.Unmarshal(b, v)
	case FormatProtobuf:
		if p, ok := v.(*[]byte); ok {
			*p = append([]byte(nil), b...)
			return nil
		}
		pm, ok := v.(proto.Message)
		if !ok {
			return fmt.Errorf("ws protocol: protobuf payload requires proto.Message, got %T", v)
		}
		return proto.Unmarshal(b, pm)
	case FormatBSON:
		if p, ok := v.(*[]byte); ok {
			*p = append([]byte(nil), b...)
			return nil
		}
		return bsonUnmarshal(b, v)
	default:
		return fmt.Errorf("ws protocol: unsupported payload format %s", format)
	}
}

var (
	payloadMu      sync.RWMutex                          // 保护 payloadCodecs
	payloadCodecs  = map[Format]PayloadCodec{}           // 自定义 format 编解码器
	defaultPayload = PayloadCodec(builtinPayloadCodec{}) // 内置实现
)

// RegisterPayloadFormat 注册/覆盖指定 format 的负载编解码器；codec 为 nil 时注销。
func RegisterPayloadFormat(format Format, codec PayloadCodec) {
	payloadMu.Lock()
	defer payloadMu.Unlock()
	if codec == nil {
		delete(payloadCodecs, format)
		return
	}
	payloadCodecs[format] = codec
}

// payloadCodecFor 返回指定 format 的编解码器，未注册时使用内置实现。
func payloadCodecFor(format Format) PayloadCodec {
	payloadMu.RLock()
	c, ok := payloadCodecs[format]
	payloadMu.RUnlock()
	if ok {
		return c
	}
	return defaultPayload
}

// MarshalPayload 使用注册的编解码器序列化业务对象。
func MarshalPayload(format Format, v any) ([]byte, error) {
	return payloadCodecFor(format).Marshal(format, v)
}

// UnmarshalPayload 使用注册的编解码器反序列化 payload。
func UnmarshalPayload(format Format, b []byte, v any) error {
	return payloadCodecFor(format).Unmarshal(format, b, v)
}

// ---------------------------------------------------------------------------
// 统一响应体 Result
// ---------------------------------------------------------------------------

// Result 统一响应体。code=0 成功；data 为业务响应的序列化字节。
// JSON wire 下 data 内嵌为 JSON 对象（json.RawMessage），二进制 format 下为原始字节。
type Result struct {
	Code    int32           `json:"code" bson:"code"`                     // 应用层结果码，0 表示成功
	Message string          `json:"message" bson:"message"`               // 应用层结果消息
	Data    json.RawMessage `json:"data,omitempty" bson:"data,omitempty"` // 业务响应体
}

// NewResult 构造响应。
func NewResult(code int32, message string) *Result {
	return &Result{Code: code, Message: message}
}

// EncodeResult 按 format 编码 Result。
func EncodeResult(format Format, r *Result) ([]byte, error) {
	if r == nil {
		r = &Result{}
	}
	switch format {
	case FormatJSON:
		return json.Marshal(r)
	case FormatProtobuf:
		return marshalResultProtobuf(r), nil
	case FormatBSON:
		type bsonResult struct {
			Code    int32  `bson:"code"`
			Message string `bson:"message"`
			Data    []byte `bson:"data,omitempty"`
		}
		return bsonMarshal(bsonResult{Code: r.Code, Message: r.Message, Data: r.Data})
	default:
		return nil, fmt.Errorf("ws protocol: unsupported result format %s", format)
	}
}

// EncodeResultOf 按 format 序列化 data 并编码为 Result。
// data 为 nil 时只编码 code/message。
func EncodeResultOf(format Format, code int32, message string, data any) ([]byte, error) {
	payload, err := MarshalPayload(format, data)
	if err != nil {
		return nil, err
	}
	return EncodeResult(format, &Result{Code: code, Message: message, Data: payload})
}

// DecodeResult 按 format 解码 Result。
func DecodeResult(format Format, b []byte) (*Result, error) {
	switch format {
	case FormatJSON:
		var r Result
		if err := json.Unmarshal(b, &r); err != nil {
			return nil, fmt.Errorf("ws protocol: decode json result: %w", err)
		}
		return &r, nil
	case FormatProtobuf:
		return unmarshalResultProtobuf(b)
	case FormatBSON:
		type bsonResult struct {
			Code    int32  `bson:"code"`
			Message string `bson:"message"`
			Data    []byte `bson:"data,omitempty"`
		}
		var br bsonResult
		if err := bsonUnmarshal(b, &br); err != nil {
			return nil, fmt.Errorf("ws protocol: decode bson result: %w", err)
		}
		return &Result{Code: br.Code, Message: br.Message, Data: br.Data}, nil
	default:
		return nil, fmt.Errorf("ws protocol: unsupported result format %s", format)
	}
}

// marshalResultProtobuf 按 result.proto 手工编码 Result。
//
//	message Result { int32 code = 1; string message = 2; bytes data = 3; }
func marshalResultProtobuf(r *Result) []byte {
	var buf []byte
	if r.Code != int32(CodeOK) {
		buf = protowire.AppendTag(buf, 1, protowire.VarintType)
		buf = protowire.AppendVarint(buf, uint64(uint32(r.Code)))
	}
	if r.Message != "" {
		buf = protowire.AppendTag(buf, 2, protowire.BytesType)
		buf = protowire.AppendString(buf, r.Message)
	}
	if len(r.Data) > 0 {
		buf = protowire.AppendTag(buf, 3, protowire.BytesType)
		buf = protowire.AppendBytes(buf, r.Data)
	}
	return buf
}

// unmarshalResultProtobuf 按 result.proto 手工解码 Result。
func unmarshalResultProtobuf(b []byte) (*Result, error) {
	r := &Result{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, fmt.Errorf("ws protocol: decode result tag: %w", protowire.ParseError(n))
		}
		b = b[n:]
		switch {
		case num == 1 && typ == protowire.VarintType:
			v, n := protowire.ConsumeVarint(b)
			if n < 0 {
				return nil, fmt.Errorf("ws protocol: decode result code: %w", protowire.ParseError(n))
			}
			r.Code = int32(uint32(v))
			b = b[n:]
		case num == 2 && typ == protowire.BytesType:
			v, n := protowire.ConsumeBytes(b)
			if n < 0 {
				return nil, fmt.Errorf("ws protocol: decode result message: %w", protowire.ParseError(n))
			}
			r.Message = string(v)
			b = b[n:]
		case num == 3 && typ == protowire.BytesType:
			v, n := protowire.ConsumeBytes(b)
			if n < 0 {
				return nil, fmt.Errorf("ws protocol: decode result data: %w", protowire.ParseError(n))
			}
			r.Data = append(json.RawMessage(nil), v...)
			b = b[n:]
		default:
			n := protowire.ConsumeFieldValue(num, typ, b)
			if n < 0 {
				return nil, fmt.Errorf("ws protocol: decode result field: %w", protowire.ParseError(n))
			}
			b = b[n:]
		}
	}
	return r, nil
}
