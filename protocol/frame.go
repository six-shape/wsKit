// 本文件定义 wire 承载方式、位域标志、协议头、完整消息结构，以及 binary/JSON 两种帧编解码。

package protocol

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"wsKit/consts"
)

// ---------------------------------------------------------------------------
// Wire 承载方式
// ---------------------------------------------------------------------------

// Wire 表示帧的承载方式：binary 为二进制头 + Payload，json 为整包 JSON 文本（仅调试）。
type Wire uint8

const (
	// WireBinary 生产主路径，BinaryMessage 帧
	WireBinary Wire = 0
	// WireJSON 调试模式，TextMessage 帧
	WireJSON Wire = 1
)

// String 返回 wire 名称。
func (w Wire) String() string {
	switch w {
	case WireBinary:
		return consts.WireBinary
	case WireJSON:
		return consts.WireJSON
	default:
		return fmt.Sprintf("wire(%d)", uint8(w))
	}
}

// ParseWire 解析配置中的 wire 名称。
func ParseWire(s string) (Wire, error) {
	switch s {
	case "", consts.WireBinary:
		return WireBinary, nil
	case consts.WireJSON:
		return WireJSON, nil
	default:
		return 0, fmt.Errorf("ws protocol: unknown wire %q", s)
	}
}

// IsText 返回该 wire 是否使用 WebSocket 文本帧。
func (w Wire) IsText() bool {
	return w == WireJSON
}

// ---------------------------------------------------------------------------
// 位域标志
// ---------------------------------------------------------------------------

// MsgType 消息类型，占 Flags bit0~2。
type MsgType uint8

const (
	// MsgTypeRequest 客户端请求（也可用于服务端反向请求）
	MsgTypeRequest MsgType = 0
	// MsgTypeResponse 响应，必须携带 RequestSeq
	MsgTypeResponse MsgType = 1
	// MsgTypeNotify 单向通知（心跳、断开通知、业务推送）
	MsgTypeNotify MsgType = 2
)

// String 返回消息类型名称。
func (m MsgType) String() string {
	switch m {
	case MsgTypeRequest:
		return "request"
	case MsgTypeResponse:
		return "response"
	case MsgTypeNotify:
		return "notify"
	default:
		return fmt.Sprintf("msgtype(%d)", uint8(m))
	}
}

// Format payload 序列化格式，占 Flags bit3~5。
type Format uint8

const (
	// FormatJSON JSON 文本
	FormatJSON Format = 0
	// FormatProtobuf protobuf 二进制
	FormatProtobuf Format = 1
	// FormatBSON BSON 文档
	FormatBSON Format = 2
)

// String 返回 format 名称。
func (f Format) String() string {
	switch f {
	case FormatJSON:
		return consts.FormatJSON
	case FormatProtobuf:
		return consts.FormatProtobuf
	case FormatBSON:
		return consts.FormatBSON
	default:
		return fmt.Sprintf("format(%d)", uint8(f))
	}
}

// ParseFormat 解析配置中的 format 名称。
func ParseFormat(s string) (Format, error) {
	switch s {
	case "", consts.FormatJSON:
		return FormatJSON, nil
	case consts.FormatProtobuf, "pb":
		return FormatProtobuf, nil
	case consts.FormatBSON:
		return FormatBSON, nil
	default:
		return 0, fmt.Errorf("%w: unknown format %q", ErrInvalidFlags, s)
	}
}

// CodecType 压缩算法，占 Flags bit6~8。
type CodecType uint8

const (
	// CodecNone 不压缩
	CodecNone CodecType = 0
	// CodecFlate DEFLATE 压缩
	CodecFlate CodecType = 1
	// CodecGzip gzip 压缩
	CodecGzip CodecType = 2
	// CodecZstd zstd 压缩
	CodecZstd CodecType = 3
	// CodecS2 s2 压缩
	CodecS2 CodecType = 4
)

// String 返回压缩算法名称。
func (c CodecType) String() string {
	switch c {
	case CodecNone:
		return consts.CodecNone
	case CodecFlate:
		return consts.CodecFlate
	case CodecGzip:
		return consts.CodecGzip
	case CodecZstd:
		return consts.CodecZstd
	case CodecS2:
		return consts.CodecS2
	default:
		return fmt.Sprintf("codec(%d)", uint8(c))
	}
}

// ErrInvalidFlags 位域非法（保留位非 0 或未知枚举）。
var ErrInvalidFlags = errors.New("ws protocol: invalid flags")

// Flags 是打包后的 16 位标志位。
type Flags struct {
	MsgType MsgType   // 消息类型，占 bit0~2
	Format  Format    // payload 格式，占 bit3~5
	Codec   CodecType // 压缩算法，占 bit6~8
}

// Pack 按位域打包为 uint16。
func (f Flags) Pack() uint16 {
	return uint16(f.MsgType&0x7) |
		uint16(f.Format&0x7)<<3 |
		uint16(f.Codec&0x7)<<6
}

// UnpackFlags 解包并校验保留位与未知枚举。
func UnpackFlags(raw uint16) (Flags, error) {
	// bit9~15 必须为 0
	if raw&0xFE00 != 0 {
		return Flags{}, fmt.Errorf("%w: reserved bits set (0x%04x)", ErrInvalidFlags, raw)
	}

	f := Flags{
		MsgType: MsgType(raw & 0x7),
		Format:  Format((raw >> 3) & 0x7),
		Codec:   CodecType((raw >> 6) & 0x7),
	}

	if f.MsgType > MsgTypeNotify {
		return Flags{}, fmt.Errorf("%w: unknown msgType %d", ErrInvalidFlags, uint8(f.MsgType))
	}
	if f.Format > FormatBSON {
		return Flags{}, fmt.Errorf("%w: unknown format %d", ErrInvalidFlags, uint8(f.Format))
	}
	if f.Codec > CodecS2 {
		return Flags{}, fmt.Errorf("%w: unknown codec %d", ErrInvalidFlags, uint8(f.Codec))
	}

	return f, nil
}

// ---------------------------------------------------------------------------
// 协议头与分片扩展头
// ---------------------------------------------------------------------------

const (
	// BaseHeaderLen 基础头长度（非 response，未分片）
	BaseHeaderLen = 10
	// ResponseHeaderLen 响应头长度（response，未分片）
	ResponseHeaderLen = 14
	// FragmentExtLen 分片扩展头长度
	FragmentExtLen = 12
)

// 协议常量默认值（真实限制由服务端配置覆盖并在启动期校验）。
const (
	DefaultMaxFrameSize    int64 = 128 << 10 // 单帧最大字节数
	DefaultMaxPayloadBytes int64 = 16 << 20  // 单条消息（重组后）最大字节数：16MiB = 256 × 64KiB
	DefaultMaxChunkSize    int64 = 64 << 10  // 分片大小上限
)

// ErrInvalidHeader 头非法。
var ErrInvalidHeader = errors.New("ws protocol: invalid header")

// Header 基础头字段（不含 RequestSeq）。
type Header struct {
	Flags      Flags  // 打包标志位
	RouteID    uint16 // 路由 ID
	Seq        uint32 // 消息序号，非 0
	ChunkIndex uint8  // 分片索引，0 起
	ChunkTotal uint8  // 实际分片数 - 1；0 表示未分片
}

// IsResponse 是否为响应消息。
func (h Header) IsResponse() bool {
	return h.Flags.MsgType == MsgTypeResponse
}

// HeaderLen 返回头长度：10（非 response）/ 14（response）。
func (h Header) HeaderLen() int {
	if h.IsResponse() {
		return ResponseHeaderLen
	}
	return BaseHeaderLen
}

// ChunkCount 返回实际分片数（1~256）。
func (h Header) ChunkCount() int {
	return int(h.ChunkTotal) + 1
}

// Fragmented 是否分片（实际片数 > 1）。
func (h Header) Fragmented() bool {
	return h.ChunkTotal > 0
}

// EncodeBaseHeader 编码基础头（大端、packed、无填充）。
func EncodeBaseHeader(h Header) []byte {
	b := make([]byte, BaseHeaderLen)
	binary.BigEndian.PutUint16(b[0:2], h.Flags.Pack())
	binary.BigEndian.PutUint16(b[2:4], h.RouteID)
	binary.BigEndian.PutUint32(b[4:8], h.Seq)
	b[8] = h.ChunkIndex
	b[9] = h.ChunkTotal
	return b
}

// DecodeBaseHeader 解码基础头，返回头与头长度。
// 调用方需保证 len(b) >= 10；response 需再读取 offset 10 的 RequestSeq。
func DecodeBaseHeader(b []byte) (Header, error) {
	if len(b) < BaseHeaderLen {
		return Header{}, fmt.Errorf("%w: want at least %d bytes, got %d", ErrInvalidHeader, BaseHeaderLen, len(b))
	}
	flags, err := UnpackFlags(binary.BigEndian.Uint16(b[0:2]))
	if err != nil {
		return Header{}, err
	}
	h := Header{
		Flags:      flags,
		RouteID:    binary.BigEndian.Uint16(b[2:4]),
		Seq:        binary.BigEndian.Uint32(b[4:8]),
		ChunkIndex: b[8],
		ChunkTotal: b[9],
	}
	if h.Seq == 0 {
		return Header{}, fmt.Errorf("%w: seq must not be 0", ErrInvalidHeader)
	}
	if h.ChunkIndex > h.ChunkTotal {
		return Header{}, fmt.Errorf("%w: chunkIndex %d > chunkTotal %d", ErrInvalidHeader, h.ChunkIndex, h.ChunkTotal)
	}
	return h, nil
}

// PeekHeader 在不解包校验 Flags 的情况下读取基础头字段。
// 用于非法包定位：request 仍可回 Result{code=9}，notify 直接断开。
func PeekHeader(b []byte) (Header, bool) {
	if len(b) < BaseHeaderLen {
		return Header{}, false
	}
	raw := binary.BigEndian.Uint16(b[0:2])
	return Header{
		Flags: Flags{
			MsgType: MsgType(raw & 0x7),
			Format:  Format((raw >> 3) & 0x7),
			Codec:   CodecType((raw >> 6) & 0x7),
		},
		RouteID:    binary.BigEndian.Uint16(b[2:4]),
		Seq:        binary.BigEndian.Uint32(b[4:8]),
		ChunkIndex: b[8],
		ChunkTotal: b[9],
	}, true
}

// FragmentExt 分片扩展头（仅 ChunkTotal > 0）。
type FragmentExt struct {
	ChunkSize uint32 // 本片 payload 字节数
	TotalSize uint32 // 完整业务包（压缩后）总字节数
	CRC32     uint32 // 完整业务包 CRC32(IEEE)
}

// EncodeFragmentExt 编码 12 字节分片扩展头。
func EncodeFragmentExt(e FragmentExt) []byte {
	b := make([]byte, FragmentExtLen)
	binary.BigEndian.PutUint32(b[0:4], e.ChunkSize)
	binary.BigEndian.PutUint32(b[4:8], e.TotalSize)
	binary.BigEndian.PutUint32(b[8:12], e.CRC32)
	return b
}

// DecodeFragmentExt 解码分片扩展头。
func DecodeFragmentExt(b []byte) (FragmentExt, error) {
	if len(b) < FragmentExtLen {
		return FragmentExt{}, fmt.Errorf("%w: fragment ext want %d bytes, got %d", ErrInvalidHeader, FragmentExtLen, len(b))
	}
	return FragmentExt{
		ChunkSize: binary.BigEndian.Uint32(b[0:4]),
		TotalSize: binary.BigEndian.Uint32(b[4:8]),
		CRC32:     binary.BigEndian.Uint32(b[8:12]),
	}, nil
}

// ---------------------------------------------------------------------------
// 完整消息与 binary 编解码
// ---------------------------------------------------------------------------

// ErrInvalidMessage 消息结构非法。
var ErrInvalidMessage = errors.New("ws protocol: invalid message")

// Message 是完整的一条协议消息（头 + 可选分片扩展头 + payload）。
type Message struct {
	Header
	// RequestSeq 仅 MsgType=response 存在，回填请求的 Seq；必须 >= 1。
	RequestSeq uint32

	// Payload 业务载荷（压缩后字节）。
	Payload []byte

	// 以下字段仅分片消息（ChunkTotal>0）有效。
	ChunkSize uint32 // 本片 payload 字节数
	TotalSize uint32 // 完整业务包总字节数
	CRC32     uint32 // 完整业务包 CRC32
}

// Clone 深拷贝消息，分片组装器使用。
func (m *Message) Clone() *Message {
	if m == nil {
		return nil
	}
	cp := *m
	cp.Payload = append([]byte(nil), m.Payload...)
	return &cp
}

// EncodeBinaryMessage 编码为 binary wire 帧。
func EncodeBinaryMessage(m *Message) ([]byte, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil message", ErrInvalidMessage)
	}
	if m.Seq == 0 {
		return nil, fmt.Errorf("%w: seq must not be 0", ErrInvalidMessage)
	}
	if m.ChunkIndex > m.ChunkTotal {
		return nil, fmt.Errorf("%w: chunkIndex %d > chunkTotal %d", ErrInvalidMessage, m.ChunkIndex, m.ChunkTotal)
	}
	if m.IsResponse() {
		if m.RequestSeq == 0 {
			return nil, fmt.Errorf("%w: response requires requestSeq >= 1", ErrInvalidMessage)
		}
	} else if m.RequestSeq != 0 {
		return nil, fmt.Errorf("%w: requestSeq only allowed on response", ErrInvalidMessage)
	}

	extLen := 0
	if m.Fragmented() {
		extLen = FragmentExtLen
		if m.ChunkSize != uint32(len(m.Payload)) {
			return nil, fmt.Errorf("%w: chunkSize %d != payload len %d", ErrInvalidMessage, m.ChunkSize, len(m.Payload))
		}
		if m.TotalSize == 0 {
			return nil, fmt.Errorf("%w: totalSize must not be 0", ErrInvalidMessage)
		}
	} else if m.ChunkSize != 0 || m.TotalSize != 0 || m.CRC32 != 0 {
		return nil, fmt.Errorf("%w: fragment meta must be empty when not fragmented", ErrInvalidMessage)
	}

	hl := m.HeaderLen()
	buf := make([]byte, hl+extLen+len(m.Payload))
	binary.BigEndian.PutUint16(buf[0:2], m.Flags.Pack())
	binary.BigEndian.PutUint16(buf[2:4], m.RouteID)
	binary.BigEndian.PutUint32(buf[4:8], m.Seq)
	buf[8] = m.ChunkIndex
	buf[9] = m.ChunkTotal
	if m.IsResponse() {
		binary.BigEndian.PutUint32(buf[10:14], m.RequestSeq)
	}
	if m.Fragmented() {
		binary.BigEndian.PutUint32(buf[hl:hl+4], m.ChunkSize)
		binary.BigEndian.PutUint32(buf[hl+4:hl+8], m.TotalSize)
		binary.BigEndian.PutUint32(buf[hl+8:hl+12], m.CRC32)
	}
	copy(buf[hl+extLen:], m.Payload)
	return buf, nil
}

// DecodeBinaryMessage 解码 binary wire 帧。
func DecodeBinaryMessage(frame []byte) (*Message, error) {
	h, err := DecodeBaseHeader(frame)
	if err != nil {
		return nil, err
	}
	hl := h.HeaderLen()
	if len(frame) < hl {
		return nil, fmt.Errorf("%w: want at least %d bytes, got %d", ErrInvalidMessage, hl, len(frame))
	}

	m := &Message{Header: h}
	if m.IsResponse() {
		m.RequestSeq = binary.BigEndian.Uint32(frame[10:14])
		if m.RequestSeq == 0 {
			return nil, fmt.Errorf("%w: response requires requestSeq >= 1", ErrInvalidMessage)
		}
	}

	off := hl
	if m.Fragmented() {
		ext, err := DecodeFragmentExt(frame[off:])
		if err != nil {
			return nil, err
		}
		off += FragmentExtLen
		if int(ext.ChunkSize) != len(frame)-off {
			return nil, fmt.Errorf("%w: chunkSize %d != payload len %d", ErrInvalidMessage, ext.ChunkSize, len(frame)-off)
		}
		if ext.TotalSize == 0 {
			return nil, fmt.Errorf("%w: totalSize must not be 0", ErrInvalidMessage)
		}
		m.ChunkSize = ext.ChunkSize
		m.TotalSize = ext.TotalSize
		m.CRC32 = ext.CRC32
	}

	m.Payload = append([]byte(nil), frame[off:]...)
	return m, nil
}

// Validate 校验头与分片字段（wire 无关的通用校验）。
func (m *Message) Validate() error {
	if m == nil {
		return fmt.Errorf("%w: nil message", ErrInvalidMessage)
	}
	if m.Seq == 0 {
		return fmt.Errorf("%w: seq must not be 0", ErrInvalidMessage)
	}
	if m.ChunkIndex > m.ChunkTotal {
		return fmt.Errorf("%w: chunkIndex %d > chunkTotal %d", ErrInvalidMessage, m.ChunkIndex, m.ChunkTotal)
	}
	if m.IsResponse() {
		if m.RequestSeq == 0 {
			return fmt.Errorf("%w: response requires requestSeq >= 1", ErrInvalidMessage)
		}
	} else if m.RequestSeq != 0 {
		return fmt.Errorf("%w: requestSeq only allowed on response", ErrInvalidMessage)
	}
	if m.Fragmented() {
		if m.ChunkSize == 0 || m.ChunkSize != uint32(len(m.Payload)) {
			return fmt.Errorf("%w: invalid chunkSize %d", ErrInvalidMessage, m.ChunkSize)
		}
		if m.TotalSize == 0 {
			return fmt.Errorf("%w: totalSize must not be 0", ErrInvalidMessage)
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// wire=json（TextMessage）编解码
// ---------------------------------------------------------------------------

// wireJSON 是 wire=json（TextMessage）时的整包文本结构。
type wireJSON struct {
	MsgType    MsgType         `json:"msgType"`              // 消息类型
	Format     Format          `json:"format"`               // payload 格式
	Codec      CodecType       `json:"codec"`                // 压缩算法
	RouteID    uint16          `json:"routeId"`              // 路由 ID
	Seq        uint32          `json:"seq"`                  // 消息序号
	ChunkIndex uint8           `json:"chunkIndex"`           // 分片索引
	ChunkTotal uint8           `json:"chunkTotal"`           // 分片总数-1
	RequestSeq uint32          `json:"requestSeq,omitempty"` // 响应回填的请求序号
	ChunkSize  uint32          `json:"chunkSize,omitempty"`  // 本片字节数
	TotalSize  uint32          `json:"totalSize,omitempty"`  // 完整包字节数
	CRC32      uint32          `json:"crc32,omitempty"`      // 完整包 CRC32
	Payload    json.RawMessage `json:"payload"`              // 业务载荷
}

// EncodeJSONMessage 编码为 wire=json 的整包 JSON。
// format=json 时 payload 内嵌 JSON 对象；其它 format 使用 base64 字符串。
func EncodeJSONMessage(m *Message) ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}

	w := wireJSON{
		MsgType:    m.Flags.MsgType,
		Format:     m.Flags.Format,
		Codec:      m.Flags.Codec,
		RouteID:    m.RouteID,
		Seq:        m.Seq,
		ChunkIndex: m.ChunkIndex,
		ChunkTotal: m.ChunkTotal,
	}
	if m.IsResponse() {
		w.RequestSeq = m.RequestSeq
	}
	if m.Fragmented() {
		w.ChunkSize = m.ChunkSize
		w.TotalSize = m.TotalSize
		w.CRC32 = m.CRC32
	}

	if len(m.Payload) == 0 {
		w.Payload = json.RawMessage("null")
	} else if m.Flags.Format == FormatJSON {
		// 仅对象/数组内嵌；字符串/数字/布尔等标量走 base64，避免与 base64 字符串歧义
		trimmed := bytes.TrimSpace(m.Payload)
		if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
			if !json.Valid(trimmed) {
				return nil, fmt.Errorf("%w: payload is not valid json", ErrInvalidMessage)
			}
			w.Payload = json.RawMessage(trimmed)
		} else {
			encoded := base64.StdEncoding.EncodeToString(m.Payload)
			w.Payload = json.RawMessage(`"` + encoded + `"`)
		}
	} else {
		encoded := base64.StdEncoding.EncodeToString(m.Payload)
		w.Payload = json.RawMessage(`"` + encoded + `"`)
	}

	return json.Marshal(w)
}

// DecodeJSONMessage 解码 wire=json 的整包 JSON。
func DecodeJSONMessage(frame []byte) (*Message, error) {
	var w wireJSON
	if err := json.Unmarshal(frame, &w); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidMessage, err)
	}

	flags := Flags{MsgType: w.MsgType, Format: w.Format, Codec: w.Codec}
	if _, err := UnpackFlags(flags.Pack()); err != nil {
		return nil, err
	}

	m := &Message{
		Header: Header{
			Flags:      flags,
			RouteID:    w.RouteID,
			Seq:        w.Seq,
			ChunkIndex: w.ChunkIndex,
			ChunkTotal: w.ChunkTotal,
		},
		RequestSeq: w.RequestSeq,
		ChunkSize:  w.ChunkSize,
		TotalSize:  w.TotalSize,
		CRC32:      w.CRC32,
	}

	payload := w.Payload
	if len(payload) > 0 {
		if payload[0] == '"' {
			var s string
			if err := json.Unmarshal(payload, &s); err != nil {
				return nil, fmt.Errorf("%w: payload base64: %v", ErrInvalidMessage, err)
			}
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return nil, fmt.Errorf("%w: payload base64: %v", ErrInvalidMessage, err)
			}
			m.Payload = b
		} else if string(payload) == "null" {
			m.Payload = nil
		} else {
			m.Payload = append([]byte(nil), payload...)
		}
	}

	if err := m.Validate(); err != nil {
		return nil, err
	}
	return m, nil
}
