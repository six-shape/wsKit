// 本文件定义 CRC32 工具、分片组装器与分片错误。

package protocol

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// CRC32
// ---------------------------------------------------------------------------

// CRC32 计算 IEEE CRC32（与 zlib/以太网一致）。
func CRC32(b []byte) uint32 {
	return crc32.ChecksumIEEE(b)
}

// VerifyCRC32 校验字节的 CRC32 是否等于 want。
func VerifyCRC32(b []byte, want uint32) bool {
	return CRC32(b) == want
}

// ---------------------------------------------------------------------------
// 分片错误与配置
// ---------------------------------------------------------------------------

// 分片组装错误。
var (
	ErrNotFragmented        = errors.New("ws protocol: message is not fragmented")              // 消息未分片
	ErrFragmentIncomplete   = errors.New("ws protocol: fragment incomplete")                    // 分片不完整
	ErrTooManyInFlight      = errors.New("ws protocol: too many in-flight fragmented messages") // 在途分片过多
	ErrPayloadTooLarge      = errors.New("ws protocol: fragmented payload exceeds limit")       // 重组后超限
	ErrInconsistentFragment = errors.New("ws protocol: inconsistent fragment metadata")         // 分片元数据不一致
	ErrFragmentCRC          = errors.New("ws protocol: fragment crc mismatch")                  // CRC 校验失败
	ErrChunkTooLarge        = errors.New("ws protocol: chunk exceeds max chunk size")           // 单片超限
)

// FragmentKey 分片组装键：(MsgType, RouteID, Seq)。
type FragmentKey struct {
	MsgType MsgType // 消息类型
	RouteID uint16  // 路由 ID
	Seq     uint32  // 消息序号
}

// String 返回可读的分片键。
func (k FragmentKey) String() string {
	return fmt.Sprintf("%s/%d/%d", k.MsgType, k.RouteID, k.Seq)
}

// FragmentConfig 分片组装配置。
type FragmentConfig struct {
	MaxPayloadBytes int64            // 重组后最大字节数
	MaxChunkSize    int64            // 单片最大字节数
	MessageTimeout  time.Duration    // 分片超时时间
	MaxInFlight     int              // 在途分片消息上限
	Now             func() time.Time // 时钟，便于测试注入
}

// withDefaults 填充分片配置默认值。
func (c FragmentConfig) withDefaults() FragmentConfig {
	if c.MaxPayloadBytes <= 0 {
		c.MaxPayloadBytes = DefaultMaxPayloadBytes
	}
	if c.MaxChunkSize <= 0 {
		c.MaxChunkSize = DefaultMaxChunkSize
	}
	if c.MessageTimeout <= 0 {
		c.MessageTimeout = 30 * time.Second
	}
	if c.MaxInFlight <= 0 {
		c.MaxInFlight = 8
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c
}

// fragmentItem 单个分片消息的组装上下文。
type fragmentItem struct {
	first      *Message  // 首个分片（保存头部元数据）
	chunks     [][]byte  // 各分片数据
	received   int       // 已收到分片数
	receivedAt []bool    // 各分片是否已收到
	createdAt  time.Time // 创建时间，用于超时回收
}

// Assembler 分片组装器（每个连接一个，或全局使用；内部并发安全）。
type Assembler struct {
	mu    sync.Mutex                    // 保护 items
	cfg   FragmentConfig                // 配置
	items map[FragmentKey]*fragmentItem // 在途分片上下文
}

// NewAssembler 创建分片组装器。
func NewAssembler(cfg FragmentConfig) *Assembler {
	return &Assembler{
		cfg:   cfg.withDefaults(),
		items: make(map[FragmentKey]*fragmentItem),
	}
}

// Add 接收一个分片；收齐且 CRC 通过时返回完整消息，否则返回 (nil, nil)。
func (a *Assembler) Add(msg *Message) (*Message, error) {
	if msg == nil || !msg.Fragmented() {
		return nil, ErrNotFragmented
	}
	if a.cfg.MaxChunkSize > 0 && int64(len(msg.Payload)) > a.cfg.MaxChunkSize {
		return nil, fmt.Errorf("%w: chunk %d bytes > %d", ErrChunkTooLarge, len(msg.Payload), a.cfg.MaxChunkSize)
	}
	if msg.ChunkSize != uint32(len(msg.Payload)) {
		return nil, fmt.Errorf("%w: chunkSize %d != payload %d", ErrInconsistentFragment, msg.ChunkSize, len(msg.Payload))
	}
	if int64(msg.TotalSize) > a.cfg.MaxPayloadBytes {
		return nil, ErrPayloadTooLarge
	}

	key := FragmentKey{MsgType: msg.Flags.MsgType, RouteID: msg.RouteID, Seq: msg.Seq}
	now := a.cfg.Now()

	a.mu.Lock()
	defer a.mu.Unlock()

	a.sweepLocked(now)

	item, ok := a.items[key]
	if !ok {
		if len(a.items) >= a.cfg.MaxInFlight {
			return nil, ErrTooManyInFlight
		}
		count := msg.ChunkCount()
		item = &fragmentItem{
			first:      msg.Clone(),
			chunks:     make([][]byte, count),
			receivedAt: make([]bool, count),
			createdAt:  now,
		}
		a.items[key] = item
	} else if err := checkConsistent(item.first, msg); err != nil {
		delete(a.items, key)
		return nil, err
	}

	idx := int(msg.ChunkIndex)
	if idx >= len(item.chunks) {
		delete(a.items, key)
		return nil, fmt.Errorf("%w: chunkIndex %d out of range", ErrInconsistentFragment, idx)
	}
	if item.receivedAt[idx] {
		// 重复分片幂等丢弃
		return nil, nil
	}
	item.chunks[idx] = append([]byte(nil), msg.Payload...)
	item.receivedAt[idx] = true
	item.received++

	if item.received < len(item.chunks) {
		return nil, nil
	}

	var buf bytes.Buffer
	buf.Grow(int(item.first.TotalSize))
	for _, chunk := range item.chunks {
		buf.Write(chunk)
	}
	data := buf.Bytes()
	if uint32(len(data)) != item.first.TotalSize {
		delete(a.items, key)
		return nil, fmt.Errorf("%w: total size %d != %d", ErrInconsistentFragment, len(data), item.first.TotalSize)
	}
	if !VerifyCRC32(data, item.first.CRC32) {
		delete(a.items, key)
		return nil, ErrFragmentCRC
	}

	done := item.first.Clone()
	done.Payload = data
	// 完整消息不再带分片头，避免上层误判
	done.ChunkIndex = 0
	done.ChunkTotal = 0
	done.ChunkSize = 0
	done.TotalSize = 0
	done.CRC32 = 0
	delete(a.items, key)
	return done, nil
}

// checkConsistent 校验后续分片与首个分片的元数据是否一致。
func checkConsistent(first, cur *Message) error {
	if first.ChunkTotal != cur.ChunkTotal {
		return fmt.Errorf("%w: chunkTotal %d != %d", ErrInconsistentFragment, cur.ChunkTotal, first.ChunkTotal)
	}
	if first.TotalSize != cur.TotalSize {
		return fmt.Errorf("%w: totalSize %d != %d", ErrInconsistentFragment, cur.TotalSize, first.TotalSize)
	}
	if first.CRC32 != cur.CRC32 {
		return fmt.Errorf("%w: crc32 %d != %d", ErrInconsistentFragment, cur.CRC32, first.CRC32)
	}
	if first.Flags.Format != cur.Flags.Format || first.Flags.Codec != cur.Flags.Codec {
		return fmt.Errorf("%w: format/codec mismatch", ErrInconsistentFragment)
	}
	if first.RequestSeq != cur.RequestSeq {
		return fmt.Errorf("%w: requestSeq mismatch", ErrInconsistentFragment)
	}
	return nil
}

// Sweep 回收超时未收齐的分片上下文，返回回收数量。
func (a *Assembler) Sweep() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.sweepLocked(a.cfg.Now())
}

// sweepLocked 回收超时上下文；调用方需持有 a.mu。
func (a *Assembler) sweepLocked(now time.Time) int {
	n := 0
	for key, item := range a.items {
		if now.Sub(item.createdAt) > a.cfg.MessageTimeout {
			delete(a.items, key)
			n++
		}
	}
	return n
}

// InFlight 返回当前在途分片消息数。
func (a *Assembler) InFlight() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.items)
}

// Close 清空全部在途上下文。
func (a *Assembler) Close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.items = make(map[FragmentKey]*fragmentItem)
}
