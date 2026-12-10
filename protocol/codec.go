// 本文件定义应用层压缩算法接口、内置实现（flate/gzip/zstd/s2）、注册表与按 ID/名称分发。

package protocol

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"sync"

	"wsKit/consts"

	"github.com/klauspost/compress/flate"
	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
)

// ErrDecompressLimit 解压结果超过限制。
var ErrDecompressLimit = errors.New("ws protocol: decompressed size exceeds limit")

// Codec 应用层压缩算法接口。
type Codec interface {
	// ID 对应 Flags.Codec 的取值（0~7）
	ID() int32
	// Name 返回算法名称
	Name() string
	// Compress 压缩
	Compress(src []byte) ([]byte, error)
	// Decompress limit 为解压后最大字节数，<=0 表示不限制
	Decompress(src []byte, limit int) ([]byte, error)
}

// ---------------------------------------------------------------------------
// 内置算法实现
// ---------------------------------------------------------------------------

// noneCodec 不压缩。
type noneCodec struct{}

// ID 返回压缩算法枚举值。
func (noneCodec) ID() int32 { return int32(CodecNone) }

// Name 返回算法名称。
func (noneCodec) Name() string { return consts.CodecNone }

// Compress 原样返回。
func (noneCodec) Compress(src []byte) ([]byte, error) {
	return src, nil
}

// Decompress 原样返回，并校验解压上限。
func (noneCodec) Decompress(src []byte, limit int) ([]byte, error) {
	if limit > 0 && len(src) > limit {
		return nil, ErrDecompressLimit
	}
	return src, nil
}

// flateCodec DEFLATE 压缩。
type flateCodec struct{}

// ID 返回压缩算法枚举值。
func (flateCodec) ID() int32 { return int32(CodecFlate) }

// Name 返回算法名称。
func (flateCodec) Name() string { return consts.CodecFlate }

// Compress 使用默认级别压缩。
func (flateCodec) Compress(src []byte) ([]byte, error) {
	return compressFlate(src, 0)
}

// Decompress 解压并校验上限。
func (flateCodec) Decompress(src []byte, limit int) ([]byte, error) {
	return readLimited(flate.NewReader(bytes.NewReader(src)), limit)
}

// compressFlate 按指定级别压缩；level<=0 使用默认级别。
func compressFlate(src []byte, level int) ([]byte, error) {
	if level <= 0 {
		level = flate.DefaultCompression
	}
	var buf bytes.Buffer
	w, err := flate.NewWriter(&buf, level)
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(src); err != nil {
		_ = w.Close()
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// gzipCodec gzip 压缩。
type gzipCodec struct{}

// ID 返回压缩算法枚举值。
func (gzipCodec) ID() int32 { return int32(CodecGzip) }

// Name 返回算法名称。
func (gzipCodec) Name() string { return consts.CodecGzip }

// Compress 使用默认级别压缩。
func (gzipCodec) Compress(src []byte) ([]byte, error) {
	return compressGzip(src, 0)
}

// Decompress 解压并校验上限。
func (gzipCodec) Decompress(src []byte, limit int) ([]byte, error) {
	r, err := gzip.NewReader(bytes.NewReader(src))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return readLimited(r, limit)
}

// compressGzip 按指定级别压缩；level<=0 使用默认级别。
func compressGzip(src []byte, level int) ([]byte, error) {
	if level <= 0 {
		level = gzip.DefaultCompression
	}
	var buf bytes.Buffer
	w, err := gzip.NewWriterLevel(&buf, level)
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(src); err != nil {
		_ = w.Close()
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// zstdCodec zstd 压缩。
type zstdCodec struct{}

// ID 返回压缩算法枚举值。
func (zstdCodec) ID() int32 { return int32(CodecZstd) }

// Name 返回算法名称。
func (zstdCodec) Name() string { return consts.CodecZstd }

// Compress 使用默认级别压缩。
func (zstdCodec) Compress(src []byte) ([]byte, error) {
	return compressZstd(src, 0)
}

// Decompress 流式解压并限长，避免压缩炸弹。
func (zstdCodec) Decompress(src []byte, limit int) ([]byte, error) {
	// Decoder 复用，减少每次分配。
	d := zstdDecPool.Get().(*zstd.Decoder)
	defer zstdDecPool.Put(d)
	if err := d.Reset(bytes.NewReader(src)); err != nil {
		return nil, err
	}
	// 复用池中的 Decoder 不能 Close，否则归还后不可再用。
	return readAllLimited(d, limit)
}

// zstdDecPool zstd Decoder 复用池；单并发解码，避免内部额外 goroutine。
var zstdDecPool = sync.Pool{
	New: func() any {
		d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
		if err != nil {
			panic(err)
		}
		return d
	},
}

// zstd 按压缩级别复用 Encoder。
var (
	zstdPoolMu sync.Mutex             // 保护 zstdPools
	zstdPools  = map[int]*sync.Pool{} // 压缩级别 -> Encoder 池
)

// zstdPool 返回指定级别的 Encoder 池。
func zstdPool(level int) *sync.Pool {
	zstdPoolMu.Lock()
	defer zstdPoolMu.Unlock()
	if p := zstdPools[level]; p != nil {
		return p
	}
	p := &sync.Pool{
		New: func() any {
			opts := make([]zstd.EOption, 0, 1)
			if level > 0 {
				opts = append(opts, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(level)))
			}
			w, err := zstd.NewWriter(nil, opts...)
			if err != nil {
				panic(err)
			}
			return w
		},
	}
	zstdPools[level] = p
	return p
}

// compressZstd 按指定级别压缩；level<=0 使用默认级别。
func compressZstd(src []byte, level int) ([]byte, error) {
	pool := zstdPool(level)
	w := pool.Get().(*zstd.Encoder)
	defer pool.Put(w)
	return w.EncodeAll(src, nil), nil
}

// s2Codec s2 压缩。
type s2Codec struct{}

// ID 返回压缩算法枚举值。
func (s2Codec) ID() int32 { return int32(CodecS2) }

// Name 返回算法名称。
func (s2Codec) Name() string { return consts.CodecS2 }

// Compress 使用 s2 压缩。
func (s2Codec) Compress(src []byte) ([]byte, error) {
	var buf bytes.Buffer
	w := s2.NewWriter(&buf)
	if _, err := w.Write(src); err != nil {
		_ = w.Close()
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Decompress 解压并校验上限。
func (s2Codec) Decompress(src []byte, limit int) ([]byte, error) {
	return readLimited(s2.NewReader(bytes.NewReader(src)), limit)
}

// readLimited 读取并在结束时关闭 r。
func readLimited(r io.Reader, limit int) ([]byte, error) {
	if c, ok := r.(io.Closer); ok {
		defer c.Close()
	}
	return readAllLimited(r, limit)
}

// readAllLimited 读取但不关闭 r，供复用型 Decoder 使用。
func readAllLimited(r io.Reader, limit int) ([]byte, error) {
	if limit <= 0 {
		return io.ReadAll(r)
	}
	b, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(b) > limit {
		return nil, ErrDecompressLimit
	}
	return b, nil
}

// CompressLevel 按指定压缩级别压缩；level<=0 使用算法默认级别。
// 仅 flate/gzip/zstd 支持级别，其余算法忽略 level。
func CompressLevel(codec CodecType, src []byte, level int) ([]byte, error) {
	switch codec {
	case CodecNone:
		return src, nil
	case CodecFlate:
		return compressFlate(src, level)
	case CodecGzip:
		return compressGzip(src, level)
	case CodecZstd:
		return compressZstd(src, level)
	default:
		return Compress(codec, src)
	}
}

// ---------------------------------------------------------------------------
// 压缩算法注册表
// ---------------------------------------------------------------------------

var (
	codecMu sync.RWMutex         // 保护注册表
	codecs  = map[int32]Codec{}  // ID -> 算法
	byName  = map[string]Codec{} // 名称 -> 算法
)

// init 注册全部内置算法。
func init() {
	for _, c := range []Codec{noneCodec{}, flateCodec{}, gzipCodec{}, zstdCodec{}, s2Codec{}} {
		RegisterCodec(c)
	}
}

// RegisterCodec 注册压缩算法（同 ID/名称覆盖）。
func RegisterCodec(c Codec) {
	if c == nil {
		return
	}
	codecMu.Lock()
	defer codecMu.Unlock()
	codecs[c.ID()] = c
	byName[c.Name()] = c
}

// CodecByID 按 ID 查找压缩算法，未注册返回 nil。
func CodecByID(id int32) Codec {
	codecMu.RLock()
	defer codecMu.RUnlock()
	return codecs[id]
}

// CodecByName 按名称查找压缩算法，未注册返回 nil。
func CodecByName(name string) Codec {
	codecMu.RLock()
	defer codecMu.RUnlock()
	return byName[name]
}

// HasCodec 判断名称是否已注册（none 恒为 true）。
func HasCodec(name string) bool {
	if name == "" || name == consts.CodecNone {
		return true
	}
	return CodecByName(name) != nil
}

// CodecTypeFor 把 Codec 名称映射为 Flags.Codec 取值；未知名称回退 none。
func CodecTypeFor(name string) (CodecType, bool) {
	if name == "" || name == consts.CodecNone {
		return CodecNone, true
	}
	c := CodecByName(name)
	if c == nil || c.ID() < 0 || c.ID() > 7 {
		return CodecNone, false
	}
	return CodecType(c.ID()), true
}

// Compress 按 CodecType 压缩；未注册返回错误。
func Compress(codec CodecType, src []byte) ([]byte, error) {
	if codec == CodecNone {
		return src, nil
	}
	c := CodecByID(int32(codec))
	if c == nil {
		return nil, fmt.Errorf("ws protocol: codec %s not registered", codec)
	}
	return c.Compress(src)
}

// Decompress 按 CodecType 解压。
func Decompress(codec CodecType, src []byte, limit int) ([]byte, error) {
	if codec == CodecNone {
		return noneCodec{}.Decompress(src, limit)
	}
	c := CodecByID(int32(codec))
	if c == nil {
		return nil, fmt.Errorf("ws protocol: codec %s not registered", codec)
	}
	return c.Decompress(src, limit)
}
