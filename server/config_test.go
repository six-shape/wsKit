package server

import (
	"testing"

	"mircoServer/pkg/ws/protocol"
)

func TestConfigValidate(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{
			name: "chunk larger than frame",
			cfg:  Config{MaxFrameSize: 1000, MaxChunkSize: 1000},
		},
		{
			name: "payload larger than 256 chunks",
			cfg:  Config{MaxChunkSize: 64, MaxPayloadBytes: 256*64 + 1, MaxFrameSize: 4096},
		},
		{
			name: "decompress smaller than payload",
			cfg:  Config{MaxPayloadBytes: 1024, MaxDecompressSize: 512},
		},
		{
			name: "bad wire",
			cfg:  Config{DefaultWire: "text"},
		},
		{
			name: "bad ordering",
			cfg:  Config{DefaultOrdering: "random"},
		},
		{
			name: "bad per-route decompress",
			cfg: Config{
				MaxPayloadBytes: 2048,
				Compression: CompressionConfig{
					PerRoute: map[uint16]RouteCompression{1001: {MaxDecompressSize: 1024}},
				},
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := c.cfg.WithDefaults()
			if err := cfg.Validate(); err == nil {
				t.Fatalf("config should be invalid: %+v", c.cfg)
			}
		})
	}

	if err := (Config{}).WithDefaults().Validate(); err != nil {
		t.Fatalf("default config should be valid: %v", err)
	}
}

func TestCodecPolicyThreshold(t *testing.T) {
	srv := newServerWithConfig(Config{
		Compression: CompressionConfig{Enable: true, Mode: "gzip", MinSize: 1024},
	})
	if got := srv.codecFor(1001, 500); got != protocol.CodecNone {
		t.Fatalf("small payload codec = %s, want none", got)
	}
	if got := srv.codecFor(1001, 2048); got != protocol.CodecGzip {
		t.Fatalf("large payload codec = %s, want gzip", got)
	}

	zero := int64(0)
	srv = newServerWithConfig(Config{
		Compression: CompressionConfig{
			Enable:  true,
			Mode:    "gzip",
			MinSize: 1024,
			PerRoute: map[uint16]RouteCompression{
				1001: {MinSize: &zero},
			},
		},
	})
	if got := srv.codecFor(1001, 4096); got != protocol.CodecNone {
		t.Fatalf("per-route minSize=0 codec = %s, want none", got)
	}

	srv = newServerWithConfig(Config{
		Compression: CompressionConfig{
			Enable: true,
			Mode:   "gzip",
			PerRoute: map[uint16]RouteCompression{
				1003: {Mode: "zstd"},
			},
		},
	})
	if got := srv.codecFor(1003, 4096); got != protocol.CodecZstd {
		t.Fatalf("per-route mode codec = %s, want zstd", got)
	}

	srv = newServerWithConfig(Config{
		Compression: CompressionConfig{Enable: true, Mode: "unknown-codec"},
	})
	if got := srv.codecFor(1001, 4096); got != protocol.CodecNone {
		t.Fatalf("unknown codec should fallback none, got %s", got)
	}
}

func TestCompressionDisabled(t *testing.T) {
	srv := newServerWithConfig(Config{})
	if got := srv.codecFor(1001, 4096); got != protocol.CodecNone {
		t.Fatalf("codec = %s, want none by default", got)
	}
}

func TestCustomCodecRegistration(t *testing.T) {
	protocol.RegisterCodec(xorCodec{})
	ct, ok := protocol.CodecTypeFor("xor")
	if !ok || ct != protocol.CodecType(6) {
		t.Fatalf("CodecTypeFor(xor) = %v,%v", ct, ok)
	}

	srv := newServerWithConfig(Config{Compression: CompressionConfig{Enable: true, Mode: "xor", MinSize: 0}})
	if got := srv.codecFor(1001, 4096); got != protocol.CodecType(6) {
		t.Fatalf("codecFor = %s, want xor", got)
	}
}

// xorCodec 自定义 Codec 示例（仅用于测试注册中心）。
type xorCodec struct{}

func (xorCodec) ID() int32    { return 6 }
func (xorCodec) Name() string { return "xor" }
func (xorCodec) Compress(src []byte) ([]byte, error) {
	out := make([]byte, len(src))
	for i, b := range src {
		out[i] = b ^ 0x5A
	}
	return out, nil
}
func (xorCodec) Decompress(src []byte, limit int) ([]byte, error) {
	if limit > 0 && len(src) > limit {
		return nil, protocol.ErrDecompressLimit
	}
	return xorCodec{}.Compress(src)
}

func TestPerRouteDecompressLimit(t *testing.T) {
	srv := newServerWithConfig(Config{
		MaxPayloadBytes:   1024,
		MaxDecompressSize: 4096,
		Compression: CompressionConfig{
			PerRoute: map[uint16]RouteCompression{
				1001: {MaxDecompressSize: 65536},
			},
		},
	})
	if got := srv.decompressLimit(9999); got != 4096 {
		t.Fatalf("global limit = %d", got)
	}
	if got := srv.decompressLimit(1001); got != 65536 {
		t.Fatalf("per-route limit = %d", got)
	}
}

func TestNoFragmentPolicy(t *testing.T) {
	srv := newServerWithConfig(Config{
		MaxChunkSize:      64,
		MaxPayloadBytes:   8192,
		MaxDecompressSize: 8192,
		Compression: CompressionConfig{
			PerRoute: map[uint16]RouteCompression{1001: {NoFragment: true}},
		},
	})
	sess := newSession(srv, nil, protocol.WireBinary, protocol.FormatJSON, protocol.CodecNone)

	payload := make([]byte, 200)
	flags := protocol.Flags{MsgType: protocol.MsgTypeNotify, Format: protocol.FormatJSON}
	if _, err := sess.buildFrames(flags, 1001, payload, 0); err == nil {
		t.Fatal("fragmentation should be rejected by policy")
	}
	if frames, err := sess.buildFrames(flags, 1002, payload, 0); err != nil || len(frames) == 0 {
		t.Fatalf("route 1002 should allow fragmentation: %v", err)
	}
}
