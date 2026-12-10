package protocol

import (
	"bytes"
	"errors"
	"testing"
)

func TestAssemblerRejectsChunkTooLarge(t *testing.T) {
	a := NewAssembler(FragmentConfig{
		MaxPayloadBytes: 1 << 20,
		MaxChunkSize:    4,
		MaxInFlight:     2,
	})
	m := &Message{
		Header:    Header{Flags: Flags{MsgType: MsgTypeRequest}, Seq: 1, ChunkTotal: 1},
		Payload:   []byte("12345"),
		ChunkSize: 5,
		TotalSize: 10,
		CRC32:     1,
	}
	if _, err := a.Add(m); !errors.Is(err, ErrChunkTooLarge) {
		t.Fatalf("err = %v, want ErrChunkTooLarge", err)
	}
}

func TestCompressLevelRoundTrip(t *testing.T) {
	for _, codec := range []CodecType{CodecFlate, CodecGzip, CodecZstd} {
		src := bytes.Repeat([]byte("compress-level-"), 500)
		out, err := CompressLevel(codec, src, 5)
		if err != nil {
			t.Fatalf("%s compress: %v", codec, err)
		}
		if len(out) >= len(src) {
			t.Fatalf("%s compressed %d >= %d", codec, len(out), len(src))
		}
		got, err := Decompress(codec, out, len(src))
		if err != nil {
			t.Fatalf("%s decompress: %v", codec, err)
		}
		if !bytes.Equal(got, src) {
			t.Fatalf("%s roundtrip mismatch", codec)
		}
	}
}

func TestRegisterReasonAndCloseCode(t *testing.T) {
	const code = int32(10086)
	RegisterReason(code, "KICKED_BY_BIZ", 4002, "被业务踢下线")

	r, ok := ReasonOf(code)
	if !ok || r.Name != "KICKED_BY_BIZ" || r.Message != "被业务踢下线" {
		t.Fatalf("reason = %+v, ok = %v", r, ok)
	}
	if got := CloseCodeFor(code); got != 4002 {
		t.Fatalf("closeCode = %d, want 4002", got)
	}
	if got := MessageFor(code); got != "被业务踢下线" {
		t.Fatalf("message = %q", got)
	}
	if got := CloseCodeFor(999999); got != CloseInternalError {
		t.Fatalf("unregistered closeCode = %d, want %d", got, CloseInternalError)
	}
}

func TestPeekHeaderIgnoresFlagsValidation(t *testing.T) {
	h := Header{
		Flags:   Flags{MsgType: MsgTypeRequest, Format: FormatJSON},
		RouteID: 1001,
		Seq:     7,
	}
	b := EncodeBaseHeader(h)
	b[0] |= 0x02 // 置 bit9 保留位，正常解码会失败

	got, ok := PeekHeader(b)
	if !ok {
		t.Fatal("peek failed")
	}
	if got.RouteID != 1001 || got.Seq != 7 || got.Flags.MsgType != MsgTypeRequest {
		t.Fatalf("peek = %+v", got)
	}
}

// zstd Decoder 复用后仍能正确解压，且限长生效。
func TestZstdDecoderReuse(t *testing.T) {
	src := bytes.Repeat([]byte("ws-zstd-pool-"), 500)
	for i := 0; i < 20; i++ {
		comp, err := Compress(CodecZstd, src)
		if err != nil {
			t.Fatalf("compress #%d: %v", i, err)
		}
		got, err := Decompress(CodecZstd, comp, len(src)+64)
		if err != nil {
			t.Fatalf("decompress #%d: %v", i, err)
		}
		if !bytes.Equal(got, src) {
			t.Fatalf("roundtrip #%d mismatch", i)
		}
	}

	comp, err := Compress(CodecZstd, src)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decompress(CodecZstd, comp, 16); !errors.Is(err, ErrDecompressLimit) {
		t.Fatalf("limit err = %v, want ErrDecompressLimit", err)
	}
}
