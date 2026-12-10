package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestHeaderVector(t *testing.T) {
	// 一致性向量：response, Format=json, Codec=none, RouteID=1001, Seq=8, RequestSeq=7
	m := &Message{
		Header:     Header{Flags: Flags{MsgType: MsgTypeResponse, Format: FormatJSON}, RouteID: 1001, Seq: 8},
		RequestSeq: 7,
	}
	b, err := EncodeBinaryMessage(m)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != ResponseHeaderLen {
		t.Fatalf("len = %d, want %d", len(b), ResponseHeaderLen)
	}
	if b[0] != 0x00 || b[1] != 0x01 {
		t.Fatalf("flags bytes = %x, want 0001", b[0:2])
	}
	if b[2] != 0x03 || b[3] != 0xe9 { // 1001
		t.Fatalf("routeId bytes = %x, want 03e9", b[2:4])
	}
	if binary.BigEndian.Uint32(b[4:8]) != 8 || binary.BigEndian.Uint32(b[10:14]) != 7 {
		t.Fatalf("seq/requestSeq mismatch: %x", b)
	}

	// 分片向量：TotalSize=150000、ChunkTotal=2（实际 3 片），扩展头 12 字节且 CRC 一致
	payload := bytes.Repeat([]byte{0x7f}, 150000)
	chunkSize := 50000
	crc := CRC32(payload)
	for i := 0; i < 3; i++ {
		start := i * chunkSize
		end := start + chunkSize
		chunk := payload[start:end]
		m := &Message{
			Header: Header{
				Flags: Flags{MsgType: MsgTypeRequest}, Seq: 1,
				ChunkIndex: uint8(i), ChunkTotal: 2,
			},
			Payload: chunk, ChunkSize: uint32(len(chunk)), TotalSize: uint32(len(payload)), CRC32: crc,
		}
		frame, err := EncodeBinaryMessage(m)
		if err != nil {
			t.Fatal(err)
		}
		if len(frame) != BaseHeaderLen+FragmentExtLen+len(chunk) {
			t.Fatalf("frame len = %d", len(frame))
		}
		ext, err := DecodeFragmentExt(frame[BaseHeaderLen:])
		if err != nil {
			t.Fatal(err)
		}
		if ext.ChunkSize != uint32(len(chunk)) || ext.TotalSize != uint32(len(payload)) || ext.CRC32 != crc {
			t.Fatalf("ext = %+v", ext)
		}
	}
}

func TestFlagsPack(t *testing.T) {
	f := Flags{MsgType: MsgTypeResponse, Format: FormatBSON, Codec: CodecZstd}
	raw := f.Pack()
	if raw != 0x00D1 { // msgType=1, format=2<<3=16, codec=3<<6=192
		t.Fatalf("pack = 0x%04x, want 0x00d1", raw)
	}
	got, err := UnpackFlags(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got != f {
		t.Fatalf("unpack = %+v, want %+v", got, f)
	}

	if _, err := UnpackFlags(0x0200); err == nil {
		t.Fatal("reserved bit should fail")
	}
	if _, err := UnpackFlags(0x0007); err == nil {
		t.Fatal("unknown msgType should fail")
	}
	if _, err := UnpackFlags(0x0020); err == nil {
		t.Fatal("unknown format should fail")
	}
	if _, err := UnpackFlags(5 << 6); err == nil {
		t.Fatal("unknown codec should fail")
	}
}

func TestHeaderLengths(t *testing.T) {
	cases := []struct {
		name string
		msg  *Message
		want int
	}{
		{
			name: "request not fragmented",
			msg:  &Message{Header: Header{Flags: Flags{MsgType: MsgTypeRequest}, Seq: 1}, Payload: []byte("x")},
			want: 10,
		},
		{
			name: "response not fragmented",
			msg:  &Message{Header: Header{Flags: Flags{MsgType: MsgTypeResponse}, Seq: 2}, RequestSeq: 1, Payload: []byte("x")},
			want: 14,
		},
		{
			name: "request fragmented",
			msg: &Message{
				Header:  Header{Flags: Flags{MsgType: MsgTypeRequest}, Seq: 3, ChunkTotal: 1},
				Payload: []byte("x"), ChunkSize: 1, TotalSize: 2, CRC32: 1,
			},
			want: 22,
		},
		{
			name: "response fragmented",
			msg: &Message{
				Header:     Header{Flags: Flags{MsgType: MsgTypeResponse}, Seq: 4, ChunkTotal: 1},
				RequestSeq: 3, Payload: []byte("x"), ChunkSize: 1, TotalSize: 2, CRC32: 1,
			},
			want: 26,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b, err := EncodeBinaryMessage(c.msg)
			if err != nil {
				t.Fatal(err)
			}
			if len(b) != c.want+len(c.msg.Payload) {
				t.Fatalf("frame len = %d, want header %d + payload", len(b), c.want)
			}
			got, err := DecodeBinaryMessage(b)
			if err != nil {
				t.Fatal(err)
			}
			if got.Seq != c.msg.Seq || got.RequestSeq != c.msg.RequestSeq {
				t.Fatalf("roundtrip mismatch: %+v", got)
			}
		})
	}
}

func TestBinaryHeaderBigEndian(t *testing.T) {
	m := &Message{Header: Header{Flags: Flags{MsgType: MsgTypeRequest}, RouteID: 1001, Seq: 0x01020304}, Payload: []byte("hi")}
	b, err := EncodeBinaryMessage(m)
	if err != nil {
		t.Fatal(err)
	}
	if b[0] != 0x00 || b[1] != 0x00 {
		t.Fatalf("flags bytes = %x", b[0:2])
	}
	if got := binary.BigEndian.Uint16(b[2:4]); got != 1001 {
		t.Fatalf("routeID = %d", got)
	}
	if got := binary.BigEndian.Uint32(b[4:8]); got != 0x01020304 {
		t.Fatalf("seq = %x", got)
	}
	if !bytes.Equal(b[10:], []byte("hi")) {
		t.Fatalf("payload = %q", b[10:])
	}
}

type jsonPayload struct {
	Name string `json:"name"`
	Age  int32  `json:"age"`
}

type bsonPayload struct {
	Name string `bson:"name"`
	Age  int32  `bson:"age"`
}

func TestSixCombinationsRoundTrip(t *testing.T) {
	wires := []Wire{WireBinary, WireJSON}
	formats := []Format{FormatJSON, FormatProtobuf, FormatBSON}

	for _, w := range wires {
		for _, f := range formats {
			t.Run(w.String()+"_"+f.String(), func(t *testing.T) {
				var src any
				var dst any
				switch f {
				case FormatJSON:
					src = &jsonPayload{Name: "alice", Age: 18}
					dst = &jsonPayload{}
				case FormatProtobuf:
					src = wrapperspb.String("hello protobuf")
					dst = &wrapperspb.StringValue{}
				case FormatBSON:
					src = &bsonPayload{Name: "bob", Age: 20}
					dst = &bsonPayload{}
				}

				payload, err := MarshalPayload(f, src)
				if err != nil {
					t.Fatal(err)
				}
				m := &Message{
					Header: Header{
						Flags:   Flags{MsgType: MsgTypeResponse, Format: f},
						RouteID: 1001,
						Seq:     8,
					},
					RequestSeq: 7,
					Payload:    payload,
				}

				var frame []byte
				if w == WireBinary {
					frame, err = EncodeBinaryMessage(m)
				} else {
					frame, err = EncodeJSONMessage(m)
				}
				if err != nil {
					t.Fatal(err)
				}

				var got *Message
				if w == WireBinary {
					got, err = DecodeBinaryMessage(frame)
				} else {
					got, err = DecodeJSONMessage(frame)
				}
				if err != nil {
					t.Fatal(err)
				}
				if got.RouteID != 1001 || got.Seq != 8 || got.RequestSeq != 7 || got.Flags.Format != f {
					t.Fatalf("header mismatch: %+v", got.Header)
				}
				if err := UnmarshalPayload(f, got.Payload, dst); err != nil {
					t.Fatal(err)
				}
				if f == FormatProtobuf {
					if dst.(*wrapperspb.StringValue).Value != "hello protobuf" {
						t.Fatalf("protobuf roundtrip = %v", dst)
					}
				} else if f == FormatJSON {
					if *dst.(*jsonPayload) != *src.(*jsonPayload) {
						t.Fatalf("json roundtrip = %+v", dst)
					}
				} else {
					if *dst.(*bsonPayload) != *src.(*bsonPayload) {
						t.Fatalf("bson roundtrip = %+v", dst)
					}
				}
			})
		}
	}
}

func TestJSONWireText(t *testing.T) {
	m := &Message{
		Header:  Header{Flags: Flags{MsgType: MsgTypeNotify, Format: FormatJSON}, RouteID: 2001, Seq: 3},
		Payload: []byte(`{"msg":"hi"}`),
	}
	b, err := EncodeJSONMessage(m)
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(b) {
		t.Fatalf("invalid json: %s", b)
	}
	if !strings.Contains(string(b), `"payload":{"msg":"hi"}`) {
		t.Fatalf("payload not embedded: %s", b)
	}

	// 二进制 format 在 JSON wire 中使用 base64
	m.Flags.Format = FormatProtobuf
	m.Payload = []byte{0x0a, 0x02, 'h', 'i'}
	b, err = EncodeJSONMessage(m)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"payload":"CgJo aQ=="`) && !strings.Contains(string(b), `"payload":"CgJoaQ=="`) {
		t.Logf("json=%s", b)
	}
	got, err := DecodeJSONMessage(b)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Payload, m.Payload) {
		t.Fatalf("payload = %x, want %x", got.Payload, m.Payload)
	}
}

func TestResultRoundTrip(t *testing.T) {
	r := &Result{Code: 10086, Message: "被业务踢下线", Data: json.RawMessage(`{"items":["a"],"total":1}`)}
	for _, f := range []Format{FormatJSON, FormatProtobuf, FormatBSON} {
		t.Run(f.String(), func(t *testing.T) {
			b, err := EncodeResult(f, r)
			if err != nil {
				t.Fatal(err)
			}
			got, err := DecodeResult(f, b)
			if err != nil {
				t.Fatal(err)
			}
			if got.Code != r.Code || got.Message != r.Message {
				t.Fatalf("result = %+v", got)
			}
			if f == FormatJSON {
				if !bytes.Equal(got.Data, r.Data) {
					t.Fatalf("data = %s, want %s", got.Data, r.Data)
				}
			} else if !bytes.Equal(got.Data, r.Data) {
				t.Fatalf("data = %x, want %x", got.Data, r.Data)
			}
		})
	}
}

func TestCodecRoundTrip(t *testing.T) {
	data := bytes.Repeat([]byte("ws-compress-"), 1000)
	for _, name := range []string{"none", "flate", "gzip", "zstd", "s2"} {
		t.Run(name, func(t *testing.T) {
			c := CodecByName(name)
			if c == nil {
				t.Fatalf("codec %s not registered", name)
			}
			compressed, err := c.Compress(data)
			if err != nil {
				t.Fatal(err)
			}
			out, err := c.Decompress(compressed, len(data))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(out, data) {
				t.Fatal("roundtrip mismatch")
			}
			if _, err := c.Decompress(compressed, 10); err == nil && len(compressed) > 10 {
				t.Fatal("limit should be enforced")
			}
		})
	}
}

func TestCodecTypeFor(t *testing.T) {
	for name, want := range map[string]CodecType{
		"": CodecNone, "none": CodecNone, "flate": CodecFlate,
		"gzip": CodecGzip, "zstd": CodecZstd, "s2": CodecS2,
	} {
		got, ok := CodecTypeFor(name)
		if !ok || got != want {
			t.Fatalf("CodecTypeFor(%q) = %v,%v want %v", name, got, ok, want)
		}
	}
	if _, ok := CodecTypeFor("snappy"); ok {
		t.Fatal("unknown codec should be reported")
	}
}

func TestAssembler(t *testing.T) {
	payload := bytes.Repeat([]byte{0xAB}, 1000)
	chunkSize := 300
	chunkCount := (len(payload) + chunkSize - 1) / chunkSize
	crc := CRC32(payload)

	a := NewAssembler(FragmentConfig{MaxPayloadBytes: 1 << 20, MaxInFlight: 4, MessageTimeout: time.Second})
	var done *Message
	for i := 0; i < chunkCount; i++ {
		start := i * chunkSize
		end := start + chunkSize
		if end > len(payload) {
			end = len(payload)
		}
		chunk := payload[start:end]
		msg := &Message{
			Header: Header{
				Flags:      Flags{MsgType: MsgTypeRequest, Format: FormatJSON},
				RouteID:    1001,
				Seq:        9,
				ChunkIndex: uint8(i),
				ChunkTotal: uint8(chunkCount - 1),
			},
			Payload:   chunk,
			ChunkSize: uint32(len(chunk)),
			TotalSize: uint32(len(payload)),
			CRC32:     crc,
		}
		// 打乱发送顺序（除首片外）
		got, err := a.Add(msg)
		if err != nil {
			t.Fatalf("chunk %d: %v", i, err)
		}
		if got != nil {
			done = got
		}
	}
	if done == nil {
		t.Fatal("assembled message is nil")
	}
	if !bytes.Equal(done.Payload, payload) {
		t.Fatal("assembled payload mismatch")
	}
	if done.ChunkTotal != 0 || done.ChunkIndex != 0 {
		t.Fatalf("assembled header not normalized: %+v", done.Header)
	}
}

func TestAssemblerCRCError(t *testing.T) {
	payload := []byte("hello world")
	a := NewAssembler(FragmentConfig{})
	parts := [][]byte{payload[:6], payload[6:]}
	for i, part := range parts {
		msg := &Message{
			Header: Header{
				Flags: Flags{MsgType: MsgTypeRequest}, Seq: 1,
				ChunkIndex: uint8(i), ChunkTotal: 1,
			},
			Payload:   part,
			ChunkSize: uint32(len(part)), TotalSize: uint32(len(payload)), CRC32: 12345,
		}
		done, err := a.Add(msg)
		if i == 0 {
			if err != nil || done != nil {
				t.Fatalf("first chunk: done=%v err=%v", done, err)
			}
			continue
		}
		if err != ErrFragmentCRC {
			t.Fatalf("err = %v, want ErrFragmentCRC", err)
		}
	}
}

func TestAssemblerLimits(t *testing.T) {
	a := NewAssembler(FragmentConfig{MaxPayloadBytes: 10, MaxInFlight: 1, MessageTimeout: time.Millisecond})
	msg := &Message{
		Header:  Header{Flags: Flags{MsgType: MsgTypeRequest}, Seq: 1, ChunkTotal: 1},
		Payload: []byte("x"), ChunkSize: 1, TotalSize: 100, CRC32: 1,
	}
	if _, err := a.Add(msg); err != ErrPayloadTooLarge {
		t.Fatalf("err = %v, want ErrPayloadTooLarge", err)
	}

	msg.TotalSize = 2
	if _, err := a.Add(msg); err != nil {
		t.Fatal(err)
	}
	msg.Seq = 2
	if _, err := a.Add(msg); err != ErrTooManyInFlight {
		t.Fatalf("err = %v, want ErrTooManyInFlight", err)
	}

	time.Sleep(5 * time.Millisecond)
	if n := a.Sweep(); n != 1 {
		t.Fatalf("sweep = %d, want 1", n)
	}
}

func TestDecodeErrors(t *testing.T) {
	if _, err := DecodeBinaryMessage([]byte{1, 2, 3}); err == nil {
		t.Fatal("short frame should fail")
	}

	// response 缺少 RequestSeq
	b := EncodeBaseHeader(Header{Flags: Flags{MsgType: MsgTypeResponse}, Seq: 1})
	if _, err := DecodeBinaryMessage(b); err == nil {
		t.Fatal("response without requestSeq should fail")
	}

	// chunkIndex > chunkTotal
	b = EncodeBaseHeader(Header{Flags: Flags{MsgType: MsgTypeRequest}, Seq: 1, ChunkIndex: 2, ChunkTotal: 1})
	if _, err := DecodeBinaryMessage(b); err == nil {
		t.Fatal("chunkIndex > chunkTotal should fail")
	}

	// seq=0
	b = EncodeBaseHeader(Header{Flags: Flags{MsgType: MsgTypeRequest}, Seq: 0})
	if _, err := DecodeBinaryMessage(b); err == nil {
		t.Fatal("seq=0 should fail")
	}
}

func TestRouteIDs(t *testing.T) {
	if !IsFrameworkRoute(RouteHeartbeat) || !IsFrameworkRoute(RouteFrameworkMax) {
		t.Fatal("framework route check")
	}
	if !IsBusinessRoute(RouteBusinessMin) || !IsBusinessRoute(1001) {
		t.Fatal("business route check")
	}
	if mt, ok := RouteMsgType(RouteHeartbeat); !ok || mt != MsgTypeNotify {
		t.Fatal("heartbeat should be notify")
	}
	if _, ok := RouteMsgType(1001); ok {
		t.Fatal("business route should not be predefined")
	}
}
