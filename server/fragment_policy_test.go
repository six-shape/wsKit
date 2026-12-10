package server

import (
	"context"
	"testing"
	"time"

	"mircoServer/pkg/ws/protocol"

	"github.com/gorilla/websocket"
)

func badFragmentFrames(t *testing.T) [][]byte {
	t.Helper()
	payload := []byte("hello world")
	crc := protocol.CRC32(payload) ^ 0xffffffff // 故意错误
	chunks := [][]byte{payload[:6], payload[6:]}
	var frames [][]byte
	for i, chunk := range chunks {
		m := &protocol.Message{
			Header: protocol.Header{
				Flags:      protocol.Flags{MsgType: protocol.MsgTypeRequest},
				RouteID:    1001,
				Seq:        7,
				ChunkIndex: uint8(i),
				ChunkTotal: 1,
			},
			Payload:   chunk,
			ChunkSize: uint32(len(chunk)),
			TotalSize: uint32(len(payload)),
			CRC32:     crc,
		}
		b, err := protocol.EncodeBinaryMessage(m)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, b)
	}
	return frames
}

func sendBadFragments(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	for _, b := range badFragmentFrames(t) {
		if err := conn.WriteMessage(websocket.BinaryMessage, b); err != nil {
			t.Fatal(err)
		}
	}
}

func echoTestRoute() Route {
	return Route{
		ID:     1001,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *Session, req any) (any, error) {
			return &testResp{Greeting: "hello " + req.(*testReq).Name}, nil
		},
	}
}

func TestFragmentDropPolicySilent(t *testing.T) {
	cfg := testConfig()
	cfg.FragmentDropPolicy = "silent"
	_, ts := startServer(t, cfg, echoTestRoute())
	conn := dialWS(t, ts, "")

	sendBadFragments(t, conn)

	// silent：不应有错误响应，紧接着的正常请求应作为第一条消息返回
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	m := &protocol.Message{
		Header:  protocol.Header{Flags: protocol.Flags{MsgType: protocol.MsgTypeRequest, Format: protocol.FormatJSON}, RouteID: 1001, Seq: 9},
		Payload: []byte(`{"name":"ok"}`),
	}
	b, err := protocol.EncodeBinaryMessage(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, b); err != nil {
		t.Fatal(err)
	}
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read after silent drop: %v", err)
	}
	resp, err := protocol.DecodeBinaryMessage(data)
	if err != nil {
		t.Fatal(err)
	}
	if resp.RequestSeq != 9 {
		t.Fatalf("requestSeq = %d, want 9 (silent should not respond)", resp.RequestSeq)
	}
}

func TestFragmentDropPolicyError(t *testing.T) {
	cfg := testConfig()
	cfg.FragmentDropPolicy = "error"
	_, ts := startServer(t, cfg, echoTestRoute())
	conn := dialWS(t, ts, "")

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	sendBadFragments(t, conn)

	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	resp, err := protocol.DecodeBinaryMessage(data)
	if err != nil {
		t.Fatal(err)
	}
	result, err := protocol.DecodeResult(protocol.FormatJSON, resp.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if result.Code != int32(protocol.CodeFragmentCRC) {
		t.Fatalf("code = %d, want %d", result.Code, protocol.CodeFragmentCRC)
	}
}

func TestFragmentDropPolicyClose(t *testing.T) {
	cfg := testConfig()
	cfg.FragmentDropPolicy = "close"
	_, ts := startServer(t, cfg, echoTestRoute())
	conn := dialWS(t, ts, "")

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	sendBadFragments(t, conn)

	for {
		_, _, err := conn.ReadMessage()
		if err == nil {
			continue
		}
		if ce, ok := err.(*websocket.CloseError); ok {
			if ce.Code != 1002 {
				t.Fatalf("close code = %d, want 1002", ce.Code)
			}
			return
		}
		t.Fatalf("read err = %v", err)
	}
}

func TestInvalidFlagsRequestGetsProtocolError(t *testing.T) {
	cfg := testConfig()
	_, ts := startServer(t, cfg, echoTestRoute())
	conn := dialWS(t, ts, "")

	// 置保留位 bit9，构造非法头；request 应收到 Result{code=9} 且连接保持。
	h := protocol.Header{
		Flags:   protocol.Flags{MsgType: protocol.MsgTypeRequest, Format: protocol.FormatJSON},
		RouteID: 1001,
		Seq:     11,
	}
	frame := protocol.EncodeBaseHeader(h)
	frame[0] |= 0x02
	frame = append(frame, []byte(`{"name":"bad"}`)...)
	if err := conn.WriteMessage(websocket.BinaryMessage, frame); err != nil {
		t.Fatal(err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read invalid flags: %v", err)
	}
	resp, err := protocol.DecodeBinaryMessage(data)
	if err != nil {
		t.Fatal(err)
	}
	if resp.RequestSeq != 11 || resp.Flags.MsgType != protocol.MsgTypeResponse {
		t.Fatalf("resp = %+v", resp.Header)
	}
	result, err := protocol.DecodeResult(protocol.FormatJSON, resp.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if result.Code != int32(protocol.CodeProtocolError) {
		t.Fatalf("code = %d, want %d", result.Code, protocol.CodeProtocolError)
	}

	// 连接未断开：正常请求仍可处理。
	valid := &protocol.Message{
		Header:  protocol.Header{Flags: protocol.Flags{MsgType: protocol.MsgTypeRequest, Format: protocol.FormatJSON}, RouteID: 1001, Seq: 12},
		Payload: []byte(`{"name":"ok"}`),
	}
	b, err := protocol.EncodeBinaryMessage(valid)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, b); err != nil {
		t.Fatal(err)
	}
	_, data, err = conn.ReadMessage()
	if err != nil {
		t.Fatalf("read valid after invalid: %v", err)
	}
	resp, err = protocol.DecodeBinaryMessage(data)
	if err != nil {
		t.Fatal(err)
	}
	if resp.RequestSeq != 12 {
		t.Fatalf("requestSeq = %d, want 12", resp.RequestSeq)
	}
}
