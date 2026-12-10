package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"mircoServer/pkg/ws"
	"mircoServer/pkg/ws/protocol"

	"github.com/gorilla/websocket"
)

type testReq struct {
	Name string `json:"name"`
}

type testResp struct {
	Greeting string `json:"greeting"`
}

// regReq / regResp 用于验证消息原型注册。
type regReq struct {
	Name string `json:"name"`
}

func (regReq) RouteID() uint16      { return 1101 }
func (regReq) Instance() ws.Message { return &regReq{} }

type regResp struct {
	Greeting string `json:"greeting"`
}

func (regResp) RouteID() uint16      { return 1101 }
func (regResp) Instance() ws.Message { return &regResp{} }

func boolPtr(v bool) *bool { return &v }

func testConfig() Config {
	return Config{
		SubProtocol:         "ws.v1",
		AllowedOrigins:      []string{"*"},
		DefaultWire:         "binary",
		DefaultFormat:       "json",
		HeartbeatInterval:   10 * time.Second,
		LoginTimeout:        time.Minute,
		KickUnauthenticated: boolPtr(true),
	}
}

// newServerWithConfig 以完整 Config 创建测试用服务端。
func newServerWithConfig(cfg Config) *Server { return New(WithConfig(cfg)) }

// registerHandler 测试辅助：注册失败直接终止用例。
func registerHandler(t *testing.T, srv *Server, routeID uint16, handler Handler, opts ...RouteOption) {
	t.Helper()
	if err := srv.RegisterHandler(routeID, handler, opts...); err != nil {
		t.Fatalf("register handler %d: %v", routeID, err)
	}
}

func startServer(t *testing.T, cfg Config, routes ...Route) (*Server, *httptest.Server) {
	t.Helper()
	srv := newServerWithConfig(cfg)
	if err := srv.ConfigError(); err != nil {
		t.Fatalf("config: %v", err)
	}
	if err := srv.Register(routes...); err != nil {
		t.Fatalf("register: %v", err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		srv.Close()
	})
	return srv, ts
}

func dialWS(t *testing.T, ts *httptest.Server, query string) *websocket.Conn {
	t.Helper()
	url := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	if query != "" {
		url += "?" + query
	}
	dialer := websocket.Dialer{Subprotocols: []string{"ws.v1"}}
	conn, _, err := dialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func encodeFrame(t *testing.T, wire protocol.Wire, m *protocol.Message) (int, []byte) {
	t.Helper()
	if wire == protocol.WireJSON {
		b, err := protocol.EncodeJSONMessage(m)
		if err != nil {
			t.Fatalf("encode json: %v", err)
		}
		return websocket.TextMessage, b
	}
	b, err := protocol.EncodeBinaryMessage(m)
	if err != nil {
		t.Fatalf("encode binary: %v", err)
	}
	return websocket.BinaryMessage, b
}

func writeMessage(t *testing.T, conn *websocket.Conn, wire protocol.Wire, mt protocol.MsgType, routeID uint16, seq, reqSeq uint32, payload []byte, codec protocol.CodecType, chunkSize int) {
	t.Helper()
	flags := protocol.Flags{MsgType: mt, Format: protocol.FormatJSON, Codec: codec}

	if chunkSize > 0 && len(payload) > chunkSize {
		count := (len(payload) + chunkSize - 1) / chunkSize
		crc := protocol.CRC32(payload)
		for i := 0; i < count; i++ {
			start := i * chunkSize
			end := start + chunkSize
			if end > len(payload) {
				end = len(payload)
			}
			m := &protocol.Message{
				Header: protocol.Header{
					Flags: flags, RouteID: routeID, Seq: seq,
					ChunkIndex: uint8(i), ChunkTotal: uint8(count - 1),
				},
				RequestSeq: reqSeq,
				Payload:    payload[start:end],
				ChunkSize:  uint32(end - start),
				TotalSize:  uint32(len(payload)),
				CRC32:      crc,
			}
			ft, b := encodeFrame(t, wire, m)
			if err := conn.WriteMessage(ft, b); err != nil {
				t.Fatalf("write chunk: %v", err)
			}
		}
		return
	}

	m := &protocol.Message{
		Header:  protocol.Header{Flags: flags, RouteID: routeID, Seq: seq},
		Payload: payload,
	}
	if mt == protocol.MsgTypeResponse {
		m.RequestSeq = reqSeq
	}
	ft, b := encodeFrame(t, wire, m)
	if err := conn.WriteMessage(ft, b); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func readFrame(t *testing.T, conn *websocket.Conn, wire protocol.Wire) (*protocol.Message, error) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	ft, data, err := conn.ReadMessage()
	if err != nil {
		return nil, err
	}
	if wire == protocol.WireJSON {
		if ft != websocket.TextMessage {
			t.Fatalf("frame type = %d, want text", ft)
		}
		return protocol.DecodeJSONMessage(data)
	}
	if ft != websocket.BinaryMessage {
		t.Fatalf("frame type = %d, want binary", ft)
	}
	return protocol.DecodeBinaryMessage(data)
}

func readComplete(t *testing.T, conn *websocket.Conn, wire protocol.Wire) *protocol.Message {
	t.Helper()
	assembler := protocol.NewAssembler(protocol.FragmentConfig{})
	for {
		m, err := readFrame(t, conn, wire)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if !m.Fragmented() {
			return m
		}
		done, err := assembler.Add(m)
		if err != nil {
			t.Fatalf("assemble: %v", err)
		}
		if done != nil {
			return done
		}
	}
}

func decodeResult(t *testing.T, m *protocol.Message) *protocol.Result {
	t.Helper()
	if m.Flags.MsgType != protocol.MsgTypeResponse {
		t.Fatalf("msgType = %s, want response", m.Flags.MsgType)
	}
	r, err := protocol.DecodeResult(m.Flags.Format, m.Payload)
	if err != nil {
		t.Fatalf("decode result: %v", err)
	}
	return r
}

func TestRequestResponse(t *testing.T) {
	srv, ts := startServer(t, testConfig(), Route{
		ID:     1001,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *Session, req any) (any, error) {
			r := req.(*testReq)
			return &testResp{Greeting: "hello " + r.Name}, nil
		},
	})
	_ = srv

	conn := dialWS(t, ts, "")
	payload, _ := protocol.MarshalPayload(protocol.FormatJSON, &testReq{Name: "alice"})
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1001, 7, 0, payload, protocol.CodecNone, 0)

	resp := readComplete(t, conn, protocol.WireBinary)
	if resp.RouteID != 1001 || resp.RequestSeq != 7 || resp.Seq == 0 || resp.Seq == 7 {
		t.Fatalf("header = %+v", resp.Header)
	}
	result := decodeResult(t, resp)
	if result.Code != 0 {
		t.Fatalf("result code = %d, msg = %s", result.Code, result.Message)
	}
	var got testResp
	if err := json.Unmarshal(result.Data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Greeting != "hello alice" {
		t.Fatalf("greeting = %q", got.Greeting)
	}
}

func TestRegisterHandler(t *testing.T) {
	srv := newServerWithConfig(testConfig())
	if err := srv.ConfigError(); err != nil {
		t.Fatalf("config: %v", err)
	}

	rawCh := make(chan []byte, 1)
	registerHandler(t, srv, 1001, func(ctx context.Context, s *Session, req any) (any, error) {
		raw, _ := req.(*[]byte)
		rawCh <- append([]byte(nil), (*raw)...)
		return &testResp{Greeting: "raw"}, nil
	})
	registerHandler(t, srv, 1002, func(ctx context.Context, s *Session, req any) (any, error) {
		r, _ := req.(*testReq)
		return &testResp{Greeting: "hello " + r.Name}, nil
	}, WithRequestFactory(func() any { return &testReq{} }))

	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		srv.Close()
	})
	conn := dialWS(t, ts, "")

	payload, _ := protocol.MarshalPayload(protocol.FormatJSON, &testReq{Name: "alice"})
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1001, 7, 0, payload, protocol.CodecNone, 0)
	first := readComplete(t, conn, protocol.WireBinary)
	if got := <-rawCh; string(got) != string(payload) {
		t.Fatalf("raw payload = %q, want %q", got, payload)
	}
	if result := decodeResult(t, first); result.Code != 0 {
		t.Fatalf("raw result code = %d, msg = %s", result.Code, result.Message)
	}

	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1002, 8, 0, payload, protocol.CodecNone, 0)
	second := readComplete(t, conn, protocol.WireBinary)
	result := decodeResult(t, second)
	if result.Code != 0 {
		t.Fatalf("typed result code = %d, msg = %s", result.Code, result.Message)
	}
	var resp testResp
	if err := json.Unmarshal(result.Data, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Greeting != "hello alice" {
		t.Fatalf("greeting = %q", resp.Greeting)
	}
}

func TestReqRegisterByMessage(t *testing.T) {
	srv := newServerWithConfig(testConfig())
	if err := srv.ConfigError(); err != nil {
		t.Fatalf("config: %v", err)
	}
	if err := srv.ReqRegister(regReq{}, func(ctx context.Context, s *Session, req any) (any, error) {
		r := req.(*regReq)
		return &regResp{Greeting: "hi " + r.Name}, nil
	}); err != nil {
		t.Fatalf("req register: %v", err)
	}
	if err := srv.RespRegister(regResp{}); err != nil {
		t.Fatalf("resp register: %v", err)
	}

	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		srv.Close()
	})
	conn := dialWS(t, ts, "")

	payload, _ := protocol.MarshalPayload(protocol.FormatJSON, &regReq{Name: "alice"})
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1101, 9, 0, payload, protocol.CodecNone, 0)

	result := decodeResult(t, readComplete(t, conn, protocol.WireBinary))
	if result.Code != 0 {
		t.Fatalf("result code = %d, msg = %s", result.Code, result.Message)
	}
	var got regResp
	if err := json.Unmarshal(result.Data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Greeting != "hi alice" {
		t.Fatalf("greeting = %q", got.Greeting)
	}
}

func TestCustomResponseBuilder(t *testing.T) {
	cfg := testConfig()
	cfg.OkResponse = func(ctx context.Context, s *Session, resp any) (int32, string, any) {
		return 200, "ok-custom", map[string]any{"wrapped": resp}
	}
	cfg.ErrorResponse = func(ctx context.Context, s *Session, resp any, err error) (int32, string, any) {
		return 400, "err-custom", map[string]any{"detail": err.Error()}
	}

	srv := newServerWithConfig(cfg)
	if err := srv.ConfigError(); err != nil {
		t.Fatalf("config: %v", err)
	}
	registerHandler(t, srv, 1201, func(ctx context.Context, s *Session, req any) (any, error) {
		return &testResp{Greeting: "hi"}, nil
	})
	registerHandler(t, srv, 1202, func(ctx context.Context, s *Session, req any) (any, error) {
		return nil, errors.New("boom")
	})

	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		srv.Close()
	})
	conn := dialWS(t, ts, "")

	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1201, 11, 0, []byte("{}"), protocol.CodecNone, 0)
	okResult := decodeResult(t, readComplete(t, conn, protocol.WireBinary))
	if okResult.Code != 200 || okResult.Message != "ok-custom" {
		t.Fatalf("ok result = %+v", okResult)
	}
	var okData map[string]any
	if err := json.Unmarshal(okResult.Data, &okData); err != nil {
		t.Fatal(err)
	}
	wrapped, _ := okData["wrapped"].(map[string]any)
	if wrapped["greeting"] != "hi" {
		t.Fatalf("wrapped = %+v", okData)
	}

	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1202, 12, 0, []byte("{}"), protocol.CodecNone, 0)
	errResult := decodeResult(t, readComplete(t, conn, protocol.WireBinary))
	if errResult.Code != 400 || errResult.Message != "err-custom" {
		t.Fatalf("err result = %+v", errResult)
	}
	var errData map[string]any
	if err := json.Unmarshal(errResult.Data, &errData); err != nil {
		t.Fatal(err)
	}
	if errData["detail"] != "boom" {
		t.Fatalf("err data = %+v", errData)
	}
}

func TestDefaultResponseWhenBuilderNil(t *testing.T) {
	srv := newServerWithConfig(testConfig())
	if err := srv.ConfigError(); err != nil {
		t.Fatalf("config: %v", err)
	}
	registerHandler(t, srv, 1401, func(ctx context.Context, s *Session, req any) (any, error) {
		return &testResp{Greeting: "hi"}, nil
	})
	registerHandler(t, srv, 1402, func(ctx context.Context, s *Session, req any) (any, error) {
		return nil, errors.New("boom")
	})

	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		srv.Close()
	})
	conn := dialWS(t, ts, "")

	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1401, 31, 0, []byte("{}"), protocol.CodecNone, 0)
	ok := decodeResult(t, readComplete(t, conn, protocol.WireBinary))
	if ok.Code != 0 || ok.Message != "" {
		t.Fatalf("ok result = %+v", ok)
	}
	var data testResp
	if err := json.Unmarshal(ok.Data, &data); err != nil {
		t.Fatal(err)
	}
	if data.Greeting != "hi" {
		t.Fatalf("data = %+v", data)
	}

	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1402, 32, 0, []byte("{}"), protocol.CodecNone, 0)
	errResult := decodeResult(t, readComplete(t, conn, protocol.WireBinary))
	if errResult.Code != int32(protocol.CodeInternalError) || errResult.Message != "boom" {
		t.Fatalf("error result = %+v", errResult)
	}
}

func TestHandlerPanicRecovered(t *testing.T) {
	srv := newServerWithConfig(testConfig())
	registerHandler(t, srv, 1301, func(ctx context.Context, s *Session, req any) (any, error) {
		panic("boom")
	})

	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		srv.Close()
	})
	conn := dialWS(t, ts, "")

	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1301, 21, 0, []byte("{}"), protocol.CodecNone, 0)
	result := decodeResult(t, readComplete(t, conn, protocol.WireBinary))
	if result.Code != int32(protocol.CodeInternalError) {
		t.Fatalf("code = %d, want %d", result.Code, protocol.CodeInternalError)
	}
	if !strings.Contains(result.Message, "handler panic: boom") {
		t.Fatalf("message = %q", result.Message)
	}

	// panic 后连接仍可继续处理请求。
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1301, 22, 0, []byte("{}"), protocol.CodecNone, 0)
	next := readComplete(t, conn, protocol.WireBinary)
	if next.RequestSeq != 22 {
		t.Fatalf("request seq = %d, want 22", next.RequestSeq)
	}
	if result := decodeResult(t, next); result.Code != int32(protocol.CodeInternalError) {
		t.Fatalf("next code = %d", result.Code)
	}
}

func TestJSONWireRequestResponse(t *testing.T) {
	_, ts := startServer(t, testConfig(), Route{
		ID:     1001,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *Session, req any) (any, error) {
			return &testResp{Greeting: "hi " + req.(*testReq).Name}, nil
		},
	})
	conn := dialWS(t, ts, "wire=json")
	payload, _ := protocol.MarshalPayload(protocol.FormatJSON, &testReq{Name: "bob"})
	writeMessage(t, conn, protocol.WireJSON, protocol.MsgTypeRequest, 1001, 1, 0, payload, protocol.CodecNone, 0)
	resp := readComplete(t, conn, protocol.WireJSON)
	if resp.RequestSeq != 1 {
		t.Fatalf("requestSeq = %d", resp.RequestSeq)
	}
	if decodeResult(t, resp).Code != 0 {
		t.Fatal("unexpected error result")
	}
}

func TestFragmentRequestAndResponse(t *testing.T) {
	cfg := testConfig()
	cfg.MaxChunkSize = 64
	cfg.MaxPayloadBytes = 8192
	cfg.MaxDecompressSize = 8192

	_, ts := startServer(t, cfg, Route{
		ID:     1001,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *Session, req any) (any, error) {
			return &testResp{Greeting: req.(*testReq).Name}, nil
		},
	})

	conn := dialWS(t, ts, "")
	name := strings.Repeat("x", 300)
	payload, _ := protocol.MarshalPayload(protocol.FormatJSON, &testReq{Name: name})
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1001, 3, 0, payload, protocol.CodecNone, 64)

	resp := readComplete(t, conn, protocol.WireBinary)
	result := decodeResult(t, resp)
	var got testResp
	if err := json.Unmarshal(result.Data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Greeting != name {
		t.Fatalf("greeting len = %d, want %d", len(got.Greeting), len(name))
	}
}

func TestUnauthenticatedKick(t *testing.T) {
	cfg := testConfig()
	cfg.KickUnauthenticated = boolPtr(true)
	cfg.LoginTimeout = 100 * time.Millisecond

	_, ts := startServer(t, cfg)
	conn := dialWS(t, ts, "")

	m, err := readFrame(t, conn, protocol.WireBinary)
	if err != nil {
		t.Fatalf("read notify: %v", err)
	}
	if m.Flags.MsgType != protocol.MsgTypeNotify || m.RouteID != protocol.RouteDisconnect {
		t.Fatalf("header = %+v", m.Header)
	}
	result, err := protocol.DecodeResult(m.Flags.Format, m.Payload)
	if err != nil {
		t.Fatalf("decode result: %v", err)
	}
	if result.Code != int32(protocol.CodeUnauthenticated) {
		t.Fatalf("code = %d", result.Code)
	}

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, _, err = conn.ReadMessage()
	var ce *websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != protocol.ClosePolicyViolation {
		t.Fatalf("close err = %v, want close 1008", err)
	}
}

func TestHeartbeatTimeout(t *testing.T) {
	cfg := testConfig()
	cfg.KickUnauthenticated = boolPtr(false)
	cfg.HeartbeatInterval = 100 * time.Millisecond

	_, ts := startServer(t, cfg)
	conn := dialWS(t, ts, "")

	m, err := readFrame(t, conn, protocol.WireBinary)
	if err != nil {
		t.Fatalf("read notify: %v", err)
	}
	if m.RouteID != protocol.RouteDisconnect {
		t.Fatalf("route = %d, want disconnect", m.RouteID)
	}
	result, err := protocol.DecodeResult(m.Flags.Format, m.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if result.Code != int32(protocol.CodeHeartbeatTimeout) {
		t.Fatalf("code = %d, want %d", result.Code, protocol.CodeHeartbeatTimeout)
	}

	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, _, err = conn.ReadMessage()
	var ce *websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != protocol.CloseInternalError {
		t.Fatalf("close err = %v, want close 1011", err)
	}
}

func TestGlobalOrdering(t *testing.T) {
	var (
		mu    sync.Mutex
		order []uint16
	)

	makeHandler := func(id uint16) Handler {
		return func(ctx context.Context, s *Session, req any) (any, error) {
			time.Sleep(20 * time.Millisecond)
			mu.Lock()
			order = append(order, id)
			mu.Unlock()
			return &testResp{}, nil
		}
	}

	_, ts := startServer(t, testConfig(),
		Route{ID: 2001, Ordering: OrderingGlobal, NewReq: func() any { return &testReq{} }, Handler: makeHandler(2001)},
		Route{ID: 2002, Ordering: OrderingGlobal, NewReq: func() any { return &testReq{} }, Handler: makeHandler(2002)},
	)

	conn := dialWS(t, ts, "")
	payload, _ := protocol.MarshalPayload(protocol.FormatJSON, &testReq{Name: "a"})
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 2001, 1, 0, payload, protocol.CodecNone, 0)
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 2002, 2, 0, payload, protocol.CodecNone, 0)

	readComplete(t, conn, protocol.WireBinary)
	readComplete(t, conn, protocol.WireBinary)

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != 2001 || order[1] != 2002 {
		t.Fatalf("order = %v, want [2001 2002]", order)
	}
}

func TestOrderingNoneDoesNotBlockGlobal(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	globalDone := make(chan struct{}, 1)

	_, ts := startServer(t, testConfig(),
		Route{
			ID:       4001,
			Ordering: OrderingNone,
			NewReq:   func() any { return &testReq{} },
			Handler: func(ctx context.Context, s *Session, req any) (any, error) {
				started <- struct{}{}
				<-release
				return &testResp{}, nil
			},
		},
		Route{
			ID:       4002,
			Ordering: OrderingGlobal,
			NewReq:   func() any { return &testReq{} },
			Handler: func(ctx context.Context, s *Session, req any) (any, error) {
				globalDone <- struct{}{}
				return &testResp{}, nil
			},
		},
	)

	conn := dialWS(t, ts, "")
	payload, _ := protocol.MarshalPayload(protocol.FormatJSON, &testReq{Name: "a"})
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 4001, 1, 0, payload, protocol.CodecNone, 0)
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 4002, 2, 0, payload, protocol.CodecNone, 0)

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("none handler did not start")
	}
	select {
	case <-globalDone:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("global handler blocked by ordering=none task")
	}
	close(release)
	readComplete(t, conn, protocol.WireBinary)
	readComplete(t, conn, protocol.WireBinary)
}

func TestSendSeqWrapSkipsZero(t *testing.T) {
	s := newSession(newServerWithConfig(Config{}), nil, protocol.WireBinary, protocol.FormatJSON, protocol.CodecNone)
	s.sendSeq.Store(^uint32(0) - 1)
	if got := s.nextSeq(); got != ^uint32(0) {
		t.Fatalf("seq = %d, want %d", got, ^uint32(0))
	}
	if got := s.nextSeq(); got != 1 {
		t.Fatalf("wrapped seq = %d, want 1", got)
	}
}

func TestRouteOrderingParallel(t *testing.T) {
	started := make(chan uint16, 2)
	release := make(chan struct{})

	handler := func(id uint16) Handler {
		return func(ctx context.Context, s *Session, req any) (any, error) {
			started <- id
			<-release
			return &testResp{}, nil
		}
	}

	_, ts := startServer(t, testConfig(),
		Route{ID: 3001, Ordering: OrderingRoute, NewReq: func() any { return &testReq{} }, Handler: handler(3001)},
		Route{ID: 3002, Ordering: OrderingRoute, NewReq: func() any { return &testReq{} }, Handler: handler(3002)},
	)

	conn := dialWS(t, ts, "")
	payload, _ := protocol.MarshalPayload(protocol.FormatJSON, &testReq{Name: "a"})
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 3001, 1, 0, payload, protocol.CodecNone, 0)
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 3002, 2, 0, payload, protocol.CodecNone, 0)

	seen := map[uint16]bool{}
	timeout := time.After(2 * time.Second)
	for len(seen) < 2 {
		select {
		case id := <-started:
			seen[id] = true
		case <-timeout:
			t.Fatalf("handlers did not run in parallel, seen=%v", seen)
		}
	}
	close(release)
	readComplete(t, conn, protocol.WireBinary)
	readComplete(t, conn, protocol.WireBinary)
}

func TestCompressionRoundTrip(t *testing.T) {
	cfg := testConfig()
	cfg.Compression = CompressionConfig{Enable: true, Mode: "gzip"}

	_, ts := startServer(t, cfg, Route{
		ID:     1001,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *Session, req any) (any, error) {
			return &testResp{Greeting: strings.Repeat("z", 2000)}, nil
		},
	})

	conn := dialWS(t, ts, "codec=gzip")
	name := strings.Repeat("y", 2000)
	payload, _ := protocol.MarshalPayload(protocol.FormatJSON, &testReq{Name: name})
	compressed, err := protocol.Compress(protocol.CodecGzip, payload)
	if err != nil {
		t.Fatal(err)
	}
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 1001, 1, 0, compressed, protocol.CodecGzip, 0)

	resp := readComplete(t, conn, protocol.WireBinary)
	if resp.Flags.Codec != protocol.CodecGzip {
		t.Fatalf("response codec = %s, want gzip", resp.Flags.Codec)
	}
	raw, err := protocol.Decompress(resp.Flags.Codec, resp.Payload, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	result, err := protocol.DecodeResult(resp.Flags.Format, raw)
	if err != nil {
		t.Fatal(err)
	}
	var got testResp
	if err := json.Unmarshal(result.Data, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Greeting) != 2000 {
		t.Fatalf("greeting len = %d", len(got.Greeting))
	}
}

func TestSessionBindUnbindKV(t *testing.T) {
	cfg := testConfig()
	srv := newServerWithConfig(cfg)
	sess := newSession(srv, nil, protocol.WireBinary, protocol.FormatJSON, protocol.CodecNone)
	if !srv.registry.add(sess, 0) {
		t.Fatal("add session failed")
	}

	if err := sess.BindUID("user-1"); err != nil {
		t.Fatal(err)
	}
	if sess.UID() != "user-1" || !sess.IsAuthenticated() {
		t.Fatalf("uid = %q", sess.UID())
	}
	if got := srv.SessionsByUID("user-1"); len(got) != 1 {
		t.Fatalf("byUID = %d", len(got))
	}

	sess.Set("name", "alice")
	if v, ok := sess.Get("name"); !ok || v.(string) != "alice" {
		t.Fatalf("get = %v, %v", v, ok)
	}
	sess.Delete("name")
	if _, ok := sess.Get("name"); ok {
		t.Fatal("delete failed")
	}

	sess.UnbindUID()
	if sess.UID() != "" || len(srv.SessionsByUID("user-1")) != 0 {
		t.Fatal("unbind failed")
	}

	srv.registry.remove(sess)
}

func TestConnectionCount(t *testing.T) {
	srv, ts := startServer(t, testConfig())
	conn := dialWS(t, ts, "")
	_ = conn

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.Count() == 1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("count = %d, want 1", srv.Count())
}

func TestRegisterDuplicate(t *testing.T) {
	srv := newServerWithConfig(testConfig())
	r := Route{ID: 1001, Handler: func(context.Context, *Session, any) (any, error) { return nil, nil }}
	if err := srv.Register(r); err != nil {
		t.Fatal(err)
	}
	if err := srv.Register(r); err == nil {
		t.Fatal("duplicate register should fail")
	}
}
