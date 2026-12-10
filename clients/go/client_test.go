package wsclient_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"wsKit"
	wsclient "wsKit/clients/go"
	wsserver "wsKit/server"
)

type testReq struct {
	Name string `json:"name"`
}

type testResp struct {
	Greeting string `json:"greeting"`
}

// clientReq / clientErrReq 用于验证客户端消息路由注册。
type clientReq struct {
	Name string `json:"name"`
}

func (clientReq) RouteID() uint16      { return 5001 }
func (clientReq) Instance() ws.Message { return &clientReq{} }

type clientErrReq struct{}

func (clientErrReq) RouteID() uint16      { return 5002 }
func (clientErrReq) Instance() ws.Message { return &clientErrReq{} }

// clientResp 用于验证 RespRegister 自动解码响应。
type clientResp struct {
	Greeting string `json:"greeting"`
}

func (clientResp) RouteID() uint16      { return 1001 }
func (clientResp) Instance() ws.Message { return &clientResp{} }

// clientPush 用于验证 notify/广播按消息原型接收。
type clientPush struct {
	Push bool `json:"push"`
}

func (clientPush) RouteID() uint16      { return 2001 }
func (clientPush) Instance() ws.Message { return &clientPush{} }

func boolPtr(v bool) *bool { return &v }

// dialWithOpts 以完整 Options 创建测试客户端。
func dialWithOpts(ctx context.Context, opts wsclient.Options) (*wsclient.Client, error) {
	return wsclient.Dial(ctx, wsclient.WithOptions(opts))
}

func testServerConfig() wsserver.Config {
	return wsserver.Config{
		SubProtocol:         "ws.v1",
		AllowedOrigins:      []string{"*"},
		Wire:                "binary",
		Format:              "json",
		HeartbeatInterval:   10 * time.Second,
		LoginTimeout:        time.Minute,
		KickUnauthenticated: boolPtr(false),
	}
}

func startWSServer(t *testing.T, cfg wsserver.Config, routes ...wsserver.Route) (*wsserver.Server, string) {
	t.Helper()
	srv := wsserver.New(wsserver.WithConfig(cfg))
	if err := srv.ConfigError(); err != nil {
		t.Fatalf("config: %v", err)
	}
	srv.Register(routes...)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		srv.Close()
	})
	return srv, "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
}

func echoRoute() wsserver.Route {
	return wsserver.Route{
		ID:     1001,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *wsserver.Session, req any) (any, error) {
			return &testResp{Greeting: "hello " + req.(*testReq).Name}, nil
		},
	}
}

// 服务端反向 Request：客户端 ReqRegister 处理后回 response。
func TestServerRequestToClient(t *testing.T) {
	srv, addr := startWSServer(t, testServerConfig())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c, err := dialWithOpts(ctx, wsclient.Options{URL: addr, Format: "json"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	c.ReqRegister(clientReq{}, func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
		return &testResp{Greeting: "pong " + req.(*clientReq).Name}, nil
	})

	var sessionID string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sessions := srv.Sessions(); len(sessions) > 0 {
			sessionID = sessions[0].ID()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if sessionID == "" {
		t.Fatal("server has no session")
	}

	resp, err := srv.Request(ctx, sessionID, 5001, &testReq{Name: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Code != 0 {
		t.Fatalf("code = %d, message = %s", resp.Code, resp.Message)
	}
	var out testResp
	if err := json.Unmarshal(resp.Data, &out); err != nil {
		t.Fatal(err)
	}
	if out.Greeting != "pong x" {
		t.Fatalf("greeting = %q", out.Greeting)
	}
}

// waitSessionID 等待服务端出现一个连接并返回其 ID。
func waitSessionID(t *testing.T, srv *wsserver.Server) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sessions := srv.Sessions(); len(sessions) > 0 {
			return sessions[0].ID()
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("server has no session")
	return ""
}

func TestClientCustomReplyResponse(t *testing.T) {
	srv, addr := startWSServer(t, testServerConfig())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c, err := wsclient.Dial(ctx,
		wsclient.WithURL(addr),
		wsclient.WithFormat("json"),
		wsclient.WithOkResponse(func(ctx context.Context, c *wsclient.Client, resp any) (int32, string, any) {
			return 200, "ok-custom", map[string]any{"wrapped": resp}
		}),
		wsclient.WithErrorResponse(func(ctx context.Context, c *wsclient.Client, resp any, err error) (int32, string, any) {
			return 400, "err-custom", map[string]any{"detail": err.Error()}
		}),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	c.ReqRegister(clientReq{}, func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
		r := req.(*clientReq)
		return &testResp{Greeting: "hi " + r.Name}, nil
	})
	c.ReqRegister(clientErrReq{}, func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
		return nil, errors.New("boom")
	})

	sessionID := waitSessionID(t, srv)

	resp, err := srv.Request(ctx, sessionID, 5001, &clientReq{Name: "x"})
	if err != nil {
		t.Fatalf("ok request: %v", err)
	}
	if resp.Code != 200 || resp.Message != "ok-custom" {
		t.Fatalf("ok reply = %+v", resp)
	}
	var okData map[string]any
	if err := json.Unmarshal(resp.Data, &okData); err != nil {
		t.Fatal(err)
	}
	wrapped, _ := okData["wrapped"].(map[string]any)
	if wrapped["greeting"] != "hi x" {
		t.Fatalf("ok data = %+v", okData)
	}

	resp, err = srv.Request(ctx, sessionID, 5002, &clientErrReq{})
	if err != nil {
		t.Fatalf("error request: %v", err)
	}
	if resp.Code != 400 || resp.Message != "err-custom" {
		t.Fatalf("error reply = %+v", resp)
	}
	var errData map[string]any
	if err := json.Unmarshal(resp.Data, &errData); err != nil {
		t.Fatal(err)
	}
	if errData["detail"] != "boom" {
		t.Fatalf("error data = %+v", errData)
	}
}

func TestClientRespRegister(t *testing.T) {
	_, addr := startWSServer(t, testServerConfig(), echoRoute())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c, err := dialWithOpts(ctx, wsclient.Options{URL: addr, Format: "json"})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	c.RespRegister(clientResp{})

	resp, err := c.Request(ctx, 1001, &testReq{Name: "alice"})
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	obj, ok := resp.Object.(*clientResp)
	if !ok || obj.Greeting != "hello alice" {
		t.Fatalf("object = %#v", resp.Object)
	}
}

func TestClientRequestResponse(t *testing.T) {
	_, addr := startWSServer(t, testServerConfig(), echoRoute())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c, err := dialWithOpts(ctx, wsclient.Options{
		URL:       addr,
		Format:    "json",
		Heartbeat: time.Second,
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	resp, err := c.Request(ctx, 1001, &testReq{Name: "alice"})
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if resp.Code != 0 {
		t.Fatalf("code = %d, msg = %s", resp.Code, resp.Message)
	}
	var got testResp
	if err := resp.Decode(c.Format(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Greeting != "hello alice" {
		t.Fatalf("greeting = %q", got.Greeting)
	}
}

type codedTestErr struct {
	code int32
	msg  string
}

func (e codedTestErr) Error() string { return e.msg }
func (e codedTestErr) Code() int32   { return e.code }
func (e codedTestErr) Msg() string   { return e.msg }

// Request 按 RespRegister 声明自动解码；应用层非 0 code 不拦截，由业务自行判断。
func TestClientRequestAutoDecodeAndCode(t *testing.T) {
	badRoute := wsserver.Route{
		ID:     1002,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *wsserver.Session, req any) (any, error) {
			return nil, codedTestErr{code: 4001, msg: "bad request"}
		},
	}
	_, addr := startWSServer(t, testServerConfig(), echoRoute(), badRoute)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := dialWithOpts(ctx, wsclient.Options{URL: addr, Format: "json", Heartbeat: time.Second})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	c.RespRegister(clientResp{})

	resp, err := c.Request(ctx, 1001, &testReq{Name: "bob"})
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	got, ok := resp.Object.(*clientResp)
	if !ok || got.Greeting != "hello bob" {
		t.Fatalf("greeting = %v", resp.Object)
	}

	resp, err = c.Request(ctx, 1002, &testReq{})
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if resp.Code != 4001 || resp.Message != "bad request" {
		t.Fatalf("code = %d, message = %q", resp.Code, resp.Message)
	}
	if apiErr := resp.Error(); apiErr == nil {
		t.Fatal("resp.Error() = nil, want code 4001")
	}
}

func TestClientDuplicateRegisterPanics(t *testing.T) {
	_, addr := startWSServer(t, testServerConfig())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := dialWithOpts(ctx, wsclient.Options{URL: addr, Format: "json"})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	handler := func(ctx context.Context, c *wsclient.Client, req any) (any, error) { return nil, nil }
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s: expected panic", name)
			}
		}()
		fn()
	}

	mustPanic("nil req", func() { c.ReqRegister(nil, handler) })
	mustPanic("nil handler", func() { c.ReqRegister(clientReq{}, nil) })

	c.ReqRegister(clientReq{}, handler)
	mustPanic("duplicate req", func() { c.ReqRegister(clientReq{}, handler) })

	c.RespRegister(clientResp{})
	mustPanic("duplicate resp", func() { c.RespRegister(clientResp{}) })
}

func TestClientNotify(t *testing.T) {
	route := wsserver.Route{
		ID:     1001,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *wsserver.Session, req any) (any, error) {
			s.SendNotify(2001, []byte(`{"push":true}`))
			return &testResp{Greeting: "ok"}, nil
		},
	}
	_, addr := startWSServer(t, testServerConfig(), route)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := dialWithOpts(ctx, wsclient.Options{URL: addr, Format: "json", Heartbeat: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	pushed := make(chan bool, 1)
	c.ReqRegister(clientPush{}, func(ctx context.Context, c *wsclient.Client, req any) (any, error) {
		pushed <- req.(*clientPush).Push
		return nil, nil
	})

	if _, err := c.Request(ctx, 1001, &testReq{Name: "x"}); err != nil {
		t.Fatal(err)
	}
	select {
	case push := <-pushed:
		if !push {
			t.Fatal("push = false")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("notify not received")
	}
}

func TestClientDecompressAndFragment(t *testing.T) {
	cfg := testServerConfig()
	cfg.MaxChunkSize = 64
	cfg.MaxPayloadBytes = 8192
	cfg.MaxDecompressSize = 8192

	route := wsserver.Route{
		ID:     1001,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *wsserver.Session, req any) (any, error) {
			return &testResp{Greeting: req.(*testReq).Name}, nil
		},
	}
	_, addr := startWSServer(t, cfg, route)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := dialWithOpts(ctx, wsclient.Options{
		URL:          addr,
		Format:       "json",
		Heartbeat:    time.Second,
		MaxChunkSize: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	name := strings.Repeat("x", 500)
	resp, err := c.Request(ctx, 1001, &testReq{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	var got testResp
	if err := resp.Decode(c.Format(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Greeting != name {
		t.Fatalf("greeting len = %d, want %d", len(got.Greeting), len(name))
	}
}

func TestClientCompression(t *testing.T) {
	cfg := testServerConfig()
	cfg.Compression = wsserver.CompressionConfig{Enable: true, Mode: "gzip"}
	route := wsserver.Route{
		ID:     1001,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *wsserver.Session, req any) (any, error) {
			return &testResp{Greeting: strings.Repeat("z", 2000)}, nil
		},
	}
	_, addr := startWSServer(t, cfg, route)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := dialWithOpts(ctx, wsclient.Options{
		URL:       addr,
		Format:    "json",
		Codec:     "gzip",
		Heartbeat: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	resp, err := c.Request(ctx, 1001, &testReq{Name: strings.Repeat("y", 2000)})
	if err != nil {
		t.Fatal(err)
	}
	var got testResp
	if err := resp.Decode(c.Format(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Greeting) != 2000 {
		t.Fatalf("greeting len = %d", len(got.Greeting))
	}
}

func TestClientDisconnectInfo(t *testing.T) {
	cfg := testServerConfig()
	cfg.KickUnauthenticated = boolPtr(true)
	cfg.LoginTimeout = 100 * time.Millisecond
	_, addr := startWSServer(t, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := dialWithOpts(ctx, wsclient.Options{URL: addr, Format: "json", Heartbeat: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	disconnected := make(chan wsclient.DisconnectInfo, 1)
	c.OnDisconnect(func(info wsclient.DisconnectInfo) { disconnected <- info })

	select {
	case info := <-disconnected:
		if info.Code != 6 {
			t.Fatalf("code = %d, want 6", info.Code)
		}
		if info.CloseCode != 1008 {
			t.Fatalf("closeCode = %d, want 1008", info.CloseCode)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("disconnect callback not invoked")
	}
}

func TestClientReconnect(t *testing.T) {
	srv, addr := startWSServer(t, testServerConfig(), echoRoute())

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := dialWithOpts(ctx, wsclient.Options{
		URL:        addr,
		Format:     "json",
		Heartbeat:  time.Second,
		Reconnect:  true,
		MinBackoff: 100 * time.Millisecond,
		MaxBackoff: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if _, err := c.Request(ctx, 1001, &testReq{Name: "before"}); err != nil {
		t.Fatal(err)
	}

	// 服务端主动断开当前连接，客户端应自动重连并可继续请求
	sessions := srv.Sessions()
	if len(sessions) == 0 {
		t.Fatal("no server session")
	}
	sessions[0].Terminate(1, "kick for reconnect test")

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if c.Connected() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !c.Connected() {
		t.Fatal("client did not reconnect")
	}

	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := c.Request(ctx, 1001, &testReq{Name: "after"})
		if err == nil && resp.Code == 0 {
			return
		}
		lastErr = err
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("request after reconnect failed: %v", lastErr)
}
