package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"wsKit"
	"wsKit/protocol"

	"github.com/gorilla/websocket"
)

var errUnexpectedFrame = errors.New("unexpected frame type")

func waitSessions(t *testing.T, srv *Server, n int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if srv.Count() == n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("session count = %d, want %d", srv.Count(), n)
}

func readWithTimeout(conn *websocket.Conn, wire protocol.Wire, d time.Duration) (*protocol.Message, error) {
	_ = conn.SetReadDeadline(time.Now().Add(d))
	ft, data, err := conn.ReadMessage()
	if err != nil {
		return nil, err
	}
	if wire == protocol.WireJSON {
		if ft != websocket.TextMessage {
			return nil, errUnexpectedFrame
		}
		return protocol.DecodeJSONMessage(data)
	}
	if ft != websocket.BinaryMessage {
		return nil, errUnexpectedFrame
	}
	return protocol.DecodeBinaryMessage(data)
}

func TestBroadcastAll(t *testing.T) {
	srv, ts := startServer(t, testConfig())
	c1 := dialWS(t, ts, "")
	c2 := dialWS(t, ts, "")
	waitSessions(t, srv, 2)

	payload := []byte(`{"hello":"world"}`)
	for i, sess := range srv.Sessions() {
		if err := sess.BindUID([]string{"all-u1", "all-u2"}[i]); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := srv.Broadcast(2001, payload); err != nil || n != 2 {
		t.Fatalf("broadcast sent = %d, want 2", n)
	}

	for _, conn := range []*websocket.Conn{c1, c2} {
		m, err := readWithTimeout(conn, protocol.WireBinary, 3*time.Second)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if m.Flags.MsgType != protocol.MsgTypeNotify {
			t.Fatalf("msgType = %s, want notify", m.Flags.MsgType)
		}
		if m.RouteID != 2001 || !bytes.Equal(m.Payload, payload) {
			t.Fatalf("notify header = %+v payload = %s", m.Header, m.Payload)
		}
	}
}

// 未 BindUID 的未登录连接不接收业务广播。
func TestBroadcastSkipsUnauthenticated(t *testing.T) {
	srv, ts := startServer(t, testConfig())
	c1 := dialWS(t, ts, "")
	c2 := dialWS(t, ts, "")
	waitSessions(t, srv, 2)

	if err := srv.Sessions()[0].BindUID("login-u1"); err != nil {
		t.Fatal(err)
	}
	if n, err := srv.Broadcast(2010, testResp{Greeting: "hi"}); err != nil || n != 1 {
		t.Fatalf("broadcast = %d, %v, want 1", n, err)
	}

	got := 0
	for _, conn := range []*websocket.Conn{c1, c2} {
		if _, err := readWithTimeout(conn, protocol.WireBinary, 500*time.Millisecond); err == nil {
			got++
		}
	}
	if got != 1 {
		t.Fatalf("received = %d, want 1 (unauthenticated skipped)", got)
	}
}

func TestBroadcastToUIDAndFilter(t *testing.T) {
	srv, ts := startServer(t, testConfig())
	c1 := dialWS(t, ts, "")
	c2 := dialWS(t, ts, "")
	waitSessions(t, srv, 2)

	sessions := srv.Sessions()
	if err := sessions[0].BindUID("u-1"); err != nil {
		t.Fatal(err)
	}
	sessions[1].SetTier("vip")
	if err := sessions[1].BindUID("u-2"); err != nil {
		t.Fatal(err)
	}

	payload := []byte(`{"msg":"uid"}`)
	if n, err := srv.BroadcastToUID("u-1", 2002, payload); err != nil || n != 1 {
		t.Fatalf("uid broadcast = %d, %v, want 1", n, err)
	}
	if n, err := srv.BroadcastFilter(func(sess *Session) bool { return sess.Tier() == "vip" }, 2003, payload); err != nil || n != 1 {
		t.Fatalf("tier filter broadcast = %d, %v, want 1", n, err)
	}

	// 两次定向推送分别命中不同连接，每个连接各收到一条
	got := 0
	for _, conn := range []*websocket.Conn{c1, c2} {
		m, err := readWithTimeout(conn, protocol.WireBinary, 2*time.Second)
		if err == nil {
			if m.Flags.MsgType != protocol.MsgTypeNotify {
				t.Fatalf("msgType = %s", m.Flags.MsgType)
			}
			got++
		}
	}
	if got != 2 {
		t.Fatalf("received = %d, want 2", got)
	}
}

func TestChannelLifecycle(t *testing.T) {
	srv, ts := startServer(t, testConfig())
	c1 := dialWS(t, ts, "")
	c2 := dialWS(t, ts, "")
	waitSessions(t, srv, 2)

	if err := srv.CreateChannel("room-1", map[string]any{"max": 10}); err != nil {
		t.Fatal(err)
	}
	if err := srv.CreateChannel("room-1", nil); err != ErrChannelExists {
		t.Fatalf("duplicate create err = %v", err)
	}

	sessions := srv.Sessions()
	for _, sess := range sessions {
		if err := srv.JoinChannel("room-1", sess); err != nil {
			t.Fatal(err)
		}
	}
	if got := srv.ListChannelMembers("room-1"); len(got) != 2 {
		t.Fatalf("members = %v", got)
	}
	if meta, ok := srv.GetChannelMeta("room-1"); !ok || meta["max"].(int) != 10 {
		t.Fatalf("meta = %v", meta)
	}

	payload := []byte(`{"room":"hello"}`)
	if n := srv.PublishToChannel("room-1", 3001, protocol.FormatJSON, payload); n != 2 {
		t.Fatalf("publish = %d, want 2", n)
	}
	for _, conn := range []*websocket.Conn{c1, c2} {
		m, err := readWithTimeout(conn, protocol.WireBinary, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if m.RouteID != 3001 || !bytes.Equal(m.Payload, payload) {
			t.Fatalf("notify = %+v", m.Header)
		}
	}

	// 断开自动 Leave
	sessions[0].Terminate(protocol.CodeOK, "test close")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(srv.ListChannelMembers("room-1")) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := srv.ListChannelMembers("room-1"); len(got) != 1 {
		t.Fatalf("members after terminate = %v", got)
	}

	srv.DestroyChannel("room-1")
	if _, ok := srv.GetChannelMeta("room-1"); ok {
		t.Fatal("channel should be destroyed")
	}
	if got := srv.ListChannels(); len(got) != 0 {
		t.Fatalf("channels = %v", got)
	}
}

// 频道/全服/UID 投递支持排除发起者。
func TestPublishTargetExcludesSender(t *testing.T) {
	srv, ts := startServer(t, testConfig())
	c1 := dialWS(t, ts, "")
	c2 := dialWS(t, ts, "")
	waitSessions(t, srv, 2)

	sessions := srv.Sessions()
	if err := sessions[0].BindUID("u-2"); err != nil {
		t.Fatal(err)
	}
	if err := srv.CreateChannel("team-1", nil); err != nil {
		t.Fatal(err)
	}
	for _, sess := range sessions {
		if err := srv.JoinChannel("team-1", sess); err != nil {
			t.Fatal(err)
		}
	}

	msg := &protocol.Message{
		Header:  protocol.Header{Flags: protocol.Flags{MsgType: protocol.MsgTypeNotify, Format: protocol.FormatJSON}, RouteID: 4101},
		Payload: []byte(`{"chat":"hi"}`),
	}
	recvCount := func(d time.Duration) int {
		got := 0
		for _, conn := range []*websocket.Conn{c1, c2} {
			if _, err := readWithTimeout(conn, protocol.WireBinary, d); err == nil {
				got++
			}
		}
		return got
	}

	// 按 SessionID 排除发起者：频道 2 人只应投递 1 人。
	if n := srv.PublishTarget(Target{
		Kind: TargetChannel, Value: "team-1", ExcludeSessionID: sessions[0].ID(),
	}, msg); n != 1 {
		t.Fatalf("channel excluding session = %d, want 1", n)
	}
	if got := recvCount(500 * time.Millisecond); got != 1 {
		t.Fatalf("received = %d, want 1", got)
	}

	// 按 UID 排除发起者。
	if n := srv.PublishTarget(Target{
		Kind: TargetChannel, Value: "team-1", ExcludeUID: "u-2",
	}, msg); n != 1 {
		t.Fatalf("channel excluding uid = %d, want 1", n)
	}
	if got := recvCount(500 * time.Millisecond); got != 1 {
		t.Fatalf("received = %d, want 1", got)
	}

	// 全服广播同样支持排除。
	if n := srv.PublishTarget(Target{Kind: TargetGlobal, ExcludeUID: "u-2"}, msg); n != 1 {
		t.Fatalf("global excluding uid = %d, want 1", n)
	}
	if got := recvCount(500 * time.Millisecond); got != 1 {
		t.Fatalf("received = %d, want 1", got)
	}

	// 单连接直投被排除时返回 0。
	if n := srv.PublishTarget(Target{
		Kind: TargetSession, Value: sessions[0].ID(), ExcludeSessionID: sessions[0].ID(),
	}, msg); n != 0 {
		t.Fatalf("session excluding self = %d, want 0", n)
	}
}

// 频道不存在时不做任何投递，也不遍历全部 Session。
func TestPublishTargetUnknownChannel(t *testing.T) {
	srv, ts := startServer(t, testConfig())
	c1 := dialWS(t, ts, "")
	waitSessions(t, srv, 1)

	msg := &protocol.Message{
		Header:  protocol.Header{Flags: protocol.Flags{MsgType: protocol.MsgTypeNotify, Format: protocol.FormatJSON}, RouteID: 4102},
		Payload: []byte(`{"chat":"nobody"}`),
	}
	if n := srv.PublishTarget(Target{Kind: TargetChannel, Value: "no-such-channel"}, msg); n != 0 {
		t.Fatalf("unknown channel = %d, want 0", n)
	}
	if _, err := readWithTimeout(c1, protocol.WireBinary, 300*time.Millisecond); err == nil {
		t.Fatal("session should not receive message for unknown channel")
	}
}

// broadcastNotice 用于验证分布式广播原型注册与本地投递。
type broadcastNotice struct {
	Text string `json:"text"`
}

func (broadcastNotice) RouteID() uint16      { return 4001 }
func (broadcastNotice) Instance() ws.Message { return &broadcastNotice{} }

func TestLocalBroadcaster(t *testing.T) {
	srv, ts := startServer(t, testConfig())
	c1 := dialWS(t, ts, "")
	waitSessions(t, srv, 1)
	if err := srv.Sessions()[0].BindUID("local-u1"); err != nil {
		t.Fatal(err)
	}
	srv.BroadcastRegister(broadcastNotice{})

	msg, err := NewBroadcast(Target{Kind: TargetGlobal}, 4001, broadcastNotice{Text: "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if err := NewLocalBroadcaster(srv).Publish(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	m, err := readWithTimeout(c1, protocol.WireBinary, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var got broadcastNotice
	if err := protocol.UnmarshalPayload(protocol.FormatJSON, m.Payload, &got); err != nil || got.Text != "hi" {
		t.Fatalf("payload = %+v, err = %v", got, err)
	}
}

// fakeSubBroadcaster 模拟分布式广播订阅器，仅记录订阅回调。
type fakeSubBroadcaster struct {
	handler func(Broadcast)
}

func (f *fakeSubBroadcaster) Publish(context.Context, Broadcast) error { return nil }
func (f *fakeSubBroadcaster) Subscribe(handler func(Broadcast))        { f.handler = handler }
func (f *fakeSubBroadcaster) Close() error                             { return nil }

// WithBroadcaster：Server 自动订阅，收到业务 JSON 后解码并按本地 format 下发。
func TestWithBroadcasterDispatch(t *testing.T) {
	fb := &fakeSubBroadcaster{}
	cfg := testConfig()
	cfg.Broadcaster = fb
	srv, ts := startServer(t, cfg)
	c1 := dialWS(t, ts, "")
	waitSessions(t, srv, 1)
	if err := srv.Sessions()[0].BindUID("sub-u1"); err != nil {
		t.Fatal(err)
	}
	if fb.handler == nil {
		t.Fatal("server did not subscribe broadcaster")
	}
	srv.BroadcastRegister(broadcastNotice{})

	fb.handler(Broadcast{
		Target:  Target{Kind: TargetUID, Value: "sub-u1"},
		RouteID: 4001,
		Payload: json.RawMessage(`{"text":"push"}`),
	})
	m, err := readWithTimeout(c1, protocol.WireBinary, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var got broadcastNotice
	if err := protocol.UnmarshalPayload(protocol.FormatJSON, m.Payload, &got); err != nil || got.Text != "push" {
		t.Fatalf("payload = %+v, err = %v", got, err)
	}
}

// 业务对象广播便捷接口：全服/UID/频道排除/单连接 Notify。
func TestBroadcastConvenience(t *testing.T) {
	srv, ts := startServer(t, testConfig())
	c1 := dialWS(t, ts, "")
	c2 := dialWS(t, ts, "")
	waitSessions(t, srv, 2)

	sessions := srv.Sessions()
	if err := sessions[0].BindUID("notify-u1"); err != nil {
		t.Fatal(err)
	}
	if err := sessions[1].BindUID("notify-u2"); err != nil {
		t.Fatal(err)
	}

	if n, err := srv.Broadcast(4201, testResp{Greeting: "all"}); err != nil || n != 2 {
		t.Fatalf("broadcast all = %d, %v", n, err)
	}
	for _, conn := range []*websocket.Conn{c1, c2} {
		m, err := readWithTimeout(conn, protocol.WireBinary, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		var got testResp
		if err := protocol.UnmarshalPayload(protocol.FormatJSON, m.Payload, &got); err != nil || got.Greeting != "all" {
			t.Fatalf("payload = %+v, %v", got, err)
		}
	}

	if n, err := srv.BroadcastToUID("notify-u1", 4202, testResp{Greeting: "uid"}); err != nil || n != 1 {
		t.Fatalf("broadcast uid = %d, %v", n, err)
	}

	if err := srv.CreateChannel("notify-room", nil); err != nil {
		t.Fatal(err)
	}
	for _, sess := range sessions {
		if err := srv.JoinChannel("notify-room", sess); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := srv.BroadcastToChannel("notify-room", 4203, testResp{Greeting: "room"}, "notify-u1"); err != nil || n != 1 {
		t.Fatalf("broadcast channel = %d, %v", n, err)
	}

	if ok, err := srv.Notify(sessions[1].ID(), 4204, testResp{Greeting: "one"}); err != nil || !ok {
		t.Fatalf("notify = %v, %v", ok, err)
	}
}

// handler 通过 Reply 手动应答，并返回 ErrReplied 防止重复响应。
func TestDirectReplyAndHandled(t *testing.T) {
	_, ts := startServer(t, testConfig(), Route{
		ID:     4301,
		NewReq: func() any { return &testReq{} },
		Handler: func(ctx context.Context, s *Session, req any) (any, error) {
			if !s.Reply(ctx, testResp{Greeting: "manual"}) {
				return nil, errors.New("reply failed")
			}
			return nil, ErrReplied
		},
	})
	conn := dialWS(t, ts, "")

	payload, err := protocol.MarshalPayload(protocol.FormatJSON, testReq{Name: "x"})
	if err != nil {
		t.Fatal(err)
	}
	writeMessage(t, conn, protocol.WireBinary, protocol.MsgTypeRequest, 4301, 21, 0, payload, protocol.CodecNone, 0)

	m, err := readFrame(t, conn, protocol.WireBinary)
	if err != nil {
		t.Fatal(err)
	}
	if m.RequestSeq != 21 {
		t.Fatalf("requestSeq = %d, want 21", m.RequestSeq)
	}
	result, err := protocol.DecodeResult(protocol.FormatJSON, m.Payload)
	if err != nil || result.Code != 0 {
		t.Fatalf("result = %+v, %v", result, err)
	}
	var got testResp
	if err := protocol.UnmarshalPayload(protocol.FormatJSON, result.Data, &got); err != nil || got.Greeting != "manual" {
		t.Fatalf("payload = %+v, %v", got, err)
	}

	// ErrReplied 后不应再发送第二条响应。
	_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if _, _, err := conn.ReadMessage(); err == nil {
		t.Fatal("duplicate response after ErrReplied")
	}
}
