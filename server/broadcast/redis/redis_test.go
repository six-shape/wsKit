package redis

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"mircoServer/pkg/ws/protocol"
	wsserver "mircoServer/pkg/ws/server"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestRedisBroadcastCrossNodeAndDedup(t *testing.T) {
	mr := miniredis.RunT(t)

	a, err := New(Options{Addr: mr.Addr(), ChannelPrefix: "wstest", NodeID: "node-a"})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := New(Options{Addr: mr.Addr(), ChannelPrefix: "wstest", NodeID: "node-b"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	got := make(chan wsserver.Target, 4)
	b.Subscribe(func(target wsserver.Target, msg *protocol.Message) {
		got <- target
	})
	time.Sleep(200 * time.Millisecond) // 等待 PSubscribe 生效

	msg := &protocol.Message{
		Header:  protocol.Header{Flags: protocol.Flags{MsgType: protocol.MsgTypeNotify, Format: protocol.FormatJSON}, RouteID: 2001},
		Payload: []byte(`{"event":"broadcast"}`),
	}
	if err := a.Publish(wsserver.Target{Kind: wsserver.TargetUID, Value: "u1"}, msg); err != nil {
		t.Fatal(err)
	}

	select {
	case target := <-got:
		if target.Kind != wsserver.TargetUID || target.Value != "u1" {
			t.Fatalf("target = %+v", target)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cross-node broadcast not received (miniredis pubsub?)")
	}

	// 发布节点自身也应收到一次：不再按 NodeID 忽略自己，
	// 由 Redis 回环统一投递，避免同节点用户漏发。
	var selfCount atomic.Int32
	a.Subscribe(func(target wsserver.Target, msg *protocol.Message) {
		selfCount.Add(1)
	})
	time.Sleep(100 * time.Millisecond)
	if err := a.Publish(wsserver.Target{Kind: wsserver.TargetSession, Value: "s1"}, msg); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && selfCount.Load() == 0 {
		time.Sleep(20 * time.Millisecond)
	}
	if selfCount.Load() != 1 {
		t.Fatalf("self delivery = %d, want 1", selfCount.Load())
	}
}

// 定向发布只应到达目标节点，其他节点不应收到。
func TestRedisDirectedNodePublish(t *testing.T) {
	mr := miniredis.RunT(t)

	target, err := New(Options{Addr: mr.Addr(), ChannelPrefix: "wsd", NodeID: "node-b"})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	other, err := New(Options{Addr: mr.Addr(), ChannelPrefix: "wsd", NodeID: "node-c"})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()

	got := make(chan wsserver.Target, 2)
	otherGot := make(chan wsserver.Target, 2)
	target.Subscribe(func(tg wsserver.Target, _ *protocol.Message) { got <- tg })
	other.Subscribe(func(tg wsserver.Target, _ *protocol.Message) { otherGot <- tg })
	time.Sleep(200 * time.Millisecond)

	pub, err := New(Options{Addr: mr.Addr(), ChannelPrefix: "wsd", NodeID: "biz"})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	msg := &protocol.Message{
		Header:  protocol.Header{Flags: protocol.Flags{MsgType: protocol.MsgTypeNotify, Format: protocol.FormatJSON}, RouteID: 2002},
		Payload: []byte(`{"x":1}`),
	}
	if err := pub.Publish(wsserver.Target{
		Kind: wsserver.TargetUID, Value: "u9", NodeID: "node-b", ExcludeUID: "u1",
	}, msg); err != nil {
		t.Fatal(err)
	}

	select {
	case tg := <-got:
		if tg.NodeID != "node-b" || tg.Kind != wsserver.TargetUID || tg.Value != "u9" {
			t.Fatalf("target = %+v", tg)
		}
		if tg.ExcludeUID != "u1" {
			t.Fatalf("excludeUid lost in envelope: %+v", tg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("target node did not receive directed message")
	}

	select {
	case tg := <-otherGot:
		t.Fatalf("non-target node received directed message: %+v", tg)
	case <-time.After(500 * time.Millisecond):
	}
}

func TestRedisDedupSameMessageID(t *testing.T) {
	b := &Broadcaster{nodeID: "node-b", seen: make(map[string]time.Time)}
	var calls atomic.Int32
	b.handler = func(wsserver.Target, *protocol.Message) { calls.Add(1) }

	payload := []byte(`{"nodeId":"node-a","msgId":"m-1","target":{"kind":5,"value":"0/2"},"message":{"msgType":2,"format":0,"routeId":2001,"seq":1,"payload":"e30="}}`)
	b.handlePayload(payload)
	b.handlePayload(payload)
	if calls.Load() != 1 {
		t.Fatalf("handler calls = %d, want 1 (dedup)", calls.Load())
	}
}

type fakeBroadcaster struct{ n atomic.Int32 }

func (f *fakeBroadcaster) Publish(wsserver.Target, *protocol.Message) error {
	f.n.Add(1)
	return nil
}
func (f *fakeBroadcaster) Subscribe(func(wsserver.Target, *protocol.Message)) {}
func (f *fakeBroadcaster) Close() error                                       { return nil }

func TestRedisPublishFallbackOnError(t *testing.T) {
	fb := &fakeBroadcaster{}
	b := &Broadcaster{
		client: goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1", DialTimeout: 50 * time.Millisecond}),
		opts:   Options{Fallback: fb},
		nodeID: "node-a",
		seen:   make(map[string]time.Time),
		ctx:    context.Background(),
		cancel: func() {},
	}
	defer b.Close()

	err := b.Publish(wsserver.Target{Kind: wsserver.TargetGlobal}, &protocol.Message{
		Header: protocol.Header{Flags: protocol.Flags{MsgType: protocol.MsgTypeNotify}},
	})
	if err != nil {
		t.Fatalf("fallback should succeed, err = %v", err)
	}
	if fb.n.Load() != 1 {
		t.Fatalf("fallback calls = %d, want 1", fb.n.Load())
	}
}
