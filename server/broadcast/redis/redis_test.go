package redis

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	wsserver "wsKit/server"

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

	got := make(chan wsserver.Broadcast, 4)
	b.Subscribe(func(msg wsserver.Broadcast) {
		got <- msg
	})
	time.Sleep(200 * time.Millisecond) // 等待 PSubscribe 生效

	msg, err := wsserver.NewBroadcast(
		wsserver.Target{Kind: wsserver.TargetUID, Value: "u1"},
		2001,
		map[string]string{"text": "hello"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Publish(context.Background(), msg); err != nil {
		t.Fatal(err)
	}

	select {
	case received := <-got:
		if received.Target.Kind != wsserver.TargetUID || received.Target.Value != "u1" {
			t.Fatalf("target = %+v", received.Target)
		}
		if received.RouteID != 2001 || string(received.Payload) != `{"text":"hello"}` {
			t.Fatalf("route = %d payload = %s", received.RouteID, received.Payload)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cross-node broadcast not received (miniredis pubsub?)")
	}

	// 发布节点自身也应收到一次（Redis 回环统一投递），且订阅端按 MsgID 去重。
	var selfCount atomic.Int32
	a.Subscribe(func(wsserver.Broadcast) {
		selfCount.Add(1)
	})
	time.Sleep(100 * time.Millisecond)
	if err := a.Publish(context.Background(), wsserver.Broadcast{
		Target:  wsserver.Target{Kind: wsserver.TargetSession, Value: "s1"},
		RouteID: 2002,
		Payload: json.RawMessage(`{"x":1}`),
	}); err != nil {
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

	got := make(chan wsserver.Broadcast, 2)
	otherGot := make(chan wsserver.Broadcast, 2)
	target.Subscribe(func(msg wsserver.Broadcast) { got <- msg })
	other.Subscribe(func(msg wsserver.Broadcast) { otherGot <- msg })
	time.Sleep(200 * time.Millisecond)

	pub, err := New(Options{Addr: mr.Addr(), ChannelPrefix: "wsd", NodeID: "biz"})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()

	if err := pub.Publish(context.Background(), wsserver.Broadcast{
		Target: wsserver.Target{
			Kind: wsserver.TargetUID, Value: "u9", NodeID: "node-b", ExcludeUID: "u1",
		},
		RouteID: 2003,
		Payload: json.RawMessage(`{"x":1}`),
	}); err != nil {
		t.Fatal(err)
	}

	select {
	case msg := <-got:
		if msg.Target.NodeID != "node-b" || msg.Target.Kind != wsserver.TargetUID || msg.Target.Value != "u9" {
			t.Fatalf("target = %+v", msg.Target)
		}
		if msg.Target.ExcludeUID != "u1" {
			t.Fatalf("excludeUid lost in envelope: %+v", msg.Target)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("target node did not receive directed message")
	}

	select {
	case msg := <-otherGot:
		t.Fatalf("non-target node received directed message: %+v", msg)
	case <-time.After(500 * time.Millisecond):
	}
}

func TestRedisDedupSameMessageID(t *testing.T) {
	b := &Broadcaster{nodeID: "node-b", seen: make(map[string]time.Time)}
	var calls atomic.Int32
	b.handler = func(wsserver.Broadcast) { calls.Add(1) }

	payload := []byte(`{"msgId":"m-1","target":{"kind":5,"value":"0/2"},"routeId":2001,"payload":{"x":1}}`)
	b.handlePayload(payload)
	b.handlePayload(payload)
	if calls.Load() != 1 {
		t.Fatalf("handler calls = %d, want 1 (dedup)", calls.Load())
	}
}

type fakeBroadcaster struct{ n atomic.Int32 }

func (f *fakeBroadcaster) Publish(context.Context, wsserver.Broadcast) error { f.n.Add(1); return nil }
func (f *fakeBroadcaster) Subscribe(func(wsserver.Broadcast))                {}
func (f *fakeBroadcaster) Close() error                                      { return nil }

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

	err := b.Publish(context.Background(), wsserver.Broadcast{
		Target:  wsserver.Target{Kind: wsserver.TargetGlobal},
		RouteID: 2001,
		Payload: json.RawMessage(`{"x":1}`),
	})
	if err != nil {
		t.Fatalf("fallback should succeed, err = %v", err)
	}
	if fb.n.Load() != 1 {
		t.Fatalf("fallback calls = %d, want 1", fb.n.Load())
	}
}
