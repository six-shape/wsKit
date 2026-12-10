package server

import (
	"testing"

	"mircoServer/pkg/ws/protocol"
)

// TestEnqueueDropMetrics 验证发送队列满时非阻塞丢弃、指标只记录一次慢客户端。
func TestEnqueueDropMetrics(t *testing.T) {
	stats := &StatsMetrics{}
	srv := New(WithMetrics(stats))
	s := &Session{id: "slow-1", srv: srv, send: make(chan outgoing, 1)}

	if !s.enqueue(outgoing{msgType: protocol.MsgTypeNotify, routeID: 2001}) {
		t.Fatal("first enqueue should succeed")
	}
	if s.enqueue(outgoing{msgType: protocol.MsgTypeNotify, routeID: 2001}) {
		t.Fatal("second enqueue should drop")
	}
	if got := stats.SendDropTotal(); got != 1 {
		t.Fatalf("send drop = %d, want 1", got)
	}
	if got := stats.SlowClientTotal(); got != 1 {
		t.Fatalf("slow client = %d, want 1", got)
	}

	if s.enqueue(outgoing{msgType: protocol.MsgTypeNotify, routeID: 2001}) {
		t.Fatal("third enqueue should drop")
	}
	if got := stats.SendDropTotal(); got != 2 {
		t.Fatalf("send drop = %d, want 2", got)
	}
	if got := stats.SlowClientTotal(); got != 1 {
		t.Fatalf("slow client = %d, want 1 (per session)", got)
	}
}
