// 本文件定义服务端指标接口、空实现与基于原子计数的默认实现。

package server

import (
	"math"
	"sync/atomic"
	"time"

	"mircoServer/pkg/ws/protocol"
)

// Metrics 服务端指标接口；未注入时使用 NoopMetrics。
type Metrics interface {
	ConnOpen()
	ConnClose()
	MessageReceived(bytes int)
	MessageSent(bytes int)
	SendDrop(msgType protocol.MsgType, routeID uint16)
	BroadcastDropped(n int)
	FragmentTimeout()
	// DispatchDuration 记录单条消息的分发耗时。
	DispatchDuration(d time.Duration)
	// CompressionRatio 记录一次压缩的原始/压缩后字节数。
	CompressionRatio(original, compressed int)
	// SlowClient 记录一次“连接发生发送队列丢弃”（按连接去重由调用方保证）。
	SlowClient()
}

// NoopMetrics 空实现。
type NoopMetrics struct{}

func (NoopMetrics) ConnOpen()                         {}
func (NoopMetrics) ConnClose()                        {}
func (NoopMetrics) MessageReceived(int)               {}
func (NoopMetrics) MessageSent(int)                   {}
func (NoopMetrics) SendDrop(protocol.MsgType, uint16) {}
func (NoopMetrics) BroadcastDropped(int)              {}
func (NoopMetrics) FragmentTimeout()                  {}
func (NoopMetrics) DispatchDuration(time.Duration)    {}
func (NoopMetrics) CompressionRatio(int, int)         {}
func (NoopMetrics) SlowClient()                       {}

// StatsMetrics 基于原子计数的指标实现，便于测试与本地观测。
type StatsMetrics struct {
	connections      atomic.Int64 // 当前连接数
	connectionsTotal atomic.Int64 // 累计连接数
	received         atomic.Int64 // 收到消息数
	sent             atomic.Int64 // 发出消息数
	bytesIn          atomic.Int64 // 收到字节数
	bytesOut         atomic.Int64 // 发出字节数
	sendDrop         atomic.Int64 // 发送队列满丢弃数
	broadcastDrop    atomic.Int64 // 广播丢弃数
	fragmentTimeout  atomic.Int64 // 分片超时回收数
	slowClients      atomic.Int64 // 发生发送队列丢弃的连接数

	dispatchCount atomic.Int64 // 分发消息数
	dispatchNanos atomic.Int64 // 分发总耗时（纳秒）

	ratioBits atomic.Uint64 // 最近压缩比（math.Float64bits）
	ratioSeen atomic.Bool   // 是否已有压缩比样本
}

func (m *StatsMetrics) ConnOpen() {
	m.connections.Add(1)
	m.connectionsTotal.Add(1)
}
func (m *StatsMetrics) ConnClose() { m.connections.Add(-1) }
func (m *StatsMetrics) MessageReceived(n int) {
	m.received.Add(1)
	m.bytesIn.Add(int64(n))
}
func (m *StatsMetrics) MessageSent(n int) {
	m.sent.Add(1)
	m.bytesOut.Add(int64(n))
}
func (m *StatsMetrics) SendDrop(protocol.MsgType, uint16) { m.sendDrop.Add(1) }
func (m *StatsMetrics) BroadcastDropped(n int)            { m.broadcastDrop.Add(int64(n)) }
func (m *StatsMetrics) FragmentTimeout()                  { m.fragmentTimeout.Add(1) }
func (m *StatsMetrics) DispatchDuration(d time.Duration) {
	m.dispatchCount.Add(1)
	m.dispatchNanos.Add(d.Nanoseconds())
}
func (m *StatsMetrics) CompressionRatio(original, compressed int) {
	if original <= 0 || compressed < 0 {
		return
	}
	m.ratioBits.Store(math.Float64bits(float64(compressed) / float64(original)))
	m.ratioSeen.Store(true)
}
func (m *StatsMetrics) SlowClient() { m.slowClients.Add(1) }

// Connections 当前连接数。
func (m *StatsMetrics) Connections() int64 { return m.connections.Load() }

// ConnectionsTotal 累计连接数。
func (m *StatsMetrics) ConnectionsTotal() int64 { return m.connectionsTotal.Load() }

// Received 收到消息数。
func (m *StatsMetrics) Received() int64 { return m.received.Load() }

// Sent 发出消息数。
func (m *StatsMetrics) Sent() int64 { return m.sent.Load() }

// BytesIn 收到字节数。
func (m *StatsMetrics) BytesIn() int64 { return m.bytesIn.Load() }

// BytesOut 发出字节数。
func (m *StatsMetrics) BytesOut() int64 { return m.bytesOut.Load() }

// SendDropTotal 发送队列满丢弃数。
func (m *StatsMetrics) SendDropTotal() int64 { return m.sendDrop.Load() }

// BroadcastDropTotal 广播丢弃数。
func (m *StatsMetrics) BroadcastDropTotal() int64 { return m.broadcastDrop.Load() }

// FragmentTimeoutTotal 分片超时回收数。
func (m *StatsMetrics) FragmentTimeoutTotal() int64 { return m.fragmentTimeout.Load() }

// SlowClientTotal 发生过发送队列丢弃的连接数。
func (m *StatsMetrics) SlowClientTotal() int64 { return m.slowClients.Load() }

// DispatchCount 分发的消息数。
func (m *StatsMetrics) DispatchCount() int64 { return m.dispatchCount.Load() }

// DispatchDurationTotal 分发总耗时。
func (m *StatsMetrics) DispatchDurationTotal() time.Duration {
	return time.Duration(m.dispatchNanos.Load())
}

// LastCompressionRatio 最近一次压缩的压缩比（压缩后/压缩前）。
func (m *StatsMetrics) LastCompressionRatio() float64 {
	if !m.ratioSeen.Load() {
		return 1
	}
	return math.Float64frombits(m.ratioBits.Load())
}
