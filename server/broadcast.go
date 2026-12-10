// 本文件负责广播的目标类型、Broadcaster 抽象、本地广播器与分片/限速辅助。
// Server 的本地投递、批量广播与业务 API 见 server.go。

package server

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"strconv"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// TargetKind 广播目标类型。
type TargetKind int

const (
	TargetGlobal  TargetKind = iota // 全部已登录连接
	TargetChannel                   // 指定频道成员
	TargetUID                       // 指定 UID 的全部连接
	TargetTier                      // 指定分级标签的连接
	TargetSession                   // 指定会话（单连接直投）
	TargetShard                     // 按分片规则筛选连接
)

// Target 广播目标。
//
// NodeID 非空表示该消息只投递到指定节点：集群实现据此选择节点频道，
// 本地投递阶段忽略 NodeID。ExcludeUID / ExcludeSessionID 用于排除发起者。
type Target struct {
	Kind             TargetKind `json:"kind"`                       // 目标类型
	Value            string     `json:"value,omitempty"`            // 目标值（频道 ID / UID / Tier / SessionID / "shard/total"）
	NodeID           string     `json:"nodeId,omitempty"`           // 目标节点 ID，空表示不限节点
	ExcludeUID       string     `json:"excludeUid,omitempty"`       // 排除的 UID
	ExcludeSessionID string     `json:"excludeSessionId,omitempty"` // 排除的 SessionID
}

// excluded 判断会话是否被目标排除。
func (t Target) excluded(sess *Session) bool {
	if sess == nil {
		return true
	}
	if t.ExcludeSessionID != "" && sess.ID() == t.ExcludeSessionID {
		return true
	}
	return t.ExcludeUID != "" && sess.UID() == t.ExcludeUID
}

// filter 过滤被排除的会话；入参均为临时切片，可就地复用。
func (t Target) filter(in []*Session) []*Session {
	if t.ExcludeUID == "" && t.ExcludeSessionID == "" {
		return in
	}
	out := in[:0]
	for _, sess := range in {
		if !t.excluded(sess) {
			out = append(out, sess)
		}
	}
	return out
}

// Broadcast 跨节点广播消息：只承载业务语义与业务 JSON，与各网关的 WS 协议编码无关。
//
// 业务侧（不一定是 WS 网关）构造该结构并发布到广播器；WS 网关订阅后按
// RouteID 注册的原型把 Payload 解码成结构体，再按本网关会话 format 编码下发。
type Broadcast struct {
	MsgID   string          `json:"msgId,omitempty"`   // 消息唯一 ID，订阅端用于去重
	Target  Target          `json:"target"`            // 广播目标
	RouteID uint16          `json:"routeId"`           // 业务路由
	Payload json.RawMessage `json:"payload,omitempty"` // 业务对象 JSON（不含 WS 帧编码）
}

// NewBroadcast 构造跨节点广播：protobuf 消息用 protojson 编码，其余用 encoding/json。
// 与网关侧 handleBroadcast 的解码规则保持一致，避免两端 JSON 约定不一致。
func NewBroadcast(target Target, routeID uint16, v any) (Broadcast, error) {
	payload, err := marshalBroadcastPayload(v)
	if err != nil {
		return Broadcast{}, err
	}
	return Broadcast{Target: target, RouteID: routeID, Payload: payload}, nil
}

// marshalBroadcastPayload 将业务对象编码为业务 JSON。
func marshalBroadcastPayload(v any) (json.RawMessage, error) {
	if v == nil {
		return nil, nil
	}
	if pm, ok := v.(proto.Message); ok {
		data, err := protojson.Marshal(pm)
		if err != nil {
			return nil, err
		}
		return json.RawMessage(data), nil
	}
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(data), nil
}

// Broadcaster 跨节点业务广播抽象：发布/订阅的是业务 JSON，而不是 WS 编码帧。
type Broadcaster interface {
	Publish(ctx context.Context, msg Broadcast) error // 发布业务广播
	Subscribe(handler func(Broadcast))                // 订阅广播消息
	Close() error                                     // 关闭广播器
}

// LocalBroadcaster 进程内广播：直接把业务广播交给 Server 解码并本地投递。
// 单实例部署可把它作为 Broadcaster 注入业务层，保持与 Redis 实现一致的调用方式。
type LocalBroadcaster struct {
	srv *Server // 所属服务端

	mu       sync.RWMutex      // 保护 handlers
	handlers []func(Broadcast) // 订阅回调
}

// NewLocalBroadcaster 创建进程内广播器。
func NewLocalBroadcaster(srv *Server) *LocalBroadcaster {
	return &LocalBroadcaster{srv: srv}
}

// Publish 本地投递：存在订阅者时回调订阅者，否则直接交给 Server 解码并广播。
func (b *LocalBroadcaster) Publish(ctx context.Context, msg Broadcast) error {
	b.mu.RLock()
	handlers := make([]func(Broadcast), len(b.handlers))
	copy(handlers, b.handlers)
	b.mu.RUnlock()
	if len(handlers) == 0 {
		b.srv.handleBroadcast(msg)
		return nil
	}
	for _, h := range handlers {
		h(msg)
	}
	return nil
}

// Subscribe 保存订阅回调。
func (b *LocalBroadcaster) Subscribe(handler func(Broadcast)) {
	if handler == nil {
		return
	}
	b.mu.Lock()
	b.handlers = append(b.handlers, handler)
	b.mu.Unlock()
}

// Close 本地广播器无需释放资源。
func (b *LocalBroadcaster) Close() error { return nil }

// sessionShard 按会话 ID 哈希映射到 [0,total) 的分片号。
func sessionShard(sessionID string, total int) int {
	if total <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(sessionID))
	return int(h.Sum32() % uint32(total))
}

// parseShard 解析 shard 目标值，格式 "shard/total"（如 "2/8"）。
func parseShard(v string) (int, int) {
	for i := 0; i < len(v); i++ {
		if v[i] == '/' {
			shard, err1 := strconv.Atoi(v[:i])
			total, err2 := strconv.Atoi(v[i+1:])
			if err1 == nil && err2 == nil && total > 0 {
				return shard, total
			}
			break
		}
	}
	return 0, 1
}

// rateLimiter 简单令牌桶（按批次数限速）。
type rateLimiter struct {
	interval time.Duration // 相邻两次放行的最小间隔，<=0 表示不限速
	mu       sync.Mutex    // 保护 next
	next     time.Time     // 下一次允许放行的时间
}

// newRateLimiter 按每秒放行次数创建限速器；perSec<=0 表示不限速。
func newRateLimiter(perSec int) *rateLimiter {
	if perSec <= 0 {
		return &rateLimiter{}
	}
	return &rateLimiter{interval: time.Second / time.Duration(perSec)}
}

// wait 阻塞到下一次允许放行的时间。
func (l *rateLimiter) wait() {
	if l.interval <= 0 {
		return
	}
	l.mu.Lock()
	now := time.Now()
	if l.next.IsZero() || !now.Before(l.next) {
		l.next = now.Add(l.interval)
		l.mu.Unlock()
		return
	}
	d := l.next.Sub(now)
	l.next = l.next.Add(l.interval)
	l.mu.Unlock()
	time.Sleep(d)
}
