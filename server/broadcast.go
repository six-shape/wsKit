// 本文件负责广播的目标类型、Broadcaster 抽象、本地广播器与分片/限速辅助。
// Server 的本地投递、批量广播与业务 API 见 server.go。

package server

import (
	"hash/fnv"
	"strconv"
	"sync"
	"time"

	"mircoServer/pkg/ws/protocol"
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
	Kind   TargetKind // 目标类型
	Value  string     // 目标值（频道 ID / UID / Tier / SessionID / "shard/total"）
	NodeID string     // 目标节点 ID，空表示不限节点

	ExcludeUID       string // 排除的 UID
	ExcludeSessionID string // 排除的 SessionID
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

// Broadcaster 广播抽象：单进程 local 与跨进程 redis 实现同一接口。
type Broadcaster interface {
	Publish(target Target, msg *protocol.Message) error // 发布到目标
	Subscribe(handler func(Target, *protocol.Message))  // 订阅广播消息
	Close() error                                       // 关闭广播器
}

// LocalBroadcaster 进程内广播：直接调用 Server 的本地投递。
type LocalBroadcaster struct {
	srv *Server // 所属服务端

	mu       sync.RWMutex                      // 保护 handlers
	handlers []func(Target, *protocol.Message) // 订阅回调（本地发布不走回调）
}

// NewLocalBroadcaster 创建进程内广播器。
func NewLocalBroadcaster(srv *Server) *LocalBroadcaster {
	return &LocalBroadcaster{srv: srv}
}

// Publish 本地投递到目标。
func (b *LocalBroadcaster) Publish(target Target, msg *protocol.Message) error {
	b.srv.PublishTarget(target, msg)
	return nil
}

// Subscribe 仅保存回调；本地发布不经过订阅回调，避免重复投递。
func (b *LocalBroadcaster) Subscribe(handler func(Target, *protocol.Message)) {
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
