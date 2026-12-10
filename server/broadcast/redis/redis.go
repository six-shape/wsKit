// Package redis 基于 Redis Pub/Sub 实现跨节点业务广播。
//
// 传输内容是业务语义的 JSON（server.Broadcast），不含 WS 帧编码：
// 触发方（可以是任意业务进程）不需要知道各 WS 网关的 payload format；
// 网关订阅后按 BroadcastRegister 的原型解码，再按本机会话 format 编码并本地广播。
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"wsKit/server"

	goredis "github.com/redis/go-redis/v9"
)

// Options Redis 广播配置。
type Options struct {
	Addr          string // Redis 地址，必填
	Password      string // 密码
	DB            int    // 库编号
	ChannelPrefix string // 频道前缀，默认 ws
	NodeID        string // 节点 ID，默认自动生成

	// Fallback 发布失败时的降级广播器（通常为 server.NewLocalBroadcaster）。
	Fallback server.Broadcaster
	OnError  func(error) // 发布/订阅错误回调
}

// Broadcaster 基于 Redis Pub/Sub 的业务广播实现。
type Broadcaster struct {
	client *goredis.Client
	opts   Options
	prefix string
	nodeID string

	mu      sync.RWMutex
	handler func(server.Broadcast)

	ctx       context.Context
	cancel    context.CancelFunc
	started   atomic.Bool
	closeOnce sync.Once

	seenMu  sync.Mutex
	seen    map[string]time.Time
	counter atomic.Uint64
}

// New 创建 Redis 广播器并做连通性检查。
func New(opts Options) (*Broadcaster, error) {
	if opts.Addr == "" {
		return nil, errors.New("ws redis broadcast: addr is empty")
	}
	if opts.ChannelPrefix == "" {
		opts.ChannelPrefix = "ws"
	}
	if opts.NodeID == "" {
		opts.NodeID = fmt.Sprintf("node-%d", time.Now().UnixNano())
	}

	ctx, cancel := context.WithCancel(context.Background())
	client := goredis.NewClient(&goredis.Options{
		Addr:     opts.Addr,
		Password: opts.Password,
		DB:       opts.DB,
	})
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		cancel()
		return nil, fmt.Errorf("ws redis broadcast: ping: %w", err)
	}

	return &Broadcaster{
		client: client,
		opts:   opts,
		prefix: opts.ChannelPrefix,
		nodeID: opts.NodeID,
		ctx:    ctx,
		cancel: cancel,
		seen:   make(map[string]time.Time),
	}, nil
}

func (b *Broadcaster) newMsgID() string {
	return fmt.Sprintf("%s-%d-%d", b.nodeID, time.Now().UnixNano(), b.counter.Add(1))
}

// Publish 发布业务广播；ctx 为 nil 时使用广播器内部上下文。
// Redis 发布失败时回调 OnError，并在配置了 Fallback 时降级到该广播器。
func (b *Broadcaster) Publish(ctx context.Context, msg server.Broadcast) error {
	if ctx == nil {
		ctx = b.ctx
	}
	if msg.MsgID == "" {
		msg.MsgID = b.newMsgID()
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	err = b.client.Publish(ctx, b.channelFor(msg.Target), data).Err()
	if err == nil {
		return nil
	}
	b.reportError(err)
	if b.opts.Fallback != nil {
		if ferr := b.opts.Fallback.Publish(ctx, msg); ferr == nil {
			return nil
		} else {
			return ferr
		}
	}
	return err
}

func (b *Broadcaster) channelFor(target server.Target) string {
	// 定向发布：只写目标节点频道，其他节点不会收到。
	if target.NodeID != "" {
		return b.prefix + ":node:" + target.NodeID
	}
	switch target.Kind {
	case server.TargetChannel:
		return b.prefix + ":channel:" + target.Value
	case server.TargetUID:
		return b.prefix + ":uid:" + target.Value
	case server.TargetTier:
		return b.prefix + ":tier:" + target.Value
	case server.TargetSession:
		return b.prefix + ":session:" + target.Value
	case server.TargetShard:
		// 频道仅含分片号：ws:shard:{n}；目标值格式 "n/total"
		shard, _ := parseShardValue(target.Value)
		return b.prefix + ":shard:" + strconv.Itoa(shard)
	default:
		return b.prefix + ":global"
	}
}

// Subscribe 订阅所有广播频道；回调在收到消息后执行。
func (b *Broadcaster) Subscribe(handler func(server.Broadcast)) {
	b.mu.Lock()
	b.handler = handler
	b.mu.Unlock()
	if handler == nil {
		return
	}
	if !b.started.CompareAndSwap(false, true) {
		return
	}
	go b.loop()
}

func (b *Broadcaster) loop() {
	// 显式订阅：
	//   global      —— 全服公告，所有网关
	//   channel:*   —— 频道/同城/房间，所有网关按本地成员过滤
	//   node:{self} —— 定向投递，只有目标网关收到
	//   uid/tier/session/shard —— 兼容未指定 NodeID 的非定向调用
	patterns := []string{
		b.prefix + ":global",
		b.prefix + ":channel:*",
		b.prefix + ":uid:*",
		b.prefix + ":tier:*",
		b.prefix + ":session:*",
		b.prefix + ":shard:*",
		b.prefix + ":node:" + b.nodeID,
	}
	pubsub := b.client.PSubscribe(b.ctx, patterns...)
	defer func() { _ = pubsub.Close() }()

	ch := pubsub.Channel()
	for msg := range ch {
		b.handlePayload([]byte(msg.Payload))
	}
}

// handlePayload 解析业务广播并回调订阅者；按 MsgID 去重。
func (b *Broadcaster) handlePayload(data []byte) {
	var msg server.Broadcast
	if err := json.Unmarshal(data, &msg); err != nil {
		b.reportError(err)
		return
	}
	if b.markSeen(msg.MsgID) {
		return
	}
	// 定向节点消息只处理本节点；订阅侧做兜底过滤。
	if msg.Target.NodeID != "" && msg.Target.NodeID != b.nodeID {
		return
	}

	b.mu.RLock()
	handler := b.handler
	b.mu.RUnlock()
	if handler == nil {
		return
	}
	handler(msg)
}

// markSeen 按 MsgID 去重，返回 true 表示重复消息。
func (b *Broadcaster) markSeen(id string) bool {
	if id == "" {
		return false
	}
	b.seenMu.Lock()
	defer b.seenMu.Unlock()
	if _, ok := b.seen[id]; ok {
		return true
	}
	if len(b.seen) >= 4096 {
		// 简单清理：重置去重表，避免无界增长
		b.seen = make(map[string]time.Time, 1024)
	}
	b.seen[id] = time.Now()
	return false
}

func (b *Broadcaster) reportError(err error) {
	if b.opts.OnError != nil {
		b.opts.OnError(err)
	}
}

func parseShardValue(v string) (int, int) {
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

// Close 取消订阅并关闭客户端。
func (b *Broadcaster) Close() error {
	var err error
	b.closeOnce.Do(func() {
		b.cancel()
		if b.client != nil {
			err = b.client.Close()
		}
	})
	return err
}
