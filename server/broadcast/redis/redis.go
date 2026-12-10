// Package redis 提供基于 Redis Pub/Sub 的跨进程广播实现。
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

	"mircoServer/pkg/ws/protocol"
	wsserver "mircoServer/pkg/ws/server"

	goredis "github.com/redis/go-redis/v9"
)

// Options Redis 广播配置。
type Options struct {
	Addr          string
	Password      string
	DB            int
	ChannelPrefix string // 默认 ws
	NodeID        string // 默认自动生成
	// Fallback Redis 不可用时的降级广播器（通常为 local 实现）。
	Fallback wsserver.Broadcaster
	OnError  func(error)
}

// Broadcaster 基于 Redis Pub/Sub 的广播实现，消息格式：
// {nodeId, msgId, target, message}
type Broadcaster struct {
	client *goredis.Client
	opts   Options
	prefix string
	nodeID string

	mu      sync.RWMutex
	handler func(wsserver.Target, *protocol.Message)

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

type targetJSON struct {
	Kind             int    `json:"kind"`
	Value            string `json:"value"`
	NodeID           string `json:"nodeId,omitempty"`
	ExcludeUID       string `json:"excludeUid,omitempty"`
	ExcludeSessionID string `json:"excludeSessionId,omitempty"`
}

type messageJSON struct {
	MsgType    uint8  `json:"msgType"`
	Format     uint8  `json:"format"`
	Codec      uint8  `json:"codec"`
	RouteID    uint16 `json:"routeId"`
	Seq        uint32 `json:"seq"`
	ChunkIndex uint8  `json:"chunkIndex"`
	ChunkTotal uint8  `json:"chunkTotal"`
	RequestSeq uint32 `json:"requestSeq,omitempty"`
	ChunkSize  uint32 `json:"chunkSize,omitempty"`
	TotalSize  uint32 `json:"totalSize,omitempty"`
	CRC32      uint32 `json:"crc32,omitempty"`
	Payload    []byte `json:"payload,omitempty"`
}

type envelope struct {
	NodeID  string      `json:"nodeId"`
	MsgID   string      `json:"msgId"`
	Target  targetJSON  `json:"target"`
	Message messageJSON `json:"message"`
}

func (b *Broadcaster) newMsgID() string {
	return fmt.Sprintf("%s-%d", b.nodeID, b.counter.Add(1))
}

// Publish 发布到 Redis。
func (b *Broadcaster) Publish(target wsserver.Target, msg *protocol.Message) error {
	if msg == nil {
		return errors.New("ws redis broadcast: nil message")
	}
	env := envelope{
		NodeID: b.nodeID,
		MsgID:  b.newMsgID(),
		Target: targetJSON{
			Kind:             int(target.Kind),
			Value:            target.Value,
			NodeID:           target.NodeID,
			ExcludeUID:       target.ExcludeUID,
			ExcludeSessionID: target.ExcludeSessionID,
		},
		Message: messageJSON{
			MsgType:    uint8(msg.Flags.MsgType),
			Format:     uint8(msg.Flags.Format),
			Codec:      uint8(msg.Flags.Codec),
			RouteID:    msg.RouteID,
			Seq:        msg.Seq,
			ChunkIndex: msg.ChunkIndex,
			ChunkTotal: msg.ChunkTotal,
			RequestSeq: msg.RequestSeq,
			ChunkSize:  msg.ChunkSize,
			TotalSize:  msg.TotalSize,
			CRC32:      msg.CRC32,
			Payload:    msg.Payload,
		},
	}
	data, err := json.Marshal(env)
	if err != nil {
		return err
	}
	err = b.client.Publish(b.ctx, b.channelFor(target), data).Err()
	if err == nil {
		return nil
	}
	b.reportError(err)
	// Redis 故障：降级为本地广播，不阻塞主链路
	if b.opts.Fallback != nil {
		if ferr := b.opts.Fallback.Publish(target, msg); ferr == nil {
			return nil
		} else {
			return ferr
		}
	}
	return err
}

func (b *Broadcaster) channelFor(target wsserver.Target) string {
	// 定向发布：只写目标节点频道，其他节点不会收到。
	if target.NodeID != "" {
		return b.prefix + ":node:" + target.NodeID
	}
	switch target.Kind {
	case wsserver.TargetChannel:
		return b.prefix + ":channel:" + target.Value
	case wsserver.TargetUID:
		return b.prefix + ":uid:" + target.Value
	case wsserver.TargetTier:
		return b.prefix + ":tier:" + target.Value
	case wsserver.TargetSession:
		return b.prefix + ":session:" + target.Value
	case wsserver.TargetShard:
		// 频道仅含分片号：ws:shard:{n}；目标值格式 "n/total"
		shard, _ := parseShardValue(target.Value)
		return b.prefix + ":shard:" + strconv.Itoa(shard)
	default:
		return b.prefix + ":global"
	}
}

// Subscribe 订阅所有广播频道；回调在收到消息后执行。
func (b *Broadcaster) Subscribe(handler func(wsserver.Target, *protocol.Message)) {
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
	//   node:{self} —— 定向投递（如私聊），只有目标网关收到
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

func (b *Broadcaster) handlePayload(data []byte) {
	var env envelope
	if err := json.Unmarshal(data, &env); err != nil {
		b.reportError(err)
		return
	}
	// 不再忽略自己发布的消息：每条消息只发布到一个频道，
	// 发布网关也从 Redis 回环收到一次，保证同节点用户不漏发。
	if b.markSeen(env.MsgID) {
		return
	}

	b.mu.RLock()
	handler := b.handler
	b.mu.RUnlock()
	if handler == nil {
		return
	}

	target := wsserver.Target{
		Kind:             wsserver.TargetKind(env.Target.Kind),
		Value:            env.Target.Value,
		NodeID:           env.Target.NodeID,
		ExcludeUID:       env.Target.ExcludeUID,
		ExcludeSessionID: env.Target.ExcludeSessionID,
	}
	msg := &protocol.Message{
		Header: protocol.Header{
			Flags: protocol.Flags{
				MsgType: protocol.MsgType(env.Message.MsgType),
				Format:  protocol.Format(env.Message.Format),
				Codec:   protocol.CodecType(env.Message.Codec),
			},
			RouteID:    env.Message.RouteID,
			Seq:        env.Message.Seq,
			ChunkIndex: env.Message.ChunkIndex,
			ChunkTotal: env.Message.ChunkTotal,
		},
		RequestSeq: env.Message.RequestSeq,
		Payload:    env.Message.Payload,
		ChunkSize:  env.Message.ChunkSize,
		TotalSize:  env.Message.TotalSize,
		CRC32:      env.Message.CRC32,
	}
	handler(target, msg)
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
