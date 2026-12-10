// 本文件负责会话的全部逻辑：状态与访问器、登录绑定、入站读取与分发、
// 出站发送与组帧、发送队列与写循环，以及会话关闭。

package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"wsKit/consts"
	"wsKit/protocol"

	"github.com/gorilla/websocket"
)

// 会话认证相关错误。
var (
	// ErrUIDAlreadyBound 会话已绑定其它 UID，不能重复绑定。
	ErrUIDAlreadyBound = errors.New("ws: session already bound to uid")
	// ErrUIDLimit 同一 UID 的连接数已达上限，且未开启踢旧连接。
	ErrUIDLimit = errors.New("ws: max connections per uid reached")
)

// Session 表示一条 WebSocket 连接及其关联的认证状态、业务标签与发送队列。
type Session struct {
	id      string          // 会话唯一 ID
	conn    *websocket.Conn // 底层 WebSocket 连接
	srv     *Server         // 所属服务端
	wire    protocol.Wire   // 握手协商的承载方式
	format  protocol.Format // 握手协商的 payload 格式
	codec   protocol.CodecType
	created time.Time // 会话创建时间

	send       chan outgoing // 出站帧队列，由 writePump 单写者消费
	writerDone chan struct{} // writePump 退出信号
	termOnce   sync.Once     // 保证 Terminate 只执行一次
	closed     atomic.Bool   // 会话是否已关闭

	sendSeq    atomic.Uint32 // 出站消息序号，0 被跳过
	lastActive atomic.Int64  // 最近活跃时间（unix nano）
	authedAt   atomic.Int64  // 最近登录时间（unix nano）

	mu       sync.RWMutex      // 保护 uid/tier/tags/channels
	uid      string            // 已绑定用户 ID，空表示未登录
	tier     string            // 业务分级标签
	tags     map[string]string // 业务自定义标签
	channels map[string]struct{}

	kv sync.Map // 业务侧会话级键值存储

	assembler  *protocol.Assembler // 入站分片组装器
	loginTimer *time.Timer         // 未登录超时计时器
	lanes      sync.Map            // laneKey -> *lane，按 lane 串行执行
	slowFlag   atomic.Bool         // 是否已上报过慢客户端（去重用）
}

// outgoing 是发送队列中的一条待写帧或关闭指令。
type outgoing struct {
	messageType int    // WebSocket 帧类型（Text/Binary）
	data        []byte // 已编码的帧数据

	msgType    protocol.MsgType // 协议消息类型，用于指标与日志
	routeID    uint16           // 业务路由 ID，用于指标与日志
	seq        uint32           // 出站序号
	requestSeq uint32           // 响应消息对应的请求序号

	isClose   bool   // 是否为关闭指令
	closeCode int    // Close 帧分类码，0 表示不发送 Close 帧
	reason    string // 关闭原因
}

// frame 是编码后的单帧。
type frame struct {
	messageType int    // WebSocket 帧类型（Text/Binary）
	data        []byte // 编码结果
	seq         uint32 // 出站序号
	requestSeq  uint32 // 响应消息对应的请求序号
}

// newSessionID 生成 16 字节随机十六进制会话 ID，随机源失败时退化为时间戳。
func newSessionID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("sess-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// newSession 依据握手协商结果构造会话，并初始化分片组装器与发送队列。
func newSession(srv *Server, conn *websocket.Conn, wire protocol.Wire, format protocol.Format, codec protocol.CodecType) *Session {
	now := srv.cfg.Now()
	s := &Session{
		id:         newSessionID(),
		conn:       conn,
		srv:        srv,
		wire:       wire,
		format:     format,
		codec:      codec,
		created:    now,
		send:       make(chan outgoing, srv.cfg.SendQueueSize),
		writerDone: make(chan struct{}),
		tags:       make(map[string]string),
		channels:   make(map[string]struct{}),
		assembler: protocol.NewAssembler(protocol.FragmentConfig{
			MaxPayloadBytes: srv.cfg.MaxPayloadBytes,
			MaxChunkSize:    srv.cfg.MaxChunkSize,
			MessageTimeout:  srv.cfg.MessageTimeout,
			MaxInFlight:     srv.cfg.MaxInFlightMessages,
			Now:             srv.cfg.Now,
		}),
	}
	s.lastActive.Store(now.UnixNano())
	return s
}

// ---------------------------------------------------------------------------
// 一、状态访问与登录绑定
// ---------------------------------------------------------------------------

// ID 返回会话 ID。
func (s *Session) ID() string { return s.id }

// Wire 返回握手协商的 wire 模式。
func (s *Session) Wire() protocol.Wire { return s.wire }

// Format 返回握手协商的 payload 格式。
func (s *Session) Format() protocol.Format { return s.format }

// Codec 返回握手协商的首选压缩算法。
func (s *Session) Codec() protocol.CodecType { return s.codec }

// UID 返回已绑定用户 ID，空字符串表示未登录。
func (s *Session) UID() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.uid
}

// IsAuthenticated 是否已绑定 UID。
func (s *Session) IsAuthenticated() bool { return s.UID() != "" }

// Tier 返回业务分级标签。
func (s *Session) Tier() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tier
}

// SetTier 设置业务分级标签。
func (s *Session) SetTier(tier string) {
	s.mu.Lock()
	s.tier = tier
	s.mu.Unlock()
}

// SetTag 设置业务标签。
func (s *Session) SetTag(key, value string) {
	s.mu.Lock()
	s.tags[key] = value
	s.mu.Unlock()
}

// Tag 读取业务标签。
func (s *Session) Tag(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.tags[key]
	return v, ok
}

// Channels 返回会话已加入的频道 ID 快照。
func (s *Session) Channels() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.channels))
	for id := range s.channels {
		out = append(out, id)
	}
	return out
}

// CreatedAt 返回连接创建时间。
func (s *Session) CreatedAt() time.Time { return s.created }

// LastActiveAt 返回最近一次收到入站帧的时间。
func (s *Session) LastActiveAt() time.Time {
	return time.Unix(0, s.lastActive.Load())
}

// AuthedAt 返回最近一次登录时间。
func (s *Session) AuthedAt() time.Time {
	return time.Unix(0, s.authedAt.Load())
}

// BindUID 绑定用户 ID，执行多端连接策略，并停止未登录超时计时器。
func (s *Session) BindUID(uid string) error {
	if uid == "" {
		return errors.New("ws: uid must not be empty")
	}
	s.mu.Lock()
	if s.uid == uid {
		s.mu.Unlock()
		return nil
	}
	if s.uid != "" {
		s.mu.Unlock()
		return ErrUIDAlreadyBound
	}
	s.mu.Unlock()

	if err := s.srv.bindUID(s, uid); err != nil {
		return err
	}

	s.mu.Lock()
	s.uid = uid
	s.mu.Unlock()
	s.authedAt.Store(s.srv.cfg.Now().UnixNano())
	if s.loginTimer != nil {
		s.loginTimer.Stop()
	}
	s.srv.registry.moveToUID(s)
	return nil
}

// UnbindUID 解绑用户 ID，保留连接（用于业务登出）。
func (s *Session) UnbindUID() {
	s.mu.Lock()
	old := s.uid
	s.uid = ""
	s.mu.Unlock()
	if old != "" {
		s.srv.registry.moveToSession(s, old)
	}
}

// Set 写入业务会话级 KV。
func (s *Session) Set(key string, value any) { s.kv.Store(key, value) }

// Get 读取业务会话级 KV。
func (s *Session) Get(key string) (any, bool) { return s.kv.Load(key) }

// Delete 删除业务会话级 KV。
func (s *Session) Delete(key string) { s.kv.Delete(key) }

// touch 刷新最近活跃时间。
func (s *Session) touch() {
	s.lastActive.Store(s.srv.cfg.Now().UnixNano())
}

// nextSeq 分配下一个非 0 的出站序号。
func (s *Session) nextSeq() uint32 {
	for {
		v := s.sendSeq.Add(1)
		if v != 0 {
			return v
		}
	}
}

// addChannel 记录会话已加入的频道。
func (s *Session) addChannel(id string) {
	s.mu.Lock()
	s.channels[id] = struct{}{}
	s.mu.Unlock()
}

// removeChannel 移除会话的频道记录。
func (s *Session) removeChannel(id string) {
	s.mu.Lock()
	delete(s.channels, id)
	s.mu.Unlock()
}

// enqueueLane 将任务投递到指定 lane 串行执行；lane 不存在时惰性创建。
func (s *Session) enqueueLane(key string, limit int, submit func(func()) bool, task func()) bool {
	v, _ := s.lanes.LoadOrStore(key, &lane{})
	return v.(*lane).push(task, submit, limit)
}

// ---------------------------------------------------------------------------
// 二、入站读取、分片与消息分类
// ---------------------------------------------------------------------------

// run 启动写循环（可选未登录超时）并进入阻塞的读循环；ServeHTTP 持有连接直到此函数返回。
func (s *Session) run() {
	go s.writePump()
	if s.srv.cfg.kickUnauthenticated() {
		s.loginTimer = time.AfterFunc(s.srv.cfg.LoginTimeout, func() {
			if s.UID() == "" {
				s.Terminate(protocol.CodeUnauthenticated, "login timeout")
			}
		})
	}
	s.readPump()
}

// readPump 读取 WebSocket 帧并交给 handleFrame；读错误或心跳超时触发会话终止。
func (s *Session) readPump() {
	cfg := s.srv.cfg
	deadline := 2 * cfg.HeartbeatInterval
	s.conn.SetReadLimit(cfg.MaxFrameSize)
	_ = s.conn.SetReadDeadline(cfg.Now().Add(deadline))
	s.conn.SetPongHandler(func(string) error {
		s.touch()
		return s.conn.SetReadDeadline(cfg.Now().Add(deadline))
	})

	for {
		frameType, data, err := s.conn.ReadMessage()
		if err != nil {
			code := protocol.CodeOK
			msg := "connection closed"
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				code = protocol.CodeHeartbeatTimeout
				msg = "heartbeat timeout"
			}
			s.Terminate(code, msg)
			return
		}
		s.touch()
		_ = s.conn.SetReadDeadline(cfg.Now().Add(deadline))

		if err := s.handleFrame(frameType, data); err != nil {
			if s.srv.onError != nil {
				s.srv.onError(s, err)
			}
			s.srv.logger().Warnf("session %s handle frame: %v", s.id, err)
		}
	}
}

// handleFrame 校验帧类型、解码消息、处理分片并做大小限制，最后交给 processMessage。
func (s *Session) handleFrame(frameType int, data []byte) error {
	wantText := s.wire.IsText()
	if wantText && frameType != websocket.TextMessage {
		s.Terminate(protocol.CodeProtocolError, "unexpected binary frame")
		return fmt.Errorf("ws: unexpected binary frame for wire=json")
	}
	if !wantText && frameType != websocket.BinaryMessage {
		s.Terminate(protocol.CodeProtocolError, "unexpected text frame")
		return fmt.Errorf("ws: unexpected text frame for wire=binary")
	}

	var (
		msg *protocol.Message
		err error
	)
	if wantText {
		msg, err = protocol.DecodeJSONMessage(data)
	} else {
		msg, err = protocol.DecodeBinaryMessage(data)
	}
	if err != nil {
		// 头字段非法时仍尝试定位 request 的 routeID/seq，回 Result{code=9}；
		// 无法定位（notify/未知 MsgType/seq=0）则直接按协议错误断开。
		if h, ok := protocol.PeekHeader(data); ok && h.Flags.MsgType == protocol.MsgTypeRequest && h.Seq != 0 {
			s.SendError(h.RouteID, h.Seq, protocol.CodeProtocolError, err.Error())
			return err
		}
		s.Terminate(protocol.CodeProtocolError, err.Error())
		return err
	}
	s.srv.metrics.MessageReceived(len(data))

	// 顺带回收超时未收齐的分片，避免仅在有新分片时才清理。
	if n := s.assembler.Sweep(); n > 0 {
		for i := 0; i < n; i++ {
			s.srv.metrics.FragmentTimeout()
		}
	}

	if msg.Fragmented() {
		done, err := s.assembler.Add(msg)
		if err != nil {
			s.handleFragmentError(msg, err)
			return err
		}
		if done == nil {
			return nil
		}
		msg = done
	}

	if int64(len(msg.Payload)) > s.srv.cfg.MaxPayloadBytes {
		if msg.Flags.MsgType == protocol.MsgTypeRequest {
			s.SendError(msg.RouteID, msg.Seq, protocol.CodeProtocolError, "payload too large")
		}
		// 累计字节超限：丢弃并断开连接
		s.Terminate(protocol.CodeProtocolError, "payload too large")
		return fmt.Errorf("ws: payload too large: %d", len(msg.Payload))
	}

	s.processMessage(msg)
	return nil
}

// handleFragmentError 按分片异常类型与 FragmentDropPolicy 决定回错误、静默或断开。
func (s *Session) handleFragmentError(msg *protocol.Message, err error) {
	code := protocol.CodeProtocolError
	switch {
	case errors.Is(err, protocol.ErrFragmentCRC):
		code = protocol.CodeFragmentCRC
	case errors.Is(err, protocol.ErrFragmentIncomplete):
		code = protocol.CodeFragmentIncomplete
	}

	policy := s.srv.cfg.FragmentDropPolicy
	if msg.Flags.MsgType == protocol.MsgTypeRequest && policy != consts.FragmentDropSilent {
		s.SendError(msg.RouteID, msg.Seq, code, err.Error())
	}
	if policy == consts.FragmentDropClose || (policy == consts.FragmentDropError && msg.Flags.MsgType != protocol.MsgTypeRequest) {
		s.Terminate(code, err.Error())
	}
}

// processMessage 按消息类型分流：响应交给反向请求匹配，通知/请求交给 Dispatcher。
func (s *Session) processMessage(msg *protocol.Message) {
	switch msg.Flags.MsgType {
	case protocol.MsgTypeResponse:
		// 客户端对服务端反向请求的响应。
		if s.srv.settleResponse(s.id, s.format, msg) {
			return
		}
		s.srv.logger().Warnf("session %s drop response for route %d seq=%d requestSeq=%d (no pending request)",
			s.id, msg.RouteID, msg.Seq, msg.RequestSeq)
		return
	case protocol.MsgTypeNotify:
		if msg.RouteID == protocol.RouteHeartbeat {
			return // 心跳：touch 已刷新，服务端不回包
		}
		if protocol.IsFrameworkRoute(msg.RouteID) {
			return // ack/flow-control 等一期忽略
		}
		s.srv.dispatcher.Dispatch(s, msg)
	case protocol.MsgTypeRequest:
		if protocol.IsFrameworkRoute(msg.RouteID) {
			s.SendError(msg.RouteID, msg.Seq, protocol.CodeRouteNotFound, "route not found")
			return
		}
		s.srv.dispatcher.Dispatch(s, msg)
	}
}

// ---------------------------------------------------------------------------
// 三、出站发送与组帧
// ---------------------------------------------------------------------------

// SendNotify 发送业务通知（使用会话协商的 format）。
func (s *Session) SendNotify(routeID uint16, payload []byte) bool {
	return s.sendMessage(protocol.MsgTypeNotify, routeID, payload, 0)
}

// SendNotifyWithFormat 按指定 format 发送通知（广播场景 payload 已按该 format 编码）。
func (s *Session) SendNotifyWithFormat(routeID uint16, format protocol.Format, payload []byte) bool {
	return s.sendMessageAs(protocol.MsgTypeNotify, routeID, format, payload, 0)
}

// SendResponse 发送响应：encodedResult 为已编码的 Result。
func (s *Session) SendResponse(routeID uint16, reqSeq uint32, encodedResult []byte) bool {
	return s.sendMessage(protocol.MsgTypeResponse, routeID, encodedResult, reqSeq)
}

// SendError 发送错误响应。
func (s *Session) SendError(routeID uint16, reqSeq uint32, code protocol.Code, message string) bool {
	payload, err := protocol.EncodeResult(s.format, protocol.NewResult(int32(code), message))
	if err != nil {
		s.srv.logger().Errorf("session %s encode error result: %v", s.id, err)
		return false
	}
	return s.sendMessage(protocol.MsgTypeResponse, routeID, payload, reqSeq)
}

// SendRequest 以指定 Seq 发送服务端反向请求；响应通过 Server.Request 等待。
func (s *Session) SendRequest(routeID uint16, seq uint32, payload []byte) bool {
	return s.sendMessageWithSeq(protocol.MsgTypeRequest, routeID, s.format, payload, 0, seq)
}

// sendMessage 使用会话协商的 format 发送消息。
func (s *Session) sendMessage(mt protocol.MsgType, routeID uint16, payload []byte, reqSeq uint32) bool {
	return s.sendMessageAs(mt, routeID, s.format, payload, reqSeq)
}

// sendMessageAs 使用指定 format 发送消息。
func (s *Session) sendMessageAs(mt protocol.MsgType, routeID uint16, format protocol.Format, payload []byte, reqSeq uint32) bool {
	return s.sendMessageWithSeq(mt, routeID, format, payload, reqSeq, 0)
}

// sendMessageWithSeq 完成压缩决策、组帧并入队；seq 为 0 时自动分配。
func (s *Session) sendMessageWithSeq(mt protocol.MsgType, routeID uint16, format protocol.Format, payload []byte, reqSeq, seq uint32) bool {
	if s.conn == nil {
		return false
	}

	codec := s.srv.codecFor(routeID, len(payload))
	// 客户端通过握手 codec 声明自身支持的算法；未声明则不做应用层压缩。
	if s.codec == protocol.CodecNone {
		codec = protocol.CodecNone
	} else if codec != protocol.CodecNone {
		codec = s.codec
	}
	finalPayload := payload
	if codec != protocol.CodecNone {
		compressed, err := s.srv.compressFor(routeID, codec, payload)
		if err != nil || len(compressed) >= len(payload) {
			codec = protocol.CodecNone
		} else {
			s.srv.metrics.CompressionRatio(len(payload), len(compressed))
			finalPayload = compressed
		}
	}

	flags := protocol.Flags{MsgType: mt, Format: format, Codec: codec}
	frames, err := s.buildFramesSeq(flags, routeID, finalPayload, reqSeq, seq)
	if err != nil {
		s.srv.logger().Errorf("session %s build frames: %v", s.id, err)
		return false
	}
	for _, f := range frames {
		out := outgoing{
			messageType: f.messageType,
			data:        f.data,
			msgType:     mt,
			routeID:     routeID,
			seq:         f.seq,
			requestSeq:  f.requestSeq,
		}
		if !s.enqueue(out) {
			return false
		}
	}
	return true
}

// buildFrames 组帧并自动分配序号。
func (s *Session) buildFrames(flags protocol.Flags, routeID uint16, payload []byte, reqSeq uint32) ([]frame, error) {
	return s.buildFramesSeq(flags, routeID, payload, reqSeq, 0)
}

// buildFramesSeq 按 MaxChunkSize 决定单帧或分片编码；seq 为 0 时自动分配。
func (s *Session) buildFramesSeq(flags protocol.Flags, routeID uint16, payload []byte, reqSeq, seq uint32) ([]frame, error) {
	cfg := s.srv.cfg
	if seq == 0 {
		seq = s.nextSeq()
	}

	encode := func(m *protocol.Message) (frame, error) {
		if s.wire == protocol.WireJSON {
			b, err := protocol.EncodeJSONMessage(m)
			return frame{messageType: websocket.TextMessage, data: b}, err
		}
		b, err := protocol.EncodeBinaryMessage(m)
		return frame{messageType: websocket.BinaryMessage, data: b}, err
	}

	if int64(len(payload)) <= cfg.MaxChunkSize {
		m := &protocol.Message{
			Header:  protocol.Header{Flags: flags, RouteID: routeID, Seq: seq},
			Payload: payload,
		}
		if flags.MsgType == protocol.MsgTypeResponse {
			m.RequestSeq = reqSeq
		}
		f, err := encode(m)
		if err != nil {
			return nil, err
		}
		f.seq = seq
		f.requestSeq = reqSeq
		return []frame{f}, nil
	}

	if s.srv.noFragment(routeID) {
		return nil, fmt.Errorf("ws: route %d forbids fragmentation (payload %d > %d)", routeID, len(payload), cfg.MaxChunkSize)
	}

	chunkSize := int(cfg.MaxChunkSize)
	count := (len(payload) + chunkSize - 1) / chunkSize
	if count > 256 {
		return nil, fmt.Errorf("ws: payload needs %d chunks, max 256", count)
	}
	crc := protocol.CRC32(payload)

	frames := make([]frame, 0, count)
	for i := 0; i < count; i++ {
		start := i * chunkSize
		end := start + chunkSize
		if end > len(payload) {
			end = len(payload)
		}
		m := &protocol.Message{
			Header: protocol.Header{
				Flags:      flags,
				RouteID:    routeID,
				Seq:        seq,
				ChunkIndex: uint8(i),
				ChunkTotal: uint8(count - 1),
			},
			Payload:   payload[start:end],
			ChunkSize: uint32(end - start),
			TotalSize: uint32(len(payload)),
			CRC32:     crc,
		}
		if flags.MsgType == protocol.MsgTypeResponse {
			m.RequestSeq = reqSeq
		}
		f, err := encode(m)
		if err != nil {
			return nil, err
		}
		f.seq = seq
		f.requestSeq = reqSeq
		frames = append(frames, f)
	}
	return frames, nil
}

// ---------------------------------------------------------------------------
// 四、发送队列与写循环
// ---------------------------------------------------------------------------

// enqueue 非阻塞入队；队列满时丢弃并记录指标/日志，不阻塞调用方。
func (s *Session) enqueue(out outgoing) bool {
	if s.closed.Load() {
		return false
	}
	select {
	case s.send <- out:
		return true
	default:
		s.srv.metrics.SendDrop(out.msgType, out.routeID)
		if s.slowFlag.CompareAndSwap(false, true) {
			s.srv.metrics.SlowClient()
			s.srv.logger().Warnf(
				"session %s send queue full (slow client), drop msgType=%s route=%d seq=%d requestSeq=%d queue=%d",
				s.id, out.msgType, out.routeID, out.seq, out.requestSeq, len(s.send),
			)
		}
		return false
	}
}

// writePump 单写者循环：所有出站帧与 Close 帧都由它写出，保证帧不交错。
func (s *Session) writePump() {
	defer func() {
		_ = s.conn.Close()
		close(s.writerDone)
	}()

	for out := range s.send {
		if out.isClose {
			if out.closeCode > 0 {
				_ = s.conn.SetWriteDeadline(time.Now().Add(s.srv.cfg.WriteWait))
				_ = s.conn.WriteControl(
					websocket.CloseMessage,
					websocket.FormatCloseMessage(out.closeCode, truncateReason(out.reason)),
					time.Now().Add(s.srv.cfg.WriteWait),
				)
			}
			return
		}
		_ = s.conn.SetWriteDeadline(time.Now().Add(s.srv.cfg.WriteWait))
		if err := s.conn.WriteMessage(out.messageType, out.data); err != nil {
			s.srv.logger().Warnf("session %s write: %v", s.id, err)
			return
		}
		s.srv.metrics.MessageSent(len(out.data))
	}
}

// truncateReason 将 Close 帧 reason 截断到协议允许的 123 字节以内。
func truncateReason(reason string) string {
	// Close 帧 reason <= 123 字节
	if len(reason) <= 123 {
		return reason
	}
	b := []byte(reason)[:123]
	return string(b)
}

// ---------------------------------------------------------------------------
// 五、会话关闭
// ---------------------------------------------------------------------------

// DisconnectInfo 会话断开原因，由 Terminate 构造并交给 SetOnDisconnect 注册的回调。
type DisconnectInfo struct {
	Code      protocol.Code // 应用层断开原因码
	Message   string        // 应用层断开原因消息
	CloseCode int           // WebSocket Close 分类码
}

// Terminate 关闭会话：先尽量发送断开通知，再发送 Close 帧。
// code=CodeOK 表示正常关闭，不发送断开通知与 Close 帧（直接关连接）。
func (s *Session) Terminate(code protocol.Code, message string) {
	s.termOnce.Do(func() {
		if s.loginTimer != nil {
			s.loginTimer.Stop()
		}

		// 先发断开通知（此时还未标记 closed）
		if code != protocol.CodeOK && s.conn != nil {
			if payload, err := protocol.EncodeResult(s.format, protocol.NewResult(int32(code), message)); err == nil {
				s.sendMessage(protocol.MsgTypeNotify, protocol.RouteDisconnect, payload, 0)
			}
		}

		s.closed.Store(true)
		s.srv.removeSession(s)

		// 断开时自动离开全部频道，避免悬挂成员
		for _, id := range s.Channels() {
			s.srv.LeaveChannel(id, s)
		}

		closeCode := 0
		if code != protocol.CodeOK {
			closeCode = protocol.CloseCodeFor(int32(code))
		}
		select {
		case s.send <- outgoing{isClose: true, closeCode: closeCode, reason: message}:
		default:
		}

		select {
		case <-s.writerDone:
		case <-time.After(s.srv.cfg.WriteWait + time.Second):
		}
		_ = s.conn.Close()
		s.assembler.Close()

		if s.srv.onDisconnect != nil {
			s.srv.onDisconnect(s, DisconnectInfo{Code: code, Message: message, CloseCode: closeCode})
		}
		s.srv.metrics.ConnClose()
	})
}

// Close 正常关闭会话。
func (s *Session) Close() {
	s.Terminate(protocol.CodeOK, "closed by server")
}

// ---------------------------------------------------------------------------
// 六、应答客户端 Request
// ---------------------------------------------------------------------------

// ErrReplied 表示 handler 已通过 Session.Reply/ReplyCode 手动回包，
// Dispatcher 不再发送默认响应。handler 应返回 (nil, ErrReplied)。
var ErrReplied = errors.New("ws: request already replied")

// Reply 向当前请求方回 code=0 的响应；RouteID/Seq 自动取自 handler context。
func (s *Session) Reply(ctx context.Context, v any) bool {
	return s.ReplyCode(ctx, int32(protocol.CodeOK), "", v)
}

// ReplyCode 向当前请求方回指定 code/message 的响应；v 可为 nil。
// 同一请求只需应答一次；手动应答后应返回 ErrReplied，避免 Dispatcher 再发默认响应。
func (s *Session) ReplyCode(ctx context.Context, code int32, message string, v any) bool {
	meta, ok := requestFrom(ctx)
	if !ok {
		s.srv.logger().Errorf("session %s reply called outside request handler", s.id)
		return false
	}
	encoded, err := protocol.EncodeResultOf(s.format, code, message, v)
	if err != nil {
		s.srv.logger().Errorf("session %s marshal reply route %d: %v", s.id, meta.routeID, err)
		return false
	}
	return s.SendResponse(meta.routeID, meta.seq, encoded)
}
