// Package server 提供零 go-zero 依赖的 WebSocket 服务端：连接升级、握手协商、
// 会话管理、路由分发、分片重组、应用层压缩与广播能力。
//
// 本文件负责 Server 类型的全部实现：生命周期与入口（构造、注册、升级、监听、关停）、
// 压缩策略、业务便捷 API（应答/反向请求/推送/广播）、本地投递与频道管理。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"wsKit"
	"wsKit/consts"
	"wsKit/protocol"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Server 是零 go-zero 依赖的 WS 服务端，支持 ListenAndServe 与 ServeHTTP 两种入口。
type Server struct {
	hooks                         // 连接生命周期钩子，通过 SetOnXxx 在启动前注册
	cfg        Config             // 生效配置（已填充默认值）
	cfgErr     error              // 配置校验错误，非 nil 时拒绝升级
	upgrader   websocket.Upgrader // WebSocket 升级器
	registry   *registry          // 会话索引（SessionID + UID 双索引）
	dispatcher *Dispatcher        // 路由分发器
	metrics    Metrics            // 指标上报
	channels   *channelStore      // 频道存储

	closed       atomic.Bool  // 服务端是否已关闭
	httpServer   *http.Server // ListenAndServe 创建的 HTTP 服务
	shutdownOnce sync.Once    // 保证 Shutdown 只执行一次

	reqSeq     atomic.Uint32 // 服务端反向请求序号
	pendingReq sync.Map      // seq -> *pendingResponse，等待客户端响应

	respFactories      sync.Map    // routeID -> func() ws.Message，声明我端请求的响应类型
	broadcastFactories sync.Map    // routeID -> func() ws.Message，声明分布式广播的业务体原型
	broadcaster        Broadcaster // 分布式广播订阅器，由 WithBroadcaster 注入；nil 表示仅本地
}

// hooks 连接生命周期钩子；通过 SetOnXxx 注册，须在启动前完成，均允许为 nil。
type hooks struct {
	onConnect    func(*Session)                 // 连接建立后回调
	onDisconnect func(*Session, DisconnectInfo) // 连接断开后回调
	onError      func(*Session, error)          // 处理入站帧出错时回调
}

// SetOnConnect 注册连接建立回调；须在 ListenAndServe/ServeHTTP 之前调用一次。
func (s *Server) SetOnConnect(fn func(*Session)) {
	s.onConnect = fn
}

// SetOnDisconnect 注册连接断开回调；须在 ListenAndServe/ServeHTTP 之前调用一次。
func (s *Server) SetOnDisconnect(fn func(*Session, DisconnectInfo)) {
	s.onDisconnect = fn
}

// SetOnError 注册入站帧处理错误回调；须在 ListenAndServe/ServeHTTP 之前调用一次。
func (s *Server) SetOnError(fn func(*Session, error)) {
	s.onError = fn
}

// New 创建服务端：先依次应用 Option，再填充默认值并构建组件。
// 配置错误可通过 ConfigError 获取；钩子通过 SetOnConnect/SetOnDisconnect/SetOnError 在启动前注册。
func New(opts ...Option) *Server {
	var cfg Config
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg = cfg.WithDefaults()
	s := &Server{
		cfg:      cfg,
		cfgErr:   cfg.Validate(),
		registry: newRegistry(),
		metrics:  cfg.Metrics,
		channels: newChannelStore(),
	}
	s.dispatcher = newDispatcher(cfg)

	// 分布式广播：只注入订阅器，收到业务广播后按 BroadcastRegister 解码并本地投递。
	// 触发广播由业务逻辑调用 Broadcaster.Publish 完成，Server 不自动发布。
	if cfg.Broadcaster != nil {
		s.broadcaster = cfg.Broadcaster
		s.broadcaster.Subscribe(s.handleBroadcast)
	}

	s.upgrader = websocket.Upgrader{
		ReadBufferSize:    cfg.ReadBufferSize,
		WriteBufferSize:   cfg.WriteBufferSize,
		EnableCompression: false, // permessage-deflate 与应用层压缩二选一，默认关闭
		Subprotocols:      []string{cfg.SubProtocol},
		CheckOrigin:       originChecker(cfg.AllowedOrigins),
	}
	if s.cfgErr != nil {
		s.logger().Errorf("ws config invalid: %v", s.cfgErr)
	}
	if s.cfg.Compression.Enable {
		if _, ok := protocol.CodecTypeFor(s.cfg.Compression.Mode); !ok {
			s.logger().Warnf("ws compression mode %q not registered, fallback to none", s.cfg.Compression.Mode)
		}
	}
	for id, policy := range s.cfg.Compression.PerRoute {
		if policy.Mode == "" {
			continue
		}
		if _, ok := protocol.CodecTypeFor(policy.Mode); !ok {
			s.logger().Warnf("ws route %d compression mode %q not registered, fallback to none", id, policy.Mode)
		}
	}
	return s
}

// Config 返回生效配置。
func (s *Server) Config() Config { return s.cfg }

// ConfigError 返回配置校验错误。
func (s *Server) ConfigError() error { return s.cfgErr }

// Validate 显式校验配置。
func (s *Server) Validate() error { return s.cfgErr }

// logger 返回生效的日志实现。
func (s *Server) logger() Logger { return s.cfg.Logger }

// Register 注册路由；RouteID 重复等非法注册属启动期编程错误，直接 panic。
func (s *Server) Register(routes ...Route) {
	for _, r := range routes {
		if err := s.dispatcher.Register(r); err != nil {
			panic(err)
		}
	}
}

// ---------------------------------------------------------------------------
// 实例级路由注册：业务初始化 Server 后直接注册处理函数
// ---------------------------------------------------------------------------

// RouteOption 定制单条路由的注册行为。
type RouteOption func(*Route)

// WithRouteOrdering 设置该路由的有序级别（global/route/none）。
func WithRouteOrdering(o Ordering) RouteOption {
	return func(r *Route) { r.Ordering = o }
}

// WithRequestFactory 设置请求体工厂，用于把 payload 反序列化为业务类型。
// 未设置时 handler 收到 *[]byte（原始 payload）。
func WithRequestFactory(f func() any) RouteOption {
	return func(r *Route) {
		if f != nil {
			r.NewReq = f
		}
	}
}

// RegisterHandler 在 Server 实例上注册一条路由处理函数。
// 默认把原始 payload 以 *[]byte 传给 handler；需要类型化请求时使用 WithRequestFactory。
// RouteID 重复等非法注册直接 panic。
func (s *Server) RegisterHandler(routeID uint16, handler Handler, opts ...RouteOption) {
	r := Route{
		ID:      routeID,
		Handler: handler,
		// 默认不解码：Dispatcher 会把 payload 原样拷入 *[]byte。
		NewReq: func() any { return new([]byte) },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&r)
		}
	}
	if err := s.dispatcher.Register(r); err != nil {
		panic(err)
	}
}

// ReqRegister 注册对端发来的 request/notify/广播消息体与处理器。
// RouteID 由消息原型提供，payload 会自动解码到 req.Instance()；非法注册直接 panic。
func (s *Server) ReqRegister(req ws.Message, handler Handler, opts ...RouteOption) {
	if req == nil {
		panic("ws: register nil request message")
	}
	if handler == nil {
		panic("ws: register nil handler")
	}
	if req.Instance() == nil {
		panic(fmt.Sprintf("ws: route %d instance is nil", req.RouteID()))
	}

	routeOpts := make([]RouteOption, 0, len(opts)+1)
	routeOpts = append(routeOpts, WithRequestFactory(func() any { return req.Instance() }))
	routeOpts = append(routeOpts, opts...)
	s.RegisterHandler(req.RouteID(), handler, routeOpts...)
}

// RespRegister 注册我端发出 request 后对端 response 的消息体类型。
// 注册后，Request 会按该类型自动解码响应并写入 Response.Object；非法注册直接 panic。
func (s *Server) RespRegister(resp ws.Message) {
	if resp == nil {
		panic("ws: register nil response message")
	}
	if resp.Instance() == nil {
		panic(fmt.Sprintf("ws: route %d response instance is nil", resp.RouteID()))
	}
	s.respFactories.Store(resp.RouteID(), func() ws.Message { return resp.Instance() })
}

// BroadcastRegister 注册分布式广播的业务体原型。
// 注册后，订阅到的该 RouteID 广播会按原型解码，再经本地 Broadcast* 编码下发；
// 未注册的 RouteID 只记录告警并丢弃。非法或重复注册直接 panic。
func (s *Server) BroadcastRegister(msg ws.Message) {
	if msg == nil {
		panic("ws: register nil broadcast message")
	}
	if msg.Instance() == nil {
		panic(fmt.Sprintf("ws: route %d broadcast instance is nil", msg.RouteID()))
	}
	if _, loaded := s.broadcastFactories.LoadOrStore(msg.RouteID(), func() ws.Message { return msg.Instance() }); loaded {
		panic(fmt.Sprintf("ws: broadcast route %d already registered", msg.RouteID()))
	}
}

// Count 返回当前连接数。
func (s *Server) Count() int { return s.registry.count() }

// Session 按 ID 查找会话。
func (s *Server) Session(id string) (*Session, bool) { return s.registry.get(id) }

// Sessions 返回全部会话快照。
func (s *Server) Sessions() []*Session { return s.registry.all() }

// SessionsByUID 返回某 UID 的全部连接。
func (s *Server) SessionsByUID(uid string) []*Session { return s.registry.byUID(uid) }

// ServeHTTP 处理 WebSocket 升级请求。
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.cfgErr != nil {
		http.Error(w, "ws server misconfigured", http.StatusServiceUnavailable)
		return
	}
	if s.closed.Load() {
		http.Error(w, "ws gateway is closed", http.StatusServiceUnavailable)
		return
	}
	if s.cfg.MaxConnections > 0 && s.registry.count() >= s.cfg.MaxConnections {
		http.Error(w, "too many connections", http.StatusServiceUnavailable)
		return
	}

	// 子协议版本校验
	if s.cfg.SubProtocol != "" && !headerContainsToken(r.Header.Get("Sec-WebSocket-Protocol"), s.cfg.SubProtocol) {
		http.Error(w, "unsupported websocket subprotocol", http.StatusUpgradeRequired)
		return
	}

	wire, format, codec, err := s.negotiate(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		// Upgrade 已写入 HTTP 错误响应
		return
	}

	sess := newSession(s, conn, wire, format, codec)
	if !s.registry.add(sess, s.cfg.MaxConnections) {
		_ = conn.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(protocol.CloseInternalError, "server is full"),
			time.Now().Add(time.Second),
		)
		_ = conn.Close()
		return
	}

	s.cfg.Metrics.ConnOpen()
	s.logger().Infof("ws session %s connected wire=%s format=%s", sess.ID(), wire, format)
	if s.onConnect != nil {
		s.onConnect(sess)
	}
	sess.run()
}

// negotiate 从 query 中解析 wire/format/codec，缺省使用配置默认值。
func (s *Server) negotiate(r *http.Request) (protocol.Wire, protocol.Format, protocol.CodecType, error) {
	wire, err := protocol.ParseWire(s.cfg.Wire)
	if err != nil {
		return 0, 0, 0, err
	}
	format, err := protocol.ParseFormat(s.cfg.Format)
	if err != nil {
		return 0, 0, 0, err
	}

	q := r.URL.Query()
	if v := q.Get("wire"); v != "" {
		wire, err = protocol.ParseWire(v)
		if err != nil {
			return 0, 0, 0, err
		}
	}
	if v := q.Get("format"); v != "" {
		format, err = protocol.ParseFormat(v)
		if err != nil {
			return 0, 0, 0, err
		}
	}

	codec := protocol.CodecNone
	if v := q.Get("codec"); v != "" {
		ct, ok := protocol.CodecTypeFor(v)
		if !ok {
			s.logger().Warnf("unknown negotiated codec %q, fallback none", v)
		} else {
			codec = ct
		}
	}
	return wire, format, codec, nil
}

// headerContainsToken 判断逗号分隔的 header 是否包含指定 token。
func headerContainsToken(header, token string) bool {
	if header == "" {
		return false
	}
	for _, part := range strings.Split(header, ",") {
		if strings.TrimSpace(part) == token {
			return true
		}
	}
	return false
}

// ListenAndServe 在 addr 上启动独立 HTTP 服务。
func (s *Server) ListenAndServe(addr string) error {
	if s.cfgErr != nil {
		return fmt.Errorf("ws: invalid config: %w", s.cfgErr)
	}
	httpServer := &http.Server{
		Addr:    addr,
		Handler: s,
	}
	s.httpServer = httpServer
	s.logger().Infof("ws server listening on %s", addr)
	err := httpServer.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

// Shutdown 优雅关闭：发送断开通知并关闭全部连接。
func (s *Server) Shutdown(ctx context.Context) error {
	s.shutdownOnce.Do(func() {
		s.closed.Store(true)
		for _, sess := range s.registry.all() {
			go sess.Terminate(protocol.CodeServerShutdown, "server shutdown")
		}
	})
	// 等待连接清空或 ctx 结束
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if s.registry.count() == 0 {
			break
		}
		select {
		case <-ctx.Done():
			goto closeHTTP
		case <-ticker.C:
		}
	}
closeHTTP:
	if s.httpServer != nil {
		_ = s.httpServer.Close()
	}
	s.dispatcher.Stop()
	return nil
}

// Close 立即关闭服务端。
func (s *Server) Close() {
	_ = s.Shutdown(context.Background())
}

// removeSession 从索引中移除会话。
func (s *Server) removeSession(sess *Session) {
	s.registry.remove(sess)
}

// bindUID 执行同一 UID 的多端连接策略：超限时按配置拒绝或踢掉最早连接。
func (s *Server) bindUID(sess *Session, uid string) error {
	existing := s.registry.byUID(uid)
	if s.cfg.MaxConnsPerUID <= 0 || len(existing) < s.cfg.MaxConnsPerUID {
		return nil
	}
	if !s.cfg.kickOldOnNew() {
		return ErrUIDLimit
	}
	// 踢掉最早创建的一条，避免新连接被旧连接挤占
	var oldest *Session
	for _, e := range existing {
		if e.ID() == sess.ID() {
			continue
		}
		if oldest == nil || e.CreatedAt().Before(oldest.CreatedAt()) {
			oldest = e
		}
	}
	if oldest != nil {
		go oldest.Terminate(protocol.CodeUnauthenticated, "kicked by new login")
	}
	return nil
}

// codecFor 根据全局/按路由策略与 payload 大小决定压缩算法。
func (s *Server) codecFor(routeID uint16, size int) protocol.CodecType {
	policy, hasRoute := s.routePolicy(routeID)

	mode := s.cfg.Compression.Mode
	enabled := s.cfg.Compression.Enable
	if hasRoute && policy.Mode != "" {
		mode = policy.Mode
		enabled = true
	}
	if !enabled || mode == "" || mode == consts.CodecNone {
		return protocol.CodecNone
	}

	minSize := s.cfg.Compression.MinSize
	if hasRoute && policy.MinSize != nil {
		// 按 Route 显式 MinSize=0 表示强制不压缩
		if *policy.MinSize <= 0 {
			return protocol.CodecNone
		}
		minSize = *policy.MinSize
	}
	if minSize > 0 && int64(size) < minSize {
		return protocol.CodecNone
	}

	ct, ok := protocol.CodecTypeFor(mode)
	if !ok {
		s.logger().Warnf("unknown compression mode %q, fallback none", mode)
		return protocol.CodecNone
	}
	return ct
}

// decompressLimit 返回指定 Route 允许的解压后最大字节数。
func (s *Server) decompressLimit(routeID uint16) int {
	if policy, ok := s.routePolicy(routeID); ok && policy.MaxDecompressSize > 0 {
		return int(policy.MaxDecompressSize)
	}
	return int(s.cfg.MaxDecompressSize)
}

// compressFor 按全局/按路由 Level 压缩 payload。
func (s *Server) compressFor(routeID uint16, codec protocol.CodecType, payload []byte) ([]byte, error) {
	level := s.cfg.Compression.Level
	if policy, ok := s.routePolicy(routeID); ok && policy.Level > 0 {
		level = policy.Level
	}
	return protocol.CompressLevel(codec, payload, level)
}

// noFragment 返回该 Route 是否禁止分片发送。
func (s *Server) noFragment(routeID uint16) bool {
	if policy, ok := s.routePolicy(routeID); ok {
		return policy.NoFragment
	}
	return false
}

// routePolicy 返回指定 Route 的压缩覆盖策略。
func (s *Server) routePolicy(routeID uint16) (RouteCompression, bool) {
	if s.cfg.Compression.PerRoute == nil {
		return RouteCompression{}, false
	}
	p, ok := s.cfg.Compression.PerRoute[routeID]
	return p, ok
}

// ---------------------------------------------------------------------------
// 业务便捷 API：反向请求 / 单向推送 / 广播
// ---------------------------------------------------------------------------

// 服务端反向请求相关错误。
var (
	ErrSessionNotFound   = errors.New("ws: session not found")
	ErrRequestSendFailed = errors.New("ws: send request failed")
)

// requestMeta 当前 request 的 RouteID 与 Seq，由 Dispatcher 写入 context。
type requestMeta struct {
	routeID uint16 // 当前请求的路由 ID
	seq     uint32 // 当前请求的序号
}

// requestMetaKey 是 requestMeta 在 context 中的键类型。
type requestMetaKey struct{}

// requestFrom 从 context 读取当前 request 元数据。
func requestFrom(ctx context.Context) (requestMeta, bool) {
	meta, ok := ctx.Value(requestMetaKey{}).(requestMeta)
	return meta, ok
}

// withRequestMeta 将当前 request 元数据写入 context（由 Dispatcher 调用）。
func withRequestMeta(ctx context.Context, routeID uint16, seq uint32) context.Context {
	return context.WithValue(ctx, requestMetaKey{}, requestMeta{routeID: routeID, seq: seq})
}

// Response 服务端反向请求收到的响应。
type Response struct {
	Code    int32  // 应用层结果码，0 表示成功
	Message string // 应用层结果消息
	Data    []byte // 业务响应体（已按会话 format 编码）
	Object  any    // 按 RespRegister 注册的类型自动解码后的对象；未注册时为 nil
}

// Decode 按 format 反序列化 data。
func (r *Response) Decode(format protocol.Format, v any) error {
	return protocol.UnmarshalPayload(format, r.Data, v)
}

// pendingResponse 一个等待客户端响应的反向请求。
type pendingResponse struct {
	sessionID string                // 目标会话 ID，用于校验响应来源
	ch        chan *protocol.Result // 响应接收通道，缓冲 1
}

// Request 向指定客户端发起 request 并等待其 response；超时/取消由 ctx 控制，
// ctx 无 deadline 时使用配置的 RequestTimeout（默认 5s）。客户端需通过 ReqRegister 注册对应 RouteID 的处理器。
//
// 收到 response 即返回 Response，不拦截应用层错误码（Code/Message 由业务自行判断）；
// 返回的 error 仅表示会话不存在、发送失败、超时或响应解码失败等 SDK 层错误。
func (s *Server) Request(ctx context.Context, sessionID string, routeID uint16, body any) (*Response, error) {
	sess, ok := s.Session(sessionID)
	if !ok {
		return nil, ErrSessionNotFound
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.cfg.RequestTimeout)
		defer cancel()
	}

	payload, err := marshalPayload(sess.Format(), body)
	if err != nil {
		return nil, err
	}

	seq := s.nextRequestSeq()
	ch := make(chan *protocol.Result, 1)
	s.pendingReq.Store(seq, &pendingResponse{sessionID: sessionID, ch: ch})
	defer s.pendingReq.Delete(seq)

	if !sess.SendRequest(routeID, seq, payload) {
		return nil, ErrRequestSendFailed
	}

	select {
	case result := <-ch:
		resp := &Response{Code: result.Code, Message: result.Message, Data: result.Data}
		// 若业务通过 RespRegister 声明了响应类型，则自动解码。
		if len(result.Data) > 0 {
			if f, ok := s.respFactories.Load(routeID); ok {
				if obj := f.(func() ws.Message)(); obj != nil {
					if err := protocol.UnmarshalPayload(sess.Format(), result.Data, obj); err != nil {
						return nil, fmt.Errorf("ws: decode response route %d: %w", routeID, err)
					}
					resp.Object = obj
				}
			}
		}
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// settleResponse 将客户端 response 匹配到 pending 请求；sessionID 不匹配时丢弃。
func (s *Server) settleResponse(sessionID string, format protocol.Format, msg *protocol.Message) bool {
	v, ok := s.pendingReq.Load(msg.RequestSeq)
	if !ok {
		return false
	}
	p, ok := v.(*pendingResponse)
	if !ok || p.sessionID != sessionID {
		return false
	}
	if !s.pendingReq.CompareAndDelete(msg.RequestSeq, v) {
		return false
	}
	result, err := protocol.DecodeResult(format, msg.Payload)
	if err != nil {
		result = &protocol.Result{Code: int32(protocol.CodeProtocolError), Message: err.Error()}
	}
	select {
	case p.ch <- result:
	default:
	}
	return true
}

// nextRequestSeq 分配下一个非 0 的反向请求序号。
func (s *Server) nextRequestSeq() uint32 {
	for {
		if seq := s.reqSeq.Add(1); seq != 0 {
			return seq
		}
	}
}

// Notify 按 SessionID 向单个连接单向推送业务对象，返回是否成功入队。
func (s *Server) Notify(sessionID string, routeID uint16, v any) (bool, error) {
	sess, ok := s.Session(sessionID)
	if !ok {
		return false, nil
	}
	payload, err := marshalPayload(sess.Format(), v)
	if err != nil {
		return false, err
	}
	return sess.SendNotify(routeID, payload), nil
}

// marshalPayload 按 format 序列化业务对象；[]byte 视为已编码直接透传。
func marshalPayload(format protocol.Format, v any) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	if b, ok := v.([]byte); ok {
		return b, nil
	}
	return protocol.MarshalPayload(format, v)
}

// Broadcast 向全部已登录会话广播业务对象；按各会话协商的 format 分别编码。
func (s *Server) Broadcast(routeID uint16, v any) (int, error) {
	return s.broadcastObject(Target{Kind: TargetGlobal}, routeID, v, s.registry.all())
}

// BroadcastToUID 向某 UID 的全部连接广播（多端）。
func (s *Server) BroadcastToUID(uid string, routeID uint16, v any) (int, error) {
	return s.broadcastObject(Target{Kind: TargetUID, Value: uid}, routeID, v, s.registry.byUID(uid))
}

// BroadcastToChannel 向频道内的已登录成员广播；excludeUID 非空时排除该 UID（如发起者）。
func (s *Server) BroadcastToChannel(channelID string, routeID uint16, v any, excludeUID string) (int, error) {
	c, ok := s.channels.get(channelID)
	if !ok {
		return 0, nil
	}
	target := Target{Kind: TargetChannel, Value: channelID, ExcludeUID: excludeUID}
	return s.broadcastObject(target, routeID, v, c.snapshotMembers())
}

// BroadcastFilter 向满足条件的已登录连接广播；fn 为 nil 时等价 Broadcast。
// Tier、标签等自定义条件直接通过该函数表达，无需单独的 BroadcastToTier。
func (s *Server) BroadcastFilter(fn func(*Session) bool, routeID uint16, v any) (int, error) {
	all := s.registry.all()
	if fn == nil {
		return s.broadcastObject(Target{Kind: TargetGlobal}, routeID, v, all)
	}
	out := all[:0]
	for _, sess := range all {
		if fn(sess) {
			out = append(out, sess)
		}
	}
	return s.broadcastObject(Target{Kind: TargetGlobal}, routeID, v, out)
}

// BroadcastTarget 按 Target 本地广播业务对象，供分布式广播消费者使用。
func (s *Server) BroadcastTarget(target Target, routeID uint16, v any) (int, error) {
	if target.Kind == TargetSession {
		sess, ok := s.Session(target.Value)
		if !ok || target.excluded(sess) {
			return 0, nil
		}
		ok, err := s.Notify(target.Value, routeID, v)
		if err != nil || !ok {
			return 0, err
		}
		return 1, nil
	}
	sessions := s.sessionsForTarget(target)
	if sessions == nil {
		return 0, nil
	}
	return s.broadcastObject(target, routeID, v, sessions)
}

// handleBroadcast 处理订阅到的分布式业务广播：按注册原型解码业务体后本地投递。
func (s *Server) handleBroadcast(msg Broadcast) {
	factory, ok := s.broadcastFactories.Load(msg.RouteID)
	if !ok {
		s.logger().Warnf("ws broadcast route %d not registered", msg.RouteID)
		return
	}
	obj := factory.(func() ws.Message)().Instance()
	if obj == nil {
		s.logger().Warnf("ws broadcast route %d instance is nil", msg.RouteID)
		return
	}
	if err := unmarshalBroadcastPayload(msg.Payload, obj); err != nil {
		s.logger().Warnf("ws broadcast route %d decode: %v", msg.RouteID, err)
		return
	}
	if _, err := s.BroadcastTarget(msg.Target, msg.RouteID, obj); err != nil {
		s.logger().Warnf("ws broadcast route %d deliver: %v", msg.RouteID, err)
	}
}

// unmarshalBroadcastPayload 解析业务 JSON：protobuf 消息用 protojson，其余用 encoding/json。
func unmarshalBroadcastPayload(data []byte, v any) error {
	if len(data) == 0 {
		return nil
	}
	if pm, ok := v.(proto.Message); ok {
		return protojson.Unmarshal(data, pm)
	}
	return json.Unmarshal(data, v)
}

// broadcastObject 先跳过未登录连接、应用排除条件，再按会话 format 分组编码。
func (s *Server) broadcastObject(target Target, routeID uint16, v any, sessions []*Session) (int, error) {
	sessions = target.filter(sessions)
	if len(sessions) == 0 {
		return 0, nil
	}
	groups := make(map[protocol.Format][]*Session, 3)
	for _, sess := range sessions {
		// 未 BindUID 视为未登录连接，不接收业务广播。
		if sess.UID() == "" {
			continue
		}
		groups[sess.Format()] = append(groups[sess.Format()], sess)
	}
	total := 0
	for format, group := range groups {
		payload, err := marshalPayload(format, v)
		if err != nil {
			return total, err
		}
		total += s.broadcastSessions(group, routeID, format, payload)
	}
	return total, nil
}

// ---------------------------------------------------------------------------
// 本地投递与批量投递
// ---------------------------------------------------------------------------

// PublishTarget 按目标本地投递；NodeID 由集群实现消费，本地忽略。
func (s *Server) PublishTarget(target Target, msg *protocol.Message) int {
	if msg == nil {
		return 0
	}
	routeID, format, payload := msg.RouteID, msg.Flags.Format, msg.Payload

	// TargetSession 是单连接直投，不进入批量路径。
	if target.Kind == TargetSession {
		sess, ok := s.Session(target.Value)
		if !ok || target.excluded(sess) {
			return 0
		}
		if sess.SendNotifyWithFormat(routeID, format, payload) {
			return 1
		}
		return 0
	}

	var sessions []*Session
	sessions = s.sessionsForTarget(target)
	if sessions == nil {
		return 0
	}
	return s.broadcastSessions(target.filter(sessions), routeID, format, payload)
}

// sessionsForTarget 返回 Target 对应的本地会话快照；未知目标返回 nil。
func (s *Server) sessionsForTarget(target Target) []*Session {
	switch target.Kind {
	case TargetGlobal:
		return s.registry.all()
	case TargetChannel:
		c, ok := s.channels.get(target.Value)
		if !ok {
			return nil
		}
		return c.snapshotMembers()
	case TargetUID:
		return s.registry.byUID(target.Value)
	case TargetTier:
		all := s.registry.all()
		out := all[:0]
		for _, sess := range all {
			if sess.Tier() == target.Value {
				out = append(out, sess)
			}
		}
		return out
	case TargetShard:
		shard, total := parseShard(target.Value)
		if total <= 0 {
			total = 1
		}
		all := s.registry.all()
		out := all[:0]
		for _, sess := range all {
			if sessionShard(sess.ID(), total) == shard {
				out = append(out, sess)
			}
		}
		return out
	}
	return nil
}

// broadcastSessions 按配置批量、并发、限速投递，返回成功入队数量。
func (s *Server) broadcastSessions(sessions []*Session, routeID uint16, format protocol.Format, payload []byte) int {
	if len(sessions) == 0 {
		return 0
	}

	batchSize := s.cfg.Broadcast.BatchSize
	concurrency := s.cfg.Broadcast.Concurrency
	if batchSize <= 0 {
		batchSize = 100
	}
	if concurrency <= 0 {
		concurrency = 4
	}

	limiter := newRateLimiter(s.cfg.Broadcast.RatePerSec)
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	var sent atomic.Int64

	for i := 0; i < len(sessions); i += batchSize {
		end := i + batchSize
		if end > len(sessions) {
			end = len(sessions)
		}
		batch := sessions[i:end]

		limiter.wait()
		sem <- struct{}{}
		wg.Add(1)
		go func(batch []*Session) {
			defer wg.Done()
			defer func() { <-sem }()
			for _, sess := range batch {
				if sess.SendNotifyWithFormat(routeID, format, payload) {
					sent.Add(1)
				}
			}
		}(batch)
	}

	wg.Wait()
	dropped := len(sessions) - int(sent.Load())
	if dropped > 0 {
		s.metrics.BroadcastDropped(dropped)
	}
	return int(sent.Load())
}

// ---------------------------------------------------------------------------
// 频道管理
// ---------------------------------------------------------------------------

// CreateChannel 创建频道。
func (s *Server) CreateChannel(id string, meta map[string]any) error {
	if id == "" {
		return errors.New("ws: channel id must not be empty")
	}
	st := s.channels
	st.mu.Lock()
	defer st.mu.Unlock()
	if _, ok := st.channels[id]; ok {
		return ErrChannelExists
	}
	st.channels[id] = newChannel(id, meta)
	return nil
}

// JoinChannel 加入频道。
func (s *Server) JoinChannel(channelID string, sess *Session) error {
	c, ok := s.channels.get(channelID)
	if !ok {
		return ErrChannelNotFound
	}
	c.mu.Lock()
	c.members[sess.ID()] = sess
	c.mu.Unlock()
	sess.addChannel(channelID)
	return nil
}

// LeaveChannel 离开频道。
func (s *Server) LeaveChannel(channelID string, sess *Session) error {
	c, ok := s.channels.get(channelID)
	if !ok {
		sess.removeChannel(channelID)
		return ErrChannelNotFound
	}
	c.mu.Lock()
	delete(c.members, sess.ID())
	c.mu.Unlock()
	sess.removeChannel(channelID)
	return nil
}

// ListChannelMembers 返回频道成员 SessionID 快照（排序）。
func (s *Server) ListChannelMembers(channelID string) []string {
	c, ok := s.channels.get(channelID)
	if !ok {
		return nil
	}
	members := c.snapshotMembers()
	out := make([]string, 0, len(members))
	for _, sess := range members {
		out = append(out, sess.ID())
	}
	sort.Strings(out)
	return out
}

// PublishToChannel 向频道成员推送 notify，返回入队成功数。
func (s *Server) PublishToChannel(channelID string, routeID uint16, format protocol.Format, payload []byte) int {
	c, ok := s.channels.get(channelID)
	if !ok {
		return 0
	}
	return s.broadcastSessions(c.snapshotMembers(), routeID, format, payload)
}

// DestroyChannel 销毁频道，并清理成员的频道引用。
func (s *Server) DestroyChannel(channelID string) {
	st := s.channels
	st.mu.Lock()
	c, ok := st.channels[channelID]
	delete(st.channels, channelID)
	st.mu.Unlock()
	if !ok {
		return
	}
	for _, sess := range c.snapshotMembers() {
		sess.removeChannel(channelID)
	}
}

// ListChannels 返回频道 ID 列表（排序）。
func (s *Server) ListChannels() []string {
	st := s.channels
	st.mu.RLock()
	out := make([]string, 0, len(st.channels))
	for id := range st.channels {
		out = append(out, id)
	}
	st.mu.RUnlock()
	sort.Strings(out)
	return out
}

// GetChannelMeta 返回频道 Meta。
func (s *Server) GetChannelMeta(channelID string) (map[string]any, bool) {
	c, ok := s.channels.get(channelID)
	if !ok {
		return nil, false
	}
	return c.Meta(), true
}
