// Package wsclient 是 WS Go 客户端 SDK，复用 pkg/ws/protocol，支持请求/响应、
// 通知、心跳、分片、应用层压缩与断线重连。
//
// 本文件包含 Client 类型的全部实现：配置、连接、重连、心跳、读写循环、
// 发送、业务 API（Request/Notify/On/OnRequest）与响应错误封装。
package wsclient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"wsKit"
	"wsKit/consts"
	"wsKit/protocol"

	"github.com/gorilla/websocket"
)

// 客户端错误。
var (
	// ErrClientClosed 客户端已关闭。
	ErrClientClosed = errors.New("ws client: closed")
	// ErrDisconnected 当前未连接。
	ErrDisconnected = errors.New("ws client: disconnected")
	// ErrSendQueueFull 发送队列已满。
	ErrSendQueueFull = errors.New("ws client: send queue full")
)

// 客户端配置默认值，集中定义便于调整与复用。
const (
	DefaultSubProtocol       = consts.SubProtocolV1   // 握身子协议
	DefaultWire              = consts.WireBinary      // 默认 wire
	DefaultFormat            = consts.FormatProtobuf  // 默认 payload 格式
	DefaultCodec             = consts.CodecNone       // 默认压缩算法
	DefaultHeartbeat         = 30 * time.Second       // 心跳间隔
	DefaultMinBackoff        = 500 * time.Millisecond // 最小重连退避
	DefaultMaxBackoff        = 30 * time.Second       // 最大重连退避
	DefaultDialTimeout       = 10 * time.Second       // 拨号超时
	DefaultSendQueueSize     = 256                    // 发送队列长度
	DefaultMaxChunkSize      = int(protocol.DefaultMaxChunkSize)
	DefaultMaxDecompressSize = 128 << 20       // 解压上限
	DefaultRequestTimeout    = 5 * time.Second // 请求默认超时
)

// Options 客户端配置。
type Options struct {
	URL         string      // 服务端 WebSocket 地址
	Token       string      // 通过 query 传递，业务可自行校验
	Header      http.Header // 握手附加 header
	SubProtocol string      // 握身子协议，默认 ws.v1

	Wire   string // binary（默认）| json
	Format string // protobuf（默认）| json | bson
	Codec  string // 应用层压缩：none（默认）| flate | gzip | zstd | s2

	Heartbeat         time.Duration // 心跳间隔，默认 30s，发送 notify(RouteID=0)
	Reconnect         bool          // 是否自动重连
	MinBackoff        time.Duration // 最小重连退避，默认 500ms
	MaxBackoff        time.Duration // 最大重连退避，默认 30s
	DialTimeout       time.Duration // 拨号超时，默认 10s
	SendQueueSize     int           // 发送队列长度，默认 256
	MaxChunkSize      int           // 分片大小上限，默认 64KiB
	MaxDecompressSize int           // 解压上限，默认 128MiB

	// 回包三段式（服务端反向 request）；nil 时使用 DefaultOkResponse/DefaultErrorResponse。
	OkResponse    OkResponseBuilder
	ErrorResponse ErrorResponseBuilder
}

// DisconnectInfo 断开原因。
type DisconnectInfo struct {
	Code      int32  // 应用层真实原因码（Result.code）
	Message   string // 应用层原因消息
	Reason    string // Close 帧 reason
	CloseCode int    // Close 分类码
	Err       error  // 底层读错误
}

// Client WS 客户端。
type Client struct {
	opts   Options            // 生效配置
	wire   protocol.Wire      // 协商的承载方式
	format protocol.Format    // 协商的 payload 格式
	codec  protocol.CodecType // 协商的压缩算法
	dialer *websocket.Dialer  // 拨号器

	mu   sync.RWMutex    // 保护 conn
	conn *websocket.Conn // 当前连接

	send      chan outFrame // 出站帧队列
	closed    chan struct{} // 关闭信号
	closeOnce sync.Once     // 保证 Close 只执行一次

	seq             atomic.Uint32 // 请求序号
	pending         sync.Map      // requestSeq -> chan requestResult
	handlers        sync.Map      // routeID -> func([]byte)
	requestHandlers sync.Map      // routeID -> RequestHandler（服务端反向请求）
	reqRoutes       sync.Map      // routeID -> *clientRoute（消息原型 + 处理器）
	respFactories   sync.Map      // routeID -> func() ws.Message（响应类型）

	disconnectMu   sync.RWMutex         // 保护断开信息与回调
	disconnectInfo DisconnectInfo       // 最近一次断开原因
	disconnectCB   func(DisconnectInfo) // 断开回调
	connectCB      func()               // 重连成功回调

	assemblerMu sync.Mutex          // 保护 assembler
	assembler   *protocol.Assembler // 分片组装器
}

// Dial 建立连接并启动读写循环；opts 为可选配置项，URL 必须通过 WithURL 提供。
func Dial(ctx context.Context, opts ...Option) (*Client, error) {
	var o Options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	o = o.WithDefaults()
	if err := o.Validate(); err != nil {
		return nil, err
	}
	wire, format, codec, err := o.resolve()
	if err != nil {
		return nil, err
	}

	c := &Client{
		opts:   o,
		wire:   wire,
		format: format,
		codec:  codec,
		dialer: &websocket.Dialer{
			Subprotocols:     []string{o.SubProtocol},
			HandshakeTimeout: o.DialTimeout,
		},
		send:   make(chan outFrame, o.SendQueueSize),
		closed: make(chan struct{}),
	}
	c.resetAssembler()

	if err := c.connect(ctx); err != nil {
		return nil, err
	}

	go c.writeLoop()
	go c.heartbeatLoop()
	go c.run()
	return c, nil
}

// WithDefaults 填充客户端配置默认值。
func (o Options) WithDefaults() Options {
	if o.SubProtocol == "" {
		o.SubProtocol = DefaultSubProtocol
	}
	if o.Wire == "" {
		o.Wire = DefaultWire
	}
	if o.Format == "" {
		o.Format = DefaultFormat
	}
	if o.Codec == "" {
		o.Codec = DefaultCodec
	}
	if o.Heartbeat <= 0 {
		o.Heartbeat = DefaultHeartbeat
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = DefaultMinBackoff
	}
	if o.MaxBackoff <= 0 {
		o.MaxBackoff = DefaultMaxBackoff
	}
	if o.DialTimeout <= 0 {
		o.DialTimeout = DefaultDialTimeout
	}
	if o.SendQueueSize <= 0 {
		o.SendQueueSize = DefaultSendQueueSize
	}
	if o.MaxChunkSize <= 0 {
		o.MaxChunkSize = DefaultMaxChunkSize
	}
	if o.MaxDecompressSize <= 0 {
		o.MaxDecompressSize = DefaultMaxDecompressSize
	}
	return o
}

// resolve 校验 URL 并解析 wire/format/codec。
func (o Options) resolve() (protocol.Wire, protocol.Format, protocol.CodecType, error) {
	if o.URL == "" {
		return 0, 0, 0, errors.New("ws client: url is empty")
	}
	wire, err := protocol.ParseWire(o.Wire)
	if err != nil {
		return 0, 0, 0, err
	}
	format, err := protocol.ParseFormat(o.Format)
	if err != nil {
		return 0, 0, 0, err
	}
	codec, ok := protocol.CodecTypeFor(o.Codec)
	if !ok {
		return 0, 0, 0, fmt.Errorf("ws client: unknown codec %q", o.Codec)
	}
	return wire, format, codec, nil
}

// buildURL 在原始地址上追加 wire/format/codec/token 查询参数。
func (c *Client) buildURL() string {
	u, err := url.Parse(c.opts.URL)
	if err != nil {
		return c.opts.URL
	}
	q := u.Query()
	q.Set("wire", c.wire.String())
	q.Set("format", c.format.String())
	if c.codec != protocol.CodecNone {
		q.Set("codec", c.codec.String())
	}
	if c.opts.Token != "" {
		q.Set("token", c.opts.Token)
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// connect 建立一次连接并重置分片组装器。
func (c *Client) connect(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, c.opts.DialTimeout)
	defer cancel()

	header := http.Header{}
	for k, vs := range c.opts.Header {
		header[k] = append([]string(nil), vs...)
	}

	conn, resp, err := c.dialer.DialContext(ctx, c.buildURL(), header)
	if err != nil {
		if resp != nil {
			return fmt.Errorf("ws client: dial: %v (status=%d)", err, resp.StatusCode)
		}
		return fmt.Errorf("ws client: dial: %w", err)
	}

	c.mu.Lock()
	c.conn = conn
	c.mu.Unlock()
	c.resetAssembler()
	return nil
}

// getConn 返回当前连接（可能为 nil）。
func (c *Client) getConn() *websocket.Conn {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn
}

// isClosed 客户端是否已关闭。
func (c *Client) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

// Connected 当前是否已连接。
func (c *Client) Connected() bool { return c.getConn() != nil && !c.isClosed() }

// Format 返回协商的 payload 格式。
func (c *Client) Format() protocol.Format { return c.format }

// OnDisconnect 注册断开回调。
func (c *Client) OnDisconnect(handler func(DisconnectInfo)) {
	c.disconnectMu.Lock()
	c.disconnectCB = handler
	c.disconnectMu.Unlock()
}

// OnConnect 注册（重）连接成功回调。
func (c *Client) OnConnect(handler func()) {
	c.disconnectMu.Lock()
	c.connectCB = handler
	c.disconnectMu.Unlock()
}

// Close 关闭客户端。
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		close(c.closed)
		if conn := c.getConn(); conn != nil {
			_ = conn.Close()
		}
	})
	return nil
}

// onDisconnected 处理一次连接断开：清理连接、汇总断开原因、失败未决请求并回调。
func (c *Client) onDisconnected(conn *websocket.Conn, err error) {
	c.mu.Lock()
	if c.conn == conn {
		c.conn = nil
	}
	c.mu.Unlock()
	_ = conn.Close()

	c.disconnectMu.Lock()
	info := c.disconnectInfo
	info.Err = err
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) {
		info.CloseCode = closeErr.Code
		info.Reason = closeErr.Text
	}
	c.disconnectInfo = info
	cb := c.disconnectCB
	c.disconnectMu.Unlock()

	c.failPending()

	if cb != nil {
		cb(info)
	}
}

// ---------------------------------------------------------------------------
// 发送
// ---------------------------------------------------------------------------

// nextSeq 分配下一个非 0 的请求序号。
func (c *Client) nextSeq() uint32 {
	for {
		v := c.seq.Add(1)
		if v != 0 {
			return v
		}
	}
}

// sendMessage 使用客户端协商 format 发送消息。
func (c *Client) sendMessage(mt protocol.MsgType, routeID uint16, payload []byte, seq uint32) error {
	return c.sendWithSeq(mt, routeID, payload, seq, 0)
}

// sendResponse 回服务端反向请求：reqSeq 为服务端请求的 Seq。
func (c *Client) sendResponse(routeID uint16, reqSeq uint32, payload []byte) error {
	return c.sendWithSeq(protocol.MsgTypeResponse, routeID, payload, 0, reqSeq)
}

// sendWithSeq 压缩、组帧并逐帧入队；seq 为 0 时自动分配。
func (c *Client) sendWithSeq(mt protocol.MsgType, routeID uint16, payload []byte, seq, reqSeq uint32) error {
	if c.isClosed() {
		return ErrClientClosed
	}
	if c.getConn() == nil {
		return ErrDisconnected
	}
	if seq == 0 {
		seq = c.nextSeq()
	}

	codec, payload := compressPayload(c.codec, payload)

	flags := protocol.Flags{MsgType: mt, Format: c.format, Codec: codec}
	frames, err := c.buildFrames(flags, routeID, payload, seq, reqSeq)
	if err != nil {
		return err
	}
	for _, f := range frames {
		select {
		case c.send <- f:
		case <-c.closed:
			return ErrClientClosed
		default:
			return ErrSendQueueFull
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// 读写循环与重连
// ---------------------------------------------------------------------------

// writeLoop 串行写出 send 队列中的帧，保证写不交错。
func (c *Client) writeLoop() {
	for {
		select {
		case <-c.closed:
			return
		case f := <-c.send:
			conn := c.getConn()
			if conn == nil {
				continue
			}
			_ = conn.SetWriteDeadline(time.Now().Add(c.opts.DialTimeout))
			if err := conn.WriteMessage(f.messageType, f.data); err != nil {
				_ = conn.Close()
			}
		}
	}
}

// heartbeatLoop 周期发送心跳 notify。
func (c *Client) heartbeatLoop() {
	ticker := time.NewTicker(c.opts.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-c.closed:
			return
		case <-ticker.C:
			if c.getConn() == nil {
				continue
			}
			_ = c.sendMessage(protocol.MsgTypeNotify, protocol.RouteHeartbeat, nil, 0)
		}
	}
}

// run 运行读循环并在断开后按退避策略重连。
func (c *Client) run() {
	backoff := c.opts.MinBackoff
	for {
		conn := c.getConn()
		if conn == nil {
			if c.isClosed() {
				return
			}
			time.Sleep(backoff)
			continue
		}

		c.disconnectMu.Lock()
		c.disconnectInfo = DisconnectInfo{}
		c.disconnectMu.Unlock()
		err := c.readLoop(conn)
		c.onDisconnected(conn, err)

		if c.isClosed() || !c.opts.Reconnect {
			return
		}

		for {
			select {
			case <-c.closed:
				return
			case <-time.After(backoff):
			}
			ctx, cancel := context.WithTimeout(context.Background(), c.opts.DialTimeout)
			connErr := c.connect(ctx)
			cancel()
			if connErr == nil {
				backoff = c.opts.MinBackoff
				c.disconnectMu.RLock()
				cb := c.connectCB
				c.disconnectMu.RUnlock()
				if cb != nil {
					cb()
				}
				break
			}
			backoff *= 2
			if backoff > c.opts.MaxBackoff {
				backoff = c.opts.MaxBackoff
			}
		}
	}
}

// readLoop 持续读取连接上的消息并交给 handleFrame。
func (c *Client) readLoop(conn *websocket.Conn) error {
	for {
		frameType, data, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		if err := c.handleFrame(frameType, data); err != nil {
			return err
		}
	}
}

// handleFrame 解码帧、重组分片、解压后按消息类型分发。
func (c *Client) handleFrame(frameType int, data []byte) error {
	msg, err := c.decodeFrame(frameType, data)
	if err != nil {
		return err
	}

	ready, err := c.assembleFragment(msg)
	if err != nil {
		return err
	}
	if !ready {
		return nil
	}

	payload, err := decompressPayload(msg.Flags.Codec, msg.Payload, c.opts.MaxDecompressSize)
	if err != nil {
		return err
	}

	switch msg.Flags.MsgType {
	case protocol.MsgTypeResponse:
		c.dispatchResponse(msg, payload)
	case protocol.MsgTypeRequest:
		c.dispatchRequest(msg, payload)
	case protocol.MsgTypeNotify:
		c.dispatchNotify(msg, payload)
	}
	return nil
}

// ---------------------------------------------------------------------------
// 业务 API 与响应封装
// ---------------------------------------------------------------------------

// Response 三段式响应。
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

// Error 把非 0 code 转为 *APIError；code=0 返回 nil。
func (r *Response) Error() error {
	if r == nil || r.Code == int32(protocol.CodeOK) {
		return nil
	}
	return &APIError{Code: r.Code, Message: r.Message}
}

// APIError 服务端返回的非 0 Result.code。
type APIError struct {
	Code    int32  // 应用层错误码
	Message string // 应用层错误消息
}

// Error 实现 error 接口。
func (e *APIError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("ws api error: code=%d", e.Code)
	}
	return fmt.Sprintf("ws api error: code=%d message=%s", e.Code, e.Message)
}

type requestResult struct {
	resp *Response
	err  error
}

// Request 发送 request 并等待 response；timeout 可选，缺省或 <=0 时使用默认 5s。
//
// 返回原始 *Response，不处理业务错误码：调用方需自行检查 resp.Error()。
// 仅当该 RouteID 已通过 RespRegister 声明响应类型时，才会把 Result.data
// 自动解码到 resp.Object；需要按次解码时使用 RequestDecode。
func (c *Client) Request(ctx context.Context, routeID uint16, req any, timeout ...time.Duration) (*Response, error) {
	wait := DefaultRequestTimeout
	if len(timeout) > 0 && timeout[0] > 0 {
		wait = timeout[0]
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, wait)
		defer cancel()
	}

	payload, err := marshalRequest(c.format, req)
	if err != nil {
		return nil, err
	}

	seq := c.nextSeq()
	ch := make(chan requestResult, 1)
	c.pending.Store(seq, ch)

	if err := c.sendMessage(protocol.MsgTypeRequest, routeID, payload, seq); err != nil {
		c.pending.Delete(seq)
		return nil, err
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case res := <-ch:
		if res.err != nil {
			return nil, res.err
		}
		resp := res.resp
		// 若业务通过 RespRegister 声明了响应类型，则自动解码。
		if resp != nil && len(resp.Data) > 0 {
			if f, ok := c.respFactories.Load(routeID); ok {
				if obj := f.(func() ws.Message)(); obj != nil {
					if err := protocol.UnmarshalPayload(c.format, resp.Data, obj); err != nil {
						return nil, fmt.Errorf("ws client: decode response route %d: %w", routeID, err)
					}
					resp.Object = obj
				}
			}
		}
		return resp, nil
	case <-timer.C:
		c.pending.Delete(seq)
		return nil, context.DeadlineExceeded
	case <-ctx.Done():
		c.pending.Delete(seq)
		return nil, ctx.Err()
	case <-c.closed:
		c.pending.Delete(seq)
		return nil, ErrClientClosed
	}
}

// RequestDecode 发送请求并把 Result.data 解码到 out；服务端 code!=0 时返回 *APIError。
//
// 与 Request 的分工：无需 RespRegister，按调用方提供的 out 解码，并自动处理业务错误码。
func (c *Client) RequestDecode(ctx context.Context, routeID uint16, req any, timeout time.Duration, out any) error {
	resp, err := c.Request(ctx, routeID, req, timeout)
	if err != nil {
		return err
	}
	if err := resp.Error(); err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	return resp.Decode(c.format, out)
}

// Notify 向服务端发送 1 对 1 单向推送。
func (c *Client) Notify(ctx context.Context, routeID uint16, body any) error {
	payload, err := marshalRequest(c.format, body)
	if err != nil {
		return err
	}
	return c.sendMessage(protocol.MsgTypeNotify, routeID, payload, 0)
}

// On 注册业务通知回调（RouteID 使用服务端定义的业务码，如 2001）。
func (c *Client) On(routeID uint16, handler func(payload []byte)) {
	if handler == nil {
		c.handlers.Delete(routeID)
		return
	}
	c.handlers.Store(routeID, handler)
}

// RequestHandler 处理服务端反向 Request；payload 为请求体原始字节。
// 返回的业务对象会编码为 Result.data；返回 *APIError 可指定 code/message。
type RequestHandler func(ctx context.Context, payload []byte) (any, error)

// Handler 业务消息处理器：req 已按注册的消息原型反序列化。
type Handler func(ctx context.Context, c *Client, req any) (any, error)

// clientRoute 一条业务路由：消息原型工厂 + 处理器。
type clientRoute struct {
	newReq  func() any // 请求体工厂
	handler Handler    // 业务处理器
}

// OnRequest 注册服务端反向请求处理器；handler 为 nil 时取消注册。
func (c *Client) OnRequest(routeID uint16, handler RequestHandler) {
	if handler == nil {
		c.requestHandlers.Delete(routeID)
		return
	}
	c.requestHandlers.Store(routeID, handler)
}

// RegisterHandler 注册服务端通知（单向推送）处理器；handler 为 nil 时取消注册。
// 与 On 等价，命名与 Server.RegisterHandler 保持一致。
func (c *Client) RegisterHandler(routeID uint16, handler func(payload []byte)) {
	c.On(routeID, handler)
}

// RegisterRequestHandler 注册服务端反向 Request 处理器；handler 为 nil 时取消注册。
// 与 OnRequest 等价，命名与 Server.RegisterHandler 保持一致。
func (c *Client) RegisterRequestHandler(routeID uint16, handler RequestHandler) {
	c.OnRequest(routeID, handler)
}

// ReqRegister 注册服务端发来的 request/notify/广播消息体与处理器。
// RouteID 由消息原型提供，payload 会自动解码到 req.Instance()。
// 对 request 的返回值会回包给服务端；notify/广播的返回值忽略。
func (c *Client) ReqRegister(req ws.Message, handler Handler) error {
	if req == nil {
		return errors.New("ws client: register nil request message")
	}
	if handler == nil {
		return errors.New("ws client: register nil handler")
	}
	if req.Instance() == nil {
		return fmt.Errorf("ws client: route %d instance is nil", req.RouteID())
	}
	c.reqRoutes.Store(req.RouteID(), &clientRoute{
		newReq:  func() any { return req.Instance() },
		handler: handler,
	})
	return nil
}

// RespRegister 注册我端发出 request 后对端 response 的消息体类型。
// 注册后，Request 会按该类型自动解码响应并写入 Response.Object；不做业务错误码判断。
func (c *Client) RespRegister(resp ws.Message) error {
	if resp == nil {
		return errors.New("ws client: register nil response message")
	}
	if resp.Instance() == nil {
		return fmt.Errorf("ws client: route %d response instance is nil", resp.RouteID())
	}
	c.respFactories.Store(resp.RouteID(), func() ws.Message { return resp.Instance() })
	return nil
}

// dispatchRequest 并发处理服务端反向请求并回包。
func (c *Client) dispatchRequest(msg *protocol.Message, payload []byte) {
	// 优先走业务消息原型注册：自动解码 req 并回包。
	if v, ok := c.reqRoutes.Load(msg.RouteID); ok {
		route := v.(*clientRoute)
		go func() {
			req := route.newReq()
			if req != nil {
				if err := protocol.UnmarshalPayload(c.format, payload, req); err != nil {
					c.replyRequest(msg, nil, &APIError{Code: int32(protocol.CodeParamInvalid), Message: err.Error()})
					return
				}
			}
			resp, err := route.handler(context.Background(), c, req)
			c.replyRequest(msg, resp, err)
		}()
		return
	}

	go func() {
		var (
			resp any
			err  error
		)
		if h, ok := c.requestHandlers.Load(msg.RouteID); ok {
			resp, err = h.(RequestHandler)(context.Background(), payload)
		} else {
			err = &APIError{Code: int32(protocol.CodeRouteNotFound), Message: "route not found"}
		}
		c.replyRequest(msg, resp, err)
	}()
}

// replyRequest 把处理器结果编码为 Result 并回包。
func (c *Client) replyRequest(msg *protocol.Message, resp any, err error) {
	ctx := context.Background()
	var code int32
	var message string
	var data any
	if err != nil {
		fn := c.opts.ErrorResponse
		if fn == nil {
			fn = DefaultErrorResponse
		}
		code, message, data = fn(ctx, c, resp, err)
	} else {
		fn := c.opts.OkResponse
		if fn == nil {
			fn = DefaultOkResponse
		}
		code, message, data = fn(ctx, c, resp)
	}

	encoded, encErr := protocol.EncodeResultOf(c.format, code, message, data)
	if encErr != nil {
		encoded, _ = protocol.EncodeResult(c.format, protocol.NewResult(int32(protocol.CodeInternalError), encErr.Error()))
	}
	_ = c.sendResponse(msg.RouteID, msg.Seq, encoded)
}

// dispatchResponse 将响应交给对应序号的未决请求。
func (c *Client) dispatchResponse(msg *protocol.Message, payload []byte) {
	chAny, ok := c.pending.LoadAndDelete(msg.RequestSeq)
	if !ok {
		return
	}
	ch := chAny.(chan requestResult)
	select {
	case ch <- requestResult{resp: c.decodeResult(payload)}:
	default:
	}
}

// decodeResult 将响应 payload 解码为 Response；解码失败时返回协议错误码。
func (c *Client) decodeResult(payload []byte) *Response {
	r, err := protocol.DecodeResult(c.format, payload)
	if err != nil {
		return &Response{Code: int32(protocol.CodeProtocolError), Message: err.Error()}
	}
	return &Response{Code: r.Code, Message: r.Message, Data: r.Data}
}

// failPending 以 ErrDisconnected 失败全部未决请求。
func (c *Client) failPending() {
	c.pending.Range(func(k, v any) bool {
		c.pending.Delete(k)
		ch := v.(chan requestResult)
		select {
		case ch <- requestResult{err: ErrDisconnected}:
		default:
		}
		return true
	})
}

// dispatchNotify 分发心跳/断开/业务通知。
func (c *Client) dispatchNotify(msg *protocol.Message, payload []byte) {
	switch msg.RouteID {
	case protocol.RouteHeartbeat:
		return
	case protocol.RouteDisconnect:
		result, err := protocol.DecodeResult(c.format, payload)
		if err != nil {
			return
		}
		c.disconnectMu.Lock()
		c.disconnectInfo.Code = result.Code
		c.disconnectInfo.Message = result.Message
		c.disconnectMu.Unlock()
		return
	}

	if v, ok := c.reqRoutes.Load(msg.RouteID); ok {
		route := v.(*clientRoute)
		go func() {
			req := route.newReq()
			if req != nil {
				if err := protocol.UnmarshalPayload(c.format, payload, req); err != nil {
					return
				}
			}
			_, _ = route.handler(context.Background(), c, req)
		}()
		return
	}

	if h, ok := c.handlers.Load(msg.RouteID); ok {
		h.(func([]byte))(payload)
	}
}
