// 本文件负责消息分发：路由注册、有序级别定义、worker 池调度与 handler 执行。
// 串行车道（lane）与 worker 池的底层实现见 dispatch_pool.go。

package server

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"wsKit/consts"
	"wsKit/protocol"
)

// Ordering 声明 Route 的有序级别。
type Ordering int

const (
	// OrderingGlobal 默认：与同连接其它 Global 消息跨 Route 严格有序（同一串行车道）
	OrderingGlobal Ordering = iota
	// OrderingRoute 同一 RouteID 内有序，不同 RouteID 之间并行
	OrderingRoute
	// OrderingNone 完全无序，直接进并行 worker 池
	OrderingNone
)

// String 返回有序级别的可读名称。
func (o Ordering) String() string {
	switch o {
	case OrderingGlobal:
		return consts.OrderingGlobal
	case OrderingRoute:
		return consts.OrderingRoute
	case OrderingNone:
		return consts.OrderingNone
	default:
		return fmt.Sprintf("ordering(%d)", int(o))
	}
}

// ParseOrdering 解析配置中的有序级别名称。
func ParseOrdering(s string) (Ordering, error) {
	switch s {
	case "", consts.OrderingGlobal:
		return OrderingGlobal, nil
	case consts.OrderingRoute:
		return OrderingRoute, nil
	case consts.OrderingNone:
		return OrderingNone, nil
	default:
		return OrderingGlobal, fmt.Errorf("ws: unknown ordering %q", s)
	}
}

// Handler 业务处理器；req/resp 的具体类型由 Format 决定。
type Handler func(ctx context.Context, s *Session, req any) (any, error)

// Route 一条路由声明。
type Route struct {
	ID       uint16     // 业务路由 ID（框架保留 <1000）
	Ordering Ordering   // 有序级别，决定调度方式
	NewReq   func() any // 构造请求对象；可选，nil 表示使用 any
	Handler  Handler    // 业务处理函数
}

// Dispatcher 负责解压、解码与按有序级别分发。
type Dispatcher struct {
	mu     sync.RWMutex      // 保护 routes
	routes map[uint16]*Route // 已注册路由表
	pool   *workerPool       // 有界 worker 池
	cfg    Config            // 生效配置
}

// newDispatcher 创建分发器并启动 worker 池。
func newDispatcher(cfg Config) *Dispatcher {
	return &Dispatcher{
		routes: make(map[uint16]*Route),
		pool:   newWorkerPool(cfg.WorkerPoolSize, cfg.DispatchQueueSize),
		cfg:    cfg,
	}
}

// Register 注册路由；RouteID 重复返回错误。
func (d *Dispatcher) Register(r Route) error {
	if r.ID == 0 {
		return errors.New("ws: route id 0 is reserved")
	}
	if r.Handler == nil {
		return fmt.Errorf("ws: route %d handler is nil", r.ID)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.routes[r.ID]; ok {
		return fmt.Errorf("ws: route %d already registered", r.ID)
	}
	// 未显式声明时按全局默认级别处理；OrderingGlobal 为零值，无法区分显式声明。
	if r.Ordering == OrderingGlobal {
		if o, err := ParseOrdering(d.cfg.Ordering); err == nil {
			r.Ordering = o
		}
	}
	route := r
	d.routes[r.ID] = &route
	return nil
}

// route 按 RouteID 查找路由。
func (d *Dispatcher) route(id uint16) (*Route, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	r, ok := d.routes[id]
	return r, ok
}

// Stop 停止 worker 池。
func (d *Dispatcher) Stop() {
	d.pool.Stop()
}

// Dispatch 提交一条入站消息，按路由的有序级别选择调度方式。
func (d *Dispatcher) Dispatch(s *Session, msg *protocol.Message) {
	route, ok := d.route(msg.RouteID)
	if !ok {
		if msg.Flags.MsgType == protocol.MsgTypeRequest {
			s.SendError(msg.RouteID, msg.Seq, protocol.CodeRouteNotFound, "route not found")
		} else {
			d.cfg.Logger.Warnf("session %s drop notify for unknown route %d", s.ID(), msg.RouteID)
		}
		return
	}

	task := func() { d.handle(s, route, msg) }

	switch route.Ordering {
	case OrderingNone:
		if !d.pool.Submit(task) {
			d.drop(s, msg)
		}
	case OrderingRoute:
		key := fmt.Sprintf("route:%d", route.ID)
		if !s.enqueueLane(key, d.cfg.DispatchQueueSize, d.pool.Submit, task) {
			d.drop(s, msg)
		}
	default:
		if !s.enqueueLane("global", d.cfg.DispatchQueueSize, d.pool.Submit, task) {
			d.drop(s, msg)
		}
	}
}

// drop 记录一次调度队列满导致的丢弃。
func (d *Dispatcher) drop(s *Session, msg *protocol.Message) {
	d.cfg.Metrics.SendDrop(msg.Flags.MsgType, msg.RouteID)
	d.cfg.Logger.Warnf("session %s dispatch queue full, drop msgType=%s route=%d", s.ID(), msg.Flags.MsgType, msg.RouteID)
}

// codedError 可携带业务错误码的 error 抽象。
type codedError interface {
	Code() int32 // 应用层错误码
	Msg() string // 应用层错误消息
}

// handle 执行实际处理：解压、解码、调用 handler 并回包。
func (d *Dispatcher) handle(s *Session, route *Route, msg *protocol.Message) {
	start := time.Now()
	defer func() { d.cfg.Metrics.DispatchDuration(time.Since(start)) }()

	payload := msg.Payload
	if msg.Flags.Codec != protocol.CodecNone {
		limit := s.srv.decompressLimit(msg.RouteID)
		out, err := protocol.Decompress(msg.Flags.Codec, payload, limit)
		if err != nil {
			d.fail(s, msg, protocol.CodeProtocolError, fmt.Sprintf("decompress failed: %v", err))
			return
		}
		payload = out
	}

	var req any
	if route.NewReq != nil {
		req = route.NewReq()
	}
	if err := protocol.UnmarshalPayload(msg.Flags.Format, payload, req); err != nil {
		d.fail(s, msg, protocol.CodeParamInvalid, fmt.Sprintf("decode payload failed: %v", err))
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), d.cfg.MessageTimeout)
	defer cancel()
	ctx = withRequestMeta(ctx, msg.RouteID, msg.Seq)

	resp, err := d.invokeHandler(ctx, s, route, req)
	if msg.Flags.MsgType == protocol.MsgTypeNotify {
		if err != nil {
			d.cfg.Logger.Warnf("session %s notify route %d handler: %v", s.ID(), msg.RouteID, err)
		}
		return
	}
	if errors.Is(err, ErrReplied) {
		// handler 已通过 Session.Reply/ReplyCode 手动回包，不再发送默认响应。
		return
	}
	// 统一响应三段式：构建器未注册时使用默认实现。
	code := int32(protocol.CodeOK)
	message := ""
	var data any
	if err != nil {
		fn := d.cfg.ErrorResponse
		if fn == nil {
			fn = DefaultErrorResponse
		}
		code, message, data = fn(ctx, s, resp, err)
	} else {
		fn := d.cfg.OkResponse
		if fn == nil {
			fn = DefaultOkResponse
		}
		code, message, data = fn(ctx, s, resp)
	}

	payloadBytes, encErr := protocol.MarshalPayload(msg.Flags.Format, data)
	if encErr != nil {
		d.fail(s, msg, protocol.CodeInternalError, fmt.Sprintf("encode response failed: %v", encErr))
		return
	}
	encoded, encErr := protocol.EncodeResult(msg.Flags.Format, &protocol.Result{
		Code:    code,
		Message: message,
		Data:    payloadBytes,
	})
	if encErr != nil {
		d.fail(s, msg, protocol.CodeInternalError, fmt.Sprintf("encode result failed: %v", encErr))
		return
	}
	s.SendResponse(msg.RouteID, msg.Seq, encoded)
}

// invokeHandler 执行 handler 并捕获 panic，转为 PanicError 交给统一错误响应。
func (d *Dispatcher) invokeHandler(ctx context.Context, s *Session, route *Route, req any) (resp any, err error) {
	defer func() {
		if v := recover(); v != nil {
			stack := debug.Stack()
			d.cfg.Logger.Errorf("session %s route %d handler panic: %v\n%s", s.ID(), route.ID, v, stack)
			err = &PanicError{Value: v, Stack: stack}
		}
	}()
	return route.Handler(ctx, s, req)
}

// PanicError 表示 handler panic 被捕获后的错误，业务可通过 errors.As 获取原始值与堆栈。
type PanicError struct {
	Value any    // panic 传入的值
	Stack []byte // panic 时的调用堆栈
}

// Error 实现 error。
func (e *PanicError) Error() string {
	return fmt.Sprintf("handler panic: %v", e.Value)
}

// fail 按消息类型回错误（request）或记录日志（notify）。
func (d *Dispatcher) fail(s *Session, msg *protocol.Message, code protocol.Code, text string) {
	if msg.Flags.MsgType == protocol.MsgTypeRequest {
		s.SendError(msg.RouteID, msg.Seq, code, text)
		return
	}
	d.cfg.Logger.Warnf("session %s notify route %d failed: %s", s.ID(), msg.RouteID, text)
}

// mapError 将 handler 错误映射为协议错误码与消息。
func mapError(err error) (protocol.Code, string) {
	var ce codedError
	if errors.As(err, &ce) {
		return protocol.Code(ce.Code()), ce.Msg()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return protocol.CodeHandlerTimeout, "handler timeout"
	}
	return protocol.CodeInternalError, err.Error()
}

// ---------------------------------------------------------------------------
// 串行车道（lane）与 worker 池
// ---------------------------------------------------------------------------

// lane 是按 lane key 串行执行器：FIFO 队列 + drainer 标记。
// 同一 lane 内的任务严格按入队顺序执行；draining 保证任一时刻最多一个 drainer。
type lane struct {
	mu       sync.Mutex // 保护 queue/draining
	queue    []func()   // 待执行任务队列
	draining bool       // 是否已有 drainer 在消费队列
}

// push 入队并在无 drainer 时提交一次 drain；limit>0 且队列满返回 false。
func (l *lane) push(task func(), submit func(func()) bool, limit int) bool {
	l.mu.Lock()
	if limit > 0 && len(l.queue) >= limit {
		l.mu.Unlock()
		return false
	}
	l.queue = append(l.queue, task)
	needDrainer := !l.draining
	if needDrainer {
		l.draining = true
	}
	l.mu.Unlock()

	if needDrainer {
		if !submit(func() { l.drain(submit) }) {
			l.mu.Lock()
			l.draining = false
			l.mu.Unlock()
		}
	}
	return true
}

// drain 批量消费队列；单次最多处理 16 个任务后重新提交，避免长期占用 worker。
func (l *lane) drain(submit func(func()) bool) {
	const batch = 16
	for i := 0; i < batch; i++ {
		l.mu.Lock()
		if len(l.queue) == 0 {
			l.draining = false
			l.mu.Unlock()
			return
		}
		task := l.queue[0]
		l.queue = l.queue[1:]
		l.mu.Unlock()
		task()
	}

	l.mu.Lock()
	empty := len(l.queue) == 0
	if empty {
		l.draining = false
	}
	l.mu.Unlock()
	if empty {
		return
	}
	if !submit(func() { l.drain(submit) }) {
		l.mu.Lock()
		l.draining = false
		l.mu.Unlock()
	}
}

// workerPool 有界 worker 池 + 有界任务队列。
type workerPool struct {
	jobs     chan func()    // 任务队列
	stop     chan struct{}  // 停止信号
	stopOnce sync.Once      // 保证 stop 只关闭一次
	wg       sync.WaitGroup // 等待全部 worker 退出
}

// newWorkerPool 创建并启动 worker 池；size<=0 视为 1，queue<=0 视为 1024。
func newWorkerPool(size, queue int) *workerPool {
	if size <= 0 {
		size = 1
	}
	if queue <= 0 {
		queue = 1024
	}
	p := &workerPool{
		jobs: make(chan func(), queue),
		stop: make(chan struct{}),
	}
	for i := 0; i < size; i++ {
		p.wg.Add(1)
		go p.worker()
	}
	return p
}

// worker 持续消费任务直到收到停止信号。
func (p *workerPool) worker() {
	defer p.wg.Done()
	for {
		select {
		case job := <-p.jobs:
			job()
		case <-p.stop:
			return
		}
	}
}

// Submit 非阻塞提交任务；队列满或已停止返回 false。
func (p *workerPool) Submit(job func()) bool {
	select {
	case p.jobs <- job:
		return true
	case <-p.stop:
		return false
	default:
		return false
	}
}

// Stop 停止 worker 池并等待全部 worker 退出。
func (p *workerPool) Stop() {
	p.stopOnce.Do(func() { close(p.stop) })
	p.wg.Wait()
}
