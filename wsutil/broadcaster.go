package wsutil

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
)

// wsLog 是 wsutil 包专用 logger(marshal 失败、慢消费者告警)。
var wsLog = logx.Delegating("wsutil")

// Conn 是 WebSocket 连接的最小接口。
// github.com/hertz-contrib/websocket.Conn 满足此接口。
type Conn interface {
	WriteMessage(messageType int, data []byte) error
	Close() error
	// SetWriteDeadline 设置写超时。它是**必选**方法，且必须真正生效——
	// no-op 实现属违约：WriteMessage 可能永久阻塞，Broadcaster 对该连接
	// 只能跳过后续写（见 handleBroadcast 的 #87 说明）。
	SetWriteDeadline(t time.Time) error
}

const (
	// TextMessage 表示文本消息类型（与 websocket.TextMessage 一致）。
	TextMessage = 1
)

// Event 是一个可序列化的事件，携带类型和时间戳。
type Event struct {
	Type      string    `json:"type"`
	Timestamp time.Time `json:"timestamp"`
	Data      any       `json:"data,omitempty"`
}

type registration struct {
	room string
	conn Conn
}

type broadcastMessage struct {
	room    string
	message []byte
}

// Broadcaster 是基于房间的 WebSocket 广播器。
// 支持多房间、自动清理空房间、容错广播。
//
// 用法:
//
//	b := wsutil.NewBroadcaster()
//	defer b.Close()
//
//	// 客户端加入房间
//	b.Register("review:123", conn)
//
//	// 广播事件
//	b.BroadcastEvent("review:123", wsutil.Event{Type: "progress", Data: progress})
type Broadcaster struct {
	rooms      map[string]map[Conn]bool
	mu         sync.RWMutex
	register   chan *registration
	unregister chan *registration
	broadcast  chan *broadcastMessage
	stop       chan struct{}
	runDone    chan struct{}
	closed     atomic.Bool
	// waitTimeout 是单轮广播等待所有写完成的上界, 默认 defaultBroadcastWaitTimeout,
	// 可经 BroadcasterOptions.WaitTimeout 调整, 测试(同包)可直设
	waitTimeout time.Duration
	// writeMu 按 Conn 记录串行写锁条目（#87）：保证同一连接上任意时刻至多
	// 一个在途 WriteMessage——websocket 连接并发写会导致帧交错损坏。
	// 条目生命周期与 Conn 一致（#142）：写协程归还（releaseWriteLock）与
	// Unregister 收尾处，在「无在途写协程窗口 且 conn 不属于任何房间」时
	// 回收条目——否则映射持强引用把已断开的 Conn 连同读写缓冲一起钉死，
	// 轮换型推送服务内存无上界。安全回收协议见 connWriteEntry。
	writeMu map[Conn]*connWriteEntry // 受 b.mu 保护

	// 丢帧可观测性计数器（#326）：与同包 Outbox 的 dropped/rejected/written
	// 同一纪律——丢帧事件必须有累计口径、非零可告警。三个计数器各自在对应
	// 分支原子递增，读取走 Stats()（快照）。进程生命周期口径：只增不减、
	// 无重置；逐条日志是采样性的（高频房间会刷屏/被限流吞），趋势与告警
	// 以计数器为准。
	writeFailures atomic.Int64 // 写失败注销（该帧丢失 + 连接被清理）
	skipped       atomic.Int64 // TryLock 跳过（上一轮写仍在途，本帧确定丢失）
	timeoutRounds atomic.Int64 // 单轮广播等待超时、放弃等待慢消费者
}

// connWriteEntry 是一个 Conn 的串行写锁条目（#87）。
//
// users 计「已取到本条目、尚未归还」的写协程数（受 Broadcaster.mu 保护）。
// 条目回收协议（#142）：users 归零且 conn 不属于任何房间时条目就地删除。
// 这是**安全**的——users 归零即不存在任何持有者（含「已取条目、尚未
// TryLock」的缝隙窗口），此刻删除后新写经 connWriteLock 建新条目，不会
// 与旧写分裂成两把锁并发写坏帧（#87 的红线）；反之只要还有一个写协程
// 窗口开着，条目就留在表里，重注册后的新写与在途旧写继续用同一把锁。
type connWriteEntry struct {
	mu    sync.Mutex
	users int
}

// NewBroadcaster 创建并启动广播器（全默认配置）。
//
// 需要调单轮广播上界或通道深度时用 NewBroadcasterWithOptions。
func NewBroadcaster() *Broadcaster {
	return NewBroadcasterWithOptions(BroadcasterOptions{})
}

// BroadcasterOptions 是 NewBroadcasterWithOptions 的可选项（#371，形态对齐
// 同包 NewOutbox 的 OutboxOptions）。零值 = 全默认（与 NewBroadcaster 逐字节
// 等价），既有行为不变。
type BroadcasterOptions struct {
	// WaitTimeout 是单轮广播「等待所有写完成」的上界。零值或负值 = 缺省
	// defaultBroadcastWaitTimeout（writeTimeout+1s）。调短只影响「放弃等
	// 慢消费者」的等待时长（慢连接的在途写由串行写锁 + 连接层错误收敛），
	// 不改变任何投递语义。
	WaitTimeout time.Duration

	// BroadcastQueue 是 broadcast 通道的缓冲深度。零值或负值 = 无缓冲（=
	// 默认，与既有行为逐字节一致）：慢房间占住 run() 的一轮期间，其他房间
	// 的 Broadcast 调用阻塞到该轮结束。正数开启缓冲后，慢房间占住 run()
	// 时其他房间的 Broadcast 在缓冲耗尽前不再阻塞——但 **「返回即已投递」
	// 的会合保证随之消失**（帧可能还在缓冲里等 run() 消费），依赖该保证的
	// 调用方（如「Register 后立即 Broadcast 必达」的测试编排）不可开启。
	BroadcastQueue int

	// RegisterQueue 是 register/unregister 通道的共享缓冲深度（两条通道
	// 同深，保持注册/注销对称）。零值或负值 = 无缓冲（= 默认）：Register/
	// Unregister 返回即已入房/离房（经 run() 会合处理）。正数开启缓冲后
	// 同样失去「返回即生效」的会合保证。
	RegisterQueue int
}

// NewBroadcasterWithOptions 创建并启动广播器，可调单轮广播上界与通道深度
// （#371）。零值 options 与 NewBroadcaster 等价。
func NewBroadcasterWithOptions(opts BroadcasterOptions) *Broadcaster {
	waitTimeout := opts.WaitTimeout
	if waitTimeout <= 0 {
		waitTimeout = defaultBroadcastWaitTimeout
	}
	// 队列深度非正数一律无缓冲（= 默认）；负值与零值同义，不另设非法路径。
	broadcastQueue := opts.BroadcastQueue
	if broadcastQueue < 0 {
		broadcastQueue = 0
	}
	registerQueue := opts.RegisterQueue
	if registerQueue < 0 {
		registerQueue = 0
	}
	b := &Broadcaster{
		rooms:       make(map[string]map[Conn]bool),
		register:    make(chan *registration, registerQueue),
		unregister:  make(chan *registration, registerQueue),
		broadcast:   make(chan *broadcastMessage, broadcastQueue),
		stop:        make(chan struct{}),
		runDone:     make(chan struct{}),
		waitTimeout: waitTimeout,
		writeMu:     make(map[Conn]*connWriteEntry),
	}
	async.GoSafe(b.run)
	return b
}

func (b *Broadcaster) run() {
	defer close(b.runDone)
	for {
		select {
		case reg := <-b.register:
			b.handleRegister(reg)
		case reg := <-b.unregister:
			b.handleUnregister(reg)
		case msg := <-b.broadcast:
			b.handleBroadcast(msg)
		case <-b.stop:
			return
		}
	}
}

func (b *Broadcaster) handleRegister(reg *registration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// closed 复查必须在锁内完成（与 Close 的清理互斥）：Register 的快速
	// 路径检查通过后仍可能落到 Close 窗口里——若这里不再查，连接会在
	// Close 清理完成之后入房，从此既不被 Close 关闭、也不在房间表之外，
	// 变成永不关闭的泄漏连接。关闭后到达的注册一律拒绝。
	if b.closed.Load() {
		return
	}
	if _, ok := b.rooms[reg.room]; !ok {
		b.rooms[reg.room] = make(map[Conn]bool)
	}
	b.rooms[reg.room][reg.conn] = true
}

func (b *Broadcaster) handleUnregister(reg *registration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if conns, ok := b.rooms[reg.room]; ok {
		if _, ok := conns[reg.conn]; ok {
			delete(conns, reg.conn)
			if len(conns) == 0 {
				delete(b.rooms, reg.room)
			}
			// 同一 conn 可注册多个房间：仅当不再属于任何房间才关闭物理
			// 连接，避免单房间退出误杀其他房间的订阅
			if !b.connInAnyRoomLocked(reg.conn) {
				_ = reg.conn.Close()
			}
			// 回收写锁条目（#142）：此刻 conn 已不属任何房间；无在途写
			// （users==0）立即可删，有则留待写协程归还时收尾（同一判据）。
			if e, ok := b.writeMu[reg.conn]; ok {
				b.reclaimWriteLockLocked(reg.conn, e)
			}
		}
	}
}

// connInAnyRoomLocked 检查 conn 是否仍属于任一房间（调用方需持写锁）。
func (b *Broadcaster) connInAnyRoomLocked(conn Conn) bool {
	for _, conns := range b.rooms {
		if conns[conn] {
			return true
		}
	}
	return false
}

// writeTimeout 是单次 WebSocket 写操作的超时时间。
// 防止慢消费者阻塞整个广播器。
const writeTimeout = 5 * time.Second

// defaultBroadcastWaitTimeout 是单轮广播等待所有写完成的默认上界
// (正常写入远快于此值;仅慢消费者场景触顶)。
const defaultBroadcastWaitTimeout = writeTimeout + time.Second

func (b *Broadcaster) handleBroadcast(msg *broadcastMessage) {
	b.mu.RLock()
	// 关闭后到达的广播在锁内复查拒绝（Close 在等待 run 退出期间不会清
	// 房间，这段时间 run 仍可能从缓冲/竞争选到 broadcast；不复查会把帧
	// 写给已经/即将关闭的连接）。
	if b.closed.Load() {
		b.mu.RUnlock()
		return
	}
	conns, ok := b.rooms[msg.room]
	if !ok {
		b.mu.RUnlock()
		return
	}
	connections := make([]Conn, 0, len(conns))
	for conn := range conns {
		connections = append(connections, conn)
	}
	b.mu.RUnlock()

	// 使用 goroutine fan-out 写入，避免一个慢连接阻塞其他连接。
	// 失败的连接直接调用 handleUnregister 清理（mutex 保护，线程安全）。
	// 不能通过 unregister channel 发送：run() goroutine 正在 handleBroadcast 内执行，
	// 无法回到 select 分支消费 channel，会导致死锁。
	var wg sync.WaitGroup
	for _, conn := range connections {
		wg.Add(1)
		// async.GoSafe(带 recover):写 panic 时清理连接,同时满足"禁止裸
		// go func"的项目约定(2026-09-06 复审)
		async.GoSafe(func() {
			defer wg.Done()
			// 同 conn 写串行化（#87）：上一轮等待超时后仍在途的写与下一轮的
			// 新写并发进行 = websocket 帧交错损坏。TryLock 失败说明该连接上一
			// 轮的写仍未返回——只有 SetWriteDeadline 为 no-op 的违约实现才可能
			// 撑过整轮 waitTimeout(> writeTimeout)。跳过本轮写并留痕（连接保留
			// 在房间里：写恢复后下一轮照常投递；若物理连接已被对端/业务关闭，
			// 卡死的写会以错误返回并触发下方的注销清理）。
			// 条目使用窗口（#142）：取条目到归还之间条目不被回收——在途
			// 旧写与重注册后的新写必然落在同一把锁上。
			entry := b.connWriteLock(conn)
			defer b.releaseWriteLock(conn, entry)
			if !entry.mu.TryLock() {
				// 跳过也是丢帧（#326）：该连接本帧确定丢失（后续轮不补发）。
				// 累计计数供「某房间跳过 N 帧」的趋势/告警取数；日志补 conn
				// 稳定标识（指针地址），此前只有 room 无法归因到具体连接。
				b.skipped.Add(1)
				wsLog.Warn("broadcast write skipped: previous write still in flight",
					"room", msg.room, "conn", fmt.Sprintf("%p", conn))
				return
			}
			defer entry.mu.Unlock()
			// 设置写超时，防止慢消费者阻塞(Conn 契约要求实现且必须生效;
			// 若实现为 no-op,上方 TryLock 串行化兜底,不会并发写坏帧)
			_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			// 写实现 panic 就地转错误（审计 P3-2 收口）：Conn 是外部实现，
			// WriteMessage panic 若裸抛会被 async.GoSafe recover——进程存活
			// 但 conn 留在房间（每轮广播再 panic）、丢帧零计数不注销。转成
			// 错误后走与写失败同一出口：计数 + Warn + 注销，坏连接被摘除。
			err := func() (err error) {
				defer func() {
					if r := recover(); r != nil {
						err = fmt.Errorf("write panicked: %v", r)
					}
				}()
				return conn.WriteMessage(TextMessage, msg.message)
			}()
			if err != nil {
				// 写失败可观测（#326）：写失败即丢帧 + 注销，此前零日志零
				// 计数——这是最高频的丢帧来源（对端断开/TCP 背压超时），却
				// 无法与「客户端自己断了」区分、算不出写失败率。与 Outbox
				// 的 Dropped 同一纪律：非零可告警。
				b.writeFailures.Add(1)
				wsLog.Warn("broadcast write failed; conn unregistered",
					"room", msg.room, "conn", fmt.Sprintf("%p", conn), logx.ErrKey, err)
				b.handleUnregister(&registration{room: msg.room, conn: conn})
			}
		})
	}

	// 等待兜底(2026-09-06 复审修复):原实现 wg.Wait() 无上界 — 任一连接
	// 写慢(最长 writeTimeout)期间 run() 循环被占住,Register/Unregister/
	// Broadcast 三个无缓冲 channel 全部阻塞;若 Conn 的 SetWriteDeadline
	// 是 no-op,WriteMessage 永久阻塞 → 广播器整体死锁。
	// 现在最多等 waitTimeout,超时放弃等待继续服务(慢连接的在途写由连接层
	// 错误自行收敛;SetWriteDeadline no-op 的实现会滞留一个 goroutine,属
	// Conn 实现方违约,见接口注释)。#87 串行化保证：超时放弃后，下一轮对
	// 仍在途写的连接不会再启动新写（TryLock 跳过），不会并发写同一 Conn。
	done := make(chan struct{})
	// async.GoSafe:满足"禁止裸 go func"的项目约定(2026-09-15 治理轮)
	async.GoSafe(func() {
		wg.Wait()
		close(done)
	})
	// waitTimeout 计时用可停 timer（#169）：提前完成（done 先到）时 defer
	// Stop 归还 timer，不再遗留一个挂到 waitTimeout 的未停 timer——广播高频
	// 的房间里这是每轮一次的 timer 堆积面。
	timer := time.NewTimer(b.waitTimeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		// 等待放弃同样可观测（#326）：本轮慢消费者的帧未确认写出。超时
		// 轮次是背压趋势的取数口径——与逐条日志互补（高频房间的 Warn 可
		// 被刷屏/限流吞，计数器不会）。
		b.timeoutRounds.Add(1)
		wsLog.Warn("broadcast wait timeout; slow consumers dropped for this round",
			"room", msg.room, "conns", len(connections), "timeout", b.waitTimeout)
	}
}

// connWriteLock 返回（或首次创建）conn 的串行写锁条目（#87），并登记一个
// 使用窗口（users++）：调用方用完必须 releaseWriteLock 归还，窗口内条目
// 不会被回收（#142）。
func (b *Broadcaster) connWriteLock(conn Conn) *connWriteEntry {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.writeMu[conn]
	if !ok {
		e = &connWriteEntry{}
		b.writeMu[conn] = e
	}
	e.users++
	return e
}

// releaseWriteLock 归还 connWriteLock 登记的使用窗口，并在安全时回收条目（#142）。
func (b *Broadcaster) releaseWriteLock(conn Conn, e *connWriteEntry) {
	b.mu.Lock()
	defer b.mu.Unlock()
	e.users--
	b.reclaimWriteLockLocked(conn, e)
}

// reclaimWriteLockLocked 在「无使用窗口 且 conn 不属于任何房间」时回收
// 条目（#142）。调用方需持 b.mu 写锁；条目已被新写替换时不动（恒等校验）。
func (b *Broadcaster) reclaimWriteLockLocked(conn Conn, e *connWriteEntry) {
	if e.users > 0 || b.connInAnyRoomLocked(conn) {
		return
	}
	if cur, ok := b.writeMu[conn]; ok && cur == e {
		delete(b.writeMu, conn)
	}
}

// Register 将连接加入指定房间。
func (b *Broadcaster) Register(room string, conn Conn) {
	if b.closed.Load() {
		return
	}
	select {
	case b.register <- &registration{room: room, conn: conn}:
	case <-b.stop:
	}
}

// Unregister 将连接从指定房间移除。
// 同一连接可注册多个房间；物理连接仅在最后一个房间移除时关闭。
func (b *Broadcaster) Unregister(room string, conn Conn) {
	if b.closed.Load() {
		return
	}
	select {
	case b.unregister <- &registration{room: room, conn: conn}:
	case <-b.stop:
	}
}

// Broadcast 向指定房间广播原始字节消息。
//
// ⚠️ **message 会被拷贝一份**（#78，与 Outbox.Send 同口径）。投递进 channel
// 之后、WriteMessage 真正执行之前有一段异步窗口；调用方若复用 buffer
// （buf = buf[:0] 再填、循环里 marshal 进同一块内存——高性能广播路径的
// 标准写法），在途消息会被改写成另一帧的内容：客户端收到串包/坏 JSON，
// 服务端无任何报错。一次拷贝换「广播出去的字节确定是 Broadcast 返回那一刻
// 的字节」。BroadcastEvent 每次 marshal 出新切片，天然安全。
func (b *Broadcaster) Broadcast(room string, message []byte) {
	if b.closed.Load() {
		return
	}
	message = cloneBytes(message)
	select {
	case b.broadcast <- &broadcastMessage{room: room, message: message}:
	case <-b.stop:
	}
}

// BroadcastEvent 向指定房间广播事件（自动序列化为 JSON 并添加时间戳）。
func (b *Broadcaster) BroadcastEvent(room string, event Event) {
	if b.closed.Load() {
		return
	}
	event.Timestamp = time.Now()
	data, err := json.Marshal(event)
	if err != nil {
		// 2026-09-06 复审:原实现静默吞掉 marshal 错误(违反"所有 error
		// 必须处理"),至少要留日志
		wsLog.Warn("BroadcastEvent marshal failed; event dropped",
			"room", room, "event_type", event.Type, logx.ErrKey, err)
		return
	}
	b.Broadcast(room, data)
}

// GetRoomCount 返回指定房间的连接数。
func (b *Broadcaster) GetRoomCount(room string) int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if conns, ok := b.rooms[room]; ok {
		return len(conns)
	}
	return 0
}

// GetTotalConnections 返回所有房间的总连接数。
func (b *Broadcaster) GetTotalConnections() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	total := 0
	for _, conns := range b.rooms {
		total += len(conns)
	}
	return total
}

// GetRooms 返回所有活跃房间名。
func (b *Broadcaster) GetRooms() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	rooms := make([]string, 0, len(b.rooms))
	for room := range b.rooms {
		rooms = append(rooms, room)
	}
	return rooms
}

// BroadcasterStats 是 Broadcaster 丢帧可观测性的计数快照（#326）。
//
// 与同包 Outbox 的 Dropped/Rejected/Written 同一纪律：丢帧事件必须有累计
// 口径、非零可告警。广播没有「Send(true) − Written ≡ Dropped」的单队列
// 闭合语义，故不求恒等式，只求三类丢帧事件各自可从 metrics/log 取数：
//
//   - WriteFailures 非零 ⇒ 有连接写失败被注销（对端断开/TCP 背压超时）——
//     写失败率是「服务端踢人」与「客户端自己断开」的区分依据，也是对端
//     异常/网络劣化的早期信号；
//   - Skipped 非零 ⇒ 有连接上一轮写仍在途、本帧确定丢失（慢消费者）；
//   - TimeoutRounds 非零 ⇒ 有房间单轮广播等待超时、整轮放弃等待。
//
// 三者均为进程生命周期累计值（只增不减、无重置）。逐条 Warn 日志是采样
// 性的（高频房间会刷屏或被限流吞），趋势与告警以计数器为准。
type BroadcasterStats struct {
	// WriteFailures 是广播写失败（该帧丢失、连接被注销清理）的累计次数。
	WriteFailures int64
	// Skipped 是串行写锁 TryLock 跳过（上一轮写仍在途，该连接该帧确定
	// 丢失）的累计次数。跳过≠踢出：连接保留在房间里，写恢复后下一轮
	// 照常投递。
	Skipped int64
	// TimeoutRounds 是单轮广播等待所有写完成超时、放弃等待的累计轮次。
	// 每次触顶计 1，无论该轮涉及多少连接（连接维度看 Skipped 与日志的
	// conns 字段）。
	TimeoutRounds int64
}

// Stats 返回丢帧可观测性计数快照（#326）。
//
// 纯增量读取接口（零 breaking）：三个计数各自原子读取、逐字段精确；合成
// 的快照非同一瞬间的事务性一致（读期间计数可并发递增）——监控取数场景
// 下逐字段的最终一致已足够。
func (b *Broadcaster) Stats() BroadcasterStats {
	return BroadcasterStats{
		WriteFailures: b.writeFailures.Load(),
		Skipped:       b.skipped.Load(),
		TimeoutRounds: b.timeoutRounds.Load(),
	}
}

// Close 关闭广播器，断开所有连接。
//
// 签名即仓规「Close(ctx) error」单入口（2026-11-28 治理波 B1 契约燃尽）：
// 防重入守卫为 closed 的 CompareAndSwap（首次调用置位，重复调用立即返回）。
//
// 关闭顺序：置 closed（拒绝新注册/广播）→ 关 stop → **等 run 退出** →
// 加锁清理房间与写锁条目并关闭全部连接。等待 run 退出让「清理完成之后
// 不可能再有 handleRegister/handleBroadcast 触碰 rooms」成为结构保证——
// 原实现先清理再看，并发 Register 可能落在清理之后入房且永不关闭。
// ctx 界住等待 run 退出的上界；到期后仍执行清理（closed 复查会挡住迟到
// 的注册/广播），并返回包装后的 ctx.Err()。nil ctx 按 Background 处理；
// 正常关闭错误为 nil。
func (b *Broadcaster) Close(ctx context.Context) error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(b.stop)
	ctx = contextx.OrBackground(ctx)
	var waitErr error
	select {
	case <-b.runDone:
	case <-ctx.Done():
		waitErr = ctx.Err()
	}
	b.mu.Lock()
	for room, conns := range b.rooms {
		for conn := range conns {
			_ = conn.Close()
		}
		delete(b.rooms, room)
	}
	// 一并丢弃写锁条目（#142）：广播器关闭后不再有新写，残留条目只会
	// 钉住 Conn；在途写的 releaseWriteLock 对已移除条目幂等（恒等校验）。
	clear(b.writeMu)
	b.mu.Unlock()
	if waitErr != nil {
		return fmt.Errorf("wsutil.Broadcaster: close timed out waiting run loop exit: %w", waitErr)
	}
	return nil
}
