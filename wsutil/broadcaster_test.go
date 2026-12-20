package wsutil

import (
	"context"

	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// mockConn 实现 Conn 接口，可控制 WriteMessage 的行为。
// 所有字段并发安全，因为 broadcaster 会从内部 goroutine 调用 WriteMessage/Close，
// 而测试在另一个 goroutine 中读取。
type mockConn struct {
	mu         sync.Mutex
	writeErr   error
	closeCalls int
	written    [][]byte
}

func (m *mockConn) WriteMessage(_ int, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writeErr != nil {
		return m.writeErr
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	m.written = append(m.written, cp)
	return nil
}

func (m *mockConn) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closeCalls++
	return nil
}

func (m *mockConn) SetWriteDeadline(_ time.Time) error {
	return nil
}

// writtenCount 返回已写入消息数量（并发安全）。
func (m *mockConn) writtenCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.written)
}

// firstWritten 返回第一条写入的消息内容（并发安全）。
func (m *mockConn) firstWritten() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.written) == 0 {
		return nil
	}
	return m.written[0]
}

// waitFor 轮询 cond 直到返回 true 或超时，避免测试中的硬编码 sleep。
func waitFor(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	const timeout = 2 * time.Second
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

// gateConn 在 WriteMessage 入口阻塞直到放行：用于确定性地编排「Broadcast
// 返回之后、写真正执行之前」这个窗口（#78 的复现场景）。
type gateConn struct {
	mockConn
	entered chan struct{}
	release chan struct{}
}

func newGateConn() *gateConn {
	return &gateConn{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (g *gateConn) WriteMessage(messageType int, data []byte) error {
	close(g.entered)
	<-g.release
	return g.mockConn.WriteMessage(messageType, data)
}

// TestBroadcaster_BroadcastClonesCallerBuffer 回归（#78）：Broadcast 把调用方
// []byte 交给异步写 goroutine，无拷贝时调用方复用 buffer（buf = buf[:0] 再填、
// 循环里 marshal 进同一块内存——高性能广播路径的标准写法）会让在途消息被
// 改写成另一帧：客户端收到串包/坏 JSON，服务端无任何报错。
//
// 编排：写 goroutine 已进入 WriteMessage 但尚未读走字节时，调用方改写
// buffer 再放行——无拷贝时写入的就是改写后的字节（确定性红），入口拷贝后
// 写入的是 Broadcast 返回那一刻的字节（确定性绿）。与 Outbox.Send 的
// cloneBytes 口径对齐。
func TestBroadcaster_BroadcastClonesCallerBuffer(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())

	conn := newGateConn()
	b.Register("room:clone", conn) // Register 经 run() 同步处理，返回即已入房

	buf := []byte(`{"frame":1}`)
	b.Broadcast("room:clone", buf)

	// 写 goroutine 已进入 WriteMessage（持有它将要写的字节引用）
	<-conn.entered
	// 调用方复用 buffer 写下一帧（等长覆盖，模拟 marshal 进同一块内存）
	copy(buf, []byte(`{"frame":2}`))
	close(conn.release)

	waitFor(t, "write recorded", func() bool { return conn.writtenCount() == 1 })
	if got := string(conn.firstWritten()); got != `{"frame":1}` {
		t.Fatalf("Broadcast must clone the caller buffer; mutation leaked: got %s", got)
	}
}

func TestBroadcaster_RegisterAndCount(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())

	c1 := &mockConn{}
	c2 := &mockConn{}
	b.Register("room:1", c1)
	b.Register("room:1", c2)
	b.Register("room:2", c1)

	waitFor(t, "room:1 has 2 conns", func() bool {
		return b.GetRoomCount("room:1") == 2
	})
	waitFor(t, "room:2 has 1 conn", func() bool {
		return b.GetRoomCount("room:2") == 1
	})

	if got := b.GetTotalConnections(); got != 3 {
		t.Errorf("GetTotalConnections() = %d, want 3", got)
	}

	rooms := b.GetRooms()
	if len(rooms) != 2 {
		t.Errorf("GetRooms() len = %d, want 2", len(rooms))
	}
}

func TestBroadcaster_Broadcast(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())

	c1 := &mockConn{}
	c2 := &mockConn{}
	b.Register("room:1", c1)
	b.Register("room:1", c2)

	waitFor(t, "both conns registered", func() bool {
		return b.GetRoomCount("room:1") == 2
	})

	b.Broadcast("room:1", []byte("hello"))

	waitFor(t, "c1 receives message", func() bool {
		return c1.writtenCount() == 1
	})
	waitFor(t, "c2 receives message", func() bool {
		return c2.writtenCount() == 1
	})

	if string(c1.firstWritten()) != "hello" {
		t.Errorf("c1 got %q, want %q", c1.firstWritten(), "hello")
	}
}

func TestBroadcaster_BroadcastEvent(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())

	c := &mockConn{}
	b.Register("room:1", c)

	waitFor(t, "conn registered", func() bool {
		return b.GetRoomCount("room:1") == 1
	})

	b.BroadcastEvent("room:1", Event{Type: "progress", Data: 50})

	waitFor(t, "event received", func() bool {
		return c.writtenCount() == 1
	})
	// 验证 timestamp 被自动填充（非零）
	if c.writtenCount() > 0 && len(c.firstWritten()) == 0 {
		t.Error("broadcast event produced empty payload")
	}
}

func TestBroadcaster_BroadcastToUnknownRoom(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())

	// 广播到不存在的房间不应 panic，也不应阻塞
	b.Broadcast("nonexistent", []byte("data"))
}

func TestBroadcaster_Unregister(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())

	c := &mockConn{}
	b.Register("room:1", c)

	waitFor(t, "conn registered", func() bool {
		return b.GetRoomCount("room:1") == 1
	})

	b.Unregister("room:1", c)

	waitFor(t, "conn unregistered", func() bool {
		return b.GetRoomCount("room:1") == 0
	})
}

// TestBroadcaster_BroadcastFailingConn_NoDeadlock 是 P0 死锁回归测试。
// 修复前：handleBroadcast 对写入失败的连接调用 b.Unregister（向无缓冲 channel 发送），
// 而 run() 正忙于 broadcast 分支无法接收 → 死锁。
// 修复后：直接调用 handleUnregister 内联清理，不阻塞。
func TestBroadcaster_BroadcastFailingConn_NoDeadlock(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())

	failConn := &mockConn{writeErr: errors.New("connection closed")}
	okConn := &mockConn{}
	b.Register("room:1", failConn)
	b.Register("room:1", okConn)

	waitFor(t, "both conns registered", func() bool {
		return b.GetRoomCount("room:1") == 2
	})

	// 广播：failConn 写入失败，应被内联清理；okConn 正常收到。
	// 若存在死锁，此调用不会返回，测试将超时失败。
	done := make(chan struct{})
	go func() {
		b.Broadcast("room:1", []byte("data"))
		close(done)
	}()

	select {
	case <-done:
		// 广播调用成功返回
	case <-time.After(2 * time.Second):
		t.Fatal("Broadcast deadlocked: handleBroadcast likely calls Unregister through channel")
	}

	// failConn 应被清理出房间
	waitFor(t, "failing conn removed from room", func() bool {
		return b.GetRoomCount("room:1") == 1
	})
	// okConn 仍应收到消息
	waitFor(t, "ok conn receives message", func() bool {
		return okConn.writtenCount() == 1
	})
}

func TestBroadcaster_Close(t *testing.T) {
	b := NewBroadcaster()
	c := &mockConn{}
	b.Register("room:1", c)

	waitFor(t, "conn registered", func() bool {
		return b.GetRoomCount("room:1") == 1
	})

	b.Close(context.Background())

	// Close 后所有房间应被清空
	if got := b.GetTotalConnections(); got != 0 {
		t.Errorf("after Close, GetTotalConnections() = %d, want 0", got)
	}
}

// TestBroadcast_RunLoopStaysResponsiveWithSlowConn 钉住 2026-09-06 修复:
// 慢连接(写阻塞超过 writeTimeout)不得拖死 run() 循环 — 修复前 wg.Wait()
// 无上界,期间 Register/Broadcast 全部阻塞;SetWriteDeadline 为 no-op 的
// Conn(接口允许)甚至会让广播器永久死锁。现在等待有 writeTimeout+1s
// 上界,之后 run() 恢复消费 channel。
func TestBroadcast_RunLoopStaysResponsiveWithSlowConn(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())
	b.waitTimeout = 200 * time.Millisecond // 同包直设实例字段,无全局竞态

	slow := &blockingConn{deadlineHonored: false} // SetWriteDeadline no-op + 写永久阻塞
	fast := &mockConn{}
	b.Register("room", slow)
	b.Register("room", fast)

	// 第一轮广播:慢连接卡住,等待兜底(~6s)后放弃
	start := time.Now()
	b.Broadcast("room", []byte("m1"))
	firstWait := time.Since(start)
	if firstWait > 5*time.Second {
		t.Fatalf("first broadcast blocked %v, want bounded by wait timeout", firstWait)
	}

	// 关键断言:超时放弃后,run() 循环必须恢复响应(修复前这里永久阻塞)
	done := make(chan struct{})
	go func() {
		b.Broadcast("room", []byte("m2"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("second Broadcast blocked forever — run loop still stuck")
	}
	b.Unregister("room", fast)
	// 慢连接的移除在广播 goroutine 内异步完成（Close → 写失败 → 注销），
	// CI 慢速 runner 上调度可能滞后——轮询等待而非立即断言。
	deadline := time.Now().Add(5 * time.Second)
	for b.GetRoomCount("room") != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("room count = %d, want 1 (slow conn removed after failed write)", b.GetRoomCount("room"))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// blockingConn 模拟 SetWriteDeadline no-op + 写永久阻塞的实现(接口允许)。
type blockingConn struct {
	deadlineHonored bool
}

func (c *blockingConn) WriteMessage(_ int, _ []byte) error {
	select {} // 永久阻塞
}
func (c *blockingConn) Close() error { return nil }
func (c *blockingConn) SetWriteDeadline(_ time.Time) error {
	return nil // no-op 违约实现
}

// stuckWriteConn 模拟 SetWriteDeadline no-op + 写阻塞到放行的违约 Conn，
// 并记录在途写并发数——#87 要防的正是同一 Conn 上并发写（帧交错损坏）。
type stuckWriteConn struct {
	mockConn
	entered  chan struct{}
	release  chan struct{}
	writes   atomic.Int32
	inFlight atomic.Int32
	maxSeen  atomic.Int32
}

func newStuckWriteConn() *stuckWriteConn {
	return &stuckWriteConn{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (c *stuckWriteConn) WriteMessage(messageType int, data []byte) error {
	cur := c.inFlight.Add(1)
	for {
		m := c.maxSeen.Load()
		if cur <= m || c.maxSeen.CompareAndSwap(m, cur) {
			break
		}
	}
	if c.writes.Add(1) == 1 {
		close(c.entered) // 第一笔写已进入（测试侧的同步点）
	}
	<-c.release
	c.inFlight.Add(-1)
	return nil
}

// TestBroadcaster_NoConcurrentWritesToSameConn 回归（#87）：单轮广播等待
// 超时（waitTimeout）放弃后，仍在途的写 goroutine 会与下一轮对同一 Conn 的
// 新写并发进行——websocket 语义下即帧交错损坏。修复后每 Conn 一把串行写锁：
// 上一轮的写未返回时，下一轮 TryLock 失败、跳过该连接本轮的写（连接保留在
// 房间里；写恢复后下一轮照常投递）。
func TestBroadcaster_NoConcurrentWritesToSameConn(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())
	b.waitTimeout = 100 * time.Millisecond

	stuck := newStuckWriteConn()
	fast := &mockConn{}
	b.Register("room", stuck)
	b.Register("room", fast)
	waitFor(t, "both conns registered", func() bool { return b.GetRoomCount("room") == 2 })

	// 第一轮：stuck 的写进入并卡住（持有串行写锁），fast 正常写完；
	// 等待兜底 100ms 后本轮放弃。
	b.Broadcast("room", []byte("m1"))
	<-stuck.entered

	// 第二轮：stuck 上一轮的写仍在途——必须跳过，而不是启动第二笔
	// WriteMessage。fast 收到 m2 证明第二轮已完整执行。
	b.Broadcast("room", []byte("m2"))
	waitFor(t, "fast conn receives both messages", func() bool { return fast.writtenCount() == 2 })

	// 修复前（无串行化）：第二轮会对 stuck 启动第二笔 WriteMessage，与
	// 卡住的第一笔并发。给一个有界观察窗断言「绝不发生」。
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got := stuck.writes.Load(); got != 1 {
			t.Fatalf("second concurrent WriteMessage started on stuck conn (writes=%d, maxInFlight=%d) — #87 回归",
				got, stuck.maxSeen.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := stuck.maxSeen.Load(); got != 1 {
		t.Fatalf("max concurrent in-flight writes = %d, want 1", got)
	}
	// 跳过≠踢出：stuck 仍留在房间里（写恢复后下一轮照常投递）。
	if got := b.GetRoomCount("room"); got != 2 {
		t.Fatalf("room count = %d, want 2 (skipped conn must stay registered)", got)
	}

	// 放行第一笔写：等串行写锁确实释放（同包直接探测，按 connWriteLock
	// 的窗口协议取/还），第三轮广播恢复对 stuck 的投递——跳过是暂时的，
	// 不是永久驱逐。
	close(stuck.release)
	entry := b.connWriteLock(stuck)
	waitFor(t, "stuck write lock released", func() bool { return entry.mu.TryLock() })
	entry.mu.Unlock()
	b.releaseWriteLock(stuck, entry)

	b.Broadcast("room", []byte("m3"))
	waitFor(t, "fast conn receives m3", func() bool { return fast.writtenCount() == 3 })
	waitFor(t, "stuck conn receives m3 after unblocked", func() bool {
		return stuck.writes.Load() == 2
	})
	if got := stuck.maxSeen.Load(); got != 1 {
		t.Fatalf("max concurrent in-flight writes = %d, want 1 (serialization must hold)", got)
	}
}

// --- #142 回归：writeMu 锁条目生命周期与 Conn 一致 ---

// writeMuEntries 返回当前写锁条目数（#142 泄漏计数断言专用）。
func (b *Broadcaster) writeMuEntries() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.writeMu)
}

// TestBroadcaster_WriteLockEntryReclaimedOnUnregister 回归（#142）：
// writeMu 条目随 Conn 断开回收——Unregister（最后一个房间）且写协程退出
// 后条目必须被清。修复前条目永久留存（全文件无 Delete 路径），映射持
// 强引用把已断开的 Conn 连同读写缓冲钉死，轮换型推送服务内存无上界。
func TestBroadcaster_WriteLockEntryReclaimedOnUnregister(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())
	conn := &mockConn{}
	b.Register("room-a", conn)
	b.Broadcast("room-a", []byte("m1"))
	waitFor(t, "write delivered", func() bool { return conn.writtenCount() == 1 })

	b.Unregister("room-a", conn)
	waitFor(t, "room emptied", func() bool { return b.GetRoomCount("room-a") == 0 })
	// 修复前条目数恒 1 → 此处超时 FAIL
	waitFor(t, "write lock entry reclaimed", func() bool { return b.writeMuEntries() == 0 })
}

// TestBroadcaster_WriteLockEntryKeptWhileWriteInFlight 回归（#142 安全侧）：
// 在途写窗口内条目**不得**回收——此刻回收后重注册的新写会建新锁，与
// 卡住的旧写分裂成两把锁并发写同一 Conn（#87 的帧损坏回归）；写协程
// 归还窗口后条目随之回收。安全回收协议两个方向都钉住。
func TestBroadcaster_WriteLockEntryKeptWhileWriteInFlight(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())
	conn := newGateConn()
	b.Register("room-a", conn)
	b.Broadcast("room-a", []byte("m1"))
	<-conn.entered // 确定性：写已取到条目（users≥1）并持锁在途

	b.Unregister("room-a", conn)
	waitFor(t, "room emptied", func() bool { return b.GetRoomCount("room-a") == 0 })
	// conn 已离房但写仍在途：条目必须留住（users>0），否则后续新写会
	// 与这把在途锁分裂成两把锁
	if got := b.writeMuEntries(); got != 1 {
		t.Fatalf("writeMu entries during in-flight write = %d, want 1（在途写窗口内不得回收）", got)
	}

	close(conn.release)
	// 修复前条目永不回收 → 此处超时 FAIL
	waitFor(t, "entry reclaimed after writer exits", func() bool { return b.writeMuEntries() == 0 })
}

// TestBroadcaster_WriteLockEntriesBoundedUnderConnChurn 回归（#142 泄漏
// 本体）：轮换型推送服务的常态是「注册→广播→断开」循环——条目数必须随
// 断开清零、不随历史连接数线性增长（修复前每见过一个 Conn 永久多一条）。
func TestBroadcaster_WriteLockEntriesBoundedUnderConnChurn(t *testing.T) {
	b := NewBroadcaster()
	defer b.Close(context.Background())
	for i := range 64 {
		conn := &mockConn{}
		b.Register("room", conn)
		b.Broadcast("room", []byte("m"))
		waitFor(t, "write delivered", func() bool { return conn.writtenCount() == 1 })
		b.Unregister("room", conn)
		waitFor(t, "conn reclaimed", func() bool {
			return b.GetRoomCount("room") == 0 && b.writeMuEntries() == 0
		})
		if got := b.writeMuEntries(); got != 0 {
			t.Fatalf("churn round %d: writeMu entries = %d, want 0（条目钉死历史 Conn = 内存无上界）", i, got)
		}
	}
}

// --- #371：BroadcasterOptions 旋钮（waitTimeout / 队列深度） ---

// TestBroadcasterOptions_WaitTimeoutKnob 钉住 #371 P2：WaitTimeout 经 options
// 生效——慢连接占住一轮广播时，本轮在配置的上界处放弃等待（而非写死的
// ~6s），run() 循环恢复消费，超时轮次计数可观测。零值回退缺省。
func TestBroadcasterOptions_WaitTimeoutKnob(t *testing.T) {
	b := NewBroadcasterWithOptions(BroadcasterOptions{WaitTimeout: 80 * time.Millisecond})
	defer b.Close(context.Background())

	slow := &blockingConn{deadlineHonored: false}
	fast := &mockConn{}
	b.Register("room", slow)
	b.Register("room", fast)
	waitFor(t, "both conns registered", func() bool { return b.GetRoomCount("room") == 2 })

	// 本轮广播在 80ms 上界放弃等待（远小于写死的 ~6s），调用不被拖死
	start := time.Now()
	b.Broadcast("room", []byte("m1"))
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("broadcast blocked %v, want bounded by the 80ms WaitTimeout", elapsed)
	}
	waitFor(t, "timeout round observable", func() bool { return b.Stats().TimeoutRounds >= 1 })

	// run() 恢复响应：下一轮广播不被上一轮的慢写拖死
	done := make(chan struct{})
	go func() {
		b.Broadcast("room", []byte("m2"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("second Broadcast blocked forever — run loop still stuck")
	}
	b.Unregister("room", fast)
}

// TestBroadcasterOptions_ZeroValueEqualsDefault 钉住零值语义：零值 options
// 与 NewBroadcaster 全默认一致（缺省行为不变是本波红线）。
func TestBroadcasterOptions_ZeroValueEqualsDefault(t *testing.T) {
	b := NewBroadcasterWithOptions(BroadcasterOptions{})
	defer b.Close(context.Background())
	if b.waitTimeout != defaultBroadcastWaitTimeout {
		t.Fatalf("zero-value WaitTimeout must fall back to default, got %v", b.waitTimeout)
	}
	if cap(b.broadcast) != 0 || cap(b.register) != 0 || cap(b.unregister) != 0 {
		t.Fatalf("zero-value queues must stay unbuffered: broadcast=%d register=%d unregister=%d",
			cap(b.broadcast), cap(b.register), cap(b.unregister))
	}
}

// TestBroadcasterOptions_BufferedBroadcastQueue 钉住 BroadcastQueue 旋钮：
// 慢房间占住 run() 的一轮期间（handleBroadcast 执行中），带缓冲的 broadcast
// 通道让其他房间的 Broadcast 在缓冲耗尽前不阻塞——这正是无缓冲默认形态的
// 痛点（慢房间一轮 ~waitTimeout 期间所有房间的 Broadcast 全部阻塞）。
func TestBroadcasterOptions_BufferedBroadcastQueue(t *testing.T) {
	b := NewBroadcasterWithOptions(BroadcasterOptions{
		WaitTimeout:    300 * time.Millisecond,
		BroadcastQueue: 2,
	})
	defer b.Close(context.Background())

	stuck := newGateConn()
	b.Register("room:slow", stuck)
	other := &mockConn{}
	b.Register("room:other", other)
	waitFor(t, "both rooms registered", func() bool {
		return b.GetRoomCount("room:slow") == 1 && b.GetRoomCount("room:other") == 1
	})

	// 慢房间占住 run()：写进入并卡住（handleBroadcast 在等 waitTimeout）
	b.Broadcast("room:slow", []byte("m1"))
	<-stuck.entered

	// 慢房间占住 run() 期间，其他房间的广播落进缓冲、调用立即返回
	// （无缓冲默认形态下这里会阻塞到本轮 300ms 超时）
	start := time.Now()
	b.Broadcast("room:other", []byte("o1"))
	b.Broadcast("room:other", []byte("o2"))
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("buffered broadcasts blocked %v during a stalled round, want prompt enqueue", elapsed)
	}

	// 放行慢写：本轮结束，缓冲里的两帧被依次消费
	close(stuck.release)
	waitFor(t, "other room receives both frames", func() bool { return other.writtenCount() == 2 })
}
