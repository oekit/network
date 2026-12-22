package wsutil

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

// TestBroadcaster_ClosedRejectsLateRegisterAndBroadcast 白盒回归：关闭后
// 到达 handleRegister/handleBroadcast 必须在锁内复查 closed 并拒绝——
// 前者不得再入房（旧实现会在 Close 清理之后把连接加回房间，从此不被
// Close 关闭、永久泄漏），后者不得再写连接。
func TestBroadcaster_ClosedRejectsLateRegisterAndBroadcast(t *testing.T) {
	conn := &mockConn{}
	b := &Broadcaster{
		rooms:       make(map[string]map[Conn]bool),
		waitTimeout: time.Second,
	}
	b.closed.Store(true)

	b.handleRegister(&registration{room: "late", conn: conn})
	if got := b.GetTotalConnections(); got != 0 {
		t.Fatalf("late Register after Close added %d conn(s), want 0", got)
	}
	if len(b.GetRooms()) != 0 {
		t.Fatalf("late Register after Close created rooms: %v", b.GetRooms())
	}

	// 手工放一条房间记录，证明 handleBroadcast 的 closed 复查本身生效
	// （不依赖房间为空这一副作用）。
	b.mu.Lock()
	b.rooms["late"] = map[Conn]bool{conn: true}
	b.mu.Unlock()
	b.handleBroadcast(&broadcastMessage{room: "late", message: []byte("late")})
	if got := conn.writtenCount(); got != 0 {
		t.Fatalf("late Broadcast after Close wrote %d frame(s), want 0", got)
	}
}

// TestBroadcaster_CloseWaitsForRunExit 回归：Close 必须先等 run 退出再清理
// （关闭时在途的 handleBroadcast 仍占着 run）。修复前 Close 不等 run，直接
// 清理并返回；等待窗口正是并发 Register 被迟到处理并重新入房的来源。
func TestBroadcaster_CloseWaitsForRunExit(t *testing.T) {
	b := NewBroadcaster()
	b.waitTimeout = 2 * time.Second
	conn := newGateConn()
	b.Register("room", conn)
	waitFor(t, "conn registered", func() bool { return b.GetRoomCount("room") == 1 })

	b.Broadcast("room", []byte("m1"))
	<-conn.entered // run 阻塞在 handleBroadcast 的写等待中

	closeResult := make(chan error, 1)
	go func() { closeResult <- b.Close(context.Background()) }()

	select {
	case err := <-closeResult:
		t.Fatalf("Close returned (%v) before run exited", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(conn.release)
	select {
	case err := <-closeResult:
		if err != nil {
			t.Fatalf("Close err: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return after run exited")
	}
	if got := b.GetTotalConnections(); got != 0 {
		t.Fatalf("GetTotalConnections after Close = %d, want 0", got)
	}
	if got := mockConnCloseCount(&conn.mockConn); got < 1 {
		t.Fatalf("conn close calls = %d, want >= 1", got)
	}
}

// TestBroadcaster_CloseBoundedByContext 回归：Close 等待 run 退出受 ctx 有界；
// 到期仍要完成清理（房间清空、连接关闭）并回传 ctx 错误，且不把 run 永久
// 钉在 Close 调用栈上。
func TestBroadcaster_CloseBoundedByContext(t *testing.T) {
	b := NewBroadcaster()
	b.waitTimeout = 5 * time.Second
	conn := newGateConn()
	b.Register("room", conn)
	waitFor(t, "conn registered", func() bool { return b.GetRoomCount("room") == 1 })

	b.Broadcast("room", []byte("m1"))
	<-conn.entered // run 仍阻塞在广播写等待

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := b.Close(ctx)
	elapsed := time.Since(start)

	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close err = %v, want wrap of context.DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Close blocked %v despite 80ms ctx", elapsed)
	}
	if got := b.GetTotalConnections(); got != 0 {
		t.Fatalf("GetTotalConnections after bounded Close = %d, want 0", got)
	}
	if got := mockConnCloseCount(&conn.mockConn); got < 1 {
		t.Fatalf("conn close calls = %d, want >= 1", got)
	}

	close(conn.release) // 放行在途写，run 随后退出，不泄漏 goroutine
}

// TestBroadcaster_ConcurrentRegisterCloseNoLeak -race 压力回归：并发
// Register 与 Close 交错。断言 Close 后连接数为 0，且任何曾成功入房的
// 连接最终都被关闭（修复前迟到 Register 会在 Close 清理后入房，计数残留
// 且连接永不关闭）。
func TestBroadcaster_ConcurrentRegisterCloseNoLeak(t *testing.T) {
	const rounds = 80
	const racers = 16
	for round := 0; round < rounds; round++ {
		var opts BroadcasterOptions
		if round%2 == 0 {
			opts.RegisterQueue = racers // 缓冲队列放大 Register 落在 Close 窗口的概率
		}
		b := NewBroadcasterWithOptions(opts)

		// 关闭前已确定成功注册的连接：Close 后必须全部被关闭。
		pre := make([]*mockConn, 8)
		for i := range pre {
			pre[i] = &mockConn{}
			b.Register("pre", pre[i])
		}
		waitFor(t, "pre-registered conns visible", func() bool {
			return b.GetRoomCount("pre") == len(pre)
		})

		racing := make([]*mockConn, racers)
		for i := range racing {
			racing[i] = &mockConn{}
		}

		// 观察者记录所有曾出现在 rooms 里的连接（= 成功入房）；结束后
		// 断言它们全部被关闭。
		stopWatch := make(chan struct{})
		watcherDone := make(chan struct{})
		seen := make(map[*mockConn]bool)
		go func() {
			defer close(watcherDone)
			for {
				b.mu.RLock()
				for _, conns := range b.rooms {
					for conn := range conns {
						if mc, ok := conn.(*mockConn); ok {
							seen[mc] = true
						}
					}
				}
				b.mu.RUnlock()
				select {
				case <-stopWatch:
					return
				default:
				}
				runtime.Gosched()
			}
		}()

		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range racing {
			wg.Add(1)
			go func(c *mockConn) {
				defer wg.Done()
				<-start
				b.Register("race", c)
			}(racing[i])
		}
		var closeErr error
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			closeErr = b.Close(context.Background())
		}()
		close(start)
		wg.Wait()

		close(stopWatch)
		<-watcherDone

		if closeErr != nil {
			t.Fatalf("round %d: Close err: %v", round, closeErr)
		}
		if got := b.GetTotalConnections(); got != 0 {
			t.Fatalf("round %d: GetTotalConnections after Close = %d, want 0", round, got)
		}
		if rooms := b.GetRooms(); len(rooms) != 0 {
			t.Fatalf("round %d: GetRooms after Close = %v, want empty", round, rooms)
		}
		for i, c := range pre {
			if got := mockConnCloseCount(c); got < 1 {
				t.Fatalf("round %d: pre-registered conn %d not closed after Close", round, i)
			}
		}
		for c := range seen {
			if got := mockConnCloseCount(c); got < 1 {
				t.Fatalf("round %d: registered conn was not closed after Close", round)
			}
		}
	}
}
