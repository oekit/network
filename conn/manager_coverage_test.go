package conn

import (
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// TestManager_ReconnectNotLostByStaleConn 钉住「Put(err) 排定的重连不许被
// 旁路抹掉」。
//
// **背景（2026-10-29）**：CI 上 TestManager_Loop_Reconnect 偶发红
// （"expected at least 2 dials (initial + reconnect), got 1"），本地恒绿。
// 根因在 Manager.loop()：初始连接除了存在 conn 变量里，还被**多塞了一份**
// 进 connc（`connc <- conn`）。于是 connc 里那份重复副本与 `m.putc`
// 同时就绪，select 挑中哪个不确定：
//
//	先挑 putc ⇒ conn=nil、reconnectc=m.after(...)（重连已排定）；
//	下一轮若挑中 connc 那份**非 nil 的旧副本** ⇒ 走 else 分支 ⇒
//	reconnectc = nil ⇒ **刚排定的重连被抹掉**，连接断了却再也不重连。
//
// **为什么本测试要手工编排时序**：自然时序下 loop 往往在 Put 之前就把
// connc 排空了（本地压测 500 轮 0 丢失），撞不上那条路径——只有 CI 的
// 机器负载下才偶发。所以这里用阻塞 dialer 把 loop 精确停在 select 之前，
// 再让 Put 提前就位，逼出「connc 与 putc 同时 ready」的窗口。
//
// 修法：connc 只承载「重连拨号的结果」，初始连接不进 connc。
func TestManager_ReconnectNotLostByStaleConn(t *testing.T) {
	const rounds = 100
	lost := 0

	for i := 0; i < rounds; i++ {
		dialEntered := make(chan struct{})
		releaseDial := make(chan struct{})
		var dialCount int32
		afterCh := make(chan time.Time, 1)

		m := mustManager(t,
			func(network, address string) (net.Conn, error) {
				atomic.AddInt32(&dialCount, 1)
				close(dialEntered)
				<-releaseDial // 把 loop 卡在 doDial，connc 此刻仍空
				return &mockConn{}, nil
			},
			"tcp", "localhost:8080",
			func(d time.Duration) <-chan time.Time { return afterCh },
		)
		<-dialEntered

		// Put 先就位：它会阻塞在 m.putc 发送上，让接收侧在 loop 进 select
		// 时已经 ready。
		putDone := make(chan struct{})
		go func() {
			m.Put(errors.New("broken"))
			close(putDone)
		}()
		time.Sleep(20 * time.Millisecond)

		// 放行 dialer ⇒ loop 执行 connc <- conn 并进入 select，
		// 此时「connc 有副本」与「putc 可收」同时 ready。
		close(releaseDial)
		<-putDone
		afterCh <- time.Now()

		deadline := time.Now().Add(300 * time.Millisecond)
		for time.Now().Before(deadline) {
			if atomic.LoadInt32(&dialCount) >= 2 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if atomic.LoadInt32(&dialCount) < 2 {
			lost++
		}
		m.Stop()
	}

	if lost > 0 {
		t.Errorf("重连被抹掉 %d/%d 次（connc 的重复副本吞掉了 reconnectc）", lost, rounds)
	}
}

// TestNewDefaultManager_TCP exercises the net.Dial + time.After path
// by dialing a real local TCP listener.
func TestNewDefaultManager_TCP(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	// Accept in background to unblock Dial.
	go func() {
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			_ = c
		}
	}()

	m, err := NewDefaultManager("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("NewDefaultManager: %v", err)
	}
	defer m.Stop()

	c := m.Take()
	if c == nil {
		t.Fatal("expected conn from NewDefaultManager")
	}
}

// TestNewDefaultManager_DialHasTimeout 回归（#77）：NewDefaultManager 的
// 拨号必须带 DefaultDialTimeout——裸 net.Dial 对黑 hole 对端（SYN 有去无回）
// 会挂在 OS 级超时上（macOS 75s），自动重连组件对这类对端的退化形态是
// 每次重连假死 75s+。
//
// 断言装配事实：拨号函数以包级 defaultDial（带超时的 net.Dialer）接入，
// 函数值同一性即「带超时的那个拨号器」被接上，回归成裸 net.Dial 立即可见。
// （超时行为本身是 net.Dialer 的语义，由标准库保证；黑 hole 对端无法在
// 单测里确定性构造，不做真等 10s 的行为测试。）
func TestNewDefaultManager_DialHasTimeout(t *testing.T) {
	if DefaultDialTimeout <= 0 {
		t.Fatalf("DefaultDialTimeout = %v, want > 0", DefaultDialTimeout)
	}
	// 立即 refused 的本地端口：只为取到 Manager 检查装配，不等待重连
	m, err := NewDefaultManager("tcp", "127.0.0.1:1")
	if err != nil {
		t.Fatalf("NewDefaultManager: %v", err)
	}
	defer m.Stop()
	if fmt.Sprintf("%p", m.dialer) != fmt.Sprintf("%p", defaultDial) {
		t.Fatal("NewDefaultManager must dial via defaultDial (DefaultDialTimeout), not bare net.Dial (#77)")
	}
}

// TestNewDefaultManager_DialFails covers the doDial error path:
// dialer returns an error → log.Error fires, returns nil conn → loop sends nil
// to connc → takec<-nil path makes Take() return nil.
func TestNewDefaultManager_DialFails(t *testing.T) {
	m := mustManager(t,
		func(network, address string) (net.Conn, error) {
			return nil, errors.New("dial refused")
		},
		"tcp", "127.0.0.1:1", // unreachable
		func(d time.Duration) <-chan time.Time { return nil },
	)
	defer m.Stop()

	c := m.Take()
	if c != nil {
		t.Errorf("expected nil conn on dial failure, got %T", c)
	}
}

// TestManager_Stop_ClosesCurrentConn verifies Stop closes the held conn
// and exits the loop goroutine.
func TestManager_Stop_ClosesCurrentConn(t *testing.T) {
	conn := &mockConn{}
	m := mustManager(t,
		func(network, address string) (net.Conn, error) { return conn, nil },
		"tcp", "localhost:8080",
		func(d time.Duration) <-chan time.Time { return nil },
	)

	if c := m.Take(); c == nil {
		t.Fatal("expected conn")
	}

	m.Stop()
	// Give the loop goroutine a moment to drain.
	time.Sleep(50 * time.Millisecond)

	if !conn.closed.Load() {
		t.Error("expected conn to be closed by Stop")
	}
}

// TestManager_Stop_Idempotent verifies calling Stop multiple times is safe.
func TestManager_Stop_Idempotent(t *testing.T) {
	m := mustManager(t,
		func(network, address string) (net.Conn, error) { return &mockConn{}, nil },
		"tcp", "localhost:8080",
		func(d time.Duration) <-chan time.Time { return nil },
	)
	m.Take() // drain the takec so the loop is in a stable state

	m.Stop()
	m.Stop() // must not panic
}

// TestManager_Write_ConnNil covers the Write branch when Take returns nil
// (returns ErrConnectionUnavailable instead of calling Write).
func TestManager_Write_ConnNil(t *testing.T) {
	m := mustManager(t,
		func(network, address string) (net.Conn, error) {
			return nil, errors.New("dial refused")
		},
		"tcp", "127.0.0.1:1",
		func(d time.Duration) <-chan time.Time { return nil },
	)
	defer m.Stop()

	_, err := m.Write([]byte("hello"))
	if !errors.Is(err, ErrConnectionUnavailable) {
		t.Errorf("expected ErrConnectionUnavailable, got %v", err)
	}
}

// TestManager_Loop_Reconnect covers the <-reconnectc branch:
// after Put(err) sets reconnectc=time.Nanosecond, the after channel
// fires and the loop spawns a doDial goroutine.
func TestManager_Loop_Reconnect(t *testing.T) {
	var dialCount int32
	afterCh := make(chan time.Time, 1)

	m := mustManager(t,
		func(network, address string) (net.Conn, error) {
			atomic.AddInt32(&dialCount, 1)
			return &mockConn{}, nil
		},
		"tcp", "localhost:8080",
		func(d time.Duration) <-chan time.Time { return afterCh },
	)

	if c := m.Take(); c == nil {
		t.Fatal("expected initial conn")
	}

	// Trigger reconnect: Put(err) → conn.Close, conn=nil, reconnectc=after(1ns)
	m.Put(errors.New("broken"))

	// Fire the after channel so the <-reconnectc case runs.
	afterCh <- time.Now()

	// Give the async.GoSafe dial goroutine a moment to run.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(&dialCount) >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := atomic.LoadInt32(&dialCount); got < 2 {
		t.Errorf("expected at least 2 dials (initial + reconnect), got %d", got)
	}
	m.Stop()
}

// TestExponential_Progression verifies the backoff contract of Exponential:
//   - 输入 ≤ 30s：翻倍后 ±50% jitter ⇒ [输入, 3×输入)（jitter 下界 0.5 恰好回到输入）
//   - 输入 > 30s：翻倍必越 1 分钟上限 ⇒ 基数钳到 60s 再 jitter ⇒ [30s, 60s]
//     （60×0.5=30s 地板；末次钳制保证 ≤60s——此分支结果**可以低于输入**，
//     这是钳制的既定语义，不是回归）
//   - 结果恒正（非正输入/回绕走 1ns 兜底）
//
// 旧断言恒用 [prev, 3prev]，没建模钳制：链条一旦越过 30s，钳制+jitter 可合法
// 落到 prev 之下（如 prev=57.57s 时 60×0.84=50.55s），单次运行约四成概率破界
// ——CI 在 changelog PR 上随机踩红的实测来源。
func TestExponential_Progression(t *testing.T) {
	prev := time.Second
	for i := 0; i < 5; i++ {
		d := Exponential(prev)
		var lo, hi time.Duration
		if prev > time.Minute/2 {
			lo, hi = 30*time.Second, time.Minute
		} else {
			// 上限钳制只会压低上界，[prev, 3prev) 在 ≤30s 段恒成立
			lo, hi = prev, prev*3
		}
		if d < lo || d > hi {
			t.Errorf("iter %d (prev %v): backoff %v out of expected [%v, %v]", i, prev, d, lo, hi)
		}
		prev = d
	}

	// 非正输入兜底：不退化为「无退避的立即重连」
	for _, in := range []time.Duration{0, -time.Second} {
		if got := Exponential(in); got <= 0 {
			t.Errorf("Exponential(%v) = %v, want a positive backoff", in, got)
		}
	}
}
