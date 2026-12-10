package wsutil

// broadcaster_stats_test.go 是 #326 的分钉子测试：Broadcaster 三类丢帧事件
// （写失败注销 / TryLock 跳过 / waitTimeout 放弃等待）必须**既有累计计数器
// 又有带上下文的 Warn 日志**——修复前写失败分支零日志零计数，超时跳过只有
// 逐条即时日志（无累计口径、TryLock 分支无连接身份），值班无法区分「客户端
// 自己断了」与「服务端写失败踢人」，也算不出写失败率。
//
// 断言口径与同包 Outbox（Dropped/Rejected/Written）对齐：丢帧事件必须有
// 累计计数、非零可告警；日志断言覆盖 room + conn 稳定标识（%p）+ err 字段。
// 既有背压语义（慢连接跳过不拖死循环、写失败即注销）在同一批测试里回归钉住。
//
// 时序全部用 channel 同步 + waitFor 轮询收敛，无脆弱 sleep。

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/oekit/logx"
)

// capturedRecord 是一条被捕获的日志记录：message + 扁平化的字符串属性表。
type capturedRecord struct {
	msg   string
	attrs map[string]string
}

// captureHandler 是并发安全的 slog.Handler：把 logx 注入路径投递的记录收进
// slice 供断言（logx.NewSlogLogger(WithHandler(h)) → logx.SetDefault 装配）。
type captureHandler struct {
	mu      sync.Mutex
	records []capturedRecord
}

func (h *captureHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]string)
	add := func(a slog.Attr) {
		if a.Value.Kind() == slog.KindGroup {
			for _, ga := range a.Value.Group() {
				attrs[ga.Key] = ga.Value.String()
			}
			return
		}
		attrs[a.Key] = a.Value.String()
	}
	r.Attrs(func(a slog.Attr) bool { add(a); return true })
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, capturedRecord{msg: r.Message, attrs: attrs})
	return nil
}

func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }

// hasRecord 报告是否存在一条 msg 匹配且**至少包含** wanted 全部键值对的记录
// （框架字段 service/caller/component 等不参与匹配）。
func (h *captureHandler) hasRecord(msg string, wanted map[string]string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, rec := range h.records {
		if rec.msg != msg {
			continue
		}
		ok := true
		for k, v := range wanted {
			if rec.attrs[k] != v {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// captureLogs 把 logx 默认后端换成捕获用 slog Handler，并在测试结束后还原。
// wsLog 是 Delegating（懒解析 Default），SetDefault 换指针后立即生效。
func captureLogs(t *testing.T) *captureHandler {
	t.Helper()
	h := &captureHandler{}
	prev := logx.Default()
	logx.SetDefault(logx.NewSlogLogger("wsutil-stats-test",
		logx.WithHandler(h), logx.WithLevel(logx.LevelWarn)))
	t.Cleanup(func() { logx.SetDefault(prev) })
	return h
}

// TestBroadcaster_WriteFailureCountedAndLogged 回归（#326 ①）：广播写失败
// 必须计 WriteFailures 并留 Warn（room + conn 稳定标识 + ErrKey）——此前
// 该分支静默注销（零日志零计数），写失败踢人无法与客户端自断区分。
// 同时回归既有语义：写失败仍走注销清理（摘出房间 + 关物理连接）。
func TestBroadcaster_WriteFailureCountedAndLogged(t *testing.T) {
	h := captureLogs(t)
	b := NewBroadcaster()
	defer b.Close(context.Background())

	if got := b.Stats(); got != (BroadcasterStats{}) {
		t.Fatalf("fresh Broadcaster Stats = %+v, want zero value", got)
	}

	conn := &mockConn{writeErr: errWriteFailed} // 复用 outbox_test.go 的错误
	b.Register("room:write-fail", conn)
	waitFor(t, "conn registered", func() bool {
		return b.GetRoomCount("room:write-fail") == 1
	})

	b.Broadcast("room:write-fail", []byte("m"))

	// 计数、日志、注销同属一个失败分支：waitFor 三者全部收敛后才判成功，
	// 不依赖任何调度顺序假设。
	waitFor(t, "write failure counted, logged, and conn unregistered", func() bool {
		return b.Stats().WriteFailures == 1 &&
			b.GetRoomCount("room:write-fail") == 0 &&
			mockConnCloseCount(conn) == 1 &&
			h.hasRecord("broadcast write failed; conn unregistered", map[string]string{
				"room": "room:write-fail",
				"conn": fmt.Sprintf("%p", conn),
				"err":  errWriteFailed.Error(),
			})
	})
}

// TestBroadcaster_TryLockSkipCountedAndLogged 回归（#326 ②a）：串行写锁
// TryLock 跳过（上一轮写仍在途）必须计 Skipped，且 Warn 日志带 conn 稳定
// 标识——此前只有 room，无法归因到具体连接。同时回归既有语义：跳过≠踢出，
// 连接保留在房间里；单轮等待超时放弃计 TimeoutRounds（#326 ②b 的计数面）。
func TestBroadcaster_TryLockSkipCountedAndLogged(t *testing.T) {
	h := captureLogs(t)
	b := NewBroadcaster()
	defer b.Close(context.Background())
	b.waitTimeout = 100 * time.Millisecond // 同包直设实例字段，无全局竞态

	stuck := newStuckWriteConn()
	fast := &mockConn{}
	b.Register("room:skip", stuck)
	b.Register("room:skip", fast)
	waitFor(t, "both conns registered", func() bool {
		return b.GetRoomCount("room:skip") == 2
	})

	// 第一轮：stuck 的写进入并卡住（持有串行写锁），fast 正常写完；等待
	// 兜底 100ms 后本轮放弃——TimeoutRounds +1，日志带 room + conns。
	b.Broadcast("room:skip", []byte("m1"))
	<-stuck.entered
	waitFor(t, "wait timeout counted and logged", func() bool {
		return b.Stats().TimeoutRounds == 1 &&
			h.hasRecord("broadcast wait timeout; slow consumers dropped for this round",
				map[string]string{"room": "room:skip", "conns": "2"})
	})

	// 第二轮：stuck 上一轮的写仍在途 ⇒ TryLock 跳过——Skipped +1，日志带
	// room + conn 稳定标识。fast 收到 m2 证明第二轮已完整执行。
	b.Broadcast("room:skip", []byte("m2"))
	waitFor(t, "skip counted and logged with conn identity", func() bool {
		return b.Stats().Skipped == 1 &&
			fast.writtenCount() == 2 &&
			h.hasRecord("broadcast write skipped: previous write still in flight",
				map[string]string{"room": "room:skip", "conn": fmt.Sprintf("%p", stuck)})
	})

	// 跳过≠踢出：stuck 仍留在房间里（写恢复后下一轮照常投递）。
	if got := b.GetRoomCount("room:skip"); got != 2 {
		t.Fatalf("room count = %d, want 2 (skipped conn must stay registered)", got)
	}

	close(stuck.release) // 放行第一笔写，不把卡住的 goroutine 留给下一轮
}

// TestBroadcaster_WaitTimeoutCountedAndLogged 回归（#326 ②b）：单轮广播
// 等待超时、放弃等待慢消费者必须计 TimeoutRounds，日志字段（room/conns/
// timeout）保持完整。同时回归既有背压语义：超时放弃后 run() 循环恢复响应，
// 慢连接不拖死下一次广播。
func TestBroadcaster_WaitTimeoutCountedAndLogged(t *testing.T) {
	h := captureLogs(t)
	b := NewBroadcaster()
	defer b.Close(context.Background())
	b.waitTimeout = 100 * time.Millisecond

	slow := &blockingConn{deadlineHonored: false} // SetWriteDeadline no-op + 写永久阻塞
	fast := &mockConn{}
	b.Register("room:timeout", slow)
	b.Register("room:timeout", fast)
	waitFor(t, "both conns registered", func() bool {
		return b.GetRoomCount("room:timeout") == 2
	})

	start := time.Now()
	b.Broadcast("room:timeout", []byte("m1"))
	waitFor(t, "timeout round counted and logged", func() bool {
		return b.Stats().TimeoutRounds == 1 &&
			h.hasRecord("broadcast wait timeout; slow consumers dropped for this round",
				map[string]string{"room": "room:timeout", "conns": "2"})
	})
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("first broadcast blocked %v, want bounded by wait timeout", elapsed)
	}

	// 背压语义回归：超时放弃后第二次广播必须有界返回（修复前 wg.Wait()
	// 无上界会让 run() 循环卡死、所有 channel 全阻塞）。
	done := make(chan struct{})
	go func() {
		b.Broadcast("room:timeout", []byte("m2"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("second Broadcast blocked forever — run loop still stuck")
	}
	waitFor(t, "fast conn receives both broadcasts", func() bool {
		return fast.writtenCount() == 2
	})
}

// panickingConn WriteMessage 必 panic 的连接实现：审计 P3-2 的复现载体
// （Conn 是外部实现，写实现可能带 panic 缺陷）。
type panickingConn struct {
	mockConn
}

func (p *panickingConn) WriteMessage(_ int, _ []byte) error {
	panic("boom: broken conn impl")
}

// TestBroadcaster_WritePanicCountedAndUnregistered 回归（#326 审计 P3-2 收口）：
// WriteMessage panic 若裸抛会被 async.GoSafe recover——进程存活但 conn 留房
// （每轮广播再 panic）、丢帧零计数不注销。修复后 panic 就地转错误、走与写
// 失败同一出口：WriteFailures 计数 + Warn + 注销，坏连接被摘除。
func TestBroadcaster_WritePanicCountedAndUnregistered(t *testing.T) {
	h := captureLogs(t)
	b := NewBroadcaster()
	defer b.Close(context.Background())

	conn := &panickingConn{}
	b.Register("room:panic", conn)
	waitFor(t, "conn registered", func() bool {
		return b.GetRoomCount("room:panic") == 1
	})

	b.Broadcast("room:panic", []byte("m"))

	// 与写失败分支同一出口的三件套：计数、日志（err 含 panic 转写）、注销。
	waitFor(t, "write panic counted, logged, and conn unregistered", func() bool {
		return b.Stats().WriteFailures == 1 &&
			b.GetRoomCount("room:panic") == 0 &&
			h.hasRecord("broadcast write failed; conn unregistered", map[string]string{
				"room": "room:panic",
				"conn": fmt.Sprintf("%p", conn),
				"err":  "write panicked: boom: broken conn impl",
			})
	})
}
