package wsutil

import (
	"context"

	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// collector 是一个收集写出帧的假写入端。
type collector struct {
	mu   sync.Mutex
	msgs [][]byte
	// failAt 是第几次写时开始失败（-1 表示不失败）。
	failAt int
	calls  int
}

func newCollector() *collector { return &collector{failAt: -1} }

func (c *collector) write(msg []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.failAt >= 0 && c.calls > c.failAt {
		return errWriteFailed
	}
	c.msgs = append(c.msgs, append([]byte(nil), msg...))
	return nil
}

func (c *collector) snapshot() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([][]byte, len(c.msgs))
	copy(out, c.msgs)
	return out
}

var errWriteFailed = errFailed{}

type errFailed struct{}

func (errFailed) Error() string { return "write failed" }

// TestOutbox_WritesInOrder 断言帧按入队顺序写出。
func TestOutbox_WritesInOrder(t *testing.T) {
	c := newCollector()
	o := NewOutbox(c.write, OutboxOptions{QueueSize: 8})
	defer o.Close(context.Background())

	for i := 0; i < 5; i++ {
		if !o.Send([]byte{byte('a' + i)}) {
			t.Fatalf("frame %d was refused", i)
		}
	}
	waitFor(t, "all frames written", func() bool { return len(c.snapshot()) == 5 })

	got := c.snapshot()
	for i, msg := range got {
		if len(msg) != 1 || msg[0] != byte('a'+i) {
			t.Fatalf("frame %d = %q, want %q (order matters)", i, msg, byte('a'+i))
		}
	}
}

// TestOutbox_OverflowNeverBlocks 断言队列满时不阻塞发送方。
//
// 这一条是整个原语存在的理由：一个读得慢的客户端不能把发送方的主路径卡住。
func TestOutbox_OverflowNeverBlocks(t *testing.T) {
	// 写入端会卡住，于是队列很快满。
	block := make(chan struct{})
	taken := make(chan struct{})
	o := NewOutbox(func([]byte) error {
		select {
		case <-taken:
		default:
			close(taken)
		}
		<-block
		return nil
	}, OutboxOptions{QueueSize: 2})
	defer func() {
		close(block)
		o.Close(context.Background())
	}()

	// 第一个帧被写协程取走（写端卡住），接下来两个填满队列。
	o.Send([]byte("1"))
	waitFor(t, "the writer to take the first frame", func() bool {
		select {
		case <-taken:
			return true
		default:
			return false
		}
	})
	o.Send([]byte("2"))
	o.Send([]byte("3"))

	start := time.Now()
	ok := o.Send([]byte("4")) // 这一帧必然满
	elapsed := time.Since(start)
	if ok {
		t.Error("a full queue must refuse the frame")
	}
	if elapsed > 200*time.Millisecond {
		t.Errorf("Send on a full queue blocked for %s", elapsed)
	}
	// #123 拆分口径：队列满拒收计 Rejected（帧从未进队列），不计 Dropped。
	if got := o.Rejected(); got != 1 {
		t.Errorf("Rejected = %d, want 1 (queue-full rejection)", got)
	}
	if got := o.Dropped(); got != 0 {
		t.Errorf("Dropped = %d, want 0 (a refused frame never entered the queue, #123)", got)
	}
}

// TestOutbox_OverflowOnlyReports 断言队列满时**只报告、不处置**。
//
// 处置是业务决定：同一个「满了」，断开这条连接 / 断开对端 / 丢帧 / 退出本端
// 都可能对。库替业务选一个，就把差异藏起来了。
func TestOutbox_OverflowOnlyReports(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	taken := make(chan struct{})
	o := NewOutbox(func([]byte) error {
		select {
		case <-taken:
		default:
			close(taken)
		}
		<-block
		return nil
	}, OutboxOptions{QueueSize: 1})
	defer o.Close(context.Background())

	o.Send([]byte("1"))
	waitFor(t, "the writer to take the first frame", func() bool {
		select {
		case <-taken:
			return true
		default:
			return false
		}
	})
	o.Send([]byte("2"))
	if o.Send([]byte("3")) {
		t.Error("a full queue must refuse the frame")
	}
	if got := o.Rejected(); got != 1 {
		t.Errorf("Rejected = %d, want 1 (queue-full rejection, #123)", got)
	}
	if got := o.Dropped(); got != 0 {
		t.Errorf("Dropped = %d, want 0 (a refused frame never entered the queue, #123)", got)
	}
	// 关键：它没有被处置——管道还活着，调用方自己决定怎么办。
	select {
	case <-o.Done():
		t.Error("the overflow must not close the pipe: the disposition is the caller's call")
	default:
	}
}

// TestOutbox_SendAfterCloseIsSafe 断言关闭之后再 Send 不 panic。
func TestOutbox_SendAfterCloseIsSafe(t *testing.T) {
	c := newCollector()
	o := NewOutbox(c.write, OutboxOptions{})
	o.Close(context.Background())
	o.Close(context.Background()) // 幂等

	if o.Send([]byte("x")) {
		t.Error("Send after Close must refuse the frame")
	}
	o.Wait()
}

// TestOutbox_CloseDrainsPendingFrames 断言关闭时把队列里剩下的帧冲刷出去。
//
// 正在推的最后一帧不该因为对端刚要走就被丢掉。
func TestOutbox_CloseDrainsPendingFrames(t *testing.T) {
	c := newCollector()
	o := NewOutbox(c.write, OutboxOptions{QueueSize: 8})
	for i := 0; i < 3; i++ {
		o.Send([]byte{byte('a' + i)})
	}
	// 等写协程把第一帧取走，剩下的留在队列里。
	waitFor(t, "the first frame to be written", func() bool { return len(c.snapshot()) >= 1 })
	o.Close(context.Background())
	o.Wait()

	got := c.snapshot()
	if len(got) != 3 {
		t.Errorf("wrote %d frames, want 3 (the pending ones must be drained)", len(got))
	}
}

// TestOutbox_WriteFailureStopsThePump 断言写失败后写协程退出。
func TestOutbox_WriteFailureStopsThePump(t *testing.T) {
	c := newCollector()
	c.failAt = 0 // 第一次写就失败
	o := NewOutbox(c.write, OutboxOptions{QueueSize: 4})
	o.Send([]byte("x"))

	select {
	case <-o.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("the pump did not stop after a write failure")
	}
	o.Wait()
}

// TestOutbox_ConcurrentSenders 断言并发 Send 不 panic、帧不丢。
func TestOutbox_ConcurrentSenders(t *testing.T) {
	c := newCollector()
	o := NewOutbox(c.write, OutboxOptions{QueueSize: 1024})
	defer o.Close(context.Background())

	const senders, each = 8, 50
	var wg sync.WaitGroup
	for s := 0; s < senders; s++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				o.Send([]byte("x"))
			}
		}()
	}
	wg.Wait()
	waitFor(t, "every frame written", func() bool { return len(c.snapshot()) == senders*each })
}

// TestOutbox_SendCopiesTheFrame 断言 Send 拷贝入参。
//
// 写协程是**稍后**才写帧的，而调用方很可能复用同一个 buffer。不拷贝的话，
// 上线的是调用方改过之后的字节——症状是「客户端收到坏 JSON」，而服务端
// 这边什么错都不报。
func TestOutbox_SendCopiesTheFrame(t *testing.T) {
	c := newCollector()
	block := make(chan struct{})
	taken := make(chan struct{})
	o := NewOutbox(func(msg []byte) error {
		select {
		case <-taken:
		default:
			close(taken)
		}
		<-block
		return c.write(msg)
	}, OutboxOptions{QueueSize: 4})
	defer o.Close(context.Background())

	buf := []byte("hello")
	o.Send(buf)
	waitFor(t, "the writer to take the frame", func() bool {
		select {
		case <-taken:
			return true
		default:
			return false
		}
	})
	// 调用方复用 buffer —— 上线的必须还是原字节。
	copy(buf, "Xello")
	close(block)
	// 先 Close 再 Wait：写协程要等到 done 才会退出，否则 Wait 会一直等它。
	o.Close(context.Background())
	o.Wait()

	got := c.snapshot()
	if len(got) != 1 {
		t.Fatalf("wrote %d frames, want 1", len(got))
	}
	if string(got[0]) != "hello" {
		t.Errorf("the frame on the wire = %q, want %q (Send must copy the frame)", got[0], "hello")
	}
}

// TestOutbox_WriteFailureCountsLostFrames 断言写失败时队列里剩下的帧被记账。
//
// 那些帧会**无声消失**：Send 返回过 true（=「进了队列」），而调用方据此
// 认为帧已交付。不记账的话，丢了多少帧只有天知道。
//
// ⚠ 这里**必须自己控制写协程的时机**，不能跟它赛跑。
// 写失败 ⇒ 写协程先 Close（不再接受新帧）再记账 ⇒ 若它抢在 5 帧入队之前
// 跑到第一次写，后续 Send 就会在已关闭的管道上返回 false（报
// 「frame N was refused」），且队列可能已被清空 ⇒ Dropped() 也是 0。
// 这个假设没有任何东西保证 ⇒ CI 上负载高、写协程更容易插队 ⇒ 偶发红
// （实测：6 个忙循环抢 CPU + GOMAXPROCS=16 + -count=20000 必红）。
//
// 所以第一次写先挡住：等 5 帧**全部入队**之后才放行失败。
func TestOutbox_WriteFailureCountsLostFrames(t *testing.T) {
	c := newCollector()
	c.failAt = 0 // 第一次写就失败

	// gate 挡住第一次写，直到测试把 5 帧都塞进队列。
	gate := make(chan struct{})
	o := NewOutbox(func(msg []byte) error {
		<-gate
		return c.write(msg)
	}, OutboxOptions{QueueSize: 8})
	defer o.Close(context.Background())

	for i := 0; i < 5; i++ {
		if !o.Send([]byte("x")) {
			t.Fatalf("frame %d was refused", i)
		}
	}
	close(gate) // 5 帧已入队 ⇒ 放行，让这次写失败

	o.Wait()
	// 5 帧发出（Send 返回 true ×5）：1 帧被写协程取走（写失败，#105 起
	// 同样记账），剩下 4 帧随队列消失 ⇒ Dropped = 1 + 4 = 5。
	// 「Send(true) − Written」必须恒等于 Dropped——计数闭合。
	if got := o.Dropped(); got != 5 {
		t.Errorf("Dropped = %d, want 5 (1 in-flight failed frame + 4 left in the queue, #105)", got)
	}
	if o.Written() != 0 {
		t.Errorf("Written = %d, want 0 (the write failed)", o.Written())
	}
	if got := 5 - o.Written(); got != o.Dropped() {
		t.Errorf("Send-true(5) − Written(%d) = %d ≠ Dropped(%d) — the accounting must close (#105)",
			o.Written(), got, o.Dropped())
	}
}

// TestOutbox_DoneDoesNotMeanDrained 断言 Done() 不代表队列已冲刷。
//
// Done 只表示「已关闭，不再接受新帧」；写协程可能还在冲刷。关底层连接前
// 必须等 Wait()——照「等 Done 就关连接」做会截断待发帧。
func TestOutbox_DoneDoesNotMeanDrained(t *testing.T) {
	block := make(chan struct{})
	taken := make(chan struct{})
	o := NewOutbox(func([]byte) error {
		select {
		case <-taken:
		default:
			close(taken)
		}
		<-block
		return nil
	}, OutboxOptions{QueueSize: 4})
	defer func() { close(block); o.Close(context.Background()) }()

	o.Send([]byte("1"))
	waitFor(t, "the writer to take the frame", func() bool {
		select {
		case <-taken:
			return true
		default:
			return false
		}
	})
	o.Send([]byte("2"))

	o.Close(context.Background())
	select {
	case <-o.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("Done did not fire")
	}
	// Done 已经响了，但写还卡着 ⇒ 帧还没冲刷出去。
	if o.Written() != 0 {
		t.Errorf("Written = %d while the write is still blocked, want 0", o.Written())
	}
}

// TestOutbox_WriteFailureClosesTheAccounting 回归（#105）：「Send 返回 true
// 的帧」必须闭合进 Written 或 Dropped 之一。issue 复现形态：3 帧 Send 全部
// true；第一次写被 gate 挡住并最终失败 ⇒ Written=0；队列剩 2 帧随队列记账；
// **正在写、写失败的那一帧**同样要记账——旧的实现两头都不记 ⇒
// Send(true)−Written=3 而 Dropped=2，差值公式差 1。
func TestOutbox_WriteFailureClosesTheAccounting(t *testing.T) {
	gate := make(chan struct{})
	o := NewOutbox(func(msg []byte) error {
		<-gate // 第一次写挂到测试放行为止
		return errors.New("the socket is gone")
	}, OutboxOptions{QueueSize: 8})
	defer o.Close(context.Background())

	sentTrue := 0
	for i := 0; i < 3; i++ {
		if o.Send([]byte("x")) {
			sentTrue++
		}
	}
	if sentTrue != 3 {
		t.Fatalf("Send returned true %d times, want 3", sentTrue)
	}
	close(gate) // 放行：这次写失败 ⇒ 写协程 Close + 记账后退出
	o.Wait()

	if o.Written() != 0 {
		t.Errorf("Written = %d, want 0", o.Written())
	}
	if got := o.Dropped(); got != 3 {
		t.Errorf("Dropped = %d, want 3 (1 in-flight failed + 2 left in the queue, #105)", got)
	}
	if diff := int64(sentTrue) - o.Written(); diff != o.Dropped() {
		t.Errorf("Send-true(%d) − Written(%d) = %d ≠ Dropped(%d) — the documented formula must hold (#105)",
			sentTrue, o.Written(), diff, o.Dropped())
	}
}

// TestOutbox_DrainWriteFailureAlsoCountsInFlight 回归（#105）的冲刷路径：
// Close 之后的 drain 写失败时，正在写的这一帧同样计入 Dropped。
func TestOutbox_DrainWriteFailureAlsoCountsInFlight(t *testing.T) {
	c := newCollector()
	c.failAt = 1 // 第一帧成功、第二帧失败（冲刷队列里的最后一帧时失败）

	taken := make(chan struct{})
	gate := make(chan struct{})
	o := NewOutbox(func(msg []byte) error {
		select {
		case <-taken:
		default:
			close(taken)
		}
		<-gate
		return c.write(msg)
	}, OutboxOptions{QueueSize: 8})

	if !o.Send([]byte("a")) || !o.Send([]byte("b")) {
		t.Fatal("Send refused")
	}
	<-taken                       // 写协程已取走第一帧（挂在 gate 上）
	o.Close(context.Background()) // Close ⇒ 写协程走 drain 分支（先冲刷再退出）
	close(gate)                   // 放行：第一帧成功、第二帧失败
	o.Wait()

	if got := o.Written(); got != 1 {
		t.Errorf("Written = %d, want 1", got)
	}
	if got := o.Dropped(); got != 1 {
		t.Errorf("Dropped = %d, want 1 (the in-flight frame that failed during drain, #105)", got)
	}
	if diff := int64(2) - o.Written(); diff != o.Dropped() {
		t.Errorf("Send-true(2) − Written(%d) ≠ Dropped(%d) — the accounting must close (#105)",
			o.Written(), o.Dropped())
	}
}

// TestOutbox_SendFalseClosedVsFull 回归（#105）的语义面：Send 的两种 false
// 必须可区分——管道已关（Closed()=true，帧没进队列、不计 Dropped）与
// 队列满（Closed()=false，慢消费者）。文档示例把 false 一律当慢消费者断
// 对端——管道已关时那样做是误伤。
func TestOutbox_SendFalseClosedVsFull(t *testing.T) {
	taken := make(chan struct{})
	release := make(chan struct{})
	o := NewOutbox(func([]byte) error {
		select {
		case <-taken:
		default:
			close(taken)
		}
		<-release // 写协程挂在帧 1 上：后续帧不会出队，槽位状态由测试控制
		return nil
	}, OutboxOptions{QueueSize: 1})
	defer func() {
		close(release)
		o.Close(context.Background())
		o.Wait() // 写协程写完在途帧并冲刷队列后退出，不留给下一轮
	}()

	// 帧 1 先交写协程取走（在途、挂 release 上）⇒ 队列空；写协程是唯一
	// 消费者且正卡在帧 1 的 write 上，不会再取走后续帧——「队列满」由此
	// 确定而非依赖调度。旧写法直接连发两帧：写协程抢在第二次 Send 前取走
	// 帧 1 时第二帧会被收下，-count/-cpu>1 下偶发假红。
	if !o.Send([]byte("1")) {
		t.Fatal("Send refused the first frame on an empty queue")
	}
	<-taken

	// 队列满的 false：Closed() 必须仍为 false，拒收计 Rejected（#123）。
	if !o.Send([]byte("2")) { // 占住队列唯一的槽位
		t.Fatal("Send refused the second frame on an empty queue")
	}
	if o.Send([]byte("3")) { // 队列满 ⇒ false
		t.Fatal("Send on a full queue returned true")
	}
	if o.Closed() {
		t.Error("Closed = true on a full queue, want false (a slow consumer is not a closed pipe)")
	}
	if got := o.Rejected(); got != 1 {
		t.Errorf("Rejected = %d, want 1 (queue-full rejection)", got)
	}
	if got := o.Dropped(); got != 0 {
		t.Errorf("Dropped = %d, want 0 (a refused frame never entered the queue, #123)", got)
	}

	// 管道已关的 false：Closed() 必须为 true，且不计 Dropped/Rejected。
	o.Close(context.Background())
	if o.Send([]byte("4")) {
		t.Fatal("Send after Close returned true")
	}
	if !o.Closed() {
		t.Error("Closed = false after Close, want true (#105: the two false outcomes must be tellable apart)")
	}
	if got := o.Rejected(); got != 1 {
		t.Errorf("Rejected = %d after a closed-pipe rejection, want 1 (a frame that never entered the queue is not a rejected frame)", got)
	}
	if got := o.Dropped(); got != 0 {
		t.Errorf("Dropped = %d after a closed-pipe rejection, want 0 (a frame that never entered the queue is not a dropped frame)", got)
	}
}

// TestOutbox_IdentityHoldsUnderBackpressure 回归（#123）：Dropped 的恒等式
// 「Send(true) 次数 − Written ≡ Dropped」必须在**发生过队列满拒收**的管道上
// 依然成立，且拒收数独立可见（Rejected）。
//
// 旧实现把「队列满拒收」也计入 Dropped——拒收帧从未进过队列（Send 返回
// false），混记使恒等式在任何发生过背压的进程上必假：消费方照注释用
// 「Send(true)−Written」检测写失败丢帧，拿到的是「写失败 + 背压拒收」的混合
// 数，无法区分慢消费与写失败（issue 实测：sendTrue=14779 written=14779
// dropped=272216 → 差值 0 ≢ Dropped）。
//
// 时序（全部用 channel 同步，无 sleep，-race 稳定）：
//  1. QueueSize=1，帧 1 入队后等写协程取走（在途、挂 release 上）⇒ 队列空；
//  2. 帧 2 入队（占满唯一的槽位），帧 3/4/5 全部队列满拒收 ⇒ Rejected = 3；
//  3. 放行 ⇒ 帧 1 写失败 ⇒ 写协程 Close + 记账（在途 1 帧 + 队列剩帧 2）
//     后退出 ⇒ Dropped = 2，Written = 0；
//  4. 断言：Send(true)=2，2 − 0 ≡ Dropped=2；Rejected=3 独立可见。
func TestOutbox_IdentityHoldsUnderBackpressure(t *testing.T) {
	taken := make(chan struct{}) // 写协程已把帧 1 从队列取走
	release := make(chan struct{})
	o := NewOutbox(func([]byte) error {
		select {
		case <-taken:
		default:
			close(taken)
		}
		<-release // 第一次写挂到测试放行为止
		return errors.New("the socket is gone")
	}, OutboxOptions{QueueSize: 1})
	defer o.Close(context.Background())

	if !o.Send([]byte("1")) {
		t.Fatal("Send refused frame 1 on an empty queue")
	}
	<-taken // 写协程已取走帧 1（挂在 release 上）⇒ 队列空
	if !o.Send([]byte("2")) {
		t.Fatal("Send refused frame 2 on an empty queue")
	}

	sentTrue := 0
	for i := 0; i < 3; i++ { // 帧 3/4/5：队列被帧 2 占满 ⇒ 必然拒收
		if o.Send([]byte("x")) {
			sentTrue++
		}
	}
	if got := o.Rejected(); got != 3 {
		t.Fatalf("Rejected = %d, want 3 (frames 3-5 hit a full queue while frame 1 is stuck in-flight)", got)
	}
	sentTrue += 2 // 帧 1、帧 2 已被接受（上方 t.Fatal 把守）

	close(release) // 放行：帧 1 写失败 ⇒ 写协程记账后退出
	o.Wait()       // 写协程退场后计数静止（run 内先记账再退出）

	if o.Written() != 0 {
		t.Errorf("Written = %d, want 0 (the only attempted write failed)", o.Written())
	}
	if got := o.Dropped(); got != 2 {
		t.Errorf("Dropped = %d, want 2 (frame 1 failed in-flight + frame 2 lost with the queue)", got)
	}
	// 恒等式（#123 的核心断言）：拒收不进 Dropped ⇒ 公式闭合。
	if diff := int64(sentTrue) - o.Written(); diff != o.Dropped() {
		t.Errorf("Send-true(%d) − Written(%d) = %d ≠ Dropped(%d) — the identity must hold even after backpressure (#123)",
			sentTrue, o.Written(), diff, o.Dropped())
	}
	if n := len(o.queue); n != 0 {
		t.Errorf("%d frame(s) left in the queue after Wait", n)
	}
}

// TestOutbox_SendCloseRaceFramesNeverStranded 回归（#117）：Send 的「关闭
// 检查 + 入队」与 Close 必须是同一临界区——通过检查的帧不得永久滞留。
//
// issue 里的交错（Send 检查通过 ⇒ Close ⇒ 写协程 drain 看到空队退场 ⇒ 帧
// 才入队）在旧实现里是结构性可能、但窗口极窄，探针只能概率命中（issue 证据
// 等级 B）。这里用并发压力探针钉住它必须遵守的两条不变式——写协程退场
// （Wait 返回）之后：
//
//  1. 队列必须为空。还留在 channel 里的帧就是「永久滞留」的那类：Send 曾
//     返回 true，却既不会被写也不会被记账。这里直接检查（同包白盒）。
//  2. Send(true) 的每一帧都必须被写出去。写入端从不失败 ⇒ sentTrue 必须恰
//     等于 Written；旧实现下滞留帧使 sentTrue > Written，记账公式裂开。
//
// 多轮、Close 的时机逐轮错开（Gosched 次数递增），让它落在 Send 循环的
// 不同位置上；配合 -race 跑。
func TestOutbox_SendCloseRaceFramesNeverStranded(t *testing.T) {
	for round := 0; round < 200; round++ {
		c := newCollector()
		o := NewOutbox(c.write, OutboxOptions{QueueSize: 4})

		var sentTrue atomic.Int64
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for s := 0; s < 4; s++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					if o.Send([]byte("x")) {
						sentTrue.Add(1)
					}
				}
			}()
		}
		// 关闭时机逐轮错开：让 Close 落在 Send 循环的不同位置，而不是总在
		// 同一个调度点上。
		for i := 0; i < round%17; i++ {
			runtime.Gosched()
		}
		o.Close(context.Background())
		close(stop)
		wg.Wait()
		o.Wait()

		if n := len(o.queue); n != 0 {
			t.Fatalf("round %d: %d frame(s) stranded in the queue after Wait — frames whose Send returned true must never be stranded (#117)", round, n)
		}
		if got := sentTrue.Load(); got != o.Written() {
			t.Fatalf("round %d: Send-true(%d) ≠ Written(%d) — an accepted frame vanished from the accounting (#117)",
				round, got, o.Written())
		}
	}
}
