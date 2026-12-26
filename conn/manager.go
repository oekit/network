package conn

import (
	"errors"
	"math/rand/v2"
	"net"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/concurrency/retry"
	"github.com/oekit/logx"
)

var log = logx.Delegating("conn")

// Dialer 模仿 net.Dial，创建网络连接。
// 返回的连接必须是并发安全的。
type Dialer func(network, address string) (net.Conn, error)

// AfterFunc 模仿 time.After，用于控制重连退避时间。
type AfterFunc func(time.Duration) <-chan time.Time

// Manager 管理一个 net.Conn 的生命周期。
//
// 通过 Take 获取连接，通过 Put 报告错误。
// 当 Put 收到非 nil error 时，当前连接失效，Manager 自动重连（指数退避）。
type Manager struct {
	dialer  Dialer
	network string
	address string
	after   AfterFunc

	// writeTimeout 是 Write 面的写超时上界（#371）：直写裸 conn 无上界时，
	// 黑洞对端（TCP 零窗口/半开）会让唯一的使用 goroutine 卡死在 Write 上，
	// Put 永不触发、重连永不排定——Manager 整体停摆且无信号。
	writeTimeout time.Duration

	takec    chan net.Conn
	putc     chan error
	stopc    chan struct{}
	stopOnce sync.Once
}

// DefaultWriteTimeout 是 Manager.Write 的默认写超时（#371）。
//
// Write 直写裸 conn 没有超时：黑洞对端（TCP 零窗口——连接活着但对端永不
// 读）会让 conn.Write 永久阻塞。Take/Put 与 Write 都设计为单 goroutine
// 使用，唯一的使用 goroutine 卡死 ⇒ Put 永不触发、重连永不排定——整个
// Manager 停摆且无任何信号。10s 与 DefaultDialTimeout 同量级（探测类
// ≤10s 口径）：远大于正常写 RT，又把最坏情况从「永久」压回一个可恢复的
// 有界窗口——超时错误经既有 Put(err) 链路触发重连，Manager 自愈。
const DefaultWriteTimeout = 10 * time.Second

// ManagerOption 配置 Manager 的可选参数。
type ManagerOption func(*managerConfig)

// managerConfig 是 ManagerOption 的装配载体（#371）。
type managerConfig struct {
	writeTimeout time.Duration
}

// WithWriteTimeout 设置 Write 面的写超时（#371）。
//
// 非正数视为「未提供」，回退 DefaultWriteTimeout（构造期非法值总则②：
// 零值 = 显式回退默认）。写超时错误经 Put(err) 触发重连，Manager 自愈；
// 需要完全无界的写请绕过 Write 直接操作 Take 返回的 conn（自己承担
// 黑洞对端停摆的风险）。
func WithWriteTimeout(d time.Duration) ManagerOption {
	return func(c *managerConfig) {
		if d > 0 {
			c.writeTimeout = d
		}
	}
}

// NewManager 创建一个连接管理器。
//
// 参数：
//   - d: 连接创建函数；nil 构造期报错（#371）——此前 nil dialer 会让
//     loop 协程在 doDial 解引用时 panic、被 GoSafe 静默回收，Manager
//     死透且 Take 永久阻塞无任何信号；构造期 fail-fast（对齐同仓
//     sshx.Dial 的 nil-cc error，dial.go）。
//   - network/address: 传递给 Dialer
//   - after: 时间控制函数（测试可注入，生产用 time.After）；nil 构造期报错
//     （#395）——与 nil dialer 同形：loop 在初始拨号失败与 Put(err) 后
//     都会调用 after，nil 函数调用 panic 被 GoSafe 静默回收，Manager
//     死透且 Take 永久阻塞无任何信号。
//   - opts: 可选项（WithWriteTimeout 等）
//
// ⚠️ BREAKING（#371，0.x 允许）：签名由 `*Manager` 改为 `(*Manager, error)`
// ——本仓非测试代码无 panic 先例，构造期非法值统一走 error 面（同 sshx.Dial
// /nats.NewClient）。
func NewManager(d Dialer, network, address string, after AfterFunc, opts ...ManagerOption) (*Manager, error) {
	if d == nil {
		return nil, errors.New("conn: NewManager: nil dialer")
	}
	if after == nil {
		return nil, errors.New("conn: NewManager: nil after")
	}
	cfg := managerConfig{writeTimeout: DefaultWriteTimeout}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	m := &Manager{
		dialer:       d,
		network:      network,
		address:      address,
		after:        after,
		writeTimeout: cfg.writeTimeout,

		takec: make(chan net.Conn),
		putc:  make(chan error),
		stopc: make(chan struct{}),
	}
	async.GoSafe(m.loop)
	return m, nil
}

// DefaultDialTimeout 是 NewDefaultManager 拨号超时（#77）。
//
// 裸 net.Dial 没有超时：对黑 hole 对端（SYN 有去无回的端口），每次拨号
// 会挂在操作系统自己的超时上——macOS 上是 75 秒（同仓 sshx/dial.go 对
// connectTimeout 的论证原文）。作为「自动重连」组件，退化形态是每次重连
// 假死 75s+：连接数虽少，可用性长时间为零。10s 与 sshx.DefaultConnectTimeout
// 同量级：远大于正常建连 RT，又把最坏情况压回一个重连周期内。
const DefaultDialTimeout = 10 * time.Second

// defaultDial 是 NewDefaultManager 的拨号函数（带 DefaultDialTimeout 的
// net.Dialer）。包级变量使「带超时的拨号器被接上」成为可断言的装配事实。
var defaultDial = (&net.Dialer{Timeout: DefaultDialTimeout}).Dial

// NewDefaultManager 创建一个使用默认配置的连接管理器。
// 拨号带 DefaultDialTimeout 超时（#77），重连退避用 time.After，
// Write 带默认写超时 DefaultWriteTimeout（#371）。
//
// 签名与 NewManager 对称（#371）：defaultDial 恒非 nil，error 实际不可达，
// 保留仅为本仓「构造器统一 (T, error) 面」的形态一致。
func NewDefaultManager(network, address string) (*Manager, error) {
	return NewManager(
		defaultDial,
		network,
		address,
		time.After,
	)
}

// Take 返回当前连接，可能为 nil（连接断开或尚未建立）。
// Stop 后调用返回 nil。
func (m *Manager) Take() net.Conn {
	select {
	case conn := <-m.takec:
		return conn
	case <-m.stopc:
		return nil
	}
}

// Put 报告连接使用中产生的错误。
// 非 nil error 会导致当前连接被关闭并触发重连。
// Stop 后调用是空操作。
func (m *Manager) Put(err error) {
	select {
	case m.putc <- err:
	case <-m.stopc:
	}
}

// Stop 停止管理器，关闭当前连接，解除所有阻塞的 Take/Put 调用。
func (m *Manager) Stop() {
	m.stopOnce.Do(func() {
		close(m.stopc)
	})
}

// Write 是便捷方法：自动 Take → Write → Put。
// 当连接不可用时返回 ErrConnectionUnavailable。
//
// 写超时契约（#371）：每次写前给 conn 设 DefaultWriteTimeout（可用
// WithWriteTimeout 调整）的写 deadline，写完（无论成败）清除——直写裸 conn
// 无上界时，黑洞对端（TCP 零窗口/半开）会让唯一的使用 goroutine 永久阻塞，
// Put 永不触发、重连永不排定。写超时的错误经 Put(err) 触发重连，Manager
// 自愈；错误可经 errors.Is(err, os.ErrDeadlineExceeded) 判别（底层
// net.Conn 的标准形态，Manager 不再包一层）。SetWriteDeadline 失败时
// fail closed：不降级为无 deadline 直写，而是直接返回该错误并经 Put(err)
// 触发重连——写超时上界是安全契约，缺 capability 的连接不可用。
//
// 注意：Write 不是并发安全的。Take/Put 设计为单 goroutine 使用，
// 多 goroutine 调用 Write 会导致连接竞争。并发场景应由调用方加锁。
func (m *Manager) Write(b []byte) (int, error) {
	conn := m.Take()
	if conn == nil {
		return 0, ErrConnectionUnavailable
	}
	// deadline 设定失败即 fail closed：写超时上界无法保证时拒绝写并走
	// 既有 Put(err) 重连路径，不静默降级为无界直写。写后清除，避免残留
	// deadline 影响调用方对同一 conn 的后续直写（Take 返回裸 conn，调用
	// 方有直写权）。
	if err := conn.SetWriteDeadline(time.Now().Add(m.writeTimeout)); err != nil {
		m.Put(err)
		return 0, err
	}
	defer func() { _ = conn.SetWriteDeadline(time.Time{}) }()
	n, err := conn.Write(b)
	if err != nil {
		m.Put(err)
	}
	return n, err
}

func (m *Manager) loop() {
	conn := m.doDial()
	// connc 必须**无缓冲**（#98）：它只承载「重连拨号的结果」，而唯一接收者
	// 是本 loop。带缓冲（cap=1）时，Stop 之后 `connc <- nc` 与 `<-m.stopc`
	// 同时就绪，select 随机挑一个——挑中 send 就把已拨通的连接塞进一个
	// 再无人消费的缓冲区 ⇒ 连接永不 Close ⇒ fd 泄漏（约 50% 概率/次）。
	// 无缓冲时 send 只能与 loop 的接收**会合**才完成：loop 已退出（Stop 后）
	// 则 send 永不就绪，goroutine 必走 stopc 分支就地 Close——「拨通后无人
	// 接收」的连接在结构上不可能漏掉，而不是靠 select 运气。
	connc := make(chan net.Conn)
	var reconnectc <-chan time.Time
	backoff := time.Second

	// 初始拨号失败也要排定退避重连（#64）：此前 reconnectc 只在「重连失败」
	// 与「putc 收到错误且 conn != nil」两处被赋值——初始失败时两条路径都
	// 不可达 ⇒ loop 里再无任何拨号被排定 ⇒ 服务启动时依赖端短暂不可达
	// （最常见场景），之后即使对端恢复 Manager 也永不重试，Take 恒 nil。
	// 与「已建连后断开」的完整指数退避路径对称。
	if conn == nil {
		reconnectc = m.after(backoff)
	}

	// 初始连接**不**进 connc：connc 只承载「重连拨号的结果」。
	//
	// 此前这里有一行 `connc <- conn`，把初始连接又塞进了 connc——而 conn
	// 变量里本来就有同一份。于是 connc 里留下一份**重复副本**，它与
	// `m.putc` 同时就绪，select 挑中哪个是不确定的：
	//
	//	若先挑 putc：conn=nil、reconnectc=m.after(...)（重连已排定）；
	//	下一轮若挑中 connc 那份**非 nil 的旧副本** ⇒ 走 else 分支 ⇒
	//	reconnectc = nil ⇒ **刚排定的重连被抹掉**，连接断了却再也不重连。
	//
	// 复现见 TestManager_ReconnectNotLostByStaleConn（100 轮约 30 次丢失）。
	// 修法：connc 的唯一写者是下面的重连 goroutine，语义单一才不会串味。
	// 初始连接直接由 `m.takec <- conn` 分支交付给调用方。

	for {
		select {
		case <-m.stopc:
			if conn != nil {
				conn.Close()
			}
			return

		case <-reconnectc:
			reconnectc = nil
			async.GoSafe(func() {
				nc := m.doDial()
				// 无缓冲 connc（#98）：Stop 后 loop 已退出、无人接收——
				// send 永不就绪，必走 stopc 分支；已拨通的连接**就地
				// Close**，否则 fd 泄漏。两条分支都收到 nil（拨号失败）
				// 时 Close 是 no-op，无需特判。
				select {
				case connc <- nc:
				case <-m.stopc:
					if nc != nil {
						_ = nc.Close()
					}
				}
			})

		case conn = <-connc:
			if conn == nil {
				backoff = Exponential(backoff)
				reconnectc = m.after(backoff)
			} else {
				backoff = time.Second
				reconnectc = nil
			}

		case m.takec <- conn:

		case err := <-m.putc:
			if err == nil {
				break // nil error = success, no-op
			}
			if err != nil && conn != nil {
				log.Error("connection error", logx.ErrKey, err)
				conn.Close()
				conn = nil
				reconnectc = m.after(time.Nanosecond)
			}
		}
	}
}

func (m *Manager) doDial() net.Conn {
	conn, err := m.dialer(m.network, m.address)
	if err != nil {
		log.Error("dial failed", logx.ErrKey, err)
		return nil
	}
	return conn
}

// Exponential 计算指数退避时间（带 ±50% 抖动），上限 1 分钟。
// 用于避免重连风暴（thundering herd）。
//
// 翻倍+溢出饱和的公式实现单源在 retry.SaturatedBackoff（此前的 `d *= 2`
// 本地版与 retry 各持一份 #102/#283 护栏，护栏判据已实际漂移——收敛后
// 「翻倍回绕成负退避」类修复只需打单源一处）。attempt=2 即「自当前值
// 翻倍一次」，1 分钟封顶由 maxDelay 表达；对 > 半分钟的入参，单源饱和
// 与旧实现「直接置为上限」结果一致。
//
// ±50% 双向乘法抖动保留本地：timex.AddJitter 是单边向上，重连风暴防护
// 需要双向抖动打散多实例的重连相位。结果仍钳一次上限，非正数兜底一个
// 最小正退避——「上限 1 分钟」对任何 int64 都成立。
func Exponential(d time.Duration) time.Duration {
	d = retry.SaturatedBackoff(d, time.Minute, 2)
	if d > 0 {
		d = time.Duration(int64(float64(int64(d)) * (rand.Float64() + 0.5)))
	}
	if d > time.Minute {
		d = time.Minute
	}
	if d <= 0 {
		d = time.Nanosecond
	}
	return d
}

// ErrConnectionUnavailable 在连接不可用时由 Write 方法返回。
var ErrConnectionUnavailable = errors.New("connection unavailable")
