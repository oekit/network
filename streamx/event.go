// Package streamx 提供跨 SSE / WebSocket / Chunked Transfer 协议的
// 流式响应抽象(Event/Source/Sink/Hub),跟 ekit 已有
// hertz/sse(Stream 单连接 SSE)+ wsutil(Broadcaster 房间广播)
// 协同工作,业务可一次写 Event,多协议扇出。
//
// 设计灵感:hertz 官方教程 https://www.cloudwego.io/zh/docs/hertz/tutorials/basic-feature/sse/
// 跟 hertz-contrib/websocket 各自独立,ekit streamx 在它们之上加
// "跨协议统一事件"层,让 AI 助手/聊天/通知等场景能用同一份事件源
// 扇出到 HTTP SSE + WebSocket(浏览器+App 端)。
//
// 已知未桥接:hertz-contrib/streamx(不存在)、kitex-contrib/streamx
// (也不存在),本包是 ekit 自己的抽象层。
//
// 生命周期: Experimental
package streamx

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"

	"github.com/oekit/pkg/contextx"
)

// Sequence 是单调递增的事件序号,业务可借此判断丢包/重排。
// 0 表示未分配(由产出方填充:SliceSource 在 Next 时编号、Hub 在扇出时给
// 未带号的事件补号)。同一条流内全部事件连续递增——显式 ID 的事件同样
// 占号,序号不跳;缺省 ID(seq-N)虽由序号生成,但带显式 ID 的事件不改写
// ID,故 ID 序列会跳号:丢包/重排判断读 Sequence 字段,不要读 ID(#221)。
type Sequence uint64

// Event 是流式响应的最小数据单元,跨 SSE/WS/Chunked Transfer 通用。
//
//   - ID: SSE Last-Event-ID / WS 业务自定义;空表示不写入 id 字段。
//   - Type: SSE event / WS message type;空表示"message"默认。
//   - Data: 业务数据(序列化策略由 Sink 决定:JSON for SSE/WS,raw for chunked)。
//   - Retry: SSE retry 字段(毫秒)。⚠️ 当前 SSEStreamOp 适配层未暴露
//     retry 位,置值无效(2026-09-06 文档修正)。
//   - Sequence: 事件序号,0=未分配,由 SliceSource/Hub 填充(见 Sequence
//     类型文档);⚠️ 不上协议线格式(SSE 的 id 位仍用 ID)——端到端序号请
//     业务放进 Data(#221)。
type Event struct {
	ID    string
	Type  string
	Data  any
	Retry int
	// Sequence 事件序号(单调递增,0=未分配,由产出方填充,见 Sequence 类型文档)。
	Sequence Sequence
}

// ErrSinkClosed 表示 Sink 已关闭,Emit 返回它。
var ErrSinkClosed = errors.New("streamx: sink closed")

// ErrSourceClosed 表示 Source 已关闭,Next 返回它(#104)。
//
// 不复用 ErrSinkClosed:那是 **Sink** 语义的哨兵,而 Hub 正是靠
// errors.Is(err, ErrSinkClosed) 区分「源正常收尾」与「源坏了」(hub.go)——
// 一个源关闭时抛 Sink 的错误,会被 Hub 判成源故障。耗尽(io.EOF)与关闭
// (ErrSourceClosed)是两种不同的正常收尾,各有各的哨兵。
var ErrSourceClosed = errors.New("streamx: source closed")

// Source 是流式输出源抽象(拉模式)。Next 返回 io.EOF 或
// context.Canceled 表示流结束。
type Source interface {
	// Next 拉下一个事件;io.EOF 表示源耗尽。
	Next(ctx context.Context) (Event, error)
	// Close 释放源资源(Source 决定何时关)。
	//
	// Close(ctx) error 是矩阵硬规则「组件 Close 统一签名」的接口形态
	// (2026-12-10 第五波 BREAKING,0.x 允许):ctx 为关闭预算断面,
	// 即时关闭的实现可忽略(SliceSource 口径,方法注释声明)。
	Close(ctx context.Context) error
}

// Sink 是流式输出目标抽象(推模式)。Emit 把事件写到具体协议端
// (SSE / WS / chunked HTTP / 自定义)。
type Sink interface {
	// Emit 推一个事件;返回 error 表示推送失败(io.ErrClosedPipe 表示
	// 客户端断开)。
	Emit(ctx context.Context, ev Event) error
	// Close 关闭 sink,后续 Emit 返回 ErrSinkClosed。
	//
	// 实现须保证「关闭检查 + 写入」原子(#144):Close 与 Emit 并发交错
	// 时不得把事件写进已关底层流,交错后的 Emit 必须返回 ErrSinkClosed
	// 而非底层流错误——同构修法见 SSESink 与 wsutil.Outbox(#117)。
	//
	// Close(ctx) error 是矩阵硬规则「组件 Close 统一签名」的接口形态
	// (2026-12-10 第五波 BREAKING,0.x 允许):ctx 为关闭预算断面,
	// 当前实现族无 ctx 可中断的等待面(SSESink 的在途写等待是写锁
	// 互斥,非 ctx 感知——语义与旧版一致),断面为后续预算化预留。
	Close(ctx context.Context) error
}

// SliceSource 把内存切片包装成 Source,适合测试和简单 case。
type SliceSource struct {
	mu    sync.Mutex
	evs   []Event
	idx   int
	seq   Sequence
	once  sync.Once
	close chan struct{}
}

// NewSliceSource 从事件列表构造 Source,事件会被 emit 0..N-1 次。
func NewSliceSource(evs []Event) *SliceSource {
	return &SliceSource{
		evs:   evs,
		close: make(chan struct{}),
	}
}

// Next 实现 Source。
//
// 哨兵按接口契约(#104):耗尽返回 io.EOF,
// 关闭后返回 ErrSourceClosed——此前耗尽返回自定义哨兵、关闭却抛 **Sink**
// 语义的 ErrSinkClosed,按 `err == io.EOF` 写的消费方拿不到终止信号,
// Hub 也把「源正常关闭」判成了源故障。
//
// nil ctx 按 context.Background 处理(同仓 nats/sshx/wsutil 的 nil ctx 兜底
// 口径,#79/#101/#159):下面 select 的 <-ctx.Done() 传 nil 直接 panic。
func (s *SliceSource) Next(ctx context.Context) (Event, error) {
	ctx = contextx.OrBackground(ctx)
	select {
	case <-ctx.Done():
		return Event{}, ctx.Err()
	case <-s.close:
		return Event{}, ErrSourceClosed
	default:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idx >= len(s.evs) {
		return Event{}, io.EOF
	}
	ev := s.evs[s.idx]
	s.idx++
	s.seq++
	if ev.ID == "" {
		ev.ID = sequenceToID(s.seq)
	}
	// 连续编号(#221):显式 ID 的事件同样占号——序号对全部事件 1..N 不跳,
	// 丢包判断读 Sequence;ID 只在未显式指定时按号生成(可能跳号)。
	if ev.Sequence == 0 {
		ev.Sequence = s.seq
	}
	return ev, nil
}

// Close 实现 Source。
//
// 幂等:重复 Close 只关一次通道,返回 nil。关闭是即时通道 close,
// ctx 当前无等待面可中断(接口注释的预算断面在此实现上恒空转)。
func (s *SliceSource) Close(_ context.Context) error {
	s.once.Do(func() { close(s.close) })
	return nil
}

// （历史别名 ErrStreamExhausted = io.EOF 已于 v0.11.0 删除——Source 契约
// 口径唯一：耗尽即 io.EOF，#104。）

// sequenceToID 把 Sequence 转成"seq-N"格式的字符串 ID。
func sequenceToID(s Sequence) string {
	const digits = "0123456789"
	if s == 0 {
		return "seq-0"
	}
	var buf [20]byte
	i := len(buf)
	for s > 0 {
		i--
		buf[i] = digits[s%10]
		s /= 10
	}
	return "seq-" + string(buf[i:])
}

// MarshalEvent 把 Event.Data 序列化成 []byte(默认 JSON)。Sink 实现可
// 用这个 helper 走统一 JSON 编码。
func MarshalEvent(ev Event) ([]byte, error) {
	if raw, ok := ev.Data.([]byte); ok {
		return raw, nil
	}
	if s, ok := ev.Data.(string); ok {
		return []byte(s), nil
	}
	return json.Marshal(ev.Data)
}
