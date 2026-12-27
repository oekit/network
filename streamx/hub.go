package streamx

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"

	"github.com/oekit/concurrency/async"
	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
)

// hubLog 是 streamx hub 专用 logger(sink emit 失败留痕)。
var hubLog = logx.Delegating("streamx")

// Hub 协调 N 个 Source → N 个 Sink 的多对多转发。
// Run 阻塞直到 ctx 取消或所有 Source 耗尽/出错。
//
// 设计要点:
//   - 每 Source 一个拉取 goroutine 并发拉取,经无缓冲 channel 汇聚后由 Run
//     串行扇出到 Sink(#82 #85:长驻源的 Next 会阻塞等下一条事件,顺序读会
//     饿死后续源;每源至多一条在途事件 = 天然背压)
//   - 每 emit 到一个 Sink 是独立调用,任一失败仅记录不中断流
//   - Source/Sink 须在 Run 前 Attach:Run 启动时对两者做快照,Run 中途
//     Attach 的对本次 Run 不可见(2026-09-06 文档修正,原注释"可在 Run
//     前后动态 Attach"与实现不符)
type Hub struct {
	mu      sync.RWMutex
	sources []Source
	sinks   []Sink
	closed  bool
	// closeOnce 让 Close 的置位只执行一次（矩阵硬规则 R1「Close(ctx) error
	// + sync.Once 幂等」）——closed 的读写仍由 mu 保护，Once 只钉「置位
	// 动作单次发生」。
	closeOnce sync.Once
	// seq 给扇出时未带序号的事件补号(#221)。atomic 而非裸字段:补号发生在
	// Run 的串行扇出循环,但 Hub 可被多次 Run,序号必须跨 Run 单调不重复。
	seq atomic.Uint64
}

// NewHub 构造空 hub,业务调 AttachSource/AttachSink 装配。
func NewHub() *Hub {
	return &Hub{}
}

// AttachSource 挂一个 Source 到 hub,Hub 关闭后调用返回 false。
func (h *Hub) AttachSource(s Source) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	h.sources = append(h.sources, s)
	return true
}

// AttachSink 挂一个 Sink 到 hub,Hub 关闭后调用返回 false。
func (h *Hub) AttachSink(s Sink) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	h.sinks = append(h.sinks, s)
	return true
}

// Run 阻塞调度:从每个 Source 拉事件,fork 到所有 Sink。任一 Source
// 返回 io.EOF 或其他错误,该 Source 被跳过;ctx 取消时返回 ctx.Err();
// 没有 Source 的话立即返回 nil。
//
// 不同 Source 的事件没有全局排序保证(并发拉取,先到先扇出);
// 单个 Source 内部保持 Next 返回的顺序。
//
// 序号(#221):扇出时给未带 Sequence 的事件补号(本 Hub 单调递增),
// 已带号的透传不覆盖——多 Source 混用且各来源自带号时序号空间可能重叠,
// 按序号判断丢包请单 Source,或统一只由一方编号。
//
// nil ctx 按 context.Background 处理(同仓 nats/sshx/wsutil 的 nil ctx 兜底
// 口径,#79/#101/#159):Run 是阻塞调度入口,下面 select 的 <-ctx.Done()
// 以及转发给 Source.Next/Sink.Emit 的 ctx 都要非 nil,传 nil 直接 panic。
func (h *Hub) Run(ctx context.Context) error {
	ctx = contextx.OrBackground(ctx)
	h.mu.RLock()
	if len(h.sources) == 0 {
		h.mu.RUnlock()
		return nil
	}
	sources := make([]Source, len(h.sources))
	copy(sources, h.sources)
	sinks := make([]Sink, len(h.sinks))
	copy(sinks, h.sinks)
	h.mu.RUnlock()

	// 并发拉取（#82 #85）：轮询调度（#65）只救了「Next 返回快」的源——
	// 长驻源（SSE 聊天、事件流）的 Next 会阻塞等下一条事件，顺序轮到它时
	// 整个调度卡住，排在后面的源一条都转发不了，多源实际退化为单源。
	// 现在每个 Source 一个拉取 goroutine 并发 Next，结果经 events 汇聚后
	// 仍由本函数串行扇出到全部 Sink：
	//   - 无缓冲 events = 每源至多一条在途事件（天然背压，快源不淹没慢源）；
	//   - 扇出保持 #65/#67 语义：耗尽/出错的源退出、坏源跳过必留痕、
	//     单 sink 失败仅留痕不中断流。
	type pullResult struct {
		idx int
		ev  Event
		err error
	}
	events := make(chan pullResult)
	var pullWG sync.WaitGroup
	for i, src := range sources {
		pullWG.Add(1)
		async.GoSafe(func() {
			defer pullWG.Done()
			for {
				ev, err := src.Next(ctx)
				select {
				case events <- pullResult{idx: i, ev: ev, err: err}:
				case <-ctx.Done():
					return
				}
				if err != nil {
					return // 源耗尽/出错（或 ctx 取消）：本源退出
				}
			}
		})
	}
	// 全部拉取 goroutine 退出后关闭 done，结束下方调度循环。
	done := make(chan struct{})
	async.GoSafe(func() {
		pullWG.Wait()
		close(done)
	})

	for {
		select {
		case res := <-events:
			if res.err != nil {
				// #67：坏源跳过必须留痕（耗尽/关闭属正常收尾，不留痕）。
				// 正常收尾的哨兵按 #104 的契约口径：io.EOF与 ErrSourceClosed。不再豁免 ErrSinkClosed——
				// 那是 **Sink** 语义的哨兵，一个返回它的源就是坏了，该留痕。
				if !errors.Is(res.err, io.EOF) && !errors.Is(res.err, ErrSourceClosed) {
					hubLog.Warn("streamx source failed, skipping source",
						logx.ErrKey, res.err, "source_index", res.idx)
				}
				continue
			}
			// 未带号的事件补号(#221):扇出是单点,所有 sink 看到同一序号;
			// 已带号(如 SliceSource 已编的号)透传不覆盖。
			if res.ev.Sequence == 0 {
				res.ev.Sequence = Sequence(h.seq.Add(1))
			}
			for _, snk := range sinks {
				if err := snk.Emit(ctx, res.ev); err != nil {
					// 单 sink 失败继续(对应官方 MultiSink 的扇出语义),
					// 但必须留痕 — 原实现连注释说的"记录"都没有
					// (2026-09-06 复审修复)
					hubLog.Warn("streamx sink emit failed",
						logx.ErrKey, err, "event_type", res.ev.Type)
				}
			}
		case <-done:
			// 源全部耗尽/出错。ctx 恰在此窗口取消时沿用旧语义（旧实现
			// 每轮起始先查 ctx.Done）优先返回取消原因。
			return ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Close 关闭 hub,后续 Attach 返回 false。已注册的 Source/Sink 由
// 业务自行 Close;Hub 不主动关它们(避免重复关闭)。ctx 为矩阵 Close(ctx)
// 统一签名的断面——本实现置位即返回,无等待面。
func (h *Hub) Close(_ context.Context) error {
	h.closeOnce.Do(func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.closed = true
	})
	return nil
}
