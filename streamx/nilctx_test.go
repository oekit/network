package streamx

import (
	"context"
	"errors"
	"io"
	"testing"
)

// TestSliceSourceNextNilCtx 回归：SliceSource.Next 对 nil ctx 兜底归一
// Background（同仓 nats/sshx/wsutil 的 nil ctx 兜底口径）。旧实现首行
// select 里 <-ctx.Done() 对 nil interface 解引用直接 panic。
func TestSliceSourceNextNilCtx(t *testing.T) {
	var nilCtx context.Context
	src := NewSliceSource([]Event{{Type: "message", Data: "hello"}})
	defer src.Close(context.Background())

	ev, err := src.Next(nilCtx)
	if err != nil {
		t.Fatalf("Next(nil) err = %v, want nil", err)
	}
	if ev.Data != "hello" || ev.ID != "seq-1" {
		t.Fatalf("Next(nil) = %+v, want Data=hello ID=seq-1", ev)
	}
	if _, err := src.Next(nilCtx); !errors.Is(err, io.EOF) {
		t.Fatalf("Next(nil) after exhaust err = %v, want io.EOF", err)
	}
}

// nilCtxCapturingSource 记录 Next 收到的 ctx，用于断言 Hub.Run 归一后的
// 非 nil ctx 确实透传给 Source。
type nilCtxCapturingSource struct {
	gotCtx context.Context
	done   bool
}

func (s *nilCtxCapturingSource) Next(ctx context.Context) (Event, error) {
	s.gotCtx = ctx
	if s.done {
		return Event{}, io.EOF
	}
	s.done = true
	return Event{Type: "message", Data: "hello"}, nil
}
func (s *nilCtxCapturingSource) Close(context.Context) error { return nil }

// TestHubRunNilCtx 回归：Hub.Run 对 nil ctx 兜底归一 Background。旧实现
// 调度循环 select 里 <-ctx.Done() 对 nil interface 解引用直接 panic；
// 修复后正常扇出事件、源耗尽返回 nil，且 Source 收到非 nil ctx。
func TestHubRunNilCtx(t *testing.T) {
	var nilCtx context.Context
	hub := NewHub()
	src := &nilCtxCapturingSource{}
	sink := &fakeSink{}
	hub.AttachSource(src)
	hub.AttachSink(sink)

	if err := hub.Run(nilCtx); err != nil {
		t.Fatalf("Run(nil) err = %v, want nil", err)
	}
	if len(sink.events) != 1 || sink.events[0].Data != "hello" {
		t.Fatalf("sink events = %+v, want 1 event Data=hello", sink.events)
	}
	if src.gotCtx == nil {
		t.Fatal("Source.Next got nil ctx, want normalized non-nil ctx")
	}
}
