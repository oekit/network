package nats

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go/jetstream"
)

// newJetStreamTestClient starts an embedded NATS server with JetStream
// enabled on a random port. The server is torn down via t.Cleanup.
func newJetStreamTestClient(t *testing.T) *Client {
	t.Helper()
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir() // required when JetStream is enabled
	srv := natsserver.RunServer(&opts)
	t.Cleanup(func() { srv.Shutdown() })

	c, err := NewClient(srv.ClientURL(),
		WithName("ekit-nats-js-test"),
		WithMaxReconnects(0),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// TestJetStream_NewJetStream_NotNil covers the NewJetStream constructor.
// A bare call should return a non-nil client; we don't open a stream here
// to keep this test cheap.
func TestJetStream_NewJetStream_NotNil(t *testing.T) {
	c := newJetStreamTestClient(t)

	js, err := c.NewJetStream()
	if err != nil {
		t.Fatalf("NewJetStream: %v", err)
	}
	if js == nil {
		t.Fatal("NewJetStream returned nil without error")
	}
}

// TestJetStream_CreateStream_ThenIdempotent covers the CreateStream
// happy path AND the "stream already exists" idempotent return. The
// second call must not return an error — production callers rely on
// this to safely call CreateStream at boot.
func TestJetStream_CreateStream_ThenIdempotent(t *testing.T) {
	c := newJetStreamTestClient(t)
	js, err := c.NewJetStream()
	if err != nil {
		t.Fatalf("NewJetStream: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	streamName := "TEST_JS_STREAM_1"
	if createErr := js.CreateStream(ctx, streamName, "test.js.>"); createErr != nil {
		t.Fatalf("CreateStream (first): %v", createErr)
	}
	// Second call must be a no-op (idempotent).
	if createErr := js.CreateStream(ctx, streamName, "test.js.>"); createErr != nil {
		t.Errorf("CreateStream (second, idempotent) returned error: %v", createErr)
	}

	// Stream lookup must succeed and reflect the configured subjects.
	stream, err := js.Stream(ctx, streamName)
	if err != nil {
		t.Fatalf("Stream lookup: %v", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream.Info: %v", err)
	}
	if info.Config.Name != streamName {
		t.Errorf("expected stream name %q, got %q", streamName, info.Config.Name)
	}
}

// TestJetStream_PublishAndConsume_EndToEnd covers the publish → consume
// round trip through the push-mode Consume API. Exercises CreateStream,
// CreateOrUpdateConsumer, Consume callback, and ack-on-success path.
func TestJetStream_PublishAndConsume_EndToEnd(t *testing.T) {
	c := newJetStreamTestClient(t)
	js, err := c.NewJetStream()
	if err != nil {
		t.Fatalf("NewJetStream: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	streamName := "TEST_JS_STREAM_2"
	if createErr := js.CreateStream(ctx, streamName, "test.js.publish.>"); createErr != nil {
		t.Fatalf("CreateStream: %v", createErr)
	}

	ack, err := js.Publish(ctx, "test.js.publish.one", []byte("hello"))
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if ack == nil || ack.Sequence == 0 {
		t.Errorf("expected non-zero PubAck sequence, got %+v", ack)
	}

	// Consume in a goroutine; stop the consumer when the message arrives.
	got := make(chan string, 1)
	consumeCtx, stop := context.WithCancel(ctx)
	defer stop()

	cc, err := js.Consume(consumeCtx, streamName, "consumer-1", func(msg jetstream.Msg) {
		select {
		case got <- string(msg.Data()):
		default:
		}
		_ = msg.Ack()
		stop()
	})
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	stopOnCleanup(t, cc)

	select {
	case s := <-got:
		if s != "hello" {
			t.Errorf("expected %q, got %q", "hello", s)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for JetStream Consume callback")
	}
}

// TestJetStream_Fetch_EndToEnd uses the simpler Fetch API (pull mode,
// batch read) to verify that messages we publish land in the stream and
// can be retrieved. Covers Publish / Fetch / CreateOrUpdateConsumer.
func TestJetStream_Fetch_EndToEnd(t *testing.T) {
	c := newJetStreamTestClient(t)
	js, err := c.NewJetStream()
	if err != nil {
		t.Fatalf("NewJetStream: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	streamName := "TEST_JS_STREAM_3"
	if createErr := js.CreateStream(ctx, streamName, "test.js.fetch.>"); createErr != nil {
		t.Fatalf("CreateStream: %v", createErr)
	}

	for i := 1; i <= 3; i++ {
		if _, pubErr := js.Publish(ctx, "test.js.fetch.one", []byte("m")); pubErr != nil {
			t.Fatalf("Publish %d: %v", i, pubErr)
		}
	}

	batch, err := js.Fetch(ctx, streamName, "consumer-1", 10,
		jetstream.FetchMaxWait(500*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	count := 0
	for msg := range batch.Messages() {
		count++
		_ = msg
	}
	if err := batch.Error(); err != nil {
		t.Errorf("batch.Error: %v", err)
	}
	if count != 3 {
		t.Errorf("expected 3 messages from Fetch, got %d", count)
	}
}

// TestJetStream_DeleteStream covers the DeleteStream happy path. After
// delete, Stream lookup must fail.
func TestJetStream_DeleteStream(t *testing.T) {
	c := newJetStreamTestClient(t)
	js, err := c.NewJetStream()
	if err != nil {
		t.Fatalf("NewJetStream: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	streamName := "TEST_JS_STREAM_4"
	if createErr := js.CreateStream(ctx, streamName, "test.js.del.>"); createErr != nil {
		t.Fatalf("CreateStream: %v", createErr)
	}
	if err := js.DeleteStream(ctx, streamName); err != nil {
		t.Errorf("DeleteStream: %v", err)
	}
	if _, err := js.Stream(ctx, streamName); err == nil {
		t.Error("expected Stream lookup to fail after DeleteStream, got nil")
	}
}

// TestJetStream_PublishJSON_MarshalError covers the unmarshalable value
// short-circuit in PublishJSON. Must return an error before touching
// the network.
func TestJetStream_PublishJSON_MarshalError(t *testing.T) {
	c := newJetStreamTestClient(t)
	js, err := c.NewJetStream()
	if err != nil {
		t.Fatalf("NewJetStream: %v", err)
	}

	_, err = js.PublishJSON(context.Background(), "test.js.bad", make(chan int))
	if err == nil {
		t.Fatal("expected marshal error for chan value, got nil")
	}
}

// TestJetStream_Publish_NilContext 回归（#79）：JetStream 的 Publish 系列对
// nil ctx 兜底 context.Background（与 Client.Publish 口径一致）。兜底是
// Background 而非「吞掉消息」：nil ctx 发布须拿到真实的 PubAck。
func TestJetStream_Publish_NilContext(t *testing.T) {
	c := newJetStreamTestClient(t)
	js, err := c.NewJetStream()
	if err != nil {
		t.Fatalf("NewJetStream: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	streamName := "TEST_JS_NILCTX"
	if createErr := js.CreateStream(ctx, streamName, "nilctx.js.>"); createErr != nil {
		t.Fatalf("CreateStream: %v", createErr)
	}

	// 类型化的 nil（而非字面 nil）：staticcheck SA1012 拦字面 nil 传参，
	// 而 nil 值的 context.Context 变量在运行时就是 nil 接口——回归语义不变。
	var nilCtx context.Context
	ack, err := js.Publish(nilCtx, "nilctx.js.one", []byte("hello"))
	if err != nil {
		t.Fatalf("Publish(nil ctx): %v", err)
	}
	if ack == nil || ack.Stream != streamName {
		t.Errorf("expected PubAck on stream %s, got %+v", streamName, ack)
	}

	ack2, err := js.PublishJSON(nilCtx, "nilctx.js.two", map[string]int{"n": 1})
	if err != nil {
		t.Fatalf("PublishJSON(nil ctx): %v", err)
	}
	if ack2 == nil || ack2.Stream != streamName {
		t.Errorf("expected PubAck on stream %s, got %+v", streamName, ack2)
	}
}

type countingJetStream struct {
	jetstream.JetStream
	streamCalls   atomic.Int32
	consumerCalls atomic.Int32
	createCalls   atomic.Int32
}

func (c *countingJetStream) Stream(ctx context.Context, stream string) (jetstream.Stream, error) {
	c.streamCalls.Add(1)
	s, err := c.JetStream.Stream(ctx, stream)
	if err != nil {
		return nil, err
	}
	return &countingStream{Stream: s, parent: c}, nil
}

type countingStream struct {
	jetstream.Stream
	parent *countingJetStream
}

func (s *countingStream) Consumer(ctx context.Context, consumer string) (jetstream.Consumer, error) {
	s.parent.consumerCalls.Add(1)
	return s.Stream.Consumer(ctx, consumer)
}

func (s *countingStream) CreateOrUpdateConsumer(ctx context.Context, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	s.parent.createCalls.Add(1)
	return s.Stream.CreateOrUpdateConsumer(ctx, cfg)
}

// TestJetStream_ConsumerCache_SingleSetupAcrossFetches 验证 #296 消费者句柄缓存：
// 1. 连续 N 次 Fetch 只发生 1 次建立期 Stream()+Consumer() 查询（零重复控制面 RTT）；
// 2. 消费者被服务端删除后，使用期报 NotFound 时触发懒恢复重建；
// 3. Client.Close 后本地消费者缓存被清空。
func TestJetStream_ConsumerCache_SingleSetupAcrossFetches(t *testing.T) {
	c := newJetStreamTestClient(t)
	js, err := c.NewJetStream()
	if err != nil {
		t.Fatalf("NewJetStream: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const (
		streamName   = "TEST_JS_CACHE"
		consumerName = "cache-c1"
		fetchRounds  = 5
	)
	if err = js.CreateStream(ctx, streamName, "cache.js.>"); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	for i := 0; i < fetchRounds; i++ {
		if _, err = js.Publish(ctx, "cache.js.one", []byte("msg")); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}

	counter := &countingJetStream{JetStream: js.js}
	js.js = counter

	for i := 0; i < fetchRounds; i++ {
		batch, fetchErr := js.Fetch(ctx, streamName, consumerName, 1, jetstream.FetchMaxWait(time.Second))
		if fetchErr != nil {
			t.Fatalf("Fetch #%d: %v", i+1, fetchErr)
		}
		got := 0
		for msg := range batch.Messages() {
			got++
			if ackErr := msg.Ack(); ackErr != nil {
				t.Errorf("Fetch #%d Ack: %v", i+1, ackErr)
			}
		}
		if err = batch.Error(); err != nil {
			t.Fatalf("Fetch #%d batch.Error: %v", i+1, err)
		}
		if got != 1 {
			t.Fatalf("Fetch #%d got %d messages, want 1", i+1, got)
		}
	}

	if got := counter.streamCalls.Load(); got != 1 {
		t.Errorf("Stream() calls across %d Fetches = %d, want 1", fetchRounds, got)
	}
	if got := counter.consumerCalls.Load(); got != 1 {
		t.Errorf("Consumer() calls across %d Fetches = %d, want 1", fetchRounds, got)
	}
	if got := counter.createCalls.Load(); got != 1 {
		t.Errorf("CreateOrUpdateConsumer() calls across %d Fetches = %d, want 1", fetchRounds, got)
	}

	// 模拟服务端删除消费者：使用缓存句柄调 ConsumerInfo 应触发懒恢复重建。
	rawStream, err := counter.JetStream.Stream(ctx, streamName)
	if err != nil {
		t.Fatalf("raw Stream: %v", err)
	}
	if err = rawStream.DeleteConsumer(ctx, consumerName); err != nil {
		t.Fatalf("DeleteConsumer: %v", err)
	}

	info, err := js.ConsumerInfo(ctx, streamName, consumerName)
	if err != nil {
		t.Fatalf("ConsumerInfo after server delete (lazy recovery): %v", err)
	}
	if info.Config.Durable != consumerName {
		t.Errorf("recovered consumer Durable = %q, want %q", info.Config.Durable, consumerName)
	}
	if got := counter.streamCalls.Load(); got != 2 {
		t.Errorf("Stream() calls after lazy recovery = %d, want 2", got)
	}
	if got := counter.consumerCalls.Load(); got != 2 {
		t.Errorf("Consumer() calls after lazy recovery = %d, want 2", got)
	}
	if got := counter.createCalls.Load(); got != 2 {
		t.Errorf("CreateOrUpdateConsumer() calls after lazy recovery = %d, want 2", got)
	}

	// Client.Close 时必须清空缓存。
	if err = c.Close(ctx); err != nil {
		t.Fatalf("Client.Close: %v", err)
	}
	cachedCount := 0
	js.consumers.Range(func(_, _ any) bool {
		cachedCount++
		return true
	})
	if cachedCount != 0 {
		t.Errorf("consumer cache size after Close = %d, want 0", cachedCount)
	}
}
