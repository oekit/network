package nats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
	pkgerrors "github.com/oekit/pkg/errors"
)

type consumerKey struct {
	stream   string
	consumer string
}

// JetStream 是 NATS JetStream v2 API 客户端封装。
// 使用新的 jetstream 包，提供持久化消息、至少一次投递保证、流和消费者管理。
//
// # 消费者句柄缓存（#296）
//
// Fetch / Next / Consume / Messages / ConsumerInfo 首次绑定 (stream, consumer)
// 后将 jetstream.Consumer 句柄缓存在本地，后续调用直接复用，避免高频拉取每次
// 额外发起 Stream() + Consumer() 两次网络 RTT。首次建立期仍执行存在性检查，
// 保持防覆盖与 durable 语义（#99）。
//
// 缓存失效条件：
//   - 懒恢复：使用缓存句柄期间收到 ErrConsumerNotFound / ErrConsumerDeleted /
//     ErrStreamNotFound 时，自动驱逐该条缓存并重新建立一次；
//   - 流删除：DeleteStream 时清理该流下全部缓存句柄；
//   - 显式更新：CreateOrUpdateConsumer 成功后刷新对应消费者缓存；
//   - 连接关闭：所属 Client.Close 时清空全部缓存句柄。
type JetStream struct {
	js jetstream.JetStream
	// clientName 是建链时 WithName 的值（可空）：EnsureStream 缺省流名的派生源（#122）。
	clientName string
	// consumers 缓存已绑定的 consumerKey -> jetstream.Consumer 句柄（#296）。
	consumers sync.Map
}

// RawJetStream 返回底层 nats.go jetstream.JetStream，供仍需要其完整 API
// （如临时 consumer 的 CreateConsumer）的迁移期消费方使用。
func (js *JetStream) RawJetStream() jetstream.JetStream {
	if js == nil {
		return nil
	}
	return js.js
}

// NewJetStream 创建 JetStream v2 客户端。
func (c *Client) NewJetStream() (*JetStream, error) {
	js, err := jetstream.New(c.conn)
	if err != nil {
		return nil, pkgerrors.Wrap(err, "nats jetstream")
	}
	ret := &JetStream{js: js, clientName: c.opts.name}
	c.registerCloseHook(ret.clearConsumerCache)
	return ret, nil
}

// CreateStream 创建流（如果不存在）。
// 仅在流确实不存在（ErrStreamNotFound）时创建；
// 瞬时错误原样返回，避免误判掩盖真实故障。
// nil ctx 按 context.Background 处理。
func (js *JetStream) CreateStream(ctx context.Context, name string, subjects ...string) error {
	ctx = ensureCtx(ctx)
	_, err := js.js.Stream(ctx, name)
	if err == nil {
		return nil
	}
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return pkgerrors.Wrapf(err, "nats: get stream %s", name)
	}

	_, err = js.js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     name,
		Subjects: subjects,
	})
	if err != nil {
		return pkgerrors.Wrapf(err, "nats: create stream %s", name)
	}
	log.Info("stream created", "name", name, "subjects", subjects)
	return nil
}

// 家族缺省常量（#122）：fuxi 三仓 310 行近同手搓的 stream 装配缺省值在此
// 单源化——某仓改 MaxAge 其余仓不跟随的漂移面就此收口。
const (
	// DefaultStreamMaxAge 是 EnsureStream 的缺省消息保留时长。
	DefaultStreamMaxAge = 72 * time.Hour
	// DefaultStreamMaxBytes 是 EnsureStream 的缺省流字节上限（512 MB）。
	DefaultStreamMaxBytes = 512 << 20
)

// StreamSpec 是 EnsureStream 的声明式流规格（#122）。
//
// 零值字段一律取库缺省——消费方只写与缺省不同的字段；fuxi 三仓的近同手搓
// （stream 名缺省、subjects 通配格式、Storage/Retention、MaxAge/MaxBytes）
// 逐字段收敛到 StreamConfig 的映射规则见各字段文档。
type StreamSpec struct {
	// Name 流名。空值时从客户端名（WithName）派生：非字母数字折叠为 '_'、
	// 统一大写、补 "_EVENTS" 后缀（fuxi-engine → FUXI_ENGINE_EVENTS，与
	// 三仓既成缺省同形）。客户端也未设 WithName 时显式报错——流名是持久化
	// 对象的主键，不静默兜底。
	Name string
	// Subjects 流的 subject 通配集。空值时取 Name+".>"（三仓一致的缺省形态）。
	Subjects []string
	// Storage 存储策略。零值即 FileStorage——nats.go 的常量是
	// `FileStorage = iota`（0）、`MemoryStorage`（1），0 就是 FileStorage，
	// 与「未设置」的判定（== 0）恰好同形（三仓缺省一致取 FileStorage）；
	// MemoryStorage(=1) 可直接传入本字段，与零值完全可区分（#219——本处
	// 曾误写「MemoryStorage 与零值同为 0」，与库事实相反）。
	Storage jetstream.StorageType
	// Retention 保留策略。零值即 LimitsPolicy（与库缺省一致）；显式
	// InterestPolicy / WorkQueuePolicy 直接生效。WorkQueue 存量流的不可原地
	// 更新冲突见 EnsureStream 的处置文案。
	Retention jetstream.RetentionPolicy
	// MaxAge 消息保留时长。零值取 DefaultStreamMaxAge。
	MaxAge time.Duration
	// MaxBytes 流字节上限。零值取 DefaultStreamMaxBytes；服务器原生「0=不限」
	// 的语义在本原语不可达（0 被解释为未设置），需要时用 CreateOrUpdateStream。
	MaxBytes int64
}

// EnsureStream 声明式流装配（#122）：确保一条业务流按 StreamSpec 存在——
// 不存在则创建，已存在则按 spec 原地更新（上游 CreateOrUpdateStream 语义）。
//
// 与 CreateStream 的关系：CreateStream 是「仅当不存在时创建」的窄原语（流已
// 存在时不动配置、无缺省派生）；EnsureStream 是声明式组合口——缺省派生
// （流名/subjects/Storage/Retention/MaxAge/MaxBytes，见 StreamSpec）+
// CreateOrUpdateStream + 存量流冲突修复文案，fuxi 三仓 310 行近同手搓的装配
// 知识在此单源。
//
// WorkQueue 存量冲突：服务端对存量流的若干维度不可原地变更（retention 到/
// 从 workqueue、storage 类型变更、sealed 流等）。此类错误会附「需手动删除后
// 重启」的修复文案——删除会丢弃未消费消息，先确认消费水位。新增/删除 subject
// 对 WorkQueue 存量流同样受限（部分版本服务端直接拒绝），冲突时同样按文案处置。
//
// nil ctx 按 context.Background 处理。
func (js *JetStream) EnsureStream(ctx context.Context, spec StreamSpec) (jetstream.Stream, error) {
	ctx = ensureCtx(ctx)

	name := spec.Name
	if name == "" {
		if js.clientName == "" {
			return nil, errors.New("nats: EnsureStream: 流名必填——StreamSpec.Name 为空且客户端未设 WithName，无从派生缺省流名")
		}
		name = derivedStreamName(js.clientName)
	}
	subjects := spec.Subjects
	if len(subjects) == 0 {
		subjects = []string{name + ".>"}
	}

	cfg := jetstream.StreamConfig{
		Name:      name,
		Subjects:  subjects,
		Storage:   spec.Storage,
		Retention: spec.Retention,
		MaxAge:    spec.MaxAge,
		MaxBytes:  spec.MaxBytes,
	}
	// 零值 = 家族缺省（#122）：缺省常量集中一处，语义见 StreamSpec 字段文档。
	// Storage 这条在 nats.go 现行常量下是恒等写（FileStorage 即 0，#219）：
	// 保留只为把缺省显式落进 cfg，日志/对账一眼看出最终取值，不是「归一化
	// 一个与零值不同的值」。
	if cfg.Storage == 0 {
		cfg.Storage = jetstream.FileStorage
	}
	if cfg.MaxAge <= 0 {
		cfg.MaxAge = DefaultStreamMaxAge
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = DefaultStreamMaxBytes
	}

	s, err := js.js.CreateOrUpdateStream(ctx, cfg)
	if err != nil {
		// 存量流冲突处置（#122，三仓各自的修复文案上移库层单源）：区分
		// 「流存在但更新被拒」与「流不存在的创建失败」——前者是配置冲突
		// （上游 CreateOrUpdateStream 的原地更新被服务端校验拒绝），补修复
		// 文案；后者原样上抛，不掩盖真实故障。
		if _, getErr := js.js.Stream(ctx, name); getErr == nil {
			return nil, fmt.Errorf("nats: update stream %s: %w（存量流配置冲突，不可原地更新——常见于 retention 到/从 workqueue、storage 类型变更；需手动删除该流后重启，删除会丢弃未消费消息，先确认消费水位）", name, err)
		}
		return nil, pkgerrors.Wrapf(err, "nats: create/update stream %s", name)
	}
	log.Info("stream ensured", "name", name, "subjects", subjects)
	return s, nil
}

// derivedStreamName 从客户端名（WithName）派生缺省流名（#122）：非字母数字
// 折叠为 '_'、统一大写、补 "_EVENTS" 后缀，与三仓既成缺省（FUXI_ENGINE_EVENTS
// 等）同形。
func derivedStreamName(clientName string) string {
	var b strings.Builder
	b.Grow(len(clientName) + len("_EVENTS"))
	for _, r := range clientName {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r - 32)
		case (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	b.WriteString("_EVENTS")
	return b.String()
}

// Stream 获取流。
// nil ctx 按 context.Background 处理。
func (js *JetStream) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	return js.js.Stream(ensureCtx(ctx), name)
}

// DeleteStream 删除流。
// 删除成功后会清理该流下已缓存的消费者句柄（#296）。
// nil ctx 按 context.Background 处理。
func (js *JetStream) DeleteStream(ctx context.Context, name string) error {
	if err := js.js.DeleteStream(ensureCtx(ctx), name); err != nil {
		return err
	}
	js.invalidateStreamConsumers(name)
	return nil
}

// Publish 发布消息到 JetStream 流。
// nil ctx 按 context.Background 处理。
func (js *JetStream) Publish(ctx context.Context, subject string, data []byte, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	ctx = contextx.OrBackground(ctx)
	ack, err := js.js.Publish(ctx, subject, data, opts...)
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "nats: jetstream publish %s", subject)
	}
	return ack, nil
}

// PublishJSON 发布 JSON 消息到 JetStream 流。
// nil ctx 按 context.Background 处理。
func (js *JetStream) PublishJSON(ctx context.Context, subject string, v any, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "nats: marshal")
	}
	return js.Publish(ctx, subject, data, opts...)
}

// CreateOrUpdateConsumer 创建或更新消费者。
// 成功后会刷新对应消费者句柄缓存（#296）。
// nil ctx 按 context.Background 处理。
func (js *JetStream) CreateOrUpdateConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	ctx = ensureCtx(ctx)
	s, err := js.js.Stream(ctx, stream)
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "nats: get stream %s", stream)
	}
	cons, err := s.CreateOrUpdateConsumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	name := cfg.Name
	if name == "" {
		name = cfg.Durable
	}
	if name != "" {
		js.consumers.Store(consumerKey{stream: stream, consumer: name}, cons)
	}
	return cons, nil
}

// isConsumerGone 判断错误是否表示缓存的消费者或所属流已不存在/被删除，
// 需要驱逐缓存并触发懒恢复重建（#296）。
func isConsumerGone(err error) bool {
	return errors.Is(err, jetstream.ErrConsumerNotFound) ||
		errors.Is(err, jetstream.ErrConsumerDeleted) ||
		errors.Is(err, jetstream.ErrStreamNotFound)
}

func (js *JetStream) invalidateConsumer(stream, consumer string) {
	js.consumers.Delete(consumerKey{stream: stream, consumer: consumer})
}

func (js *JetStream) invalidateStreamConsumers(stream string) {
	js.consumers.Range(func(k, _ any) bool {
		if ck, ok := k.(consumerKey); ok && ck.stream == stream {
			js.consumers.Delete(k)
		}
		return true
	})
}

func (js *JetStream) clearConsumerCache() {
	js.consumers.Range(func(k, _ any) bool {
		js.consumers.Delete(k)
		return true
	})
}

// getOrCreateConsumer 获取已缓存或已有的消费者句柄，不存在时才创建（#296）。
//
// 首次建立期仍执行 Stream() + Consumer() 存在性检查，避免 CreateOrUpdateConsumer
// 覆盖已有消费者的配置（DeliverPolicy、AckPolicy 等）并确保新建为 durable（#99）；
// 绑定成功后写入本地句柄缓存，后续调用零控制面 RTT 直接复用。
// 返回值 fromCache 表示是否命中缓存，供调用方在收到 NotFound/Deleted 时决定是否
// 驱逐缓存并懒恢复重试一次。
func (js *JetStream) getOrCreateConsumer(ctx context.Context, stream, consumer string) (jetstream.Consumer, bool, error) {
	key := consumerKey{stream: stream, consumer: consumer}
	if cached, ok := js.consumers.Load(key); ok {
		return cached.(jetstream.Consumer), true, nil
	}

	s, err := js.js.Stream(ctx, stream)
	if err != nil {
		return nil, false, pkgerrors.Wrapf(err, "nats: get stream %s", stream)
	}
	// 先尝试获取已有消费者
	cons, err := s.Consumer(ctx, consumer)
	if err == nil {
		js.consumers.Store(key, cons)
		return cons, false, nil
	}
	// 仅在消费者确实不存在时创建；瞬时错误（网络抖动等）若误判为
	// "不存在" 会以默认配置重建消费者，导致已有 DeliverPolicy 丢失、
	// 整条流重新投递
	if !errors.Is(err, jetstream.ErrConsumerNotFound) {
		return nil, false, pkgerrors.Wrapf(err, "nats: get consumer %s", consumer)
	}
	// 不存在则创建。必须建 **durable** 消费者（#99）：只给 Name 时服务端按
	// 临时（ephemeral）消费者处理，强制 InactiveThreshold=5s（nats-server 的
	// JsDeleteWaitTimeDefault，每次拉取重置计时）——空闲约 5 秒即被服务端
	// 删除；下次调用 ErrConsumerNotFound ⇒ 按默认配置重建 ⇒ ack 水位丢失、
	// 整条流重新投递。Durable 与 Name 必须相等（上游 nats.go 的约束），
	// durable 消费者不受空闲回收。
	cons, err = s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Name:    consumer,
		Durable: consumer,
	})
	if err != nil {
		return nil, false, err
	}
	js.consumers.Store(key, cons)
	return cons, false, nil
}

// withConsumer 获取消费者句柄并执行 op；若命中缓存且 op 返回 NotFound/Deleted
// 类错误，则驱逐缓存并懒恢复重建消费者后重试一次（#296）。
func withConsumer[T any](ctx context.Context, js *JetStream, stream, consumer string, op func(jetstream.Consumer) (T, error)) (T, error) {
	var zero T
	cons, fromCache, err := js.getOrCreateConsumer(ctx, stream, consumer)
	if err != nil {
		return zero, pkgerrors.Wrapf(err, "nats: get consumer %s", consumer)
	}
	res, err := op(cons)
	if err != nil && fromCache && isConsumerGone(err) {
		js.invalidateConsumer(stream, consumer)
		cons, _, err = js.getOrCreateConsumer(ctx, stream, consumer)
		if err != nil {
			return zero, pkgerrors.Wrapf(err, "nats: get consumer %s", consumer)
		}
		return op(cons)
	}
	return res, err
}

// safeJetMsgHandler 把用户 handler 的调用包进 panic 收编层（#166/#180，
// 口径与 client.go safeMsgHandler 同源）。
//
// 为什么必须有：Consume 的 handler 跑在 nats.go jetstream 包的内部派发
// goroutine 里，上游全 jetstream 包零 recover（pull.go/push.go 直接
// handler(msg)）——用户 handler 一个 panic（外部不可信载荷语义残缺、nil
// 解引用是最常见形态）就穿透到 goroutine 顶，整个进程连同其上所有订阅、
// 所有在途请求一并消灭。core NATS 侧 Subscribe/QueueSubscribe 已按 #145
// 收编（safeMsgHandler），JetStream 面是同一契约的漏网，本条补齐。
//
// panic 值经 pkg/errors.Recovered 单源收编（#180，与 client.go
// recoverMsgHandler 同一转换点）：error 身份不丢、栈与类型信息恒在场；
// 日志字段名走 logx.ErrKey 单源——此前 fmt.Sprintf("%v", r) 把 panic 值
// 拍平成纯文本，身份与栈双丢。
//
// 消息 fate 跟随消费者的 AckPolicy：自动 ACK 配置下 SDK 在 handler 正常
// 返回后 ACK——收编后该条消息按已处理丢弃留痕；显式 ACK 配置下未 ACK 的
// 消息按 AckWait 重投（毒丸消息由业务侧的重试上限/死信兜底）。
//
// 就地 recover 而非 async.GoSafe（另起 goroutine）：SDK 对同一消费者的
// 消息派发是串行的，换 goroutine 会把串行语义变成并发——handler 里的
// 非线程安全状态会从「安全」变「竞态」。禁止裸 go func 的约束（AGENTS.md）
// 管的是启动 goroutine，这里不启动。
func safeJetMsgHandler(stream, consumer string, handler jetstream.MessageHandler) jetstream.MessageHandler {
	return func(msg jetstream.Msg) {
		if err := recoverMsgHandler(func() { handler(msg) }); err != nil {
			log.Error("jetstream handler panic recovered",
				"stream", stream, "consumer", consumer,
				logx.ErrKey, err)
		}
	}
}

// Consume 消费消息（推模式，自动管理 ACK）。
// 返回 ConsumeContext，调用 Stop() 停止消费。
//
// handler 的 panic 被就地收编（#166，口径同 Subscribe/#145）：Error 留痕，
// 消费者与进程存活；消息 fate 跟随消费者的 AckPolicy（见 safeJetMsgHandler）。
//
// ⚠️ ctx 只界「查/建消费者」阶段：上游 Consume 不收 ctx，消费一旦启动
// **只由返回的 ConsumeContext 的 Stop()/Drain() 停止**（#103 文档化口径，
// SDK 限制）。nil ctx 按 context.Background 处理。
func (js *JetStream) Consume(ctx context.Context, stream, consumer string, handler jetstream.MessageHandler, opts ...jetstream.PullConsumeOpt) (jetstream.ConsumeContext, error) {
	ctx = ensureCtx(ctx)
	wrapped := safeJetMsgHandler(stream, consumer, handler)
	return withConsumer(ctx, js, stream, consumer, func(cons jetstream.Consumer) (jetstream.ConsumeContext, error) {
		return cons.Consume(wrapped, opts...)
	})
}

// Fetch 获取指定数量的消息（拉模式）。
//
// ctx 界住**整个调用**（#103）：既界消费者查找，也经 jetstream.FetchContext
// 注入取消息阶段——ctx 取消/到期时取消息立即终止，不再挂在 SDK 的
// DefaultExpires（30s）上。delivery 阶段的取消原因经 batch.Error() 返回。
//
// 例外：调用方显式给 FetchMaxWait 时，上游禁止与 FetchContext 同用
// （ErrInvalidOption），此时以显式超时为准回退无 ctx 形态（SDK 限制，
// 取消息阶段最多等 FetchMaxWait）——见 fetchWithContext。
// nil ctx 按 context.Background 处理。
func (js *JetStream) Fetch(ctx context.Context, stream, consumer string, batchSize int, opts ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	ctx = ensureCtx(ctx)
	return withConsumer(ctx, js, stream, consumer, func(cons jetstream.Consumer) (jetstream.MessageBatch, error) {
		return fetchWithContext(ctx, cons, batchSize, opts...)
	})
}

// Next 获取下一条消息（拉模式，阻塞直到超时）。
//
// ctx 界住**整个调用**（#103）：同 Fetch，经 jetstream.FetchContext 注入
// 取消息阶段，取消不再等 30s 过期。例外口径同 Fetch（FetchMaxWait 优先）。
// nil ctx 按 context.Background 处理。
func (js *JetStream) Next(ctx context.Context, stream, consumer string, opts ...jetstream.FetchOpt) (jetstream.Msg, error) {
	ctx = ensureCtx(ctx)
	return withConsumer(ctx, js, stream, consumer, func(cons jetstream.Consumer) (jetstream.Msg, error) {
		return nextWithContext(ctx, cons, opts...)
	})
}

// Messages 创建消息迭代器（拉模式，持续消费）。
//
// ⚠️ ctx 只界「查/建消费者」阶段：上游 Messages 不收 ctx，迭代器一旦创建
// 只由返回的 MessagesContext 的 Stop()/Drain() 停止（#103 文档化口径，
// SDK 限制）。nil ctx 按 context.Background 处理。
func (js *JetStream) Messages(ctx context.Context, stream, consumer string) (jetstream.MessagesContext, error) {
	ctx = ensureCtx(ctx)
	return withConsumer(ctx, js, stream, consumer, func(cons jetstream.Consumer) (jetstream.MessagesContext, error) {
		return cons.Messages()
	})
}

// ConsumerInfo 获取消费者信息。
// nil ctx 按 context.Background 处理。
func (js *JetStream) ConsumerInfo(ctx context.Context, stream, consumer string) (*jetstream.ConsumerInfo, error) {
	ctx = ensureCtx(ctx)
	return withConsumer(ctx, js, stream, consumer, func(cons jetstream.Consumer) (*jetstream.ConsumerInfo, error) {
		return cons.Info(ctx)
	})
}

// StreamInfo 获取流信息。
// nil ctx 按 context.Background 处理。
func (js *JetStream) StreamInfo(ctx context.Context, stream string) (*jetstream.StreamInfo, error) {
	ctx = ensureCtx(ctx)
	s, err := js.js.Stream(ctx, stream)
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "nats: get stream %s", stream)
	}
	return s.Info(ctx)
}

// withFetchCtx 是 fetchWithContext/nextWithContext 的公共实现（#163，两份
// 近似孪生收敛为单点）：ctx.Err 预检 → 注入 jetstream.FetchContext(ctx)
// （#103：取消息立即响应取消/到期）→ 上游拒绝（FetchContext 与 FetchMaxWait
// 同用映射 ErrInvalidOption，或 deadline 恰在注入判定后过期）时复查 ctx：
// 已取消/到期立即返回取消原因，否则以调用方原始 opts 回退（显式超时为准，
// SDK 限制）。opName 只用于错误文案（fetch/next）；执行体 run 闭包自带
// consumer 与形态参数（Fetch 的 batchSize / Next）。
func withFetchCtx[T any](ctx context.Context, opName string, opts []jetstream.FetchOpt, run func(opts ...jetstream.FetchOpt) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, pkgerrors.Wrapf(err, "nats: %s cancelled", opName)
	}
	res, err := run(append([]jetstream.FetchOpt{jetstream.FetchContext(ctx)}, opts...)...)
	if errors.Is(err, jetstream.ErrInvalidOption) {
		// FetchMaxWait 冲突（或 deadline 恰在注入判定后过期）：ctx 已取消/
		// 到期则直接返回取消原因；否则回退调用方给的显式超时形态。
		if cerr := ctx.Err(); cerr != nil {
			return zero, pkgerrors.Wrapf(cerr, "nats: %s cancelled", opName)
		}
		return run(opts...)
	}
	return res, err
}

// fetchWithContext 把 ctx 注入取消息阶段（#103）：上游是
// jetstream.FetchContext(ctx)，取消息立即响应取消/到期。
// 注入与 FetchMaxWait 回退逻辑见 withFetchCtx（#163 单点）。
func fetchWithContext(ctx context.Context, cons jetstream.Consumer, batchSize int, opts ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	return withFetchCtx(ctx, "fetch", opts, func(fopts ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
		return cons.Fetch(batchSize, fopts...)
	})
}

// nextWithContext 同 fetchWithContext（#103）：单条形态，上游 Next 走同一
// fetchWithOpts 路径，FetchContext/Next 冲突口径一致。
func nextWithContext(ctx context.Context, cons jetstream.Consumer, opts ...jetstream.FetchOpt) (jetstream.Msg, error) {
	return withFetchCtx(ctx, "next", opts, cons.Next)
}

// PublishAsync 异步发布消息（批量发布，提高吞吐量）。
func (js *JetStream) PublishAsync(subject string, data []byte, opts ...jetstream.PublishOpt) (jetstream.PubAckFuture, error) {
	return js.js.PublishAsync(subject, data, opts...)
}

// PublishAsyncComplete 等待所有异步发布完成。
func (js *JetStream) PublishAsyncComplete() <-chan struct{} {
	return js.js.PublishAsyncComplete()
}
