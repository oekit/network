// Package nats 提供 NATS 消息队列客户端封装。
//
// 基于 nats-io/nats.go，为 ekit 微服务提供统一的 NATS 接入。
//
// # 核心特性
//
//   - 自动重连 + 重连回调
//   - Publish / Subscribe / QueueSubscribe
//   - Request / Reply（同步 RPC 模式）
//   - JSON 序列化/反序列化
//   - 优雅关闭（drain）
//   - JetStream：持久化消息 + 声明式流装配（EnsureStream，#122——流名/subjects/
//     存储/容量缺省单源，CreateOrUpdateStream 语义 + 存量流冲突修复文案）
//
// # 使用方式
//
//	// 连接
//	client, err := nats.NewClient("nats://localhost:4222",
//	    nats.WithName("my-service"),
//	    nats.WithReconnectWait(2*time.Second),
//	)
//	defer client.Close(context.Background()) // 0.x BREAKING（#83/#86）：原无参 Close() 移除
//
//	// 发布
//	err := client.Publish(ctx, "order.created", []byte(`{"id":1}`))
//
//	// 订阅（#167：Subscribe 无 ctx 参数，原文档示例多传了 ctx 照抄编译不过）
//	sub, err := client.Subscribe("order.created", func(msg *nats.Msg) {
//	    log.Printf("received: %s", string(msg.Data))
//	})
//	defer sub.Unsubscribe()
//
//	// Request/Reply
//	resp, err := client.Request(ctx, "user.get", []byte(`{"id":1}`), 5*time.Second)
//
// 生命周期: Experimental
package nats
