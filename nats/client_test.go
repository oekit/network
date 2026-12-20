package nats

import (
	"context"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
)

func TestOptions(t *testing.T) {
	o := options{}
	WithName("test-svc")(&o)
	if o.name != "test-svc" {
		t.Errorf("expected name 'test-svc', got %q", o.name)
	}

	WithReconnectWait(5 * time.Second)(&o)
	if o.reconnectWait != 5*time.Second {
		t.Errorf("expected 5s, got %v", o.reconnectWait)
	}

	WithMaxReconnects(10)(&o)
	if o.maxReconnects != 10 {
		t.Errorf("expected 10, got %d", o.maxReconnects)
	}
}

func TestOptions_Defaults(t *testing.T) {
	o := options{
		reconnectWait: 2 * time.Second,
		maxReconnects: -1,
	}
	if o.reconnectWait != 2*time.Second {
		t.Errorf("expected 2s default, got %v", o.reconnectWait)
	}
	if o.maxReconnects != -1 {
		t.Errorf("expected -1 default, got %d", o.maxReconnects)
	}
}

func TestOptions_Callbacks(t *testing.T) {
	var disconnectCalled, reconnectCalled, closeCalled bool

	o := options{}
	WithDisconnectHandler(func(c *nats.Conn, err error) {
		disconnectCalled = true
	})(&o)
	WithReconnectHandler(func(c *nats.Conn) {
		reconnectCalled = true
	})(&o)
	WithCloseHandler(func(c *nats.Conn) {
		closeCalled = true
	})(&o)

	if o.onDisconnect == nil {
		t.Error("expected onDisconnect set")
	}
	if o.onReconnect == nil {
		t.Error("expected onReconnect set")
	}
	if o.onClose == nil {
		t.Error("expected onClose set")
	}

	o.onDisconnect(nil, nil)
	o.onReconnect(nil)
	o.onClose(nil)

	if !disconnectCalled {
		t.Error("expected disconnect called")
	}
	if !reconnectCalled {
		t.Error("expected reconnect called")
	}
	if !closeCalled {
		t.Error("expected close called")
	}
}

func TestNewClient_BadURL(t *testing.T) {
	_, err := NewClient("nats://invalid:99999")
	if err == nil {
		t.Error("expected error for invalid URL")
	}
}

// --- #371：WithConnectTimeout / WithPingInterval 装配与真连冒烟 ---

func TestOptions_ConnectTimeoutAndPingInterval(t *testing.T) {
	o := options{}
	WithConnectTimeout(7 * time.Second)(&o)
	WithPingInterval(30 * time.Second)(&o)
	if o.connectTimeout != 7*time.Second {
		t.Errorf("expected connectTimeout 7s, got %v", o.connectTimeout)
	}
	if o.pingInterval != 30*time.Second {
		t.Errorf("expected pingInterval 30s, got %v", o.pingInterval)
	}

	// 零值 = 未提供：装配载体保持零值，NewClient 不覆盖上游缺省（2s/2min）
	zero := options{}
	WithConnectTimeout(0)(&zero)
	WithPingInterval(0)(&zero)
	if zero.connectTimeout != 0 || zero.pingInterval != 0 {
		t.Errorf("zero option must leave the knob unset, got %v/%v", zero.connectTimeout, zero.pingInterval)
	}
}

// TestNewClient_WithConnectTimeoutAndPingInterval 真连冒烟：两个旋钮显式
// 提供时不改变连接成立的事实（嵌入式服务，随机端口）。
func TestNewClient_WithConnectTimeoutAndPingInterval(t *testing.T) {
	portOpts := natsserver.DefaultTestOptions
	portOpts.Port = -1
	srv := natsserver.RunServer(&portOpts)
	t.Cleanup(func() { srv.Shutdown() })

	c, err := NewClient(
		srv.ClientURL(),
		WithConnectTimeout(5*time.Second),
		WithPingInterval(30*time.Second),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	if !c.IsConnected() {
		t.Fatal("expected connected client")
	}
}
