package peercred

import "testing"

// TestNilCtxFailClosed 口径：nil ctx 不得 panic。
//
//   - PeerUIDFromContext(nil) 走 fail-closed：返回 (0, false)，按不可信处理；
//   - WithPeerUID(nil, uid) 把 nil 兜底为 context.Background（口径单源 contextx.OrBackground）。
func TestNilCtxFailClosed(t *testing.T) {
	t.Run("PeerUIDFromContext(nil)", func(t *testing.T) {
		uid, ok := PeerUIDFromContext(nil) //nolint:staticcheck // 故意传 nil 验证 fail-closed 兜底
		if uid != 0 || ok {
			t.Errorf("PeerUIDFromContext(nil) = (%d, %v)，期望 (0, false)（fail-closed）", uid, ok)
		}
	})

	t.Run("WithPeerUID(nil, uid)", func(t *testing.T) {
		ctx := WithPeerUID(nil, 4242) //nolint:staticcheck // 故意传 nil 验证兜底为 Background
		if ctx == nil {
			t.Fatal("WithPeerUID(nil, 4242) 返回 nil ctx")
		}
		uid, ok := PeerUIDFromContext(ctx)
		if !ok || uid != 4242 {
			t.Errorf("PeerUIDFromContext(WithPeerUID(nil, 4242)) = (%d, %v)，期望 (4242, true)", uid, ok)
		}
	})
}
