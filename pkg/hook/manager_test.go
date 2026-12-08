package hook

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"golang.org/x/crypto/bcrypt"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

type dummyConnectHook struct {
	BaseHook
	connectCalled bool
	allowConnect  bool
}

func (d *dummyConnectHook) OnConnect(ctx *ClientContext, pkt *protocol.ConnectPacket) (bool, byte, error) {
	d.connectCalled = true
	if !d.allowConnect {
		return false, 0x05, errors.New("unauthorized connect")
	}
	return true, 0, nil
}

type dummyAuthorizeHook struct {
	BaseHook
	authCalled bool
	allowAuth  bool
}

func (d *dummyAuthorizeHook) OnAuthorize(ctx *ClientContext, action AuthAction, topic string) (bool, error) {
	d.authCalled = true
	if !d.allowAuth {
		return false, nil
	}
	return true, nil
}

type dummyPublishHook struct {
	BaseHook
	publishCalled bool
	dropPublish   bool
}

func (d *dummyPublishHook) OnPublish(ctx *ClientContext, pkt *protocol.PublishPacket) (bool, error) {
	d.publishCalled = true
	return d.dropPublish, nil
}

type dummyDeliveredHook struct {
	BaseHook
	deliveredCalled bool
}

func (d *dummyDeliveredHook) OnDelivered(ctx *ClientContext, pkt *protocol.PublishPacket) {
	d.deliveredCalled = true
}

type dummyDisconnectHook struct {
	BaseHook
	disconnectCalled bool
}

func (d *dummyDisconnectHook) OnDisconnect(ctx *ClientContext, err error) {
	d.disconnectCalled = true
}

func TestManager_GranularHookRegistration(t *testing.T) {
	mgr := NewManager()

	if mgr.HasHooks() {
		t.Fatal("expected HasHooks to be false initially")
	}
	if mgr.HasPublishHooks() {
		t.Fatal("expected HasPublishHooks to be false initially")
	}
	if mgr.HasAuthorizeHooks() {
		t.Fatal("expected HasAuthorizeHooks to be false initially")
	}

	// 1. Register a connect-only hook
	connHook := &dummyConnectHook{allowConnect: true}
	mgr.Register(connHook)

	if !mgr.HasHooks() {
		t.Fatal("expected HasHooks to be true after Register")
	}
	if mgr.HasPublishHooks() {
		t.Fatal("expected HasPublishHooks to be false for connect-only hook")
	}
	if mgr.HasAuthorizeHooks() {
		t.Fatal("expected HasAuthorizeHooks to be false for connect-only hook")
	}

	// 2. Register an authorize hook
	authHook := &dummyAuthorizeHook{allowAuth: true}
	mgr.Register(authHook)

	if !mgr.HasAuthorizeHooks() {
		t.Fatal("expected HasAuthorizeHooks to be true after registering AuthorizeHook")
	}
	if mgr.HasPublishHooks() {
		t.Fatal("expected HasPublishHooks to still be false")
	}

	// 3. Register a publish hook
	pubHook := &dummyPublishHook{dropPublish: false}
	mgr.Register(pubHook)

	if !mgr.HasPublishHooks() {
		t.Fatal("expected HasPublishHooks to be true after registering PublishHook")
	}
}

func TestManager_FireMethods(t *testing.T) {
	mgr := NewManager()

	connHook := &dummyConnectHook{allowConnect: true}
	authHook := &dummyAuthorizeHook{allowAuth: true}
	pubHook := &dummyPublishHook{dropPublish: false}
	delivHook := &dummyDeliveredHook{}
	discHook := &dummyDisconnectHook{}

	mgr.Register(connHook)
	mgr.Register(authHook)
	mgr.Register(pubHook)
	mgr.Register(delivHook)
	mgr.Register(discHook)

	clientCtx := NewClientContext("client-1", "user-1", "127.0.0.1:5000")

	// Test FireConnect
	allow, code, err := mgr.FireConnect(clientCtx, &protocol.ConnectPacket{ClientID: "client-1"})
	if !allow || code != 0 || err != nil || !connHook.connectCalled {
		t.Fatalf("FireConnect failed: allow=%v, code=%d, err=%v", allow, code, err)
	}

	// Test FireAuthorize
	allowAuth, err := mgr.FireAuthorize(clientCtx, AuthActionSubscribe, "sensor/data")
	if !allowAuth || err != nil || !authHook.authCalled {
		t.Fatalf("FireAuthorize failed: allow=%v, err=%v", allowAuth, err)
	}

	// Test FirePublish
	drop, err := mgr.FirePublish(clientCtx, &protocol.PublishPacket{Topic: "sensor/data"})
	if drop || err != nil || !pubHook.publishCalled {
		t.Fatalf("FirePublish failed: drop=%v, err=%v", drop, err)
	}

	// Test FireDelivered
	mgr.FireDelivered(clientCtx, &protocol.PublishPacket{Topic: "sensor/data"})
	if !delivHook.deliveredCalled {
		t.Fatal("FireDelivered was not called")
	}

	// Test FireDisconnect
	mgr.FireDisconnect(clientCtx, nil)
	if !discHook.disconnectCalled {
		t.Fatal("FireDisconnect was not called")
	}
}

func TestManager_Rejection(t *testing.T) {
	mgr := NewManager()

	connHook := &dummyConnectHook{allowConnect: false}
	authHook := &dummyAuthorizeHook{allowAuth: false}
	pubHook := &dummyPublishHook{dropPublish: true}

	mgr.Register(connHook)
	mgr.Register(authHook)
	mgr.Register(pubHook)

	clientCtx := NewClientContext("c1", "u1", "127.0.0.1:5000")

	allowConn, code, err := mgr.FireConnect(clientCtx, &protocol.ConnectPacket{})
	if allowConn || code != 0x05 || err == nil {
		t.Fatalf("expected connect rejection, got allow=%v, code=%d, err=%v", allowConn, code, err)
	}

	allowAuth, err := mgr.FireAuthorize(clientCtx, AuthActionPublish, "topic")
	if allowAuth || err != nil {
		t.Fatalf("expected auth rejection, got allow=%v, err=%v", allowAuth, err)
	}

	drop, err := mgr.FirePublish(clientCtx, &protocol.PublishPacket{})
	if !drop || err != nil {
		t.Fatalf("expected publish drop, got drop=%v, err=%v", drop, err)
	}
}

type dummyEnhancedAuthHook struct {
	BaseHook
	resp  *protocol.AuthPacket
	allow bool
	err   error
}

func (d *dummyEnhancedAuthHook) OnAuth(ctx *ClientContext, pkt *protocol.AuthPacket) (*protocol.AuthPacket, bool, error) {
	return d.resp, d.allow, d.err
}

type dummyCloserHook struct {
	BaseHook
	closed bool
	err    error
}

func (d *dummyCloserHook) Close() error {
	d.closed = true
	return d.err
}

func TestManager_DeliveredAuthAndCloserHooks(t *testing.T) {
	mgr := NewManager()

	if mgr.HasDeliveredHooks() {
		t.Fatal("expected HasDeliveredHooks to be false initially")
	}
	if mgr.HasAuthHooks() {
		t.Fatal("expected HasAuthHooks to be false initially")
	}

	deliv := &dummyDeliveredHook{}
	mgr.Register(deliv)
	if !mgr.HasDeliveredHooks() {
		t.Fatal("expected HasDeliveredHooks to be true after Register")
	}

	challenge := &protocol.AuthPacket{ReasonCode: protocol.ReasonContinueAuth}
	authH := &dummyEnhancedAuthHook{resp: challenge, allow: true}
	mgr.Register(authH)
	if !mgr.HasAuthHooks() {
		t.Fatal("expected HasAuthHooks to be true after Register")
	}

	ctx := NewClientContext("c1", "u1", "127.0.0.1:1234")
	resp, ok, err := mgr.FireAuth(ctx, &protocol.AuthPacket{ReasonCode: protocol.ReasonContinueAuth})
	if err != nil || !ok || resp != challenge {
		t.Fatalf("FireAuth challenge failed: resp=%+v ok=%v err=%v", resp, ok, err)
	}

	// Rejection case
	authH.allow = false
	authH.resp = &protocol.AuthPacket{ReasonCode: protocol.ReasonNotAuthorized}
	resp, ok, err = mgr.FireAuth(ctx, &protocol.AuthPacket{})
	if ok || err != nil || resp == nil || resp.ReasonCode != protocol.ReasonNotAuthorized {
		t.Fatalf("FireAuth rejection mismatch: resp=%+v ok=%v err=%v", resp, ok, err)
	}

	// Closer hooks
	c1 := &dummyCloserHook{}
	c2 := &dummyCloserHook{err: errors.New("close err")}
	mgr.Register(c1)
	mgr.Register(c2)
	if err := mgr.Close(); err == nil || !c1.closed || !c2.closed {
		t.Fatalf("Close failed to invoke all closers or propagate error: c1=%v c2=%v err=%v", c1.closed, c2.closed, err)
	}
}

type reentrantRegisterHook struct {
	BaseHook
	mgr *Manager
}

func (r *reentrantRegisterHook) OnConnect(ctx *ClientContext, pkt *protocol.ConnectPacket) (bool, byte, error) {
	r.mgr.Register(&dummyDeliveredHook{})
	return true, 0, nil
}
func (r *reentrantRegisterHook) OnAuthorize(ctx *ClientContext, action AuthAction, topic string) (bool, error) {
	r.mgr.Register(&dummyDeliveredHook{})
	return true, nil
}
func (r *reentrantRegisterHook) OnPublish(ctx *ClientContext, pkt *protocol.PublishPacket) (bool, error) {
	r.mgr.Register(&dummyDeliveredHook{})
	return false, nil
}
func (r *reentrantRegisterHook) OnDelivered(ctx *ClientContext, pkt *protocol.PublishPacket) {
	r.mgr.Register(&dummyDeliveredHook{})
}
func (r *reentrantRegisterHook) OnAuth(ctx *ClientContext, pkt *protocol.AuthPacket) (*protocol.AuthPacket, bool, error) {
	r.mgr.Register(&dummyDeliveredHook{})
	return nil, true, nil
}
func (r *reentrantRegisterHook) OnDisconnect(ctx *ClientContext, err error) {
	r.mgr.Register(&dummyDeliveredHook{})
}

func TestManager_CallbacksDoNotHoldRLock(t *testing.T) {
	mgr := NewManager()
	mgr.Register(&reentrantRegisterHook{mgr: mgr})

	ctx := NewClientContext("c1", "u1", "127.0.0.1:1000")
	ctx.ClientCertCN = "device-cert-cn"
	ctx.ClientCertSANs = []string{"spiffe://cluster/ns/iot/sa/dev1"}

	if allow, _, err := mgr.FireConnect(ctx, &protocol.ConnectPacket{ClientID: "c1"}); !allow || err != nil {
		t.Fatalf("FireConnect failed: %v", err)
	}
	if allow, err := mgr.FireAuthorize(ctx, AuthActionPublish, "t/1"); !allow || err != nil {
		t.Fatalf("FireAuthorize failed: %v", err)
	}
	if drop, err := mgr.FirePublish(ctx, &protocol.PublishPacket{Topic: "t/1"}); drop || err != nil {
		t.Fatalf("FirePublish failed: %v", err)
	}
	mgr.FireDelivered(ctx, &protocol.PublishPacket{Topic: "t/1"})
	if _, allow, err := mgr.FireAuth(ctx, &protocol.AuthPacket{}); !allow || err != nil {
		t.Fatalf("FireAuth failed: %v", err)
	}
	mgr.FireDisconnect(ctx, nil)
}

func TestStaticAuthHook_PasswordsACLAndReload(t *testing.T) {
	sum := sha256.Sum256([]byte("sha-pass"))
	bcryptHash, err := bcrypt.GenerateFromPassword([]byte("bcrypt-pass"), bcrypt.MinCost)
	if err != nil {
		t.Fatalf("bcrypt.GenerateFromPassword failed: %v", err)
	}

	h := NewStaticAuthHook(StaticAuthConfig{
		Users: []StaticUser{
			{Username: "plain_u", Password: "plain-pass"},
			{Username: "sha_u", PasswordHash: "sha256:" + hex.EncodeToString(sum[:])},
			{Username: "bcrypt_u", PasswordHash: string(bcryptHash)},
		},
		Rules: []StaticACLRule{
			{Username: "plain_u", Action: "publish", Topic: "devices/%c/telemetry/+", Effect: "allow"},
			{Username: "plain_u", Action: "subscribe", Topic: "commands/%u/#", Allow: true},
			{Action: "all", Topic: "admin/#", Effect: "deny"},
			{Action: "subscribe", Topic: "public/+", Allow: true},
		},
	})

	// 1. Password verification (plaintext, sha256, bcrypt, wrong, anonymous)
	if ok, _, _ := h.OnConnect(nil, &protocol.ConnectPacket{Username: "plain_u", Password: []byte("plain-pass")}); !ok {
		t.Fatalf("plaintext auth should succeed")
	}
	if ok, _, _ := h.OnConnect(nil, &protocol.ConnectPacket{Username: "sha_u", Password: []byte("sha-pass")}); !ok {
		t.Fatalf("sha256 auth should succeed")
	}
	if ok, _, _ := h.OnConnect(nil, &protocol.ConnectPacket{Username: "bcrypt_u", Password: []byte("bcrypt-pass")}); !ok {
		t.Fatalf("bcrypt auth should succeed")
	}
	if ok, code, _ := h.OnConnect(nil, &protocol.ConnectPacket{Username: "bcrypt_u", Password: []byte("wrong")}); ok || code != protocol.CodeBadUsernameOrPassword {
		t.Fatalf("wrong password should fail with CodeBadUsernameOrPassword")
	}
	if ok, _, _ := h.OnConnect(nil, &protocol.ConnectPacket{Username: ""}); ok {
		t.Fatalf("anonymous should be rejected when AllowAnonymous=false")
	}

	// 2. ACL evaluation with %c, %u, +, #
	ctx := NewClientContext("dev-42", "plain_u", "127.0.0.1:5000")
	if allow, _ := h.OnAuthorize(ctx, AuthActionPublish, "devices/dev-42/telemetry/temp"); !allow {
		t.Fatal("expected client-id substitution publish rule to allow")
	}
	if allow, _ := h.OnAuthorize(ctx, AuthActionPublish, "devices/dev-99/telemetry/temp"); allow {
		t.Fatal("expected client-id substitution mismatch to deny")
	}
	if allow, _ := h.OnAuthorize(ctx, AuthActionSubscribe, "commands/plain_u/reboot/now"); !allow {
		t.Fatal("expected username substitution subscribe rule to allow")
	}
	if allow, _ := h.OnAuthorize(ctx, AuthActionPublish, "admin/secret"); allow {
		t.Fatalf("expected explicit deny rule to deny")
	}
	if allow, _ := h.OnAuthorize(ctx, AuthActionSubscribe, "public/news"); !allow {
		t.Fatalf("expected wildcard public/+ subscribe to allow")
	}
	if allow, _ := h.OnAuthorize(ctx, AuthActionPublish, "public/news"); allow {
		t.Fatalf("expected subscribe-only rule not to allow publish")
	}

	// 3. Atomic Reload
	h.Reload(StaticAuthConfig{
		AllowAnonymous: true,
		Users: []StaticUser{
			{Username: "new_u", Password: "new"},
		},
		Rules: []StaticACLRule{
			{Action: "all", Topic: "#", Allow: true},
		},
	})
	if ok, _, _ := h.OnConnect(nil, &protocol.ConnectPacket{Username: ""}); !ok {
		t.Fatalf("reloaded AllowAnonymous=true should allow empty username")
	}
	if ok, _, _ := h.OnConnect(nil, &protocol.ConnectPacket{Username: "plain_u", Password: []byte("plain-pass")}); ok {
		t.Fatalf("old user should be rejected after Reload")
	}
	if allow, _ := h.OnAuthorize(ctx, AuthActionPublish, "admin/secret"); !allow {
		t.Fatalf("reloaded wildcard rule should allow")
	}
}

func TestClientContext_LazyMetaAllocation(t *testing.T) {
	ctx := NewClientContext("c1", "u1", "127.0.0.1:5000")
	if ctx.Attrs != nil {
		t.Fatalf("expected Attrs to be nil until SetMeta is called")
	}
	if _, ok := ctx.GetMeta("k"); ok {
		t.Fatalf("expected GetMeta on nil Attrs to return false")
	}

	ctx.SetMeta("role", "device")
	v, ok := ctx.GetMeta("role")
	if !ok || v != "device" {
		t.Fatalf("expected GetMeta(role)=device, got %v (%v)", v, ok)
	}
}

func TestStaticAuthHook_HasActiveACLAndManagerFastPath(t *testing.T) {
	// DefaultAllow=true with 0 rules must report HasActiveACL()==false and NOT trigger HasAuthorizeHooks()
	h := NewStaticAuthHook(StaticAuthConfig{
		AllowAnonymous: true,
		DefaultAllow:   true,
	})
	if h.HasActiveACL() {
		t.Fatal("expected HasActiveACL() to be false when DefaultAllow=true and len(Rules)==0")
	}

	mgr := NewManager()
	mgr.Register(h)
	if mgr.HasAuthorizeHooks() {
		t.Fatal("expected Manager.HasAuthorizeHooks() to be false when only inactive StaticAuthHook is registered")
	}

	// Reload with DefaultAllow=false and 0 rules -> active ACL (deny all)
	h.Reload(StaticAuthConfig{
		AllowAnonymous: true,
		DefaultAllow:   false,
	})
	if !h.HasActiveACL() {
		t.Fatal("expected HasActiveACL() to be true when DefaultAllow=false")
	}
	if !mgr.HasAuthorizeHooks() {
		t.Fatal("expected Manager.HasAuthorizeHooks() to become true after Reload")
	}
	if allow, err := mgr.FireAuthorize(NewClientContext("c1", "", "127.0.0.1:1"), AuthActionPublish, "a/b"); allow || err != nil {
		t.Fatalf("expected deny when DefaultAllow=false and 0 rules, got allow=%v err=%v", allow, err)
	}

	// Reload with DefaultAllow=true and 1 rule -> active ACL
	h.Reload(StaticAuthConfig{
		AllowAnonymous: true,
		DefaultAllow:   true,
		Rules:          []StaticACLRule{{Action: "publish", Topic: "secret/#", Allow: false}},
	})
	if !h.HasActiveACL() || !mgr.HasAuthorizeHooks() {
		t.Fatal("expected HasActiveACL() and HasAuthorizeHooks() to be true when rules exist")
	}

	// Reload back to DefaultAllow=true and 0 rules -> inactive again
	h.Reload(StaticAuthConfig{
		AllowAnonymous: true,
		DefaultAllow:   true,
	})
	if h.HasActiveACL() || mgr.HasAuthorizeHooks() {
		t.Fatal("expected HasActiveACL() and HasAuthorizeHooks() to return false after clearing rules")
	}
}
