package auth_http

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"mqtt/pkg/hook"
	"mqtt/pkg/protocol"
)

func TestHTTPAuthHook_CacheHitAndPasswordBinding(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		var req struct {
			ClientID string `json:"client_id"`
			Username string `json:"username"`
			Password string `json:"password"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if req.Username == "alice" && req.Password == "s3cr3t" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	h := NewHTTPAuthHook(HTTPAuthConfig{
		AuthURL:  srv.URL,
		CacheTTL: time.Minute,
	})
	ctx := hook.NewClientContext("dev1", "alice", "127.0.0.1:12345")

	// 1. Initial valid login hits HTTP server and populates cache
	validPkt := &protocol.ConnectPacket{
		ClientID:     "dev1",
		UsernameFlag: true,
		Username:     "alice",
		PasswordFlag: true,
		Password:     []byte("s3cr3t"),
	}
	ok, code, err := h.OnConnect(ctx, validPkt)
	if !ok || code != 0 || err != nil {
		t.Fatalf("expected valid auth success, got ok=%v code=%d err=%v", ok, code, err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 HTTP hit, got %d", hits.Load())
	}

	// 2. Second identical valid login hits cache without HTTP call
	ok, code, err = h.OnConnect(ctx, validPkt)
	if !ok || code != 0 || err != nil {
		t.Fatalf("expected cached auth success, got ok=%v code=%d err=%v", ok, code, err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected cache hit (still 1 HTTP hit), got %d", hits.Load())
	}

	// 3. Wrong password for SAME clientID + username MUST NOT hit cache
	wrongPwPkt := &protocol.ConnectPacket{
		ClientID:     "dev1",
		UsernameFlag: true,
		Username:     "alice",
		PasswordFlag: true,
		Password:     []byte("wrong-password"),
	}
	ok, code, err = h.OnConnect(ctx, wrongPwPkt)
	if ok || code != 0x04 || err != nil {
		t.Fatalf("expected wrong password rejection (code=0x04), got ok=%v code=%d err=%v", ok, code, err)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected HTTP check for wrong password (2 hits), got %d", hits.Load())
	}

	// 4. Empty/omitted password for SAME clientID + username MUST NOT hit cache
	emptyPwPkt := &protocol.ConnectPacket{
		ClientID:     "dev1",
		UsernameFlag: true,
		Username:     "alice",
		PasswordFlag: false,
	}
	ok, code, err = h.OnConnect(ctx, emptyPwPkt)
	if ok || code != 0x04 || err != nil {
		t.Fatalf("expected empty password rejection (code=0x04), got ok=%v code=%d err=%v", ok, code, err)
	}
	if hits.Load() != 3 {
		t.Fatalf("expected HTTP check for empty password (3 hits), got %d", hits.Load())
	}
}

func TestHTTPAuthHook_TTLExpiryAndEviction(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	h := NewHTTPAuthHook(HTTPAuthConfig{
		AuthURL:  srv.URL,
		CacheTTL: 40 * time.Millisecond,
	})
	ctx := hook.NewClientContext("c1", "u1", "127.0.0.1:1000")
	pkt := &protocol.ConnectPacket{
		ClientID:     "c1",
		Username:     "u1",
		PasswordFlag: true,
		Password:     []byte("pw"),
	}

	if ok, _, err := h.OnConnect(ctx, pkt); !ok || err != nil {
		t.Fatalf("initial auth failed: ok=%v err=%v", ok, err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 hit, got %d", hits.Load())
	}

	time.Sleep(70 * time.Millisecond)

	if ok, _, err := h.OnConnect(ctx, pkt); !ok || err != nil {
		t.Fatalf("post-expiry auth failed: ok=%v err=%v", ok, err)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected cache expiry to trigger 2nd HTTP hit, got %d", hits.Load())
	}

	// Verify maxCacheSize cap prevents unbounded growth
	h.maxCacheSize = 8
	for i := 0; i < 20; i++ {
		h.setCache(fmt.Sprintf("k-%d", i), true)
	}
	h.mu.RLock()
	cacheLen := len(h.cache)
	h.mu.RUnlock()
	if cacheLen > 8 {
		t.Fatalf("expected cache len <= 8, got %d", cacheLen)
	}
}

func TestHTTPAuthHook_HTTPFailuresAndACL(t *testing.T) {
	// 1. Server returning 500 + large body
	srvErr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write(make([]byte, 128*1024)) // larger than 64 KiB limit
	}))
	defer srvErr.Close()

	h := NewHTTPAuthHook(HTTPAuthConfig{
		AuthURL: srvErr.URL,
		ACLURL:  srvErr.URL,
	})
	ctx := hook.NewClientContext("c1", "u1", "127.0.0.1:1000")

	ok, code, err := h.OnConnect(ctx, &protocol.ConnectPacket{ClientID: "c1"})
	if ok || code != 0x04 || err != nil {
		t.Fatalf("expected HTTP 500 auth denial (code=0x04), got ok=%v code=%d err=%v", ok, code, err)
	}

	allowed, err := h.OnAuthorize(ctx, hook.AuthActionPublish, "t/1")
	if allowed || err != nil {
		t.Fatalf("expected HTTP 500 ACL denial, got allowed=%v err=%v", allowed, err)
	}

	// 2. Unreachable endpoint returns transport error and 0x05
	srvErr.Close()
	ok, code, err = h.OnConnect(ctx, &protocol.ConnectPacket{ClientID: "c2"})
	if ok || code != 0x05 || err == nil {
		t.Fatalf("expected transport error with code=0x05, got ok=%v code=%d err=%v", ok, code, err)
	}

	allowed, err = h.OnAuthorize(ctx, hook.AuthActionSubscribe, "t/2")
	if allowed || err == nil {
		t.Fatalf("expected ACL transport error, got allowed=%v err=%v", allowed, err)
	}
}
