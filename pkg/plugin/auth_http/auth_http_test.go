package auth_http

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/protocol"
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

func TestHTTPAuthHook_KeyIsolationNegCacheHeadersAndInvalidate(t *testing.T) {
	var authHits atomic.Int32
	var aclHits atomic.Int32
	var sawHeader atomic.Bool
	var allowAuth atomic.Bool
	allowAuth.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") == "secret-key" {
			sawHeader.Store(true)
		}
		switch r.URL.Path {
		case "/auth":
			authHits.Add(1)
			var req struct {
				ClientID string `json:"client_id"`
				Username string `json:"username"`
				PeerIP   string `json:"peer_ip"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if allowAuth.Load() && req.PeerIP == "10.0.0.1:1000" && req.Username == "b:c" {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusUnauthorized)
		case "/acl":
			aclHits.Add(1)
			var req struct {
				ClientID string `json:"client_id"`
				Username string `json:"username"`
				Topic    string `json:"topic"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Username == "alice" {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer srv.Close()

	h := NewHTTPAuthHook(HTTPAuthConfig{
		AuthURL:     srv.URL + "/auth",
		ACLURL:      srv.URL + "/acl",
		CacheTTL:    time.Minute,
		NegCacheTTL: 80 * time.Millisecond,
		Headers:     map[string]string{"X-API-Key": "secret-key"},
	})

	// 1. Collision-free keys & peer_ip isolation on Connect
	// ("a", "b:c") vs ("a:b", "c") must not collide!
	ctx1 := hook.NewClientContext("a", "b:c", "10.0.0.1:1000")
	pkt1 := &protocol.ConnectPacket{ClientID: "a", Username: "b:c", PasswordFlag: true, Password: []byte("pw")}
	if ok, _, err := h.OnConnect(ctx1, pkt1); !ok || err != nil {
		t.Fatalf("expected ctx1 auth ok, got ok=%v err=%v", ok, err)
	}
	if !sawHeader.Load() {
		t.Fatalf("expected custom X-API-Key header to be sent")
	}

	// Same credentials, different peer_ip -> must miss cache and fail
	ctxDiffIP := hook.NewClientContext("a", "b:c", "10.0.0.2:1000")
	if ok, code, err := h.OnConnect(ctxDiffIP, pkt1); ok || code != 0x04 || err != nil {
		t.Fatalf("expected different peer_ip to bypass cache and reject, got ok=%v code=%d err=%v", ok, code, err)
	}
	// Collision probe ("a:b", "c")
	ctxCollision := hook.NewClientContext("a:b", "c", "10.0.0.1:1000")
	pktCollision := &protocol.ConnectPacket{ClientID: "a:b", Username: "c", PasswordFlag: true, Password: []byte("pw")}
	if ok, _, _ := h.OnConnect(ctxCollision, pktCollision); ok {
		t.Fatalf("expected collision probe not to hit ctx1 cache")
	}
	if authHits.Load() != 3 {
		t.Fatalf("expected 3 auth HTTP hits, got %d", authHits.Load())
	}

	// 2. Negative cache hit prevents repeat HTTP call until NegCacheTTL expires
	if ok, _, _ := h.OnConnect(ctxDiffIP, pkt1); ok {
		t.Fatalf("expected negative cache hit to reject")
	}
	if authHits.Load() != 3 {
		t.Fatalf("expected negative cache hit (still 3 hits), got %d", authHits.Load())
	}

	// 3. Username isolation in ACL cache key
	aclCtxAlice := hook.NewClientContext("shared-cid", "alice", "10.0.0.1:1000")
	aclCtxBob := hook.NewClientContext("shared-cid", "bob", "10.0.0.1:1000")
	if ok, err := h.OnAuthorize(aclCtxAlice, hook.AuthActionPublish, "t/1"); !ok || err != nil {
		t.Fatalf("expected alice ACL allow")
	}
	if ok, err := h.OnAuthorize(aclCtxBob, hook.AuthActionPublish, "t/1"); ok || err != nil {
		t.Fatalf("expected bob with same clientID to be isolated and denied")
	}
	if aclHits.Load() != 2 {
		t.Fatalf("expected 2 ACL hits, got %d", aclHits.Load())
	}
	// Negative cache hit on bob ACL
	if ok, _ := h.OnAuthorize(aclCtxBob, hook.AuthActionPublish, "t/1"); ok {
		t.Fatalf("expected negative cache hit for bob")
	}
	if aclHits.Load() != 2 {
		t.Fatalf("expected still 2 ACL hits due to neg cache, got %d", aclHits.Load())
	}

	// 4. InvalidateCache clears both positive and negative entries
	h.InvalidateCache()
	if ok, _ := h.OnAuthorize(aclCtxAlice, hook.AuthActionPublish, "t/1"); !ok {
		t.Fatalf("expected alice ACL allow after InvalidateCache")
	}
	if aclHits.Load() != 3 {
		t.Fatalf("expected 3 ACL hits after InvalidateCache, got %d", aclHits.Load())
	}

	// 5. NegCacheTTL expiry triggers fresh HTTP lookup
	time.Sleep(100 * time.Millisecond)
	if ok, _, _ := h.OnConnect(ctxDiffIP, pkt1); ok {
		t.Fatalf("expected denial after neg cache expiry")
	}
	if authHits.Load() != 4 {
		t.Fatalf("expected 4 auth hits after neg cache expiry, got %d", authHits.Load())
	}
}
