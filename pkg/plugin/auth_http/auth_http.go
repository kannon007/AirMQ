package auth_http

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"mqtt/pkg/hook"
	"mqtt/pkg/protocol"
)

const (
	defaultMaxCacheSize = 65536
	maxRespBodyBytes    = 64 * 1024
)

// HTTPAuthConfig configures the HTTP Auth plugin.
type HTTPAuthConfig struct {
	AuthURL       string
	ACLURL        string
	CacheTTL      time.Duration
	ClientTimeout time.Duration
}

type cacheEntry struct {
	allowed   bool
	expiresAt time.Time
}

// HTTPAuthHook implements HTTP authentication and authorization with an internal cache.
type HTTPAuthHook struct {
	hook.BaseHook
	cfg          HTTPAuthConfig
	httpClient   *http.Client
	maxCacheSize int
	mu           sync.RWMutex
	cache        map[string]cacheEntry
}

func NewHTTPAuthHook(cfg HTTPAuthConfig) *HTTPAuthHook {
	if cfg.ClientTimeout == 0 {
		cfg.ClientTimeout = 2 * time.Second
	}
	if cfg.CacheTTL == 0 {
		cfg.CacheTTL = 5 * time.Minute
	}
	return &HTTPAuthHook{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: cfg.ClientTimeout,
		},
		maxCacheSize: defaultMaxCacheSize,
		cache:        make(map[string]cacheEntry),
	}
}

func (h *HTTPAuthHook) Name() string {
	return "HTTPAuthHook"
}

// OnConnect authenticates a client against the HTTP auth service.
func (h *HTTPAuthHook) OnConnect(ctx *hook.ClientContext, pkt *protocol.ConnectPacket) (bool, byte, error) {
	if h.cfg.AuthURL == "" {
		return true, 0, nil
	}

	pwSum := sha256.Sum256(pkt.Password)
	cacheKey := fmt.Sprintf("auth:%s:%s:%t:%s", pkt.ClientID, pkt.Username, pkt.PasswordFlag, hex.EncodeToString(pwSum[:]))
	if h.checkCache(cacheKey) {
		return true, 0, nil
	}

	remoteAddr := ""
	if ctx != nil {
		remoteAddr = ctx.RemoteAddr
	}

	reqBody, _ := json.Marshal(map[string]any{
		"client_id": pkt.ClientID,
		"username":  pkt.Username,
		"password":  string(pkt.Password),
		"peer_ip":   remoteAddr,
	})

	resp, err := h.httpClient.Post(h.cfg.AuthURL, "application/json", bytes.NewReader(reqBody))
	if err != nil {
		return false, 0x05, fmt.Errorf("http auth request failed: %w", err) // 0x05 = Not authorized
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxRespBodyBytes))

	if resp.StatusCode == http.StatusOK {
		h.setCache(cacheKey, true)
		return true, 0, nil
	}

	return false, 0x04, nil // 0x04 = Bad user name or password
}

// OnAuthorize validates topic pub/sub permissions against the ACL HTTP service.
func (h *HTTPAuthHook) OnAuthorize(ctx *hook.ClientContext, action hook.AuthAction, topic string) (bool, error) {
	if h.cfg.ACLURL == "" {
		return true, nil
	}

	clientID, username := "", ""
	if ctx != nil {
		clientID = ctx.ClientID
		username = ctx.Username
	}

	cacheKey := fmt.Sprintf("acl:%s:%d:%s", clientID, action, topic)
	if h.checkCache(cacheKey) {
		return true, nil
	}

	reqBody, _ := json.Marshal(map[string]any{
		"client_id": clientID,
		"username":  username,
		"action":    action,
		"topic":     topic,
	})

	resp, err := h.httpClient.Post(h.cfg.ACLURL, "application/json", bytes.NewReader(reqBody))
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxRespBodyBytes))

	allowed := resp.StatusCode == http.StatusOK
	if allowed {
		h.setCache(cacheKey, true)
	}
	return allowed, nil
}

func (h *HTTPAuthHook) checkCache(key string) bool {
	now := time.Now()
	h.mu.RLock()
	entry, ok := h.cache[key]
	h.mu.RUnlock()
	if !ok {
		return false
	}
	if now.Before(entry.expiresAt) {
		return entry.allowed
	}

	// Opportunistically evict expired entry
	h.mu.Lock()
	if e, exists := h.cache[key]; exists && !now.Before(e.expiresAt) {
		delete(h.cache, key)
	}
	h.mu.Unlock()
	return false
}

func (h *HTTPAuthHook) setCache(key string, allowed bool) {
	now := time.Now()
	h.mu.Lock()
	defer h.mu.Unlock()

	if _, exists := h.cache[key]; !exists && h.maxCacheSize > 0 && len(h.cache) >= h.maxCacheSize {
		for k, v := range h.cache {
			if !now.Before(v.expiresAt) {
				delete(h.cache, k)
			}
		}
		for k := range h.cache {
			if len(h.cache) < h.maxCacheSize {
				break
			}
			delete(h.cache, k)
		}
	}

	h.cache[key] = cacheEntry{
		allowed:   allowed,
		expiresAt: now.Add(h.cfg.CacheTTL),
	}
}
