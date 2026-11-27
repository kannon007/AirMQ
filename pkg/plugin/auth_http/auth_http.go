package auth_http

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/protocol"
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
	NegCacheTTL   time.Duration
	MaxCacheSize  int
	ClientTimeout time.Duration
	Headers       map[string]string
	TLSConfig     *tls.Config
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

// NewHTTPAuthHook creates a new HTTPAuthHook from cfg.
func NewHTTPAuthHook(cfg HTTPAuthConfig) *HTTPAuthHook {
	if cfg.ClientTimeout == 0 {
		cfg.ClientTimeout = 2 * time.Second
	}
	if cfg.CacheTTL == 0 {
		cfg.CacheTTL = 5 * time.Minute
	}
	maxSize := cfg.MaxCacheSize
	if maxSize <= 0 {
		maxSize = defaultMaxCacheSize
	}

	var headersCopy map[string]string
	if len(cfg.Headers) > 0 {
		headersCopy = make(map[string]string, len(cfg.Headers))
		for k, v := range cfg.Headers {
			headersCopy[k] = v
		}
		cfg.Headers = headersCopy
	}

	client := &http.Client{
		Timeout: cfg.ClientTimeout,
	}
	if cfg.TLSConfig != nil {
		client.Transport = &http.Transport{
			TLSClientConfig: cfg.TLSConfig.Clone(),
		}
	}

	return &HTTPAuthHook{
		cfg:          cfg,
		httpClient:   client,
		maxCacheSize: maxSize,
		cache:        make(map[string]cacheEntry),
	}
}

// Name returns the plugin hook identifier.
func (h *HTTPAuthHook) Name() string {
	return "HTTPAuthHook"
}

// InvalidateCache removes all cached authentication and authorization entries.
func (h *HTTPAuthHook) InvalidateCache() {
	h.mu.Lock()
	clear(h.cache)
	h.mu.Unlock()
}

func buildCacheKey(parts ...string) string {
	var b strings.Builder
	for _, p := range parts {
		b.WriteString(strconv.Itoa(len(p)))
		b.WriteByte(':')
		b.WriteString(p)
		b.WriteByte('|')
	}
	return b.String()
}

func (h *HTTPAuthHook) postJSON(url string, body []byte) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range h.cfg.Headers {
		req.Header.Set(k, v)
	}
	return h.httpClient.Do(req)
}

// OnConnect authenticates a client against the HTTP auth service.
func (h *HTTPAuthHook) OnConnect(ctx *hook.ClientContext, pkt *protocol.ConnectPacket) (bool, byte, error) {
	if h.cfg.AuthURL == "" {
		return true, 0, nil
	}

	remoteAddr := ""
	if ctx != nil {
		remoteAddr = ctx.RemoteAddr
	}

	pwSum := sha256.Sum256(pkt.Password)
	cacheKey := buildCacheKey(
		"auth",
		pkt.ClientID,
		pkt.Username,
		remoteAddr,
		strconv.FormatBool(pkt.PasswordFlag),
		hex.EncodeToString(pwSum[:]),
	)
	if allowed, hit := h.checkCache(cacheKey); hit {
		if allowed {
			return true, 0, nil
		}
		return false, 0x04, nil
	}

	reqBody, _ := json.Marshal(map[string]any{
		"client_id": pkt.ClientID,
		"username":  pkt.Username,
		"password":  string(pkt.Password),
		"peer_ip":   remoteAddr,
	})

	resp, err := h.postJSON(h.cfg.AuthURL, reqBody)
	if err != nil {
		return false, 0x05, fmt.Errorf("http auth request failed: %w", err) // 0x05 = Not authorized
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxRespBodyBytes))

	if resp.StatusCode == http.StatusOK {
		h.setCacheWithTTL(cacheKey, true, h.cfg.CacheTTL)
		return true, 0, nil
	}

	if h.cfg.NegCacheTTL > 0 {
		h.setCacheWithTTL(cacheKey, false, h.cfg.NegCacheTTL)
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

	cacheKey := buildCacheKey(
		"acl",
		clientID,
		username,
		strconv.Itoa(int(action)),
		topic,
	)
	if allowed, hit := h.checkCache(cacheKey); hit {
		return allowed, nil
	}

	reqBody, _ := json.Marshal(map[string]any{
		"client_id": clientID,
		"username":  username,
		"action":    action,
		"topic":     topic,
	})

	resp, err := h.postJSON(h.cfg.ACLURL, reqBody)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxRespBodyBytes))

	allowed := resp.StatusCode == http.StatusOK
	if allowed {
		h.setCacheWithTTL(cacheKey, true, h.cfg.CacheTTL)
	} else if h.cfg.NegCacheTTL > 0 {
		h.setCacheWithTTL(cacheKey, false, h.cfg.NegCacheTTL)
	}
	return allowed, nil
}

func (h *HTTPAuthHook) checkCache(key string) (bool, bool) {
	now := time.Now()
	h.mu.RLock()
	entry, ok := h.cache[key]
	h.mu.RUnlock()
	if !ok {
		return false, false
	}
	if now.Before(entry.expiresAt) {
		return entry.allowed, true
	}

	// Opportunistically evict expired entry
	h.mu.Lock()
	if e, exists := h.cache[key]; exists && !now.Before(e.expiresAt) {
		delete(h.cache, key)
	}
	h.mu.Unlock()
	return false, false
}

func (h *HTTPAuthHook) setCache(key string, allowed bool) {
	h.setCacheWithTTL(key, allowed, h.cfg.CacheTTL)
}

func (h *HTTPAuthHook) setCacheWithTTL(key string, allowed bool, ttl time.Duration) {
	if ttl <= 0 {
		return
	}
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
		expiresAt: now.Add(ttl),
	}
}
