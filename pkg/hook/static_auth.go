package hook

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"strings"
	"sync/atomic"

	"golang.org/x/crypto/bcrypt"

	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/trie"
)

// StaticUser defines a static user credential entry for StaticAuthHook.
// PasswordHash supports bcrypt ($2a$/$2b$/$2y$), sha256:<hex>, or sha256$<hex>.
// If PasswordHash is empty, Password is compared in constant time.
type StaticUser struct {
	Username     string `json:"username" yaml:"username"`
	Password     string `json:"password,omitempty" yaml:"password,omitempty"`
	PasswordHash string `json:"password_hash,omitempty" yaml:"password_hash,omitempty"`
}

// StaticACLRule defines an ordered topic access control rule for StaticAuthHook.
type StaticACLRule struct {
	Username string `json:"username,omitempty" yaml:"username,omitempty"`
	ClientID string `json:"client_id,omitempty" yaml:"client_id,omitempty"`
	Action   string `json:"action" yaml:"action"` // "publish", "subscribe", "all" (or "*")
	Topic    string `json:"topic" yaml:"topic"`   // Supports +, #, %c, %u
	Allow    bool   `json:"allow" yaml:"allow"`
	Effect   string `json:"effect,omitempty" yaml:"effect,omitempty"` // Optional "allow" or "deny"
}

func (r StaticACLRule) effectiveAllow() bool {
	if strings.EqualFold(r.Effect, "allow") {
		return true
	}
	if strings.EqualFold(r.Effect, "deny") {
		return false
	}
	return r.Allow
}

// StaticAuthConfig configures StaticAuthHook credentials and topic ACL rules.
type StaticAuthConfig struct {
	Users          []StaticUser  `json:"users,omitempty" yaml:"users,omitempty"`
	Rules          []StaticACLRule `json:"rules,omitempty" yaml:"rules,omitempty"`
	AllowAnonymous bool          `json:"allow_anonymous,omitempty" yaml:"allow_anonymous,omitempty"`
	DefaultAllow   bool          `json:"default_allow,omitempty" yaml:"default_allow,omitempty"`
}

type compiledStaticRule struct {
	username string
	clientID string
	action   string
	topic    string
	allow    bool
}

type staticAuthSnapshot struct {
	users          map[string]StaticUser
	rules          []compiledStaticRule
	allowAnonymous bool
	defaultAllow   bool
}

// StaticAuthHook implements ConnectHook and AuthorizeHook using in-memory user
// credentials (bcrypt, constant-time SHA-256, or constant-time plaintext) and
// ordered topic ACL rules with atomic Reload support.
type StaticAuthHook struct {
	BaseHook
	snapshot atomic.Pointer[staticAuthSnapshot]
}

// NewStaticAuthHook creates a new StaticAuthHook initialized with cfg.
func NewStaticAuthHook(cfg StaticAuthConfig) *StaticAuthHook {
	h := &StaticAuthHook{}
	h.Reload(cfg)
	return h
}

// Name returns the hook identifier.
func (h *StaticAuthHook) Name() string {
	return "StaticAuthHook"
}

// Reload atomically replaces the active user credentials and ACL rules.
func (h *StaticAuthHook) Reload(cfg StaticAuthConfig) {
	users := make(map[string]StaticUser, len(cfg.Users))
	for _, u := range cfg.Users {
		users[u.Username] = u
	}

	rules := make([]compiledStaticRule, 0, len(cfg.Rules))
	for _, r := range cfg.Rules {
		act := strings.ToLower(strings.TrimSpace(r.Action))
		if act == "" || act == "*" {
			act = "all"
		}
		rules = append(rules, compiledStaticRule{
			username: r.Username,
			clientID: r.ClientID,
			action:   act,
			topic:    r.Topic,
			allow:    r.effectiveAllow(),
		})
	}

	h.snapshot.Store(&staticAuthSnapshot{
		users:          users,
		rules:          rules,
		allowAnonymous: cfg.AllowAnonymous,
		defaultAllow:   cfg.DefaultAllow,
	})
}

// OnConnect authenticates the connecting client against the active credential snapshot.
func (h *StaticAuthHook) OnConnect(ctx *ClientContext, pkt *protocol.ConnectPacket) (bool, byte, error) {
	snap := h.snapshot.Load()
	if snap == nil {
		return true, 0, nil
	}
	if pkt == nil {
		return false, protocol.CodeBadUsernameOrPassword, nil
	}

	if pkt.Username == "" {
		if snap.allowAnonymous {
			return true, 0, nil
		}
		return false, protocol.CodeBadUsernameOrPassword, nil
	}

	user, exists := snap.users[pkt.Username]
	if !exists {
		return false, protocol.CodeBadUsernameOrPassword, nil
	}

	if !verifyStaticPassword(user, pkt.Password) {
		return false, protocol.CodeBadUsernameOrPassword, nil
	}
	return true, 0, nil
}

func verifyStaticPassword(u StaticUser, password []byte) bool {
	if u.PasswordHash != "" {
		hash := u.PasswordHash
		if strings.HasPrefix(hash, "$2a$") || strings.HasPrefix(hash, "$2b$") || strings.HasPrefix(hash, "$2y$") {
			return bcrypt.CompareHashAndPassword([]byte(hash), password) == nil
		}
		var hexDigest string
		switch {
		case strings.HasPrefix(hash, "sha256:"):
			hexDigest = strings.TrimPrefix(hash, "sha256:")
		case strings.HasPrefix(hash, "sha256$"):
			hexDigest = strings.TrimPrefix(hash, "sha256$")
		default:
			return false
		}
		expected, err := hex.DecodeString(strings.TrimSpace(hexDigest))
		if err != nil || len(expected) != sha256.Size {
			return false
		}
		actual := sha256.Sum256(password)
		return subtle.ConstantTimeCompare(actual[:], expected) == 1
	}

	return subtle.ConstantTimeCompare([]byte(u.Password), password) == 1
}

// HasActiveACL returns true if ACL enforcement is active (rules exist or DefaultAllow is false).
func (h *StaticAuthHook) HasActiveACL() bool {
	snap := h.snapshot.Load()
	if snap == nil {
		return false
	}
	return !(snap.defaultAllow && len(snap.rules) == 0)
}

// OnAuthorize evaluates ordered ACL rules for the client's publish or subscribe topic.
func (h *StaticAuthHook) OnAuthorize(ctx *ClientContext, action AuthAction, topic string) (bool, error) {
	snap := h.snapshot.Load()
	if snap == nil {
		return true, nil
	}
	if len(snap.rules) == 0 {
		return snap.defaultAllow, nil
	}

	var clientID, username string
	if ctx != nil {
		clientID = ctx.ClientID
		username = ctx.Username
	}

	for _, r := range snap.rules {
		if r.username != "" && r.username != "*" && r.username != username {
			continue
		}
		if r.clientID != "" && r.clientID != "*" && r.clientID != clientID {
			continue
		}
		if !ruleMatchesAction(r.action, action) {
			continue
		}

		pattern := r.topic
		if strings.Contains(pattern, "%c") {
			if clientID == "" {
				continue
			}
			pattern = strings.ReplaceAll(pattern, "%c", clientID)
		}
		if strings.Contains(pattern, "%u") {
			if username == "" {
				continue
			}
			pattern = strings.ReplaceAll(pattern, "%u", username)
		}

		if trie.TopicFilterMatches(pattern, topic) {
			return r.allow, nil
		}
	}

	return snap.defaultAllow, nil
}

func ruleMatchesAction(ruleAction string, action AuthAction) bool {
	switch ruleAction {
	case "all", "*", "":
		return true
	case "publish", "pub":
		return action == AuthActionPublish
	case "subscribe", "sub":
		return action == AuthActionSubscribe
	default:
		return false
	}
}
