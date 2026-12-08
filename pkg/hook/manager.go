package hook

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

type activeACLHook interface {
	HasActiveACL() bool
}

// Manager manages a list of registered hooks and executes them sequentially.
type Manager struct {
	mu                 sync.RWMutex
	hooks              []Hook
	connectHooks       []ConnectHook
	enhancedAuthHooks  []AuthHook
	authHooks          []AuthorizeHook
	publishHooks       []PublishHook
	delivHooks         []DeliveredHook
	discHooks          []DisconnectHook
	closerHooks        []CloserHook
	hasPublish         atomic.Bool
	hasStaticAuthorize atomic.Bool
	dynamicACLHooks    atomic.Pointer[[]activeACLHook]
	hasDelivered       atomic.Bool
	hasAuth            atomic.Bool
}

func NewManager() *Manager {
	return &Manager{
		hooks:             make([]Hook, 0, 8),
		connectHooks:      make([]ConnectHook, 0, 8),
		enhancedAuthHooks: make([]AuthHook, 0, 4),
		authHooks:         make([]AuthorizeHook, 0, 8),
		publishHooks:      make([]PublishHook, 0, 8),
		delivHooks:        make([]DeliveredHook, 0, 8),
		discHooks:         make([]DisconnectHook, 0, 8),
		closerHooks:       make([]CloserHook, 0, 4),
	}
}

// HasHooks returns true if any hook is registered.
func (m *Manager) HasHooks() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.hooks) > 0
}

// HasPublishHooks returns true if any publish hook is registered.
func (m *Manager) HasPublishHooks() bool {
	return m.hasPublish.Load()
}

// HasAuthorizeHooks returns true if any active authorize hook is registered.
// AuthorizeHooks implementing interface{ HasActiveACL() bool } are only counted
// as active when HasActiveACL() returns true.
func (m *Manager) HasAuthorizeHooks() bool {
	if m.hasStaticAuthorize.Load() {
		return true
	}
	if dyn := m.dynamicACLHooks.Load(); dyn != nil {
		for _, h := range *dyn {
			if h.HasActiveACL() {
				return true
			}
		}
	}
	return false
}

// HasDeliveredHooks returns true if any delivered hook is registered.
func (m *Manager) HasDeliveredHooks() bool {
	return m.hasDelivered.Load()
}

// HasAuthHooks returns true if any MQTT 5.0 enhanced auth hook is registered.
func (m *Manager) HasAuthHooks() bool {
	return m.hasAuth.Load()
}

func copyAppend[T any](src []T, item T) []T {
	next := make([]T, len(src)+1)
	copy(next, src)
	next[len(src)] = item
	return next
}

// Register appends a hook plugin to the chain, categorizing by implemented capabilities.
func (m *Manager) Register(h Hook) {
	if h == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hooks = copyAppend(m.hooks, h)

	if ch, ok := h.(ConnectHook); ok {
		m.connectHooks = copyAppend(m.connectHooks, ch)
	}
	if eah, ok := h.(AuthHook); ok {
		m.enhancedAuthHooks = copyAppend(m.enhancedAuthHooks, eah)
		m.hasAuth.Store(true)
	}
	if ah, ok := h.(AuthorizeHook); ok {
		m.authHooks = copyAppend(m.authHooks, ah)
		if dyn, ok := ah.(activeACLHook); ok {
			var cur []activeACLHook
			if prev := m.dynamicACLHooks.Load(); prev != nil {
				cur = *prev
			}
			next := copyAppend(cur, dyn)
			m.dynamicACLHooks.Store(&next)
		} else {
			m.hasStaticAuthorize.Store(true)
		}
	}
	if ph, ok := h.(PublishHook); ok {
		m.publishHooks = copyAppend(m.publishHooks, ph)
		m.hasPublish.Store(true)
	}
	if dh, ok := h.(DeliveredHook); ok {
		m.delivHooks = copyAppend(m.delivHooks, dh)
		m.hasDelivered.Store(true)
	}
	if dch, ok := h.(DisconnectHook); ok {
		m.discHooks = copyAppend(m.discHooks, dch)
	}
	if clh, ok := h.(CloserHook); ok {
		m.closerHooks = copyAppend(m.closerHooks, clh)
	}
}

// FireConnect runs all OnConnect hooks. If any hook rejects, connection is denied.
func (m *Manager) FireConnect(ctx *ClientContext, pkt *protocol.ConnectPacket) (bool, byte, error) {
	m.mu.RLock()
	hooks := m.connectHooks
	m.mu.RUnlock()

	for _, h := range hooks {
		allow, code, err := h.OnConnect(ctx, pkt)
		if err != nil || !allow {
			return false, code, err
		}
	}
	return true, 0, nil
}

// FireAuthorize runs all OnAuthorize hooks.
func (m *Manager) FireAuthorize(ctx *ClientContext, action AuthAction, topic string) (bool, error) {
	if !m.HasAuthorizeHooks() {
		return true, nil
	}
	m.mu.RLock()
	hooks := m.authHooks
	m.mu.RUnlock()

	for _, h := range hooks {
		allow, err := h.OnAuthorize(ctx, action, topic)
		if err != nil || !allow {
			return false, err
		}
	}
	return true, nil
}

// FirePublish runs all OnPublish hooks. If any hook returns drop=true, message is discarded.
func (m *Manager) FirePublish(ctx *ClientContext, pkt *protocol.PublishPacket) (bool, error) {
	if !m.hasPublish.Load() {
		return false, nil
	}
	m.mu.RLock()
	hooks := m.publishHooks
	m.mu.RUnlock()

	for _, h := range hooks {
		drop, err := h.OnPublish(ctx, pkt)
		if err != nil || drop {
			return true, err
		}
	}
	return false, nil
}

// FireDelivered notifies hooks that a message was dispatched to a subscriber.
func (m *Manager) FireDelivered(ctx *ClientContext, pkt *protocol.PublishPacket) {
	if !m.hasDelivered.Load() {
		return
	}
	m.mu.RLock()
	hooks := m.delivHooks
	m.mu.RUnlock()

	for _, h := range hooks {
		h.OnDelivered(ctx, pkt)
	}
}

// FireAuth runs registered AuthHook implementations for MQTT 5.0 enhanced authentication.
func (m *Manager) FireAuth(ctx *ClientContext, pkt *protocol.AuthPacket) (*protocol.AuthPacket, bool, error) {
	if !m.hasAuth.Load() {
		return nil, true, nil
	}
	m.mu.RLock()
	hooks := m.enhancedAuthHooks
	m.mu.RUnlock()

	for _, h := range hooks {
		resp, allow, err := h.OnAuth(ctx, pkt)
		if err != nil || !allow {
			return resp, false, err
		}
		if resp != nil {
			return resp, true, nil
		}
	}
	return nil, true, nil
}

// FireDisconnect runs all OnDisconnect hooks.
func (m *Manager) FireDisconnect(ctx *ClientContext, err error) {
	m.mu.RLock()
	hooks := m.discHooks
	m.mu.RUnlock()

	for _, h := range hooks {
		h.OnDisconnect(ctx, err)
	}
}

// Close closes all registered CloserHook plugins and joins any returned errors.
func (m *Manager) Close() error {
	m.mu.RLock()
	closers := make([]CloserHook, len(m.closerHooks))
	copy(closers, m.closerHooks)
	m.mu.RUnlock()

	var errs []error
	for _, c := range closers {
		if err := c.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
