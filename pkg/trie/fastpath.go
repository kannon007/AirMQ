package trie

import (
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"
)

const exactShardCount = 64

type exactShardCore struct {
	mu    sync.Mutex
	subs  map[string]map[string]Subscriber
	cache atomic.Pointer[map[string][]Subscriber]
}

type exactShard struct {
	exactShardCore
	_ [128 - unsafe.Sizeof(exactShardCore{})]byte // pad to 128 bytes (2x 64B cache lines) to prevent cross-core false sharing
}

// Compile-time guarantee that unsafe.Sizeof(exactShard{}) == 128 bytes.
var (
	_ [128 - unsafe.Sizeof(exactShard{})]byte
	_ [unsafe.Sizeof(exactShard{}) - 128]byte
)

// Router physically partitions subscriptions with zero double-write and zero split-brain:
//   - Exact subscriptions (no '+', '#', '$share/') live ONLY in the 64-way sharded exactShards.
//   - Wildcard ('+', '#') and '$share/' subscriptions live ONLY in the lock-free COW TopicTree.
//
// Both exact and wildcard matches perform zero locks and zero heap allocations on common paths via MatchInto.
type Router struct {
	tree        *TopicTree
	exactShards [exactShardCount]exactShard
}

// NewRouter creates a physically partitioned sharded exact-match router and lock-free COW wildcard trie.
func NewRouter() *Router {
	r := &Router{
		tree: NewTopicTree(),
	}
	for i := range r.exactShards {
		r.exactShards[i].subs = make(map[string]map[string]Subscriber)
		empty := make(map[string][]Subscriber)
		r.exactShards[i].cache.Store(&empty)
	}
	return r
}

func hashTopic(s string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

func (s *exactShard) rebuildLocked() {
	next := make(map[string][]Subscriber, len(s.subs))
	for topic, clients := range s.subs {
		if len(clients) == 0 {
			continue
		}
		list := make([]Subscriber, 0, len(clients))
		for _, sub := range clients {
			list = append(list, sub)
		}
		next[topic] = list
	}
	s.cache.Store(&next)
}

// Subscribe registers a subscription into either the COW TopicTree (for wildcards / $share)
// or the sharded exact-match table (for exact topics), with zero double-write.
func (r *Router) Subscribe(topic, clientID string, qos byte, opts ...SubOption) {
	if topic == "" {
		return
	}
	if stringsContainsWildcard(topic) {
		r.tree.Subscribe(topic, clientID, qos, opts...)
		return
	}

	var opt SubOption
	if len(opts) > 0 {
		opt = opts[0]
	}
	var matchedSubIDs []int
	if opt.SubscriptionID > 0 {
		matchedSubIDs = []int{opt.SubscriptionID}
	}
	subObj := Subscriber{
		ClientID:          clientID,
		QoS:               qos,
		NoLocal:           opt.NoLocal,
		RetainAsPublished: opt.RetainAsPublished,
		RetainHandling:    opt.RetainHandling,
		SubscriptionID:    opt.SubscriptionID,
		MatchedSubIDs:     matchedSubIDs,
	}

	sh := &r.exactShards[hashTopic(topic)&(exactShardCount-1)]
	sh.mu.Lock()
	subMap, exists := sh.subs[topic]
	if !exists {
		subMap = make(map[string]Subscriber)
		sh.subs[topic] = subMap
	}
	subMap[clientID] = subObj
	sh.rebuildLocked()
	sh.mu.Unlock()
}

// Unsubscribe removes a subscription from its owning partition (COW TopicTree or exact shard).
func (r *Router) Unsubscribe(topic, clientID string) {
	if topic == "" {
		return
	}
	if stringsContainsWildcard(topic) {
		r.tree.Unsubscribe(topic, clientID)
		return
	}

	sh := &r.exactShards[hashTopic(topic)&(exactShardCount-1)]
	sh.mu.Lock()
	if subMap, exists := sh.subs[topic]; exists {
		delete(subMap, clientID)
		if len(subMap) == 0 {
			delete(sh.subs, topic)
		}
		sh.rebuildLocked()
	}
	sh.mu.Unlock()
}

// Match finds all matching subscribers for topic and returns a fresh slice copy.
func (r *Router) Match(topic string) []Subscriber {
	return r.MatchWithFilter(topic, nil)
}

// MatchWithFilter finds all matching subscribers, filtering shared-subscription
// round-robin selection to online clients when isOnline is provided, and returns a fresh slice copy.
func (r *Router) MatchWithFilter(topic string, isOnline func(clientID string) bool) []Subscriber {
	var stack [16]Subscriber
	matched := r.MatchInto(topic, stack[:0], isOnline)
	if len(matched) == 0 {
		return nil
	}
	out := make([]Subscriber, len(matched))
	copy(out, matched)
	return out
}

// MatchInto appends all matching subscribers into dst with zero locks and zero heap allocations
// on common paths across both exact fast-path and wildcard COW tree partitions.
func (r *Router) MatchInto(topic string, dst []Subscriber, isOnline func(clientID string) bool) []Subscriber {
	return r.MatchForSenderInto(topic, "", dst, isOnline)
}

// MatchForSenderInto appends all matching subscribers into dst, filtering out
// subscriptions where sub.NoLocal && sub.ClientID == senderClientID before merging
// MatchedSubIDs so a blocked NoLocal subscription never pollutes another delivery ([MQTT-3.3.4]).
func (r *Router) MatchForSenderInto(topic, senderClientID string, dst []Subscriber, isOnline func(clientID string) bool) []Subscriber {
	if topic == "" {
		return dst
	}

	sh := &r.exactShards[hashTopic(topic)&(exactShardCount-1)]
	if cache := sh.cache.Load(); cache != nil {
		if subs := (*cache)[topic]; len(subs) > 0 {
			if len(dst) == 0 {
				if senderClientID == "" {
					dst = append(dst, subs...)
				} else {
					for i := range subs {
						if subs[i].NoLocal && subs[i].ClientID == senderClientID {
							continue
						}
						dst = append(dst, subs[i])
					}
				}
			} else {
				merger := subMerger{dst: dst}
				for i := range subs {
					if senderClientID != "" && subs[i].NoLocal && subs[i].ClientID == senderClientID {
						continue
					}
					merger.add(subs[i])
				}
				dst = merger.dst
			}
		}
	}

	if r.tree.HasSubscriptions() {
		dst = r.tree.MatchForSenderInto(topic, senderClientID, dst, isOnline)
	}
	return dst
}

// MatchBytes finds matching subscribers for a raw []byte topic with zero string allocation
// and returns a fresh slice copy.
func (r *Router) MatchBytes(topicBytes []byte) []Subscriber {
	if len(topicBytes) == 0 {
		return nil
	}
	return r.Match(unsafe.String(unsafe.SliceData(topicBytes), len(topicBytes)))
}

func stringsContainsWildcard(s string) bool {
	if strings.HasPrefix(s, "$share/") {
		return true
	}
	for i := 0; i < len(s); i++ {
		if s[i] == '+' || s[i] == '#' {
			return true
		}
	}
	return false
}
