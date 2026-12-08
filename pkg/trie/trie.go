package trie

import (
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// Subscriber represents a client subscription with its granted QoS and MQTT 5.0 options.
type Subscriber struct {
	ClientID          string
	QoS               byte
	NoLocal           bool  // MQTT 5.0: If true, publisher will not receive messages published by itself
	RetainAsPublished bool  // MQTT 5.0: Forward message with original Retain flag
	RetainHandling    byte  // MQTT 5.0: 0, 1, or 2
	SubscriptionID    int   // MQTT 5.0: Subscription Identifier associated with this filter
	MatchedSubIDs     []int // MQTT 5.0: All non-zero Subscription Identifiers matched across overlapping filters
}

// SubOption configures MQTT 5.0 specific subscription flags.
type SubOption struct {
	NoLocal           bool
	RetainAsPublished bool
	RetainHandling    byte
	SubscriptionID    int
}

type sharedGroupEntry struct {
	group   string
	members []Subscriber // immutable, sorted by ClientID
}

// cowNode is an immutable Copy-On-Write trie node.
// Readers traverse root.Load() completely lock-free with zero allocations.
type cowNode struct {
	children  map[string]*cowNode
	plusChild *cowNode
	hashChild *cowNode
	subs      []Subscriber       // immutable regular subscribers at this node
	shared    []sharedGroupEntry // immutable shared subscription groups at this node
}

func (n *cowNode) clone() *cowNode {
	if n == nil {
		return &cowNode{}
	}
	cp := &cowNode{
		plusChild: n.plusChild,
		hashChild: n.hashChild,
		subs:      n.subs,
		shared:    n.shared,
	}
	if len(n.children) > 0 {
		cp.children = make(map[string]*cowNode, len(n.children))
		for k, v := range n.children {
			cp.children[k] = v
		}
	}
	return cp
}

func (n *cowNode) isEmpty() bool {
	return n == nil || (len(n.subs) == 0 && len(n.shared) == 0 && len(n.children) == 0 && n.plusChild == nil && n.hashChild == nil)
}

// TopicTree implements a lock-free Copy-On-Write MQTT topic matching trie,
// with zero-allocation level traversal and MQTT 5.0 Shared Subscriptions ($share/{group}/{topic}).
type TopicTree struct {
	root              atomic.Pointer[cowNode]
	writeMu           sync.Mutex
	sharedGroupCounts map[string]int
	sharedCursors     sync.Map // groupName -> *atomic.Uint32
}

// NewTopicTree creates a new lock-free COW topic tree.
func NewTopicTree() *TopicTree {
	t := &TopicTree{
		sharedGroupCounts: make(map[string]int),
	}
	t.root.Store(&cowNode{})
	return t
}

// ParseSharedTopic checks if a topic filter is an MQTT shared subscription ($share/group/topic).
func ParseSharedTopic(topic string) (group string, actualTopic string, isShared bool) {
	if strings.HasPrefix(topic, "$share/") {
		parts := strings.SplitN(topic[7:], "/", 2)
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
			return parts[0], parts[1], true
		}
	}
	return "", topic, false
}

// Subscribe adds or updates a subscription for a given client, QoS, and optional MQTT 5.0 flags.
// Path-copies only the nodes along the filter path and atomically swaps the immutable root.
func (t *TopicTree) Subscribe(topic, clientID string, qos byte, opts ...SubOption) {
	group, actualTopic, isShared := ParseSharedTopic(topic)
	if actualTopic == "" {
		return
	}
	levels := strings.Split(actualTopic, "/")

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

	t.writeMu.Lock()
	defer t.writeMu.Unlock()

	oldRoot := t.root.Load()
	newRoot, addedNewShared := t.insertCOW(oldRoot, levels, 0, subObj, isShared, group)
	if isShared && addedNewShared {
		t.sharedGroupCounts[group]++
	}
	t.root.Store(newRoot)
}

func (t *TopicTree) insertCOW(node *cowNode, levels []string, idx int, sub Subscriber, isShared bool, group string) (*cowNode, bool) {
	cp := node.clone()
	if idx == len(levels) {
		if isShared {
			return cp, upsertSharedGroup(cp, group, sub)
		}
		upsertRegularSub(cp, sub)
		return cp, false
	}

	lvl := levels[idx]
	var addedNew bool
	switch lvl {
	case "+":
		cp.plusChild, addedNew = t.insertCOW(cp.plusChild, levels, idx+1, sub, isShared, group)
	case "#":
		cp.hashChild, addedNew = t.insertCOW(cp.hashChild, levels, idx+1, sub, isShared, group)
	default:
		if cp.children == nil {
			cp.children = make(map[string]*cowNode, 1)
		}
		var child *cowNode
		child, addedNew = t.insertCOW(cp.children[lvl], levels, idx+1, sub, isShared, group)
		cp.children[lvl] = child
	}
	return cp, addedNew
}

func upsertRegularSub(n *cowNode, sub Subscriber) {
	for i := range n.subs {
		if n.subs[i].ClientID == sub.ClientID {
			next := make([]Subscriber, len(n.subs))
			copy(next, n.subs)
			next[i] = sub
			n.subs = next
			return
		}
	}
	next := make([]Subscriber, len(n.subs)+1)
	copy(next, n.subs)
	next[len(n.subs)] = sub
	n.subs = next
}

func upsertSharedGroup(n *cowNode, group string, sub Subscriber) bool {
	for i := range n.shared {
		if n.shared[i].group == group {
			members := n.shared[i].members
			for j := range members {
				if members[j].ClientID == sub.ClientID {
					nextMembers := make([]Subscriber, len(members))
					copy(nextMembers, members)
					nextMembers[j] = sub
					nextShared := make([]sharedGroupEntry, len(n.shared))
					copy(nextShared, n.shared)
					nextShared[i].members = nextMembers
					n.shared = nextShared
					return false
				}
			}
			nextMembers := make([]Subscriber, len(members)+1)
			copy(nextMembers, members)
			nextMembers[len(members)] = sub
			sort.Slice(nextMembers, func(a, b int) bool {
				return nextMembers[a].ClientID < nextMembers[b].ClientID
			})
			nextShared := make([]sharedGroupEntry, len(n.shared))
			copy(nextShared, n.shared)
			nextShared[i].members = nextMembers
			n.shared = nextShared
			return true
		}
	}
	nextShared := make([]sharedGroupEntry, len(n.shared)+1)
	copy(nextShared, n.shared)
	nextShared[len(n.shared)] = sharedGroupEntry{
		group:   group,
		members: []Subscriber{sub},
	}
	n.shared = nextShared
	return true
}

// Unsubscribe removes a client's subscription for a given topic filter.
func (t *TopicTree) Unsubscribe(topic, clientID string) bool {
	group, actualTopic, isShared := ParseSharedTopic(topic)
	if actualTopic == "" {
		return false
	}
	levels := strings.Split(actualTopic, "/")

	t.writeMu.Lock()
	defer t.writeMu.Unlock()

	oldRoot := t.root.Load()
	newRoot, removed := t.removeCOW(oldRoot, levels, 0, clientID, isShared, group)
	if !removed {
		return false
	}
	if newRoot == nil {
		newRoot = &cowNode{}
	}
	if isShared {
		if t.sharedGroupCounts[group] > 1 {
			t.sharedGroupCounts[group]--
		} else {
			delete(t.sharedGroupCounts, group)
			t.sharedCursors.Delete(group)
		}
	}
	t.root.Store(newRoot)
	return true
}

func (t *TopicTree) removeCOW(node *cowNode, levels []string, idx int, clientID string, isShared bool, group string) (*cowNode, bool) {
	if node == nil {
		return nil, false
	}
	if idx == len(levels) {
		if isShared {
			nextShared, removed := removeSharedMember(node.shared, group, clientID)
			if !removed {
				return node, false
			}
			cp := node.clone()
			cp.shared = nextShared
			if cp.isEmpty() {
				return nil, true
			}
			return cp, true
		}
		nextSubs, removed := removeRegularSub(node.subs, clientID)
		if !removed {
			return node, false
		}
		cp := node.clone()
		cp.subs = nextSubs
		if cp.isEmpty() {
			return nil, true
		}
		return cp, true
	}

	lvl := levels[idx]
	switch lvl {
	case "+":
		nextChild, removed := t.removeCOW(node.plusChild, levels, idx+1, clientID, isShared, group)
		if !removed {
			return node, false
		}
		cp := node.clone()
		cp.plusChild = nextChild
		if cp.isEmpty() {
			return nil, true
		}
		return cp, true
	case "#":
		nextChild, removed := t.removeCOW(node.hashChild, levels, idx+1, clientID, isShared, group)
		if !removed {
			return node, false
		}
		cp := node.clone()
		cp.hashChild = nextChild
		if cp.isEmpty() {
			return nil, true
		}
		return cp, true
	default:
		child, ok := node.children[lvl]
		if !ok {
			return node, false
		}
		nextChild, removed := t.removeCOW(child, levels, idx+1, clientID, isShared, group)
		if !removed {
			return node, false
		}
		cp := node.clone()
		if nextChild == nil {
			delete(cp.children, lvl)
			if len(cp.children) == 0 {
				cp.children = nil
			}
		} else {
			cp.children[lvl] = nextChild
		}
		if cp.isEmpty() {
			return nil, true
		}
		return cp, true
	}
}

func removeRegularSub(subs []Subscriber, clientID string) ([]Subscriber, bool) {
	for i := range subs {
		if subs[i].ClientID == clientID {
			if len(subs) == 1 {
				return nil, true
			}
			next := make([]Subscriber, len(subs)-1)
			copy(next, subs[:i])
			copy(next[i:], subs[i+1:])
			return next, true
		}
	}
	return subs, false
}

func removeSharedMember(groups []sharedGroupEntry, group, clientID string) ([]sharedGroupEntry, bool) {
	for i := range groups {
		if groups[i].group == group {
			nextMembers, removed := removeRegularSub(groups[i].members, clientID)
			if !removed {
				return groups, false
			}
			if len(nextMembers) == 0 {
				if len(groups) == 1 {
					return nil, true
				}
				next := make([]sharedGroupEntry, len(groups)-1)
				copy(next, groups[:i])
				copy(next[i:], groups[i+1:])
				return next, true
			}
			next := make([]sharedGroupEntry, len(groups))
			copy(next, groups)
			next[i].members = nextMembers
			return next, true
		}
	}
	return groups, false
}

// Match finds all clients matching the published topic and returns their merged subscriptions.
func (t *TopicTree) Match(topic string) []Subscriber {
	return t.MatchWithFilter(topic, nil)
}

// MatchWithFilter finds all matching subscribers, filtering shared-subscription
// round-robin selection to online clients when isOnline is provided.
func (t *TopicTree) MatchWithFilter(topic string, isOnline func(clientID string) bool) []Subscriber {
	var stack [16]Subscriber
	matched := t.MatchInto(topic, stack[:0], isOnline)
	if len(matched) == 0 {
		return nil
	}
	out := make([]Subscriber, len(matched))
	copy(out, matched)
	return out
}

type sharedCollected struct {
	group   string
	members []Subscriber
}

// MatchInto appends all matching subscribers for topic into dst with zero locks and
// zero heap allocations on common paths (no strings.Split, no RWMutex, no per-match map).
func (t *TopicTree) MatchInto(topic string, dst []Subscriber, isOnline func(clientID string) bool) []Subscriber {
	if topic == "" {
		return dst
	}
	root := t.root.Load()
	if root == nil || root.isEmpty() {
		return dst
	}

	isDollar := topic[0] == '$'
	var sharedStack [4]sharedCollected
	sharedHits := sharedStack[:0]

	dst, sharedHits = t.matchWalk(root, topic, 0, true, isDollar, dst, sharedHits)

	if len(sharedHits) == 0 {
		return dst
	}

	// Deduplicate across multiple nodes matching the same shared group, then select 1 member per group
	for i := 0; i < len(sharedHits); i++ {
		if sharedHits[i].group == "" {
			continue
		}
		grp := sharedHits[i].group
		members := sharedHits[i].members
		mergedMulti := false
		var combined []Subscriber
		for j := i + 1; j < len(sharedHits); j++ {
			if sharedHits[j].group == grp {
				if !mergedMulti {
					combined = make([]Subscriber, 0, len(members)+len(sharedHits[j].members))
					combined = append(combined, members...)
					mergedMulti = true
				}
				combined = append(combined, sharedHits[j].members...)
				sharedHits[j].group = ""
			}
		}
		if mergedMulti {
			members = deduplicateSharedMembers(combined)
		}
		if len(members) == 0 {
			continue
		}
		selected := t.selectSharedMember(grp, members, isOnline)
		dst = appendOrMergeSubscriber(dst, selected)
	}
	return dst
}

func (t *TopicTree) matchWalk(
	node *cowNode,
	topic string,
	pos int,
	isFirst bool,
	isDollar bool,
	dst []Subscriber,
	sharedHits []sharedCollected,
) ([]Subscriber, []sharedCollected) {
	// Multi-level wildcard '#' matches current and all remaining levels
	if node.hashChild != nil && !(isFirst && isDollar) {
		dst, sharedHits = collectNode(node.hashChild, dst, sharedHits)
	}

	slash := strings.IndexByte(topic[pos:], '/')
	var level string
	var hasMore bool
	var nextPos int
	if slash < 0 {
		level = topic[pos:]
	} else {
		level = topic[pos : pos+slash]
		hasMore = true
		nextPos = pos + slash + 1
	}

	// 1. Exact child match
	if len(node.children) > 0 {
		if child := node.children[level]; child != nil {
			if !hasMore {
				dst, sharedHits = collectNode(child, dst, sharedHits)
				if child.hashChild != nil {
					dst, sharedHits = collectNode(child.hashChild, dst, sharedHits)
				}
			} else {
				dst, sharedHits = t.matchWalk(child, topic, nextPos, false, isDollar, dst, sharedHits)
			}
		}
	}

	// 2. Single-level wildcard '+' match
	if node.plusChild != nil && !(isFirst && isDollar) {
		if !hasMore {
			dst, sharedHits = collectNode(node.plusChild, dst, sharedHits)
			if node.plusChild.hashChild != nil {
				dst, sharedHits = collectNode(node.plusChild.hashChild, dst, sharedHits)
			}
		} else {
			dst, sharedHits = t.matchWalk(node.plusChild, topic, nextPos, false, isDollar, dst, sharedHits)
		}
	}

	return dst, sharedHits
}

func collectNode(n *cowNode, dst []Subscriber, sharedHits []sharedCollected) ([]Subscriber, []sharedCollected) {
	if len(n.subs) > 0 {
		if len(dst) == 0 {
			dst = append(dst, n.subs...)
		} else {
			for i := range n.subs {
				dst = appendOrMergeSubscriber(dst, n.subs[i])
			}
		}
	}
	for i := range n.shared {
		sharedHits = append(sharedHits, sharedCollected{
			group:   n.shared[i].group,
			members: n.shared[i].members,
		})
	}
	return dst, sharedHits
}

func appendOrMergeSubscriber(dst []Subscriber, sub Subscriber) []Subscriber {
	for i := range dst {
		if dst[i].ClientID == sub.ClientID {
			dst[i] = mergeSubscriber(dst[i], sub)
			return dst
		}
	}
	return append(dst, sub)
}

func deduplicateSharedMembers(members []Subscriber) []Subscriber {
	if len(members) <= 1 {
		return members
	}
	out := make([]Subscriber, 0, len(members))
	for _, m := range members {
		out = appendOrMergeSubscriber(out, m)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ClientID < out[j].ClientID
	})
	return out
}

func mergeSubscriber(dst, src Subscriber) Subscriber {
	if src.QoS > dst.QoS {
		dst.QoS = src.QoS
	}
	dst.RetainAsPublished = dst.RetainAsPublished || src.RetainAsPublished
	dst.NoLocal = dst.NoLocal && src.NoLocal
	if dst.SubscriptionID == 0 && src.SubscriptionID > 0 {
		dst.SubscriptionID = src.SubscriptionID
	}
	dst.MatchedSubIDs = collectSubIDs(dst, src)
	return dst
}

func collectSubIDs(a, b Subscriber) []int {
	if len(a.MatchedSubIDs) == 0 && a.SubscriptionID == 0 && len(b.MatchedSubIDs) == 0 && b.SubscriptionID == 0 {
		return nil
	}
	var ids []int
	appendUnique := func(id int) {
		if id <= 0 {
			return
		}
		for _, existing := range ids {
			if existing == id {
				return
			}
		}
		ids = append(ids, id)
	}
	appendFrom := func(s Subscriber) {
		if len(s.MatchedSubIDs) > 0 {
			for _, id := range s.MatchedSubIDs {
				appendUnique(id)
			}
		} else if s.SubscriptionID > 0 {
			appendUnique(s.SubscriptionID)
		}
	}
	appendFrom(a)
	appendFrom(b)
	return ids
}

func (t *TopicTree) selectSharedMember(group string, members []Subscriber, isOnline func(clientID string) bool) Subscriber {
	if isOnline != nil {
		var onlineBuf [16]Subscriber
		online := onlineBuf[:0]
		for _, m := range members {
			if isOnline(m.ClientID) {
				online = append(online, m)
			}
		}
		if len(online) > 0 {
			members = online
		}
	}
	if len(members) == 1 {
		return members[0]
	}

	val, ok := t.sharedCursors.Load(group)
	if !ok {
		actual, _ := t.sharedCursors.LoadOrStore(group, &atomic.Uint32{})
		val = actual
	}
	idx := val.(*atomic.Uint32).Add(1) - 1
	return members[int(idx)%len(members)]
}

// TopicFilterMatches checks if an MQTT topic filter (including + and #) matches a given topic name.
// Zero-allocation level-by-level comparison.
func TopicFilterMatches(filter, topic string) bool {
	_, filter, _ = ParseSharedTopic(filter)
	if filter == topic {
		return true
	}
	if filter == "" || topic == "" {
		return false
	}

	// MQTT spec: topics starting with '$' cannot be matched by wildcards at the first level
	if topic[0] == '$' && (filter[0] == '+' || filter[0] == '#') {
		return false
	}

	fPos, tPos := 0, 0
	for {
		fSlash := strings.IndexByte(filter[fPos:], '/')
		var fLvl string
		fMore := false
		if fSlash < 0 {
			fLvl = filter[fPos:]
		} else {
			fLvl = filter[fPos : fPos+fSlash]
			fMore = true
		}

		if fLvl == "#" {
			return !fMore
		}

		if tPos > len(topic) {
			return false
		}
		tSlash := strings.IndexByte(topic[tPos:], '/')
		var tLvl string
		tMore := false
		if tSlash < 0 {
			tLvl = topic[tPos:]
		} else {
			tLvl = topic[tPos : tPos+tSlash]
			tMore = true
		}

		if fLvl != "+" && fLvl != tLvl {
			return false
		}

		if !fMore && !tMore {
			return true
		}
		if !fMore {
			return false
		}
		fPos += fSlash + 1
		if !tMore {
			// Check if remaining filter is just "#" (e.g. filter "a/b/#" matches topic "a/b")
			return filter[fPos:] == "#"
		}
		tPos += tSlash + 1
	}
}
