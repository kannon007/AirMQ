package cluster

import (
	"sync"
	"sync/atomic"

	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/trie"
)

// ClusterRouter manages cross-node routing of MQTT publications and tracks route versions (Epoch).
type ClusterRouter struct {
	mu                sync.RWMutex
	localNodeID       string
	remoteTree        *trie.TopicTree                // Tracks all remote node topic subscriptions (kept for compatibility)
	remoteRegularTree *trie.TopicTree                // Tracks non-shared remote node subscriptions
	sharedGroupTrees   map[string]*trie.TopicTree     // group -> TopicTree coordinating $share/{group}/{topic} across local + remote nodes
	sharedGroupOffline map[string]map[string]bool     // group -> nodeID -> true if all members of group on that node are offline
	nodeTopics         map[string]map[string]struct{} // remoteNodeID -> set of topics subscribed by that node
	localTopics       map[string]int                 // topic -> count of local subscriptions
	localEpoch        uint64                         // Monotonically increasing epoch of local route changes
	remoteEpochs      map[string]uint64              // remoteNodeID -> last known epoch
	rpcClient         ClusterRPC
}

func NewClusterRouter(localNodeID string, rpcClient ClusterRPC) *ClusterRouter {
	return &ClusterRouter{
		localNodeID:       localNodeID,
		remoteTree:        trie.NewTopicTree(),
		remoteRegularTree: trie.NewTopicTree(),
		sharedGroupTrees:   make(map[string]*trie.TopicTree),
		sharedGroupOffline: make(map[string]map[string]bool),
		nodeTopics:         make(map[string]map[string]struct{}),
		localTopics:       make(map[string]int),
		remoteEpochs:      make(map[string]uint64),
		rpcClient:         rpcClient,
	}
}

// LocalEpoch returns the current route generation epoch of the local node.
func (cr *ClusterRouter) LocalEpoch() uint64 {
	return atomic.LoadUint64(&cr.localEpoch)
}

// IncEpoch increments the local route generation epoch.
func (cr *ClusterRouter) IncEpoch() uint64 {
	return atomic.AddUint64(&cr.localEpoch, 1)
}

// RemoteEpoch returns the last known epoch for a remote node.
func (cr *ClusterRouter) RemoteEpoch(remoteNodeID string) uint64 {
	cr.mu.RLock()
	defer cr.mu.RUnlock()
	return cr.remoteEpochs[remoteNodeID]
}

// SetRemoteEpoch records the remote node's route epoch.
func (cr *ClusterRouter) SetRemoteEpoch(remoteNodeID string, epoch uint64) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	cr.remoteEpochs[remoteNodeID] = epoch
}

func (cr *ClusterRouter) subscribeSharedLocked(group, topic, nodeID string) {
	gt, ok := cr.sharedGroupTrees[group]
	if !ok {
		gt = trie.NewTopicTree()
		cr.sharedGroupTrees[group] = gt
	}
	gt.Subscribe(topic, nodeID, 1)
}

func (cr *ClusterRouter) unsubscribeSharedLocked(group, topic, nodeID string) {
	if gt, ok := cr.sharedGroupTrees[group]; ok {
		gt.Unsubscribe(topic, nodeID)
		if !gt.HasSubscriptions() {
			delete(cr.sharedGroupTrees, group)
			delete(cr.sharedGroupOffline, group)
		}
	}
	if off, ok := cr.sharedGroupOffline[group]; ok {
		delete(off, nodeID)
		if len(off) == 0 {
			delete(cr.sharedGroupOffline, group)
		}
	}
}

// SetNodeSharedGroupOnline updates whether nodeID currently has at least one online subscriber
// in the given $share/{group}. Nodes with no online members are skipped during shared routing
// unless all candidate nodes are offline.
func (cr *ClusterRouter) SetNodeSharedGroupOnline(nodeID, group string, online bool) {
	if nodeID == "" || group == "" {
		return
	}
	cr.mu.Lock()
	if online {
		if off, ok := cr.sharedGroupOffline[group]; ok {
			delete(off, nodeID)
			if len(off) == 0 {
				delete(cr.sharedGroupOffline, group)
			}
		}
	} else {
		off, ok := cr.sharedGroupOffline[group]
		if !ok {
			off = make(map[string]bool)
			cr.sharedGroupOffline[group] = off
		}
		off[nodeID] = true
	}
	cr.mu.Unlock()
}

// HasSharedRoutes reports whether any shared subscription groups are registered locally or remotely.
func (cr *ClusterRouter) HasSharedRoutes() bool {
	cr.mu.RLock()
	has := len(cr.sharedGroupTrees) > 0
	cr.mu.RUnlock()
	return has
}

// AddLocalTopic records a locally subscribed topic and bumps local epoch only on 0 -> 1 transition.
func (cr *ClusterRouter) AddLocalTopic(topic string) bool {
	cr.mu.Lock()
	prev := cr.localTopics[topic]
	cr.localTopics[topic] = prev + 1
	if prev == 0 {
		if group, _, isShared := trie.ParseSharedTopic(topic); isShared {
			cr.subscribeSharedLocked(group, topic, cr.localNodeID)
		}
	}
	cr.mu.Unlock()

	if prev == 0 {
		cr.IncEpoch()
		return true
	}
	return false
}

// RemoveLocalTopic decrements a locally subscribed topic and bumps local epoch only on 1 -> 0 transition.
func (cr *ClusterRouter) RemoveLocalTopic(topic string) bool {
	cr.mu.Lock()
	count, exists := cr.localTopics[topic]
	if !exists {
		cr.mu.Unlock()
		return false
	}
	if count <= 1 {
		delete(cr.localTopics, topic)
		if group, _, isShared := trie.ParseSharedTopic(topic); isShared {
			cr.unsubscribeSharedLocked(group, topic, cr.localNodeID)
		}
		cr.mu.Unlock()
		cr.IncEpoch()
		return true
	}
	cr.localTopics[topic] = count - 1
	cr.mu.Unlock()
	return false
}

// LocalTopics returns a snapshot copy of all active unique local subscribed topics.
func (cr *ClusterRouter) LocalTopics() []string {
	cr.mu.RLock()
	defer cr.mu.RUnlock()
	res := make([]string, 0, len(cr.localTopics))
	for t := range cr.localTopics {
		res = append(res, t)
	}
	return res
}

// OnRemoteRouteSync updates the routing table when a remote broker advertises a subscription.
func (cr *ClusterRouter) OnRemoteRouteSync(remoteNodeID, topic string, action byte) {
	if remoteNodeID == cr.localNodeID {
		return
	}
	group, _, isShared := trie.ParseSharedTopic(topic)

	cr.mu.Lock()
	defer cr.mu.Unlock()

	if action == 1 { // Add
		if cr.nodeTopics[remoteNodeID] == nil {
			cr.nodeTopics[remoteNodeID] = make(map[string]struct{})
		}
		cr.nodeTopics[remoteNodeID][topic] = struct{}{}
		cr.remoteTree.Subscribe(topic, remoteNodeID, 1)
		if isShared {
			cr.subscribeSharedLocked(group, topic, remoteNodeID)
		} else {
			cr.remoteRegularTree.Subscribe(topic, remoteNodeID, 1)
		}
	} else if action == 2 { // Remove
		if tMap, exists := cr.nodeTopics[remoteNodeID]; exists {
			delete(tMap, topic)
		}
		cr.remoteTree.Unsubscribe(topic, remoteNodeID)
		if isShared {
			cr.unsubscribeSharedLocked(group, topic, remoteNodeID)
		} else {
			cr.remoteRegularTree.Unsubscribe(topic, remoteNodeID)
		}
	}
}

// SyncRouteSnapshot reconciles all subscriptions for a remote node (reconnect reconciliation).
func (cr *ClusterRouter) SyncRouteSnapshot(remoteNodeID string, topics []string) {
	if remoteNodeID == cr.localNodeID {
		return
	}
	cr.mu.Lock()
	defer cr.mu.Unlock()

	newMap := make(map[string]struct{}, len(topics))
	for _, t := range topics {
		newMap[t] = struct{}{}
	}

	oldTopics := cr.nodeTopics[remoteNodeID]
	for t := range oldTopics {
		if _, keep := newMap[t]; keep {
			continue
		}
		cr.remoteTree.Unsubscribe(t, remoteNodeID)
		if group, _, isShared := trie.ParseSharedTopic(t); isShared {
			cr.unsubscribeSharedLocked(group, t, remoteNodeID)
		} else {
			cr.remoteRegularTree.Unsubscribe(t, remoteNodeID)
		}
	}

	for t := range newMap {
		if oldTopics != nil {
			if _, already := oldTopics[t]; already {
				continue
			}
		}
		cr.remoteTree.Subscribe(t, remoteNodeID, 1)
		if group, _, isShared := trie.ParseSharedTopic(t); isShared {
			cr.subscribeSharedLocked(group, t, remoteNodeID)
		} else {
			cr.remoteRegularTree.Subscribe(t, remoteNodeID, 1)
		}
	}
	cr.nodeTopics[remoteNodeID] = newMap
}

// AppendRouteSnapshot adds additional snapshot topics for a remote node without clearing existing ones.
func (cr *ClusterRouter) AppendRouteSnapshot(remoteNodeID string, topics []string) {
	if remoteNodeID == cr.localNodeID || len(topics) == 0 {
		return
	}
	cr.mu.Lock()
	defer cr.mu.Unlock()

	if cr.nodeTopics[remoteNodeID] == nil {
		cr.nodeTopics[remoteNodeID] = make(map[string]struct{}, len(topics))
	}
	for _, t := range topics {
		cr.nodeTopics[remoteNodeID][t] = struct{}{}
		cr.remoteTree.Subscribe(t, remoteNodeID, 1)
		if group, _, isShared := trie.ParseSharedTopic(t); isShared {
			cr.subscribeSharedLocked(group, t, remoteNodeID)
		} else {
			cr.remoteRegularTree.Subscribe(t, remoteNodeID, 1)
		}
	}
}

// EvictNode cleans up all remote routes when a peer node goes offline or times out.
func (cr *ClusterRouter) EvictNode(remoteNodeID string) {
	cr.mu.Lock()
	defer cr.mu.Unlock()

	if topics, exists := cr.nodeTopics[remoteNodeID]; exists {
		for t := range topics {
			cr.remoteTree.Unsubscribe(t, remoteNodeID)
			if group, _, isShared := trie.ParseSharedTopic(t); isShared {
				cr.unsubscribeSharedLocked(group, t, remoteNodeID)
			} else {
				cr.remoteRegularTree.Unsubscribe(t, remoteNodeID)
			}
		}
		delete(cr.nodeTopics, remoteNodeID)
	}
	delete(cr.remoteEpochs, remoteNodeID)
	for grp, off := range cr.sharedGroupOffline {
		delete(off, remoteNodeID)
		if len(off) == 0 {
			delete(cr.sharedGroupOffline, grp)
		}
	}
}

// ScopedClusterRPC is an optional extension of ClusterRPC for forwarding PublishPackets with
// explicit shared-subscription group delivery scopes so $share groups deliver once cluster-wide.
type ScopedClusterRPC interface {
	ForwardPublishPacketScoped(targetNodeID string, pkt *protocol.PublishPacket, allowedSharedGroups []string) error
}

func (cr *ClusterRouter) matchTargetNodes(topic string) map[string]struct{} {
	cr.mu.RLock()
	regMatches := cr.remoteRegularTree.Match(topic)
	var sharedWinners []string
	for _, gt := range cr.sharedGroupTrees {
		if m := gt.Match(topic); len(m) > 0 {
			sharedWinners = append(sharedWinners, m[0].ClientID)
		}
	}
	cr.mu.RUnlock()

	if len(regMatches) == 0 && len(sharedWinners) == 0 {
		return nil
	}

	nodeSet := make(map[string]struct{}, len(regMatches)+len(sharedWinners))
	for _, m := range regMatches {
		if m.ClientID != cr.localNodeID {
			nodeSet[m.ClientID] = struct{}{}
		}
	}
	for _, winner := range sharedWinners {
		if winner != cr.localNodeID {
			nodeSet[winner] = struct{}{}
		}
	}
	return nodeSet
}

// RoutePublishToClusterScoped computes cluster-wide regular and shared-subscription routing for pkt,
// forwards to selected remote nodes, and returns the set of local shared groups authorized to deliver
// along with whether any shared group matched cluster-wide.
func (cr *ClusterRouter) RoutePublishToClusterScoped(pkt *protocol.PublishPacket) (map[string]bool, bool) {
	if pkt == nil {
		return nil, false
	}

	cr.mu.RLock()
	regMatches := cr.remoteRegularTree.Match(pkt.Topic)
	hasShared := false
	var localGroups map[string]bool
	var remoteGroupTargets map[string][]string

	if len(cr.sharedGroupTrees) > 0 {
		for group, gt := range cr.sharedGroupTrees {
			offNodes := cr.sharedGroupOffline[group]
			var isOnline func(string) bool
			if len(offNodes) > 0 {
				isOnline = func(nodeID string) bool {
					return !offNodes[nodeID]
				}
			}
			m := gt.MatchWithFilter(pkt.Topic, isOnline)
			if len(m) == 0 {
				continue
			}
			hasShared = true
			winner := m[0].ClientID
			if winner == cr.localNodeID {
				if localGroups == nil {
					localGroups = make(map[string]bool)
				}
				localGroups[group] = true
			} else {
				if remoteGroupTargets == nil {
					remoteGroupTargets = make(map[string][]string)
				}
				remoteGroupTargets[winner] = append(remoteGroupTargets[winner], group)
			}
		}
	}
	cr.mu.RUnlock()

	if cr.rpcClient == nil {
		return localGroups, hasShared
	}

	if !hasShared {
		if len(regMatches) == 0 {
			return nil, false
		}
		extRPC, hasExt := cr.rpcClient.(ExtendedClusterRPC)
		for _, m := range regMatches {
			if m.ClientID == cr.localNodeID {
				continue
			}
			if hasExt {
				_ = extRPC.ForwardPublishPacket(m.ClientID, pkt)
			} else {
				_ = cr.rpcClient.ForwardPublish(m.ClientID, pkt.Topic, pkt.QoS, pkt.Payload)
			}
		}
		return nil, false
	}

	// Merge regular remote nodes and shared-group winning remote nodes.
	allTargets := make(map[string][]string, len(regMatches)+len(remoteGroupTargets))
	for _, m := range regMatches {
		if m.ClientID != cr.localNodeID {
			if _, exists := allTargets[m.ClientID]; !exists {
				allTargets[m.ClientID] = nil
			}
		}
	}
	for nodeID, groups := range remoteGroupTargets {
		allTargets[nodeID] = groups
	}

	if len(allTargets) == 0 {
		return localGroups, true
	}

	scopedRPC, hasScoped := cr.rpcClient.(ScopedClusterRPC)
	extRPC, hasExt := cr.rpcClient.(ExtendedClusterRPC)
	for nodeID, groups := range allTargets {
		if hasScoped {
			_ = scopedRPC.ForwardPublishPacketScoped(nodeID, pkt, groups)
		} else if hasExt {
			_ = extRPC.ForwardPublishPacket(nodeID, pkt)
		} else {
			_ = cr.rpcClient.ForwardPublish(nodeID, pkt.Topic, pkt.QoS, pkt.Payload)
		}
	}
	return localGroups, true
}

// RouteToCluster finds all remote broker nodes that have subscribers matching the topic,
// and forwards exactly ONE copy to each remote node via the RPC mesh.
func (cr *ClusterRouter) RouteToCluster(topic string, qos byte, payload []byte) error {
	if cr.rpcClient == nil {
		return nil
	}
	nodeSet := cr.matchTargetNodes(topic)
	for nodeID := range nodeSet {
		_ = cr.rpcClient.ForwardPublish(nodeID, topic, qos, payload)
	}
	return nil
}

// RoutePublishToCluster forwards a full PublishPacket (including MQTT 5.0 properties and retain flag)
// to each matching remote node, using ExtendedClusterRPC when supported by rpcClient.
func (cr *ClusterRouter) RoutePublishToCluster(pkt *protocol.PublishPacket) error {
	if pkt == nil || cr.rpcClient == nil {
		return nil
	}
	nodeSet := cr.matchTargetNodes(pkt.Topic)
	if len(nodeSet) == 0 {
		return nil
	}

	extRPC, hasExt := cr.rpcClient.(ExtendedClusterRPC)
	for nodeID := range nodeSet {
		if hasExt {
			_ = extRPC.ForwardPublishPacket(nodeID, pkt)
		} else {
			_ = cr.rpcClient.ForwardPublish(nodeID, pkt.Topic, pkt.QoS, pkt.Payload)
		}
	}
	return nil
}
