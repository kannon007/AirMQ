package cluster

// PeerState represents the SWIM-inspired health state of a peer node.
type PeerState int

const (
	StateAlive   PeerState = 1 // Node is healthy and responding to heartbeats
	StateSuspect PeerState = 2 // Node missed heartbeats (2s-4s), suspecting failure, routes retained
	StateDead    PeerState = 3 // Node confirmed dead (>4s), evicted and routes removed
)

func (s PeerState) String() string {
	switch s {
	case StateAlive:
		return "alive"
	case StateSuspect:
		return "suspect"
	case StateDead:
		return "dead"
	default:
		return "unknown"
	}
}

// Cluster internal frame message types
const (
	MsgRouteAdd      byte = 1  // Incremental route subscription addition
	MsgRouteDel      byte = 2  // Incremental route unsubscription
	MsgForwardPub    byte = 3  // Cross-node PUBLISH payload forwarding
	MsgHeartbeat     byte = 4  // Liveness ping carrying 8-byte uint64 local epoch
	MsgRouteSnapshot byte = 5  // Full route reconciliation snapshot
	MsgPeerJoin      byte = 6  // Gossip notification of new peer joining
	MsgPeerList      byte = 7  // Full directory response of known active peers (PEX)
	MsgPeerLeave     byte = 8  // Graceful departure notification
	MsgRouteSyncReq  byte = 9  // Request peer to resend full route snapshot
	MsgRetainSync       byte = 10 // Cross-node retained message replication
	MsgForwardPubV5     byte = 11 // Cross-node MQTT 5.0 PUBLISH forwarding with properties
	MsgClientKick       byte = 12 // Cross-node ClientID takeover kick notification
	MsgRetainedSnapshot byte = 13 // Full retained message snapshot on peer handshake
	MsgRouteSnapshotCont  byte = 14 // Continuation chunk for large route snapshots
	MsgForwardPubScoped   byte = 15 // Cross-node MQTT 5.0 PUBLISH with explicit shared-group delivery scope
	MsgSessionHandoffReq  byte = 16 // Cross-node persistent session handoff request
	MsgSessionHandoffResp byte = 17 // Cross-node persistent session handoff response
	MsgSharedPresence     byte = 18 // Cross-node shared-subscription group online presence update
)

// NodeInfo contains information about a peer broker in the cluster.
type NodeInfo struct {
	ID        string
	RPCAddr   string
	MQTTAddr  string
	State     PeerState
	LastEpoch uint64
}

// ClusterRPC defines the RPC methods for cross-node message forwarding and route sync.
type ClusterRPC interface {
	ForwardPublish(targetNodeID string, topic string, qos byte, payload []byte) error
	BroadcastRoute(nodeID string, topic string, action byte) error // 1=Add, 2=Remove
}
