package cluster

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kannon007/AirMQ/pkg/metrics"
	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/store"
)

const (
	maxClusterFrameSize  = 16 * 1024 * 1024
	maxHandshakeFieldLen = 1024
	handshakeTimeout     = 5 * time.Second
	peerReadTimeout      = 8 * time.Second
	peerWriteTimeout     = 3 * time.Second
)

var (
	ErrPeerNotFound      = errors.New("cluster peer connection not found")
	ErrClusterAuthFailed = errors.New("cluster peer authentication failed")
)

type LocalDispatcher interface {
	DeliverFromCluster(topic string, qos byte, payload []byte)
}

// ClusterPacketDispatcher is an optional extension of LocalDispatcher for full MQTT 5.0
// packet delivery and retained message replication across cluster nodes.
type ClusterPacketDispatcher interface {
	DeliverPacketFromCluster(pkt *protocol.PublishPacket)
	SyncRetainedFromCluster(pkt *protocol.PublishPacket, deleted bool)
}

// ClusterScopedDispatcher is an optional extension of LocalDispatcher for delivering
// forwarded packets with explicit shared-subscription group scopes.
type ClusterScopedDispatcher interface {
	DeliverScopedFromCluster(pkt *protocol.PublishPacket, allowedSharedGroups []string)
}

// SessionHandoffPayload carries a persistent session snapshot and its offline queue
// during cross-node CleanStart=false session migration.
type SessionHandoffPayload struct {
	Session *store.PersistedSession   `json:"session,omitempty"`
	Offline []*protocol.PublishPacket `json:"offline,omitempty"`
}

// ClusterServerCallback is an optional extension of LocalDispatcher for cluster-wide
// session takeover notifications.
type ClusterServerCallback interface {
	EvictLocalClient(clientID string)
}

// ClusterKickTimestampCallback is an optional extension of LocalDispatcher for timestamp-ordered
// cross-node session eviction so stale kicks never kill newer connections.
type ClusterKickTimestampCallback interface {
	EvictLocalClientAt(clientID string, kickTimeNano int64)
}

// ClusterSessionHandoffCallback is an optional extension of LocalDispatcher for atomic
// cross-node session export and deletion during CleanStart=false reconnects.
type ClusterSessionHandoffCallback interface {
	ExportAndDeleteSession(clientID string) (*SessionHandoffPayload, bool)
}

// RetainedSnapshotProvider is an optional extension of LocalDispatcher for supplying
// local retained messages during peer handshake convergence.
type RetainedSnapshotProvider interface {
	ExportRetainedMessages() []*protocol.PublishPacket
}

// ExtendedClusterRPC is an optional extension of ClusterRPC for forwarding full PublishPackets.
type ExtendedClusterRPC interface {
	ForwardPublishPacket(targetNodeID string, pkt *protocol.PublishPacket) error
}

type peerLink struct {
	conn       net.Conn
	writeMu    sync.Mutex
	hbInFlight atomic.Bool
}

func (p *peerLink) writeFrame(frame []byte) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_ = p.conn.SetWriteDeadline(time.Now().Add(peerWriteTimeout))
	written := 0
	for written < len(frame) {
		n, err := p.conn.Write(frame[written:])
		if err != nil {
			return err
		}
		written += n
	}
	return nil
}

// ClusterMesh manages peer TCP connections, SWIM-inspired 3-state health,
// PEX decentralized discovery, route propagation, and message forwarding.
type ClusterMesh struct {
	mu                 sync.RWMutex
	nodeID             string
	listenAddr         string
	listener           net.Listener
	secret             string
	serverTLS          *tls.Config
	clientTLS          *tls.Config
	closed             bool
	peers              map[string]*peerLink // peerNodeID -> synchronized peer connection
	peerAddrs          map[string]string    // peerNodeID -> cluster listen addr
	peerStates         map[string]PeerState // peerNodeID -> StateAlive / StateSuspect / StateDead
	peerLastSeen       map[string]time.Time // peerNodeID -> last heartbeat timestamp
	peerDisconnectTime map[string]time.Time // peerNodeID -> last disconnect timestamp
	knownAddrs         map[string]string    // peerNodeID -> known cluster listen addr (for auto-reconnect)
	connecting         map[string]bool      // peerNodeID or addr -> in-flight dial protection
	router             *ClusterRouter
	dispatcher         LocalDispatcher
	metricsReg         atomic.Pointer[metrics.Registry]
	handoffSeq         atomic.Uint64
	handoffPending     sync.Map // uint64 -> chan *SessionHandoffPayload
	lastKickNano       atomic.Int64
	stopCh             chan struct{}
	closeOnce          sync.Once
}

func isValidPeerAddr(addr string) bool {
	addr = strings.TrimSpace(addr)
	if addr == "" || len(addr) > maxHandshakeFieldLen {
		return false
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil || strings.TrimSpace(host) == "" {
		return false
	}
	port, err := strconv.Atoi(portStr)
	return err == nil && port >= 1 && port <= 65535
}

func NewClusterMesh(nodeID, listenAddr string, dispatcher LocalDispatcher) *ClusterMesh {
	mesh := &ClusterMesh{
		nodeID:             nodeID,
		listenAddr:         listenAddr,
		peers:              make(map[string]*peerLink),
		peerAddrs:          make(map[string]string),
		peerStates:         make(map[string]PeerState),
		peerLastSeen:       make(map[string]time.Time),
		peerDisconnectTime: make(map[string]time.Time),
		knownAddrs:         make(map[string]string),
		connecting:         make(map[string]bool),
		dispatcher:         dispatcher,
		stopCh:             make(chan struct{}),
	}
	mesh.metricsReg.Store(metrics.Default)
	mesh.router = NewClusterRouter(nodeID, mesh)
	return mesh
}

// SetTLSConfig configures optional TLS encryption for inter-node cluster mesh connections.
func (m *ClusterMesh) SetTLSConfig(serverTLS, clientTLS *tls.Config) {
	m.mu.Lock()
	if serverTLS != nil {
		m.serverTLS = serverTLS.Clone()
	} else {
		m.serverTLS = nil
	}
	if clientTLS != nil {
		m.clientTLS = clientTLS.Clone()
	} else {
		m.clientTLS = nil
	}
	m.mu.Unlock()
}

func (m *ClusterMesh) getTLSConfigs() (serverTLS, clientTLS *tls.Config) {
	m.mu.RLock()
	serverTLS = m.serverTLS
	clientTLS = m.clientTLS
	m.mu.RUnlock()
	return serverTLS, clientTLS
}

// SetSecret configures a shared cluster secret for HMAC-SHA256 peer authentication.
func (m *ClusterMesh) SetSecret(secret string) {
	m.mu.Lock()
	m.secret = secret
	m.mu.Unlock()
}

func (m *ClusterMesh) getSecret() string {
	m.mu.RLock()
	s := m.secret
	m.mu.RUnlock()
	return s
}

// SetMetrics overrides the metrics registry used by this mesh instance.
func (m *ClusterMesh) SetMetrics(reg *metrics.Registry) {
	if reg != nil {
		m.metricsReg.Store(reg)
	}
}

func (m *ClusterMesh) getMetrics() *metrics.Registry {
	if reg := m.metricsReg.Load(); reg != nil {
		return reg
	}
	return metrics.Default
}

func (m *ClusterMesh) Router() *ClusterRouter {
	return m.router
}

func (m *ClusterMesh) NodeID() string {
	return m.nodeID
}

func (m *ClusterMesh) ListenAddr() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.listenAddr
}

// Peers returns a copy of currently connected peer IDs.
func (m *ClusterMesh) Peers() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	res := make([]string, 0, len(m.peers))
	for id := range m.peers {
		res = append(res, id)
	}
	return res
}

// PeerState returns the current health state of a peer.
func (m *ClusterMesh) PeerState(peerID string) PeerState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.peerStates[peerID]
}

// PeerDetail provides snapshot info for cluster observability.
type PeerDetail struct {
	NodeID   string
	Addr     string
	State    string
	LastSeen time.Time
}

// GetPeersDetails returns snapshot details of all cluster peers.
func (m *ClusterMesh) GetPeersDetails() []PeerDetail {
	m.mu.RLock()
	defer m.mu.RUnlock()

	res := make([]PeerDetail, 0, len(m.knownAddrs)+len(m.peers))
	seen := make(map[string]bool)

	for id, link := range m.peers {
		seen[id] = true
		state := "alive"
		if s, ok := m.peerStates[id]; ok {
			switch s {
			case StateSuspect:
				state = "suspect"
			case StateDead:
				state = "dead"
			default:
				state = "alive"
			}
		}
		addr := ""
		if a, ok := m.peerAddrs[id]; ok {
			addr = a
		} else if link != nil && link.conn != nil {
			addr = link.conn.RemoteAddr().String()
		}
		res = append(res, PeerDetail{
			NodeID:   id,
			Addr:     addr,
			State:    state,
			LastSeen: m.peerLastSeen[id],
		})
	}

	for id, addr := range m.knownAddrs {
		if !seen[id] {
			res = append(res, PeerDetail{
				NodeID:   id,
				Addr:     addr,
				State:    "dead",
				LastSeen: m.peerLastSeen[id],
			})
		}
	}

	return res
}

func (m *ClusterMesh) snapshotPeers(excludeID string) []*peerLink {
	m.mu.RLock()
	links := make([]*peerLink, 0, len(m.peers))
	for id, link := range m.peers {
		if id != excludeID && link != nil {
			links = append(links, link)
		}
	}
	m.mu.RUnlock()
	return links
}

func (m *ClusterMesh) getPeerLink(nodeID string) (*peerLink, bool) {
	m.mu.RLock()
	link, ok := m.peers[nodeID]
	m.mu.RUnlock()
	return link, ok && link != nil
}

// Start begins listening for peer broker connections and starts the heartbeat loop.
func (m *ClusterMesh) Start() error {
	listenAddr := m.ListenAddr()
	serverTLS, _ := m.getTLSConfigs()
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("failed to bind cluster mesh on %s: %w", listenAddr, err)
	}
	if serverTLS != nil {
		ln = tls.NewListener(ln, serverTLS)
	}
	m.mu.Lock()
	m.listener = ln
	if strings.HasSuffix(m.listenAddr, ":0") {
		m.listenAddr = ln.Addr().String()
	}
	m.mu.Unlock()
	go m.acceptLoop()
	go m.heartbeatLoop()
	return nil
}

// Join connects to one or more seed nodes to discover the full cluster mesh.
func (m *ClusterMesh) Join(seeds []string) error {
	selfAddr := m.ListenAddr()
	var errs []error
	for _, s := range seeds {
		s = strings.TrimSpace(s)
		if s == "" || s == selfAddr {
			continue
		}
		if err := m.ConnectPeer("", s); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 && len(errs) == len(seeds) {
		return fmt.Errorf("failed to connect to any cluster seeds: %v", errs)
	}
	return nil
}

// heartbeatLoop executes periodic 1s heartbeat and SWIM 3-state failure detection.
func (m *ClusterMesh) heartbeatLoop() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	type peerWriteTarget struct {
		id   string
		link *peerLink
	}
	type dialTarget struct {
		id   string
		addr string
	}

	for {
		select {
		case <-m.stopCh:
			return
		case now := <-ticker.C:
			m.mu.Lock()

			// 1. SWIM 3-State Health Evaluation
			var evictedPeers []string
			for peerID, last := range m.peerLastSeen {
				duration := now.Sub(last)
				currState := m.peerStates[peerID]

				if duration > 4*time.Second {
					// Transition to StateDead: evict node and route
					log.Printf("[ClusterMesh] Peer %s confirmed DEAD (>4s timeout, %v), evicting from cluster", peerID, duration)
					if link, ok := m.peers[peerID]; ok {
						_ = link.conn.Close()
						delete(m.peers, peerID)
					}
					delete(m.peerLastSeen, peerID)
					delete(m.peerStates, peerID)
					delete(m.peerAddrs, peerID)
					if _, known := m.knownAddrs[peerID]; known {
						m.peerDisconnectTime[peerID] = now
					}
					evictedPeers = append(evictedPeers, peerID)
				} else if duration > 2*time.Second {
					// Transition to StateSuspect: suspecting failure, but retain routes
					if currState == StateAlive {
						m.peerStates[peerID] = StateSuspect
						log.Printf("[ClusterMesh] Peer %s heartbeat delayed (%v > 2s), marking SUSPECT (routes retained)", peerID, duration)
					}
				}
			}

			// 2. Snapshot active peer links for lock-free heartbeat writes
			targets := make([]peerWriteTarget, 0, len(m.peers))
			for peerID, link := range m.peers {
				if link != nil {
					targets = append(targets, peerWriteTarget{id: peerID, link: link})
				}
			}

			// 3. Auto-reconnect: dial if m.nodeID < peerID OR disconnected for > 3s (seed restart recovery)
			var toDial []dialTarget
			for peerID, addr := range m.knownAddrs {
				if peerID != m.nodeID && m.peers[peerID] == nil && !m.connecting[peerID] {
					discAt, hasDisc := m.peerDisconnectTime[peerID]
					if m.nodeID < peerID || (hasDisc && now.Sub(discAt) > 3*time.Second) {
						toDial = append(toDial, dialTarget{id: peerID, addr: addr})
					}
				}
			}

			onlineCount := int64(len(m.peers))
			localEpoch := m.router.LocalEpoch()
			m.mu.Unlock()

			for _, peerID := range evictedPeers {
				m.router.EvictNode(peerID)
			}

			// Send heartbeats outside m.mu
			hbFrame := make([]byte, 5+8)
			hbFrame[0] = MsgHeartbeat
			binary.BigEndian.PutUint32(hbFrame[1:5], 8)
			binary.BigEndian.PutUint64(hbFrame[5:13], localEpoch)

			for _, t := range targets {
				if !t.link.hbInFlight.CompareAndSwap(false, true) {
					continue
				}
				go func(target peerWriteTarget) {
					defer target.link.hbInFlight.Store(false)
					if err := target.link.writeFrame(hbFrame); err != nil {
						log.Printf("[ClusterMesh] Peer %s write heartbeat failed: %v", target.id, err)
					}
				}(t)
			}

			m.getMetrics().SetClusterNodesOnline(onlineCount)

			for _, d := range toDial {
				go m.ConnectPeer(d.id, d.addr)
			}
		}
	}
}

func (m *ClusterMesh) acceptLoop() {
	for {
		conn, err := m.listener.Accept()
		if err != nil {
			select {
			case <-m.stopCh:
				return
			default:
				log.Printf("[ClusterMesh] Accept error: %v", err)
				continue
			}
		}
		go m.handlePeerConn(conn, false)
	}
}

func computeClusterHMAC(secret string, nonce []byte, nodeID, listenAddr string) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(nonce)
	mac.Write([]byte{0})
	mac.Write([]byte(nodeID))
	mac.Write([]byte{0})
	mac.Write([]byte(listenAddr))
	return mac.Sum(nil)
}

func (m *ClusterMesh) authenticatePeer(conn net.Conn, remoteNodeID, remoteListenAddr string) error {
	secret := m.getSecret()
	if secret == "" {
		return nil
	}

	var myChallenge [16]byte
	if _, err := rand.Read(myChallenge[:]); err != nil {
		return err
	}
	if _, err := conn.Write(myChallenge[:]); err != nil {
		return err
	}

	var peerChallenge [16]byte
	if _, err := io.ReadFull(conn, peerChallenge[:]); err != nil {
		return err
	}

	myProof := computeClusterHMAC(secret, peerChallenge[:], m.nodeID, m.ListenAddr())
	if _, err := conn.Write(myProof); err != nil {
		return err
	}

	var peerProof [32]byte
	if _, err := io.ReadFull(conn, peerProof[:]); err != nil {
		return err
	}

	expected := computeClusterHMAC(secret, myChallenge[:], remoteNodeID, remoteListenAddr)
	if !hmac.Equal(peerProof[:], expected) {
		return ErrClusterAuthFailed
	}
	return nil
}

// ConnectPeer dials a peer broker node with deduplication and deterministic tie-breaking.
func (m *ClusterMesh) ConnectPeer(peerID, peerAddr string) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return errors.New("cluster mesh closed")
	}
	if peerID != "" && m.peers[peerID] != nil {
		m.mu.Unlock()
		return nil
	}
	key := peerID
	if key == "" {
		key = peerAddr
	}
	if m.connecting[key] {
		m.mu.Unlock()
		return nil
	}
	m.connecting[key] = true
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		delete(m.connecting, key)
		m.mu.Unlock()
	}()

	_, clientTLS := m.getTLSConfigs()
	var conn net.Conn
	var err error
	if clientTLS != nil {
		conn, err = tls.DialWithDialer(&net.Dialer{Timeout: 3 * time.Second}, "tcp", peerAddr, clientTLS)
	} else {
		conn, err = net.DialTimeout("tcp", peerAddr, 3*time.Second)
	}
	if err != nil {
		return fmt.Errorf("failed to dial peer %s at %s: %w", peerID, peerAddr, err)
	}

	_ = conn.SetDeadline(time.Now().Add(handshakeTimeout))

	// 1. Send our extended handshake:
	// [2-byte NodeID len][NodeID][2-byte Addr len][ClusterListenAddr]
	handshake := encodeHandshake(m.nodeID, m.ListenAddr())
	if _, err := conn.Write(handshake); err != nil {
		conn.Close()
		return err
	}

	// 2. Read remote peer's handshake response
	remoteNodeID, remoteListenAddr, err := decodeHandshake(conn)
	if err != nil {
		conn.Close()
		return fmt.Errorf("handshake with %s failed: %w", peerAddr, err)
	}
	if remoteNodeID == "" || remoteNodeID == m.nodeID {
		conn.Close()
		return fmt.Errorf("invalid remote node ID %q from %s", remoteNodeID, peerAddr)
	}

	// 3. Authenticate when cluster secret is configured
	if err := m.authenticatePeer(conn, remoteNodeID, remoteListenAddr); err != nil {
		conn.Close()
		return fmt.Errorf("cluster auth with %s failed: %w", peerAddr, err)
	}

	_ = conn.SetDeadline(time.Time{})

	link := &peerLink{conn: conn}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		conn.Close()
		return errors.New("cluster mesh closed")
	}
	if existing, ok := m.peers[remoteNodeID]; ok && existing != nil {
		if m.nodeID < remoteNodeID {
			// Outbound initiated by smaller nodeID wins; replace existing inbound
			_ = existing.conn.Close()
		} else {
			// Smaller peer's inbound connection wins; drop duplicate outbound
			m.mu.Unlock()
			conn.Close()
			return nil
		}
	}

	m.peers[remoteNodeID] = link
	if isValidPeerAddr(remoteListenAddr) {
		m.peerAddrs[remoteNodeID] = remoteListenAddr
		m.knownAddrs[remoteNodeID] = remoteListenAddr
	} else if isValidPeerAddr(peerAddr) {
		m.peerAddrs[remoteNodeID] = peerAddr
		m.knownAddrs[remoteNodeID] = peerAddr
	}
	m.peerStates[remoteNodeID] = StateAlive
	m.peerLastSeen[remoteNodeID] = time.Now()
	delete(m.peerDisconnectTime, remoteNodeID)
	onlineCount := int64(len(m.peers))
	m.mu.Unlock()

	m.getMetrics().SetClusterNodesOnline(onlineCount)

	// 4. Immediately exchange route and retained snapshots with newly connected peer
	_ = m.SendRouteSnapshot(remoteNodeID, m.router.LocalTopics())
	go func() {
		_ = m.SendRetainedSnapshot(remoteNodeID)
	}()

	go m.handlePeerConn(conn, true)
	return nil
}

func (m *ClusterMesh) handlePeerConn(conn net.Conn, isOutbound bool) {
	defer conn.Close()

	var remoteNodeID string
	var remoteListenAddr string

	if !isOutbound {
		_ = conn.SetDeadline(time.Now().Add(handshakeTimeout))

		// 1. Read remote handshake
		var err error
		remoteNodeID, remoteListenAddr, err = decodeHandshake(conn)
		if err != nil || remoteNodeID == "" || remoteNodeID == m.nodeID {
			return
		}

		// 2. Reply with our handshake
		respHandshake := encodeHandshake(m.nodeID, m.ListenAddr())
		if _, err := conn.Write(respHandshake); err != nil {
			return
		}

		// 3. Authenticate when cluster secret is configured
		if err := m.authenticatePeer(conn, remoteNodeID, remoteListenAddr); err != nil {
			return
		}

		_ = conn.SetDeadline(time.Time{})

		link := &peerLink{conn: conn}

		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return
		}
		if existing, ok := m.peers[remoteNodeID]; ok && existing != nil {
			if remoteNodeID < m.nodeID {
				// Inbound initiated by smaller nodeID wins; replace existing outbound
				_ = existing.conn.Close()
			} else {
				// Local smaller nodeID keeps its outbound connection; drop duplicate inbound
				m.mu.Unlock()
				return
			}
		}
		m.peers[remoteNodeID] = link
		if isValidPeerAddr(remoteListenAddr) {
			m.peerAddrs[remoteNodeID] = remoteListenAddr
			m.knownAddrs[remoteNodeID] = remoteListenAddr
		}
		m.peerStates[remoteNodeID] = StateAlive
		m.peerLastSeen[remoteNodeID] = time.Now()
		delete(m.peerDisconnectTime, remoteNodeID)
		onlineCount := int64(len(m.peers))

		// Collect current peer directory for PEX
		peerList := make([]NodeInfo, 0, len(m.peers)+1)
		peerList = append(peerList, NodeInfo{ID: m.nodeID, RPCAddr: m.listenAddr})
		for pID, pAddr := range m.peerAddrs {
			if pID != remoteNodeID {
				peerList = append(peerList, NodeInfo{ID: pID, RPCAddr: pAddr})
			}
		}
		m.mu.Unlock()

		m.getMetrics().SetClusterNodesOnline(onlineCount)

		// 4. Send PeerList to new node (PEX)
		_ = m.sendPeerList(link, peerList)

		// 5. Broadcast PeerJoin to existing peers
		if remoteListenAddr != "" {
			m.broadcastPeerJoin(remoteNodeID, remoteListenAddr)
		}

		// 6. Send our local route and retained snapshots to the new peer
		_ = m.SendRouteSnapshot(remoteNodeID, m.router.LocalTopics())
		go func() {
			_ = m.SendRetainedSnapshot(remoteNodeID)
		}()
	} else {
		// Outbound: remoteNodeID already set in ConnectPeer
		m.mu.RLock()
		for id, link := range m.peers {
			if link != nil && link.conn == conn {
				remoteNodeID = id
				remoteListenAddr = m.peerAddrs[id]
				break
			}
		}
		m.mu.RUnlock()
		if remoteNodeID == "" {
			return
		}
	}

	defer func() {
		var onlineCount int64
		var changed bool
		m.mu.Lock()
		if existing, ok := m.peers[remoteNodeID]; ok && existing != nil && existing.conn == conn {
			delete(m.peers, remoteNodeID)
			delete(m.peerLastSeen, remoteNodeID)
			delete(m.peerStates, remoteNodeID)
			delete(m.peerAddrs, remoteNodeID)
			if _, stillKnown := m.knownAddrs[remoteNodeID]; stillKnown {
				m.peerDisconnectTime[remoteNodeID] = time.Now()
			}
			onlineCount = int64(len(m.peers))
			changed = true
		}
		m.mu.Unlock()
		if changed {
			m.router.EvictNode(remoteNodeID)
			m.getMetrics().SetClusterNodesOnline(onlineCount)
		}
	}()

	// Frame processing loop
	var header [5]byte // 1 byte Type + 4 bytes Length
	for {
		_ = conn.SetReadDeadline(time.Now().Add(peerReadTimeout))
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return
		}
		msgType := header[0]
		payloadLen := binary.BigEndian.Uint32(header[1:5])
		if payloadLen > maxClusterFrameSize {
			log.Printf("[ClusterMesh] Rejecting oversized frame (%d bytes) from peer %s", payloadLen, remoteNodeID)
			return
		}

		var payload []byte
		if payloadLen > 0 {
			payload = make([]byte, payloadLen)
			if _, err := io.ReadFull(conn, payload); err != nil {
				return
			}
		}

		m.touchPeer(remoteNodeID)
		m.handleFrame(remoteNodeID, msgType, payload)
		m.touchPeer(remoteNodeID)
	}
}

func (m *ClusterMesh) touchPeer(remoteNodeID string) {
	if remoteNodeID == "" {
		return
	}
	m.mu.Lock()
	if _, ok := m.peers[remoteNodeID]; ok {
		m.peerLastSeen[remoteNodeID] = time.Now()
		if m.peerStates[remoteNodeID] == StateSuspect {
			m.peerStates[remoteNodeID] = StateAlive
			log.Printf("[ClusterMesh] Peer %s recovered from SUSPECT to ALIVE", remoteNodeID)
		}
	}
	m.mu.Unlock()
}

func (m *ClusterMesh) handleFrame(remoteNodeID string, msgType byte, payload []byte) {
	switch msgType {
	case MsgHeartbeat:
		// Heartbeat received: check remote epoch and request resync on mismatch
		if len(payload) >= 8 {
			remoteEpoch := binary.BigEndian.Uint64(payload[:8])
			lastEpoch := m.router.RemoteEpoch(remoteNodeID)
			if remoteEpoch != lastEpoch {
				m.router.SetRemoteEpoch(remoteNodeID, remoteEpoch)
				go m.sendRouteSyncReq(remoteNodeID)
			}
		}
	case MsgRouteSyncReq:
		go m.SendRouteSnapshot(remoteNodeID, m.router.LocalTopics())
	case MsgRouteAdd:
		topic := string(payload)
		m.router.OnRemoteRouteSync(remoteNodeID, topic, 1)
	case MsgRouteDel:
		topic := string(payload)
		m.router.OnRemoteRouteSync(remoteNodeID, topic, 2)
	case MsgRouteSnapshot, MsgRouteSnapshotCont:
		// Decode topic list: 2 bytes count + (2 bytes len + string)*
		if len(payload) >= 2 {
			count := int(binary.BigEndian.Uint16(payload[:2]))
			capHint := count
			if maxPossible := len(payload) / 2; capHint > maxPossible {
				capHint = maxPossible
			}
			offset := 2
			topics := make([]string, 0, capHint)
			for i := 0; i < count && offset+2 <= len(payload); i++ {
				tLen := int(binary.BigEndian.Uint16(payload[offset : offset+2]))
				offset += 2
				if offset+tLen > len(payload) {
					break
				}
				topics = append(topics, string(payload[offset:offset+tLen]))
				offset += tLen
			}
			if msgType == MsgRouteSnapshot {
				m.router.SyncRouteSnapshot(remoteNodeID, topics)
			} else {
				m.router.AppendRouteSnapshot(remoteNodeID, topics)
			}
		}
	case MsgForwardPub:
		if len(payload) < 3 {
			return
		}
		qos := payload[0]
		topicLen := int(binary.BigEndian.Uint16(payload[1:3]))
		if len(payload) < 3+topicLen {
			return
		}
		topic := string(payload[3 : 3+topicLen])
		pubPayload := payload[3+topicLen:]

		if m.dispatcher != nil {
			m.dispatcher.DeliverFromCluster(topic, qos, pubPayload)
		}
	case MsgForwardPubV5:
		retain, pkt, ok := decodePacketFrame(payload)
		if !ok {
			return
		}
		pkt.Retain = retain
		if pd, ok := m.dispatcher.(ClusterPacketDispatcher); ok {
			pd.DeliverPacketFromCluster(pkt)
		} else if m.dispatcher != nil {
			m.dispatcher.DeliverFromCluster(pkt.Topic, pkt.QoS, pkt.Payload)
		}
	case MsgForwardPubScoped:
		if len(payload) < 2 {
			return
		}
		groupCount := int(binary.BigEndian.Uint16(payload[:2]))
		offset := 2
		var groups []string
		if groupCount > 0 {
			capHint := groupCount
			if maxPossible := len(payload) / 2; capHint > maxPossible {
				capHint = maxPossible
			}
			groups = make([]string, 0, capHint)
			for i := 0; i < groupCount; i++ {
				if offset+2 > len(payload) {
					return
				}
				gLen := int(binary.BigEndian.Uint16(payload[offset : offset+2]))
				offset += 2
				if offset+gLen > len(payload) {
					return
				}
				groups = append(groups, string(payload[offset:offset+gLen]))
				offset += gLen
			}
		}
		retain, pkt, ok := decodePacketFrame(payload[offset:])
		if !ok {
			return
		}
		pkt.Retain = retain
		if sd, ok := m.dispatcher.(ClusterScopedDispatcher); ok {
			sd.DeliverScopedFromCluster(pkt, groups)
		} else if pd, ok := m.dispatcher.(ClusterPacketDispatcher); ok {
			pd.DeliverPacketFromCluster(pkt)
		} else if m.dispatcher != nil {
			m.dispatcher.DeliverFromCluster(pkt.Topic, pkt.QoS, pkt.Payload)
		}
	case MsgClientKick:
		var kickNano int64
		var clientID string
		if len(payload) > 8 {
			kickNano = int64(binary.BigEndian.Uint64(payload[:8]))
			clientID = string(payload[8:])
		} else {
			clientID = string(payload)
		}
		if clientID != "" {
			if cb, ok := m.dispatcher.(ClusterKickTimestampCallback); ok && kickNano > 0 {
				go cb.EvictLocalClientAt(clientID, kickNano)
			} else if cb, ok := m.dispatcher.(ClusterServerCallback); ok {
				go cb.EvictLocalClient(clientID)
			}
		}
	case MsgSessionHandoffReq:
		if len(payload) <= 8 {
			return
		}
		reqID := binary.BigEndian.Uint64(payload[:8])
		clientID := string(payload[8:])
		go m.handleSessionHandoffReq(remoteNodeID, reqID, clientID)
	case MsgSessionHandoffResp:
		if len(payload) < 9 {
			return
		}
		reqID := binary.BigEndian.Uint64(payload[:8])
		found := payload[8] != 0
		var hp *SessionHandoffPayload
		if found && len(payload) > 9 {
			var decoded SessionHandoffPayload
			if err := json.Unmarshal(payload[9:], &decoded); err == nil && decoded.Session != nil {
				hp = &decoded
			}
		}
		if val, ok := m.handoffPending.Load(reqID); ok {
			if ch, ok := val.(chan *SessionHandoffPayload); ok {
				select {
				case ch <- hp:
				default:
				}
			}
		}
	case MsgSharedPresence:
		if len(payload) < 2 {
			return
		}
		online := payload[0] != 0
		group := string(payload[1:])
		if group != "" {
			m.router.SetNodeSharedGroupOnline(remoteNodeID, group, online)
		}
	case MsgRetainedSnapshot:
		if len(payload) < 2 {
			return
		}
		count := int(binary.BigEndian.Uint16(payload[:2]))
		offset := 2
		pd, hasPD := m.dispatcher.(ClusterPacketDispatcher)
		for i := 0; i < count && offset+4 <= len(payload); i++ {
			itemLen := int(binary.BigEndian.Uint32(payload[offset : offset+4]))
			offset += 4
			if itemLen < 0 || offset+itemLen > len(payload) {
				break
			}
			_, pkt, ok := decodePacketFrame(payload[offset : offset+itemLen])
			offset += itemLen
			if ok && hasPD {
				pkt.Retain = true
				pd.SyncRetainedFromCluster(pkt, false)
			}
		}
	case MsgRetainSync:
		deleted, pkt, ok := decodePacketFrame(payload)
		if !ok {
			return
		}
		pkt.Retain = !deleted
		if pd, ok := m.dispatcher.(ClusterPacketDispatcher); ok {
			pd.SyncRetainedFromCluster(pkt, deleted)
		}
	case MsgPeerJoin:
		// Gossip new peer discovery: [2-byte idLen][id][2-byte addrLen][addr]
		pID, pAddr, err := decodePeerTuple(payload)
		if err == nil && pID != "" && pID != m.nodeID && isValidPeerAddr(pAddr) {
			m.mu.Lock()
			m.knownAddrs[pID] = pAddr
			alreadyConnected := (m.peers[pID] != nil)
			m.mu.Unlock()

			// Deterministic Tie-Breaking: only dial if m.nodeID < pID
			if !alreadyConnected && m.nodeID < pID {
				log.Printf("[ClusterMesh] Discovered new peer %s at %s via Gossip, initiating link...", pID, pAddr)
				go m.ConnectPeer(pID, pAddr)
			}
		}
	case MsgPeerList:
		// PEX directory response: [2-byte count] + tuples
		if len(payload) >= 2 {
			count := int(binary.BigEndian.Uint16(payload[:2]))
			offset := 2
			for i := 0; i < count && offset < len(payload); i++ {
				pID, pAddr, n, err := decodePeerTupleWithOffset(payload[offset:])
				if err != nil {
					break
				}
				offset += n
				if pID == "" || pID == m.nodeID || !isValidPeerAddr(pAddr) {
					continue
				}

				m.mu.Lock()
				m.knownAddrs[pID] = pAddr
				alreadyConnected := (m.peers[pID] != nil)
				m.mu.Unlock()

				// Deterministic Tie-Breaking: only dial if m.nodeID < pID
				if !alreadyConnected && m.nodeID < pID {
					log.Printf("[ClusterMesh] Discovered peer %s (%s) from peer list, initiating link...", pID, pAddr)
					go m.ConnectPeer(pID, pAddr)
				}
			}
		}
	case MsgPeerLeave:
		// Graceful departure notification; verify leavingID matches authenticated remoteNodeID
		leavingID := remoteNodeID
		if len(payload) >= 2 {
			idLen := int(binary.BigEndian.Uint16(payload[:2]))
			if len(payload) >= 2+idLen && idLen > 0 {
				leavingID = string(payload[2 : 2+idLen])
			}
		}
		if leavingID != remoteNodeID {
			log.Printf("[ClusterMesh] Ignoring spoofed MsgPeerLeave for %q from peer %q", leavingID, remoteNodeID)
			return
		}
		log.Printf("[ClusterMesh] Peer %s gracefully left the cluster", leavingID)
		m.mu.Lock()
		if link, ok := m.peers[leavingID]; ok {
			_ = link.conn.Close()
			delete(m.peers, leavingID)
		}
		delete(m.peerLastSeen, leavingID)
		delete(m.peerStates, leavingID)
		delete(m.peerAddrs, leavingID)
		delete(m.knownAddrs, leavingID)
		delete(m.peerDisconnectTime, leavingID)
		onlineCount := int64(len(m.peers))
		m.mu.Unlock()
		m.router.EvictNode(leavingID)
		m.getMetrics().SetClusterNodesOnline(onlineCount)
	}
}

// BroadcastPeerLeave notifies all connected peers of graceful departure before shutting down.
func (m *ClusterMesh) BroadcastPeerLeave() {
	links := m.snapshotPeers("")

	idBytes := []byte(m.nodeID)
	payloadLen := 2 + len(idBytes)
	frame := make([]byte, 5+payloadLen)
	frame[0] = MsgPeerLeave
	binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))
	binary.BigEndian.PutUint16(frame[5:7], uint16(len(idBytes)))
	copy(frame[7:], idBytes)

	for _, link := range links {
		_ = link.writeFrame(frame)
	}
	time.Sleep(30 * time.Millisecond) // Allow TCP buffer to flush
}

// sendPeerList sends known cluster directory to a newly joined node.
func (m *ClusterMesh) sendPeerList(link *peerLink, peers []NodeInfo) error {
	payloadLen := 2
	for _, p := range peers {
		payloadLen += 2 + len(p.ID) + 2 + len(p.RPCAddr)
	}

	frame := make([]byte, 5+payloadLen)
	frame[0] = MsgPeerList
	binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))
	binary.BigEndian.PutUint16(frame[5:7], uint16(len(peers)))

	offset := 7
	for _, p := range peers {
		binary.BigEndian.PutUint16(frame[offset:offset+2], uint16(len(p.ID)))
		offset += 2
		copy(frame[offset:], p.ID)
		offset += len(p.ID)

		binary.BigEndian.PutUint16(frame[offset:offset+2], uint16(len(p.RPCAddr)))
		offset += 2
		copy(frame[offset:], p.RPCAddr)
		offset += len(p.RPCAddr)
	}

	return link.writeFrame(frame)
}

// broadcastPeerJoin gossips a new node's existence to all existing peers.
func (m *ClusterMesh) broadcastPeerJoin(newNodeID, newAddr string) {
	links := m.snapshotPeers(newNodeID)
	if len(links) == 0 {
		return
	}

	idBytes := []byte(newNodeID)
	addrBytes := []byte(newAddr)
	payloadLen := 2 + len(idBytes) + 2 + len(addrBytes)

	frame := make([]byte, 5+payloadLen)
	frame[0] = MsgPeerJoin
	binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))
	binary.BigEndian.PutUint16(frame[5:7], uint16(len(idBytes)))
	copy(frame[7:7+len(idBytes)], idBytes)

	offset := 7 + len(idBytes)
	binary.BigEndian.PutUint16(frame[offset:offset+2], uint16(len(addrBytes)))
	copy(frame[offset+2:], addrBytes)

	for _, link := range links {
		_ = link.writeFrame(frame)
	}
}

func (m *ClusterMesh) sendRouteSyncReq(targetNodeID string) {
	link, ok := m.getPeerLink(targetNodeID)
	if !ok {
		return
	}
	var frame [5]byte
	frame[0] = MsgRouteSyncReq
	_ = link.writeFrame(frame[:])
}

const (
	maxRouteSnapshotTopics = 4096
	maxRouteSnapshotBytes  = 4 * 1024 * 1024
)

func buildRouteSnapshotFrame(msgType byte, topics []string) []byte {
	payloadLen := 2
	for _, t := range topics {
		payloadLen += 2 + len(t)
	}
	buf := make([]byte, 5+payloadLen)
	buf[0] = msgType
	binary.BigEndian.PutUint32(buf[1:5], uint32(payloadLen))
	binary.BigEndian.PutUint16(buf[5:7], uint16(len(topics)))

	offset := 7
	for _, t := range topics {
		binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(t)))
		offset += 2
		copy(buf[offset:], t)
		offset += len(t)
	}
	return buf
}

// SendRouteSnapshot synchronizes all current local topics to a remote node,
// chunking large route tables across multiple frames to prevent uint16 or frame-size overflows.
func (m *ClusterMesh) SendRouteSnapshot(targetNodeID string, topics []string) error {
	link, ok := m.getPeerLink(targetNodeID)
	if !ok {
		return ErrPeerNotFound
	}

	if len(topics) == 0 {
		return link.writeFrame(buildRouteSnapshotFrame(MsgRouteSnapshot, nil))
	}

	chunkStart := 0
	chunkBytes := 2
	isFirst := true

	for i, t := range topics {
		if len(t) > 65535 {
			continue
		}
		entrySize := 2 + len(t)
		chunkCount := i - chunkStart
		if chunkCount > 0 && (chunkCount >= maxRouteSnapshotTopics || chunkBytes+entrySize > maxRouteSnapshotBytes) {
			msgType := MsgRouteSnapshot
			if !isFirst {
				msgType = MsgRouteSnapshotCont
			}
			if err := link.writeFrame(buildRouteSnapshotFrame(msgType, topics[chunkStart:i])); err != nil {
				return err
			}
			isFirst = false
			chunkStart = i
			chunkBytes = 2
		}
		chunkBytes += entrySize
	}

	if chunkStart < len(topics) {
		msgType := MsgRouteSnapshot
		if !isFirst {
			msgType = MsgRouteSnapshotCont
		}
		return link.writeFrame(buildRouteSnapshotFrame(msgType, topics[chunkStart:]))
	}
	return nil
}

// SendRetainedSnapshot sends all local retained messages to targetNodeID on peer handshake.
func (m *ClusterMesh) SendRetainedSnapshot(targetNodeID string) error {
	provider, ok := m.dispatcher.(RetainedSnapshotProvider)
	if !ok {
		return nil
	}
	msgs := provider.ExportRetainedMessages()
	if len(msgs) == 0 {
		return nil
	}
	link, ok := m.getPeerLink(targetNodeID)
	if !ok {
		return ErrPeerNotFound
	}

	flushChunk := func(items [][]byte) error {
		if len(items) == 0 {
			return nil
		}
		payloadLen := 2
		for _, it := range items {
			payloadLen += 4 + len(it)
		}
		frame := make([]byte, 5+payloadLen)
		frame[0] = MsgRetainedSnapshot
		binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))
		binary.BigEndian.PutUint16(frame[5:7], uint16(len(items)))
		offset := 7
		for _, it := range items {
			binary.BigEndian.PutUint32(frame[offset:offset+4], uint32(len(it)))
			offset += 4
			copy(frame[offset:], it)
			offset += len(it)
		}
		return link.writeFrame(frame)
	}

	var chunk [][]byte
	chunkBytes := 2
	for _, pkt := range msgs {
		if pkt == nil || pkt.Topic == "" {
			continue
		}
		raw := encodePacketFrame(MsgRetainSync, false, pkt)
		item := raw[5:] // strip 5-byte outer frame header
		if 4+len(item) > maxClusterFrameSize-1024 {
			continue
		}
		if len(chunk) > 0 && (len(chunk) >= maxRouteSnapshotTopics || chunkBytes+4+len(item) > maxRouteSnapshotBytes) {
			if err := flushChunk(chunk); err != nil {
				return err
			}
			chunk = chunk[:0]
			chunkBytes = 2
		}
		chunk = append(chunk, item)
		chunkBytes += 4 + len(item)
	}
	return flushChunk(chunk)
}

func (m *ClusterMesh) nextKickTimestampNano() int64 {
	now := time.Now().UnixNano()
	for {
		prev := m.lastKickNano.Load()
		next := now
		if next <= prev {
			next = prev + 1
		}
		if m.lastKickNano.CompareAndSwap(prev, next) {
			return next
		}
	}
}

// BroadcastClientKick notifies all connected peers to evict any live local session for clientID
// carrying a monotonic TimestampNano so stale kicks never kill newer connections.
func (m *ClusterMesh) BroadcastClientKick(clientID string) error {
	return m.BroadcastClientKickAt(clientID, m.nextKickTimestampNano())
}

// BroadcastClientKickAt notifies all connected peers to evict any live local session for clientID
// older than timestampNano.
func (m *ClusterMesh) BroadcastClientKickAt(clientID string, timestampNano int64) error {
	if clientID == "" {
		return nil
	}
	links := m.snapshotPeers("")
	if len(links) == 0 {
		return nil
	}
	if timestampNano <= 0 {
		timestampNano = m.nextKickTimestampNano()
	}
	idBytes := []byte(clientID)
	payloadLen := 8 + len(idBytes)
	frame := make([]byte, 5+payloadLen)
	frame[0] = MsgClientKick
	binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))
	binary.BigEndian.PutUint64(frame[5:13], uint64(timestampNano))
	copy(frame[13:], idBytes)
	for _, link := range links {
		_ = link.writeFrame(frame)
	}
	return nil
}

// RequestSessionHandoff queries connected cluster peers for a persistent session belonging to
// clientID, returning the exported session + offline queue from the owning peer if found.
func (m *ClusterMesh) RequestSessionHandoff(clientID string, timeout time.Duration) (*SessionHandoffPayload, bool) {
	if clientID == "" {
		return nil, false
	}
	links := m.snapshotPeers("")
	if len(links) == 0 {
		return nil, false
	}
	if timeout <= 0 {
		timeout = 500 * time.Millisecond
	}

	reqID := m.handoffSeq.Add(1)
	respCh := make(chan *SessionHandoffPayload, len(links))
	m.handoffPending.Store(reqID, respCh)
	defer m.handoffPending.Delete(reqID)

	idBytes := []byte(clientID)
	payloadLen := 8 + len(idBytes)
	frame := make([]byte, 5+payloadLen)
	frame[0] = MsgSessionHandoffReq
	binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))
	binary.BigEndian.PutUint64(frame[5:13], reqID)
	copy(frame[13:], idBytes)

	sent := 0
	for _, link := range links {
		if err := link.writeFrame(frame); err == nil {
			sent++
		}
	}
	if sent == 0 {
		return nil, false
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for received := 0; received < sent; received++ {
		select {
		case hp := <-respCh:
			if hp != nil && hp.Session != nil {
				return hp, true
			}
		case <-timer.C:
			return nil, false
		case <-m.stopCh:
			return nil, false
		}
	}
	return nil, false
}

func (m *ClusterMesh) handleSessionHandoffReq(remoteNodeID string, reqID uint64, clientID string) {
	link, ok := m.getPeerLink(remoteNodeID)
	if !ok {
		return
	}
	var rawJSON []byte
	found := false
	if cb, ok := m.dispatcher.(ClusterSessionHandoffCallback); ok && clientID != "" {
		if payload, exists := cb.ExportAndDeleteSession(clientID); exists && payload != nil && payload.Session != nil {
			if data, err := json.Marshal(payload); err == nil && 9+len(data) <= maxClusterFrameSize {
				rawJSON = data
				found = true
			}
		}
	}
	payloadLen := 9 + len(rawJSON)
	frame := make([]byte, 5+payloadLen)
	frame[0] = MsgSessionHandoffResp
	binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))
	binary.BigEndian.PutUint64(frame[5:13], reqID)
	if found {
		frame[13] = 1
		copy(frame[14:], rawJSON)
	}
	_ = link.writeFrame(frame)
}

// SetLocalSharedGroupOnline updates local shared-group online presence and broadcasts to peers.
func (m *ClusterMesh) SetLocalSharedGroupOnline(group string, online bool) {
	if group == "" {
		return
	}
	m.router.SetNodeSharedGroupOnline(m.nodeID, group, online)
	links := m.snapshotPeers("")
	if len(links) == 0 {
		return
	}
	gBytes := []byte(group)
	payloadLen := 1 + len(gBytes)
	frame := make([]byte, 5+payloadLen)
	frame[0] = MsgSharedPresence
	binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))
	if online {
		frame[5] = 1
	}
	copy(frame[6:], gBytes)
	for _, link := range links {
		_ = link.writeFrame(frame)
	}
}

// ForwardPublish satisfies cluster.ClusterRPC.
func (m *ClusterMesh) ForwardPublish(targetNodeID string, topic string, qos byte, payload []byte) error {
	link, ok := m.getPeerLink(targetNodeID)
	if !ok {
		return ErrPeerNotFound
	}

	topicBytes := []byte(topic)
	payloadLen := 1 + 2 + len(topicBytes) + len(payload)
	frame := make([]byte, 5+payloadLen)
	frame[0] = MsgForwardPub
	binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))

	frame[5] = qos
	binary.BigEndian.PutUint16(frame[6:8], uint16(len(topicBytes)))
	copy(frame[8:8+len(topicBytes)], topicBytes)
	copy(frame[8+len(topicBytes):], payload)

	err := link.writeFrame(frame)
	if err == nil {
		m.getMetrics().IncClusterRoutedMsgs(1)
	}
	return err
}

func encodePacketFrame(msgType byte, flag bool, pkt *protocol.PublishPacket) []byte {
	topicBytes := []byte(pkt.Topic)
	propBytes := protocol.EncodeProperties(pkt.Properties)
	payloadLen := 1 + 1 + 2 + len(topicBytes) + len(propBytes) + len(pkt.Payload)
	frame := make([]byte, 5+payloadLen)
	frame[0] = msgType
	binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))

	offset := 5
	if flag {
		frame[offset] = 1
	}
	offset++
	frame[offset] = pkt.QoS
	offset++
	binary.BigEndian.PutUint16(frame[offset:offset+2], uint16(len(topicBytes)))
	offset += 2
	copy(frame[offset:offset+len(topicBytes)], topicBytes)
	offset += len(topicBytes)
	copy(frame[offset:offset+len(propBytes)], propBytes)
	offset += len(propBytes)
	copy(frame[offset:], pkt.Payload)
	return frame
}

func decodePacketFrame(payload []byte) (flag bool, pkt *protocol.PublishPacket, ok bool) {
	if len(payload) < 4 {
		return false, nil, false
	}
	flag = payload[0] != 0
	qos := payload[1]
	topicLen := int(binary.BigEndian.Uint16(payload[2:4]))
	if len(payload) < 4+topicLen {
		return false, nil, false
	}
	topic := string(payload[4 : 4+topicLen])
	rest := payload[4+topicLen:]

	props, propConsumed, err := protocol.DecodeProperties(rest)
	if err != nil {
		return false, nil, false
	}
	if props != nil && props.IsEmpty() {
		props = nil
	}
	var pubPayload []byte
	if len(rest) > propConsumed {
		pubPayload = append([]byte(nil), rest[propConsumed:]...)
	}
	return flag, &protocol.PublishPacket{
		Topic:      topic,
		QoS:        qos,
		Properties: props,
		Payload:    pubPayload,
	}, true
}

// ForwardPublishPacket satisfies ExtendedClusterRPC, forwarding a full MQTT 5.0 PublishPacket.
func (m *ClusterMesh) ForwardPublishPacket(targetNodeID string, pkt *protocol.PublishPacket) error {
	if pkt == nil {
		return nil
	}
	link, ok := m.getPeerLink(targetNodeID)
	if !ok {
		return ErrPeerNotFound
	}

	frame := encodePacketFrame(MsgForwardPubV5, pkt.Retain, pkt)
	err := link.writeFrame(frame)
	if err == nil {
		m.getMetrics().IncClusterRoutedMsgs(1)
	}
	return err
}

// ForwardPublishPacketScoped satisfies ScopedClusterRPC, forwarding a PublishPacket with
// explicit allowed shared-subscription groups for the target node.
func (m *ClusterMesh) ForwardPublishPacketScoped(targetNodeID string, pkt *protocol.PublishPacket, allowedSharedGroups []string) error {
	if pkt == nil {
		return nil
	}
	link, ok := m.getPeerLink(targetNodeID)
	if !ok {
		return ErrPeerNotFound
	}

	pktFrame := encodePacketFrame(MsgForwardPubV5, pkt.Retain, pkt)
	pktBody := pktFrame[5:]

	groupHdrLen := 2
	for _, g := range allowedSharedGroups {
		groupHdrLen += 2 + len(g)
	}
	payloadLen := groupHdrLen + len(pktBody)
	frame := make([]byte, 5+payloadLen)
	frame[0] = MsgForwardPubScoped
	binary.BigEndian.PutUint32(frame[1:5], uint32(payloadLen))
	binary.BigEndian.PutUint16(frame[5:7], uint16(len(allowedSharedGroups)))

	offset := 7
	for _, g := range allowedSharedGroups {
		binary.BigEndian.PutUint16(frame[offset:offset+2], uint16(len(g)))
		offset += 2
		copy(frame[offset:], g)
		offset += len(g)
	}
	copy(frame[offset:], pktBody)

	err := link.writeFrame(frame)
	if err == nil {
		m.getMetrics().IncClusterRoutedMsgs(1)
	}
	return err
}

// BroadcastRetained replicates a retained message set or deletion to all connected peers.
func (m *ClusterMesh) BroadcastRetained(pkt *protocol.PublishPacket, deleted bool) error {
	if pkt == nil {
		return nil
	}
	links := m.snapshotPeers("")
	if len(links) == 0 {
		return nil
	}

	frame := encodePacketFrame(MsgRetainSync, deleted, pkt)
	for _, link := range links {
		_ = link.writeFrame(frame)
	}
	return nil
}

// BroadcastRoute satisfies cluster.ClusterRPC with reference-counted route propagation.
func (m *ClusterMesh) BroadcastRoute(nodeID string, topic string, action byte) error {
	var changed bool
	var msgType byte
	if action == 1 {
		changed = m.router.AddLocalTopic(topic)
		msgType = MsgRouteAdd
	} else if action == 2 {
		changed = m.router.RemoveLocalTopic(topic)
		msgType = MsgRouteDel
	} else {
		return nil
	}
	if !changed {
		return nil
	}

	links := m.snapshotPeers("")
	if len(links) == 0 {
		return nil
	}

	topicBytes := []byte(topic)
	frame := make([]byte, 5+len(topicBytes))
	frame[0] = msgType
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(topicBytes)))
	copy(frame[5:], topicBytes)

	for _, link := range links {
		_ = link.writeFrame(frame)
	}
	return nil
}

func (m *ClusterMesh) Close() error {
	m.closeOnce.Do(func() {
		m.BroadcastPeerLeave()
		close(m.stopCh)
		if m.listener != nil {
			_ = m.listener.Close()
		}
		m.mu.Lock()
		m.closed = true
		for _, link := range m.peers {
			if link != nil && link.conn != nil {
				_ = link.conn.Close()
			}
		}
		m.mu.Unlock()
	})
	return nil
}

// Handshake encoding & decoding helpers
func encodeHandshake(nodeID, listenAddr string) []byte {
	idBytes := []byte(nodeID)
	addrBytes := []byte(listenAddr)
	buf := make([]byte, 2+len(idBytes)+2+len(addrBytes))
	binary.BigEndian.PutUint16(buf[:2], uint16(len(idBytes)))
	copy(buf[2:2+len(idBytes)], idBytes)
	offset := 2 + len(idBytes)
	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(len(addrBytes)))
	copy(buf[offset+2:], addrBytes)
	return buf
}

func decodeHandshake(r io.Reader) (nodeID, listenAddr string, err error) {
	var lenBuf [2]byte
	if _, err = io.ReadFull(r, lenBuf[:]); err != nil {
		return "", "", err
	}
	idLen := int(binary.BigEndian.Uint16(lenBuf[:]))
	if idLen > maxHandshakeFieldLen {
		return "", "", fmt.Errorf("handshake nodeID length %d exceeds limit %d", idLen, maxHandshakeFieldLen)
	}
	idBuf := make([]byte, idLen)
	if _, err = io.ReadFull(r, idBuf); err != nil {
		return "", "", err
	}
	nodeID = string(idBuf)

	if _, err = io.ReadFull(r, lenBuf[:]); err != nil {
		return nodeID, "", nil // Graceful fallback if address len not sent
	}
	addrLen := int(binary.BigEndian.Uint16(lenBuf[:]))
	if addrLen > maxHandshakeFieldLen {
		return nodeID, "", fmt.Errorf("handshake listenAddr length %d exceeds limit %d", addrLen, maxHandshakeFieldLen)
	}
	if addrLen > 0 {
		addrBuf := make([]byte, addrLen)
		if _, err = io.ReadFull(r, addrBuf); err != nil {
			return nodeID, "", err
		}
		listenAddr = string(addrBuf)
	}
	return nodeID, listenAddr, nil
}

func decodePeerTuple(payload []byte) (nodeID, addr string, err error) {
	pID, pAddr, _, err := decodePeerTupleWithOffset(payload)
	return pID, pAddr, err
}

func decodePeerTupleWithOffset(buf []byte) (nodeID, addr string, bytesRead int, err error) {
	if len(buf) < 4 {
		return "", "", 0, io.ErrUnexpectedEOF
	}
	idLen := int(binary.BigEndian.Uint16(buf[:2]))
	if idLen > maxHandshakeFieldLen {
		return "", "", 0, fmt.Errorf("peer ID length %d exceeds limit %d", idLen, maxHandshakeFieldLen)
	}
	if len(buf) < 2+idLen+2 {
		return "", "", 0, io.ErrUnexpectedEOF
	}
	nodeID = string(buf[2 : 2+idLen])
	offset := 2 + idLen

	addrLen := int(binary.BigEndian.Uint16(buf[offset : offset+2]))
	if addrLen > maxHandshakeFieldLen {
		return "", "", 0, fmt.Errorf("peer addr length %d exceeds limit %d", addrLen, maxHandshakeFieldLen)
	}
	offset += 2
	if len(buf) < offset+addrLen {
		return "", "", 0, io.ErrUnexpectedEOF
	}
	addr = string(buf[offset : offset+addrLen])
	offset += addrLen

	return nodeID, addr, offset, nil
}
