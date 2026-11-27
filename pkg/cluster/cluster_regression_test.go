package cluster

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

func generateClusterTestTLS(t *testing.T) (serverTLS *tls.Config, clientTLS *tls.Config) {
	t.Helper()
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("ca key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Cluster CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("ca cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	nodeKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("node key: %v", err)
	}
	nodeTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "cluster-node"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	nodeDER, err := x509.CreateCertificate(rand.Reader, nodeTmpl, caTmpl, &nodeKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("node cert: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: nodeDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(nodeKey)})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("keypair: %v", err)
	}

	serverTLS = &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS12,
	}
	clientTLS = &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		RootCAs:      caPool,
		ServerName:   "localhost",
		MinVersion:   tls.VersionTLS12,
	}
	return serverTLS, clientTLS
}

func TestClusterMesh_TLSEncryptionAndClientKickAndRetainedSnapshot(t *testing.T) {
	srvTLS, cliTLS := generateClusterTestTLS(t)

	var kicked atomic.Value
	type cbMock struct {
		mockPacketServer
		retained map[string]*protocol.PublishPacket
		mu       sync.Mutex
	}

	srv1 := &struct {
		mockPacketServer
		mu       sync.Mutex
		retained []*protocol.PublishPacket
	}{
		mockPacketServer: mockPacketServer{
			mockServer:  mockServer{delivered: make(chan *protocol.PublishPacket, 10)},
			v5Delivered: make(chan *protocol.PublishPacket, 10),
			retSynced: make(chan struct {
				pkt     *protocol.PublishPacket
				deleted bool
			}, 10),
		},
		retained: []*protocol.PublishPacket{
			{
				Topic:   "retained/boot/cfg",
				Payload: []byte("v1"),
				QoS:     1,
				Retain:  true,
			},
		},
	}
	_ = srv1

	mesh1 := NewClusterMesh("tls-node-1", "127.0.0.1:0", &testClusterCallback{
		delivered: make(chan *protocol.PublishPacket, 10),
		retSynced: make(chan *protocol.PublishPacket, 10),
		retainedExport: []*protocol.PublishPacket{
			{Topic: "retained/boot/cfg", Payload: []byte("v1"), QoS: 1, Retain: true},
		},
		onKick: func(cid string) { kicked.Store(cid) },
	})
	mesh1.SetTLSConfig(srvTLS, cliTLS)
	if err := mesh1.Start(); err != nil {
		t.Fatalf("mesh1 start failed: %v", err)
	}
	defer mesh1.Close()

	cb2 := &testClusterCallback{
		delivered: make(chan *protocol.PublishPacket, 10),
		retSynced: make(chan *protocol.PublishPacket, 10),
		onKick:    func(cid string) { kicked.Store(cid) },
	}
	mesh2 := NewClusterMesh("tls-node-2", "127.0.0.1:0", cb2)
	mesh2.SetTLSConfig(srvTLS, cliTLS)
	if err := mesh2.Start(); err != nil {
		t.Fatalf("mesh2 start failed: %v", err)
	}
	defer mesh2.Close()

	// Verify plaintext dial fails against TLS cluster listener
	rawConn, err := net.DialTimeout("tcp", mesh1.ListenAddr(), time.Second)
	if err == nil {
		_, _ = rawConn.Write(encodeHandshake("rogue", "127.0.0.1:1"))
		_ = rawConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		buf := make([]byte, 32)
		if n, rErr := rawConn.Read(buf); rErr == nil && n > 0 {
			// TLS alert bytes are expected, not plaintext handshake
			if bytes.Contains(buf[:n], []byte("tls-node-1")) {
				t.Fatalf("cluster mesh leaked plaintext handshake over TLS listener")
			}
		}
		_ = rawConn.Close()
	}

	if err := mesh2.ConnectPeer("tls-node-1", mesh1.ListenAddr()); err != nil {
		t.Fatalf("TLS ConnectPeer failed: %v", err)
	}

	// Verify MsgRetainedSnapshot converged retained state onto mesh2
	select {
	case rp := <-cb2.retSynced:
		if rp.Topic != "retained/boot/cfg" || string(rp.Payload) != "v1" || !rp.Retain {
			t.Fatalf("unexpected retained snapshot packet: %+v", rp)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for MsgRetainedSnapshot on late-joining node")
	}

	// Verify MsgClientKick reaches peer callback
	if err := mesh2.BroadcastClientKick("dup-client-99"); err != nil {
		t.Fatalf("BroadcastClientKick failed: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if v := kicked.Load(); v != nil && v.(string) == "dup-client-99" {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for EvictLocalClient callback, got %v", kicked.Load())
}

type testClusterCallback struct {
	delivered      chan *protocol.PublishPacket
	retSynced      chan *protocol.PublishPacket
	retainedExport []*protocol.PublishPacket
	onKick         func(clientID string)
}

func (c *testClusterCallback) DeliverFromCluster(topic string, qos byte, payload []byte) {
	c.delivered <- &protocol.PublishPacket{Topic: topic, QoS: qos, Payload: payload}
}

func (c *testClusterCallback) DeliverPacketFromCluster(pkt *protocol.PublishPacket) {
	c.delivered <- pkt
}

func (c *testClusterCallback) SyncRetainedFromCluster(pkt *protocol.PublishPacket, deleted bool) {
	if !deleted {
		c.retSynced <- pkt
	}
}

func (c *testClusterCallback) ExportRetainedMessages() []*protocol.PublishPacket {
	return c.retainedExport
}

func (c *testClusterCallback) EvictLocalClient(clientID string) {
	if c.onKick != nil {
		c.onKick(clientID)
	}
}

func TestClusterMesh_ChunkedRouteSnapshot_And_TruncatedEntrySafe(t *testing.T) {
	srv1 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh1 := NewClusterMesh("chunk-1", "127.0.0.1:0", srv1)
	if err := mesh1.Start(); err != nil {
		t.Fatalf("mesh1 start: %v", err)
	}
	defer mesh1.Close()

	srv2 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh2 := NewClusterMesh("chunk-2", "127.0.0.1:0", srv2)
	if err := mesh2.Start(); err != nil {
		t.Fatalf("mesh2 start: %v", err)
	}
	defer mesh2.Close()

	if err := mesh2.ConnectPeer("chunk-1", mesh1.ListenAddr()); err != nil {
		t.Fatalf("ConnectPeer: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	// Verify truncated MsgRouteSnapshot payload on a separate peer does not loop or panic
	truncPayload := []byte{
		0x00, 0x05, // claims 5 entries
		0x00, 0x03, 'a', '/', 'b',
		0x00, 0x20, 'x', 'y', // truncated length 32 with only 2 bytes present
	}
	mesh2.handleFrame("chunk-trunc-peer", MsgRouteSnapshot, truncPayload)
	if m := mesh2.Router().remoteTree.Match("a/b"); len(m) == 0 {
		t.Fatalf("expected valid prefix entry before truncated entry to be preserved")
	}

	// Send > 65535 topics (66,000) across hierarchical segments to exercise uint16 chunking
	const totalTopics = 66000
	topics := make([]string, totalTopics)
	for i := 0; i < totalTopics; i++ {
		topics[i] = fmt.Sprintf("bulk/g%d/t%d", i/128, i%128)
	}
	if err := mesh1.SendRouteSnapshot("chunk-2", topics); err != nil {
		t.Fatalf("SendRouteSnapshot(%d) failed: %v", totalTopics, err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		mesh2.Router().mu.RLock()
		n := len(mesh2.Router().nodeTopics["chunk-1"])
		mesh2.Router().mu.RUnlock()
		if n == totalTopics {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	mesh2.Router().mu.RLock()
	gotCount := len(mesh2.Router().nodeTopics["chunk-1"])
	mesh2.Router().mu.RUnlock()
	if gotCount != totalTopics {
		t.Fatalf("expected %d synced topics after chunked snapshot, got %d", totalTopics, gotCount)
	}
}

func TestClusterMesh_StalledPeerDoesNotStarveHealthyPeerHeartbeat(t *testing.T) {
	srv1 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh1 := NewClusterMesh("hb-main", "127.0.0.1:0", srv1)
	if err := mesh1.Start(); err != nil {
		t.Fatalf("mesh1 start: %v", err)
	}
	defer mesh1.Close()

	srv2 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh2 := NewClusterMesh("hb-healthy", "127.0.0.1:0", srv2)
	if err := mesh2.Start(); err != nil {
		t.Fatalf("mesh2 start: %v", err)
	}
	defer mesh2.Close()

	if err := mesh2.ConnectPeer("hb-main", mesh1.ListenAddr()); err != nil {
		t.Fatalf("ConnectPeer: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	// Inject a stalled peerLink whose writeMu is held for 3.2s
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	stalledLink := &peerLink{conn: c1}
	stalledLink.writeMu.Lock()
	defer stalledLink.writeMu.Unlock()

	mesh1.mu.Lock()
	mesh1.peers["hb-stalled"] = stalledLink
	mesh1.peerStates["hb-stalled"] = StateAlive
	mesh1.peerLastSeen["hb-stalled"] = time.Now().Add(10 * time.Second)
	mesh1.mu.Unlock()

	// Healthy peer must still receive heartbeats and remain StateAlive over 2.5s
	mesh2.mu.Lock()
	mesh2.peerStates["hb-main"] = StateSuspect
	mesh2.mu.Unlock()

	deadline := time.Now().Add(2500 * time.Millisecond)
	recovered := false
	for time.Now().Before(deadline) {
		if mesh2.PeerState("hb-main") == StateAlive {
			recovered = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !recovered {
		t.Fatalf("healthy peer did not receive heartbeat while another peer was stalled")
	}
}
