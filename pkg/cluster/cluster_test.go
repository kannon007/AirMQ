package cluster

import (
	"bytes"
	"encoding/binary"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/pkg/metrics"
	"github.com/kannon007/AirMQ/pkg/protocol"
)

type mockServer struct {
	delivered chan *protocol.PublishPacket
}

func (m *mockServer) DeliverFromCluster(topic string, qos byte, payload []byte) {
	m.delivered <- &protocol.PublishPacket{
		Topic:   topic,
		QoS:     qos,
		Payload: payload,
	}
}

func TestClusterMeshRouteAndForward(t *testing.T) {
	srv1 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh1 := NewClusterMesh("node-1", "127.0.0.1:0", srv1)
	if err := mesh1.Start(); err != nil {
		t.Fatalf("mesh1 start failed: %v", err)
	}
	defer mesh1.Close()

	srv2 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh2 := NewClusterMesh("node-2", "127.0.0.1:0", srv2)
	if err := mesh2.Start(); err != nil {
		t.Fatalf("mesh2 start failed: %v", err)
	}
	defer mesh2.Close()

	// Connect node-2 to node-1
	if err := mesh2.ConnectPeer("node-1", mesh1.ListenAddr()); err != nil {
		t.Fatalf("ConnectPeer failed: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	// Node 1 announces a subscription on "telemetry/+/temperature"
	_ = mesh1.BroadcastRoute("node-1", "telemetry/+/temperature", 1) // 1=Add

	time.Sleep(100 * time.Millisecond)

	// Node 2 has a publisher sending to "telemetry/room1/temperature"
	payload := []byte("27.4")
	err := mesh2.Router().RouteToCluster("telemetry/room1/temperature", 1, payload)
	if err != nil {
		t.Fatalf("RouteToCluster failed: %v", err)
	}

	// Verify Node 1 received the forwarded message
	select {
	case msg := <-srv1.delivered:
		if msg.Topic != "telemetry/room1/temperature" {
			t.Errorf("Topic mismatch: got %q", msg.Topic)
		}
		if !bytes.Equal(msg.Payload, payload) {
			t.Errorf("Payload mismatch: got %q, want %q", msg.Payload, payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Node 1 timed out waiting for cross-node forwarded message")
	}

	// Node 1 un-subscribes
	_ = mesh1.BroadcastRoute("node-1", "telemetry/+/temperature", 2) // 2=Remove
	time.Sleep(100 * time.Millisecond)

	// Node 2 publishes again
	_ = mesh2.Router().RouteToCluster("telemetry/room1/temperature", 1, []byte("28.0"))

	// Verify Node 1 does NOT receive anything
	select {
	case msg := <-srv1.delivered:
		t.Fatalf("Unexpected message received after route removal: %+v", msg)
	case <-time.After(300 * time.Millisecond):
		// Success: no message received
	}
}

func TestClusterMesh_RouteSnapshotAndEviction(t *testing.T) {
	srv1 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh1 := NewClusterMesh("node-snap-1", "127.0.0.1:0", srv1)
	if err := mesh1.Start(); err != nil {
		t.Fatalf("mesh1 start failed: %v", err)
	}
	defer mesh1.Close()

	srv2 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh2 := NewClusterMesh("node-snap-2", "127.0.0.1:0", srv2)
	if err := mesh2.Start(); err != nil {
		t.Fatalf("mesh2 start failed: %v", err)
	}
	defer mesh2.Close()

	if err := mesh2.ConnectPeer("node-snap-1", mesh1.ListenAddr()); err != nil {
		t.Fatalf("ConnectPeer failed: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	// Node 1 sends a route snapshot containing 2 topics
	err := mesh1.SendRouteSnapshot("node-snap-2", []string{"devices/sensor-1", "devices/sensor-2"})
	if err != nil {
		t.Fatalf("SendRouteSnapshot failed: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	// Node 2 should match both topics to node-snap-1
	matches1 := mesh2.Router().remoteTree.Match("devices/sensor-1")
	if len(matches1) == 0 || matches1[0].ClientID != "node-snap-1" {
		t.Fatalf("expected match for devices/sensor-1, got %v", matches1)
	}
	matches2 := mesh2.Router().remoteTree.Match("devices/sensor-2")
	if len(matches2) == 0 || matches2[0].ClientID != "node-snap-1" {
		t.Fatalf("expected match for devices/sensor-2, got %v", matches2)
	}

	// Evict Node 1 (e.g. peer disconnect / failure)
	mesh2.Router().EvictNode("node-snap-1")

	// Verify all routes for Node 1 are removed
	afterEvict := mesh2.Router().remoteTree.Match("devices/sensor-1")
	if len(afterEvict) != 0 {
		t.Fatalf("expected 0 matches after eviction, got %v", afterEvict)
	}
}

func BenchmarkClusterRouter_RouteToCluster(b *testing.B) {
	cr := NewClusterRouter("node-local", nil)
	cr.OnRemoteRouteSync("node-remote-1", "telemetry/+/temperature", 1)
	payload := []byte("25.5")

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = cr.RouteToCluster("telemetry/room1/temperature", 0, payload)
		}
	})
}

func BenchmarkClusterMesh_CrossNodeForward(b *testing.B) {
	srv := &mockServer{delivered: make(chan *protocol.PublishPacket, 100000)}
	mesh1 := NewClusterMesh("node-bench-1", "127.0.0.1:29981", nil)
	_ = mesh1.Start()
	defer mesh1.Close()

	mesh2 := NewClusterMesh("node-bench-2", "127.0.0.1:29982", srv)
	_ = mesh2.Start()
	defer mesh2.Close()

	_ = mesh1.ConnectPeer("node-bench-2", "127.0.0.1:29982")
	time.Sleep(50 * time.Millisecond)

	go func() {
		for range srv.delivered {
		}
	}()

	payload := []byte("bench-forward-payload-64-bytes-data-stream-verification-cluster")
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = mesh1.ForwardPublish("node-bench-2", "telemetry/data", 0, payload)
	}
}

type mockPacketServer struct {
	mockServer
	v5Delivered chan *protocol.PublishPacket
	retSynced   chan struct {
		pkt     *protocol.PublishPacket
		deleted bool
	}
}

func (m *mockPacketServer) DeliverPacketFromCluster(pkt *protocol.PublishPacket) {
	m.v5Delivered <- pkt
}

func (m *mockPacketServer) SyncRetainedFromCluster(pkt *protocol.PublishPacket, deleted bool) {
	m.retSynced <- struct {
		pkt     *protocol.PublishPacket
		deleted bool
	}{pkt: pkt, deleted: deleted}
}

func TestClusterMesh_RouteRefcountingAndV5AndRetainSync(t *testing.T) {
	reg1 := metrics.NewRegistry()
	srv1 := &mockPacketServer{
		mockServer:  mockServer{delivered: make(chan *protocol.PublishPacket, 10)},
		v5Delivered: make(chan *protocol.PublishPacket, 10),
		retSynced: make(chan struct {
			pkt     *protocol.PublishPacket
			deleted bool
		}, 10),
	}
	mesh1 := NewClusterMesh("node-v5-1", "127.0.0.1:29941", srv1)
	mesh1.SetMetrics(reg1)
	if err := mesh1.Start(); err != nil {
		t.Fatalf("mesh1 start failed: %v", err)
	}
	defer mesh1.Close()

	srv2 := &mockPacketServer{
		mockServer:  mockServer{delivered: make(chan *protocol.PublishPacket, 10)},
		v5Delivered: make(chan *protocol.PublishPacket, 10),
		retSynced: make(chan struct {
			pkt     *protocol.PublishPacket
			deleted bool
		}, 10),
	}
	mesh2 := NewClusterMesh("node-v5-2", "127.0.0.1:29942", srv2)
	if err := mesh2.Start(); err != nil {
		t.Fatalf("mesh2 start failed: %v", err)
	}
	defer mesh2.Close()

	if err := mesh2.ConnectPeer("node-v5-1", "127.0.0.1:29941"); err != nil {
		t.Fatalf("ConnectPeer failed: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	// Refcounting: two local subscriptions to same topic -> only 1 epoch bump, removal of first keeps remote route
	if !mesh1.Router().AddLocalTopic("ref/check") {
		t.Fatalf("expected true on 0->1")
	}
	e1 := mesh1.Router().LocalEpoch()
	if mesh1.Router().AddLocalTopic("ref/check") {
		t.Fatalf("expected false on 1->2")
	}
	if mesh1.Router().LocalEpoch() != e1 {
		t.Fatalf("expected epoch unchanged on 1->2")
	}
	if mesh1.Router().RemoveLocalTopic("ref/check") {
		t.Fatalf("expected false on 2->1")
	}
	if !mesh1.Router().RemoveLocalTopic("ref/check") {
		t.Fatalf("expected true on 1->0")
	}

	// BroadcastRoute refcounting over wire
	_ = mesh1.BroadcastRoute("node-v5-1", "v5/telemetry/#", 1)
	_ = mesh1.BroadcastRoute("node-v5-1", "v5/telemetry/#", 1)
	time.Sleep(100 * time.Millisecond)

	// Unsubscribing first local client must NOT remove remote route on mesh2
	_ = mesh1.BroadcastRoute("node-v5-1", "v5/telemetry/#", 2)
	time.Sleep(100 * time.Millisecond)

	exp := uint32(45)
	pub := &protocol.PublishPacket{
		Topic:   "v5/telemetry/dev1",
		QoS:     1,
		Retain:  true,
		Payload: []byte(`{"temp":22}`),
		Properties: &protocol.Properties{
			ContentType:           "application/json",
			CorrelationData:       []byte("req-99"),
			MessageExpiryInterval: &exp,
		},
	}
	pub.Properties.AddUserProperty("region", "eu-west")

	if err := mesh2.Router().RoutePublishToCluster(pub); err != nil {
		t.Fatalf("RoutePublishToCluster failed: %v", err)
	}

	select {
	case got := <-srv1.v5Delivered:
		if got.Topic != pub.Topic || got.QoS != 1 || !got.Retain || !bytes.Equal(got.Payload, pub.Payload) {
			t.Fatalf("V5 packet mismatch: %+v", got)
		}
		if got.Properties == nil || got.Properties.ContentType != "application/json" || !bytes.Equal(got.Properties.CorrelationData, []byte("req-99")) {
			t.Fatalf("V5 properties mismatch: %+v", got.Properties)
		}
		if v, ok := got.Properties.GetUserProperty("region"); !ok || v != "eu-west" {
			t.Fatalf("V5 user property mismatch: %+v", got.Properties)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for V5 packet")
	}

	// Now unsubscribe second local client -> remote route removed
	_ = mesh1.BroadcastRoute("node-v5-1", "v5/telemetry/#", 2)
	time.Sleep(100 * time.Millisecond)
	_ = mesh2.Router().RoutePublishToCluster(pub)
	select {
	case unexpected := <-srv1.v5Delivered:
		t.Fatalf("unexpected V5 packet after final unsubscribe: %+v", unexpected)
	case <-time.After(200 * time.Millisecond):
	}

	// Test BroadcastRetained (set + delete)
	_ = mesh2.BroadcastRetained(pub, false)
	select {
	case rs := <-srv1.retSynced:
		if rs.deleted || rs.pkt.Topic != pub.Topic || rs.pkt.Properties == nil || rs.pkt.Properties.ContentType != "application/json" {
			t.Fatalf("BroadcastRetained set mismatch: %+v", rs)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for BroadcastRetained set")
	}

	_ = mesh2.BroadcastRetained(&protocol.PublishPacket{Topic: pub.Topic}, true)
	select {
	case rs := <-srv1.retSynced:
		if !rs.deleted || rs.pkt.Topic != pub.Topic {
			t.Fatalf("BroadcastRetained delete mismatch: %+v", rs)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for BroadcastRetained delete")
	}
}

func TestClusterMesh_SecretAuthAndSpoofAndOversizeProtection(t *testing.T) {
	srv1 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh1 := NewClusterMesh("auth-node-1", "127.0.0.1:29943", srv1)
	mesh1.SetSecret("super-secret-key")
	if err := mesh1.Start(); err != nil {
		t.Fatalf("mesh1 start failed: %v", err)
	}
	defer mesh1.Close()

	// 1. Mismatched secret must fail
	srvBad := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	meshBad := NewClusterMesh("auth-node-bad", "127.0.0.1:29944", srvBad)
	meshBad.SetSecret("wrong-key")
	if err := meshBad.Start(); err != nil {
		t.Fatalf("meshBad start failed: %v", err)
	}
	defer meshBad.Close()

	if err := meshBad.ConnectPeer("auth-node-1", "127.0.0.1:29943"); err == nil {
		t.Fatalf("expected ConnectPeer with mismatched secret to fail")
	}

	// 2. Matching secret succeeds
	srv2 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh2 := NewClusterMesh("auth-node-2", "127.0.0.1:29945", srv2)
	mesh2.SetSecret("super-secret-key")
	if err := mesh2.Start(); err != nil {
		t.Fatalf("mesh2 start failed: %v", err)
	}
	defer mesh2.Close()

	if err := mesh2.ConnectPeer("auth-node-1", "127.0.0.1:29943"); err != nil {
		t.Fatalf("expected ConnectPeer with matching secret to succeed, got: %v", err)
	}

	// 3. Spoofed MsgPeerLeave must be ignored
	srv3 := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	mesh3 := NewClusterMesh("auth-node-3", "127.0.0.1:29946", srv3)
	mesh3.SetSecret("super-secret-key")
	if err := mesh3.Start(); err != nil {
		t.Fatalf("mesh3 start failed: %v", err)
	}
	defer mesh3.Close()
	if err := mesh3.ConnectPeer("auth-node-1", "127.0.0.1:29943"); err != nil {
		t.Fatalf("mesh3 ConnectPeer failed: %v", err)
	}
	time.Sleep(100 * time.Millisecond)

	// Spoof: auth-node-3 claims auth-node-2 left
	mesh3.handleFrame("auth-node-3", MsgPeerLeave, func() []byte {
		id := []byte("auth-node-2")
		b := make([]byte, 2+len(id))
		binary.BigEndian.PutUint16(b[:2], uint16(len(id)))
		copy(b[2:], id)
		return b
	}())
	// Send the spoofed frame over the wire from mesh3 to mesh1
	if link, ok := mesh3.getPeerLink("auth-node-1"); ok {
		id := []byte("auth-node-2")
		frame := make([]byte, 5+2+len(id))
		frame[0] = MsgPeerLeave
		binary.BigEndian.PutUint32(frame[1:5], uint32(2+len(id)))
		binary.BigEndian.PutUint16(frame[5:7], uint16(len(id)))
		copy(frame[7:], id)
		_ = link.writeFrame(frame)
	}
	time.Sleep(100 * time.Millisecond)

	if mesh1.PeerState("auth-node-2") != StateAlive {
		t.Fatalf("spoofed MsgPeerLeave evicted auth-node-2!")
	}

	// 4. Oversized frame (>16MB) on unauthenticated mesh must close connection cleanly without OOM
	srvRaw := &mockServer{delivered: make(chan *protocol.PublishPacket, 10)}
	meshRaw := NewClusterMesh("raw-node", "127.0.0.1:29947", srvRaw)
	if err := meshRaw.Start(); err != nil {
		t.Fatalf("meshRaw start failed: %v", err)
	}
	defer meshRaw.Close()

	conn, err := net.DialTimeout("tcp", "127.0.0.1:29947", time.Second)
	if err != nil {
		t.Fatalf("dial raw failed: %v", err)
	}
	defer conn.Close()
	_, _ = conn.Write(encodeHandshake("rogue-node", "127.0.0.1:29948"))
	_, _, _ = decodeHandshake(conn)

	var badHdr [5]byte
	badHdr[0] = MsgForwardPub
	binary.BigEndian.PutUint32(badHdr[1:5], maxClusterFrameSize+1)
	_, _ = conn.Write(badHdr[:])

	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	var buf [64]byte
	for {
		if _, err := conn.Read(buf[:]); err != nil {
			break
		}
	}
}

func TestClusterRouter_SharedSubscriptionLoadBalance(t *testing.T) {
	var mu sync.Mutex
	counts := make(map[string]int)
	rpc := &testStubRPC{
		onForward: func(targetNodeID, topic string, qos byte, payload []byte) {
			mu.Lock()
			counts[targetNodeID]++
			mu.Unlock()
		},
	}
	cr := NewClusterRouter("node-local", rpc)
	cr.OnRemoteRouteSync("node-a", "$share/workers/jobs/#", 1)
	cr.OnRemoteRouteSync("node-b", "$share/workers/jobs/#", 1)

	for i := 0; i < 6; i++ {
		_ = cr.RouteToCluster("jobs/task1", 1, []byte("go"))
	}

	mu.Lock()
	defer mu.Unlock()
	if counts["node-a"] != 3 || counts["node-b"] != 3 {
		t.Fatalf("expected 3/3 round-robin for shared sub across nodes, got %+v", counts)
	}
}

type testStubRPC struct {
	onForward func(targetNodeID, topic string, qos byte, payload []byte)
}

func (s *testStubRPC) ForwardPublish(targetNodeID, topic string, qos byte, payload []byte) error {
	if s.onForward != nil {
		s.onForward(targetNodeID, topic, qos, payload)
	}
	return nil
}

func (s *testStubRPC) BroadcastRoute(nodeID, topic string, action byte) error {
	return nil
}
