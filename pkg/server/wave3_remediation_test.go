package server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/pkg/cluster"
	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/protocol"
)

func TestWave3_NoTCPMode_Ready_And_BuildVersion(t *testing.T) {
	s := NewServer(Config{
		Addr:         "",
		BuildVersion: "2.3.4-custom",
	}, nil, nil, nil)

	done := make(chan error, 1)
	go func() {
		done <- s.Start()
	}()

	select {
	case <-s.Ready():
	case <-time.After(2 * time.Second):
		t.Fatalf("expected Ready() channel to close in no-TCP mode")
	}

	if ov := s.GetOverview(); ov.Version != "2.3.4-custom" {
		t.Fatalf("expected BuildVersion override '2.3.4-custom', got %q", ov.Version)
	}

	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Start() did not exit after Stop()")
	}
}

func TestWave3_UnsupportedProtocolVersion_ReturnsConnack(t *testing.T) {
	_, addr, stop := startCustomTestServer(t, Config{}, nil)
	defer stop()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send CONNECT with protocol name "MQTT" and invalid protocol level 6
	raw := []byte{
		0x10, 0x0E,
		0x00, 0x04, 'M', 'Q', 'T', 'T',
		0x06, // unsupported protocol level (>= V50)
		0x02, // CleanSession
		0x00, 0x3C,
		0x00, 0x02, 'c', '1',
	}
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("write: %v", err)
	}
	pkt := recvPkt(t, conn, protocol.V50)
	ack, ok := pkt.(*protocol.ConnackPacket)
	if !ok {
		t.Fatalf("expected CONNACK, got %T", pkt)
	}
	if ack.ReasonCode != protocol.ReasonUnsupportedProtocolVersion {
		t.Fatalf("expected ReasonUnsupportedProtocolVersion (0x84), got 0x%02x", ack.ReasonCode)
	}
}

type denyWillACLHook struct{}

func (h *denyWillACLHook) Name() string { return "deny-will-acl" }
func (h *denyWillACLHook) OnAuthorize(_ *hook.ClientContext, action hook.AuthAction, topic string) (bool, error) {
	if action == hook.AuthActionPublish && topic == "forbidden/will" {
		return false, nil
	}
	return true, nil
}

func TestWave3_LWT_ACL_RejectedOnConnect(t *testing.T) {
	srv, addr, stop := startCustomTestServer(t, Config{}, nil)
	defer stop()
	srv.HookManager().Register(&denyWillACLHook{})

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	sendPkt(t, conn, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "lwt-acl-client",
		WillFlag:      true,
		WillTopic:     "forbidden/will",
		WillMessage:   []byte("bye"),
		WillQoS:       protocol.QoS0,
	})
	pkt := recvPkt(t, conn, protocol.V50)
	ack, ok := pkt.(*protocol.ConnackPacket)
	if !ok || ack.ReasonCode != protocol.ReasonNotAuthorized {
		t.Fatalf("expected CONNACK ReasonNotAuthorized, got %+v", pkt)
	}
}

func TestWave3_V5_NoActivePeriodicRetransmit(t *testing.T) {
	_, addr, stop := startCustomTestServer(t, Config{
		InflightRetryInterval: 100 * time.Millisecond,
	}, nil)
	defer stop()

	sub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial sub: %v", err)
	}
	defer sub.Close()
	sendPkt(t, sub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "v5-no-retx-sub",
	})
	_ = recvPkt(t, sub, protocol.V50)
	sendPkt(t, sub, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "v5/noret", QoS: 1}},
	})
	_ = recvPkt(t, sub, protocol.V50)

	pub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial pub: %v", err)
	}
	defer pub.Close()
	sendPkt(t, pub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "v5-no-retx-pub",
	})
	_ = recvPkt(t, pub, protocol.V50)
	sendPkt(t, pub, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "v5/noret",
		Payload:       []byte("once-only"),
		QoS:           protocol.QoS1,
		PacketID:      1,
	})
	_ = recvPkt(t, pub, protocol.V50)

	_ = recvPkt(t, sub, protocol.V50) // initial delivery

	// MQTT 5.0 [MQTT-4.4.0-1]: MUST NOT periodically retransmit on active connection
	_ = sub.SetReadDeadline(time.Now().Add(350 * time.Millisecond))
	buf := make([]byte, 64)
	if n, err := sub.Read(buf); err == nil && n > 0 {
		t.Fatalf("unexpected periodic retransmission on active MQTT 5.0 connection (%d bytes)", n)
	}
}

func pickFreeTCPAddr(t *testing.T) (gnetAddr, dialAddr string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pickFreeTCPAddr: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return "tcp://" + addr, addr
}

func TestWave3_ClusterSessionHandoff_And_SharedOfflineSkip(t *testing.T) {
	gAddrA, dAddrA := pickFreeTCPAddr(t)
	gAddrB, dAddrB := pickFreeTCPAddr(t)

	srvA := NewServer(Config{Addr: gAddrA}, nil, nil, nil)
	srvB := NewServer(Config{Addr: gAddrB}, nil, nil, nil)

	meshA := cluster.NewClusterMesh("handoff-node-a", "127.0.0.1:0", srvA)
	meshB := cluster.NewClusterMesh("handoff-node-b", "127.0.0.1:0", srvB)
	srvA.SetClusterMesh(meshA)
	srvB.SetClusterMesh(meshB)

	if err := meshA.Start(); err != nil {
		t.Fatalf("meshA.Start: %v", err)
	}
	defer meshA.Close()
	if err := meshB.Start(); err != nil {
		t.Fatalf("meshB.Start: %v", err)
	}
	defer meshB.Close()

	if err := meshB.Join([]string{meshA.ListenAddr()}); err != nil {
		t.Fatalf("meshB.Join: %v", err)
	}

	errChA := make(chan error, 1)
	errChB := make(chan error, 1)
	go func() { errChA <- srvA.Start() }()
	go func() { errChB <- srvB.Start() }()

	select {
	case <-srvA.Ready():
	case err := <-errChA:
		t.Fatalf("srvA.Start failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatalf("srvA.Ready timed out")
	}
	select {
	case <-srvB.Ready():
	case err := <-errChB:
		t.Fatalf("srvB.Start failed: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatalf("srvB.Ready timed out")
	}
	defer func() {
		_ = srvA.Stop(context.Background())
		_ = srvB.Stop(context.Background())
	}()

	// 1. Client connects to Node A with CleanSession=false and subscribes to "handoff/topic"
	connA, err := net.Dial("tcp", dAddrA)
	if err != nil {
		t.Fatalf("dial A: %v", err)
	}
	sendPkt(t, connA, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V311,
		CleanSession:  false,
		ClientID:      "roaming-device-1",
	})
	ackA := recvPkt(t, connA, protocol.V311).(*protocol.ConnackPacket)
	if ackA.SessionPresent {
		t.Fatalf("expected initial SessionPresent=false on Node A")
	}
	sendPkt(t, connA, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V311,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "handoff/topic", QoS: 1}},
	})
	_ = recvPkt(t, connA, protocol.V311)

	// Disconnect client from Node A cleanly (session persists on Node A)
	sendPkt(t, connA, &protocol.DisconnectPacket{})
	_ = connA.Close()
	time.Sleep(100 * time.Millisecond)

	// Publish QoS 1 message on Node A while client is offline -> buffered in Node A offline store
	if err := srvA.PublishMessage("handoff/topic", protocol.QoS1, false, []byte("queued-on-node-a")); err != nil {
		t.Fatalf("PublishMessage on A: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	// 2. Client reconnects to Node B with CleanSession=false -> triggers Cluster Session Handoff!
	connB, err := net.Dial("tcp", dAddrB)
	if err != nil {
		t.Fatalf("dial B: %v", err)
	}
	defer connB.Close()
	sendPkt(t, connB, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V311,
		CleanSession:  false,
		ClientID:      "roaming-device-1",
	})
	ackB := recvPkt(t, connB, protocol.V311).(*protocol.ConnackPacket)
	if !ackB.SessionPresent {
		t.Fatalf("expected SessionPresent=true on Node B after cross-node session handoff")
	}

	// Client on Node B MUST receive the offline message queued on Node A!
	msg := recvPkt(t, connB, protocol.V311).(*protocol.PublishPacket)
	if msg.Topic != "handoff/topic" || string(msg.Payload) != "queued-on-node-a" {
		t.Fatalf("unexpected handed-off message: %+v", msg)
	}
	sendPkt(t, connB, &protocol.PubackPacket{ProtocolLevel: protocol.V311, PacketID: msg.PacketID})

	// Stale kick with older timestamp MUST NOT kill the newer connection on Node B
	srvB.EvictLocalClientAt("roaming-device-1", time.Now().Add(-time.Hour).UnixNano())
	if !srvB.isClientOnline("roaming-device-1") {
		t.Fatalf("stale EvictLocalClientAt killed a newer connection")
	}
}
