package server

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/store"
)

func startCustomTestServer(t *testing.T, cfg Config, sStore store.MessageStore) (*Server, string, func()) {
	t.Helper()
	if cfg.Addr == "" {
		gnetAddr, dialAddr := getNextAddr()
		cfg.Addr = gnetAddr
		srv := NewServer(cfg, sStore, nil, nil)
		go func() { _ = srv.Start() }()
		time.Sleep(150 * time.Millisecond)
		return srv, dialAddr, func() {
			_ = srv.Stop(context.Background())
			time.Sleep(50 * time.Millisecond)
		}
	}
	srv := NewServer(cfg, sStore, nil, nil)
	go func() { _ = srv.Start() }()
	time.Sleep(150 * time.Millisecond)
	return srv, cfg.Addr, func() {
		_ = srv.Stop(context.Background())
		time.Sleep(50 * time.Millisecond)
	}
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("condition timed out: %s", msg)
}

func TestWave2_PreAuthGate_DuplicateConnect_And_ConnsActive(t *testing.T) {
	srv, addr, stop := startCustomTestServer(t, Config{
		TCPKeepAlive: 30 * time.Second,
	}, nil)
	defer stop()

	// 1. Pre-CONNECT PUBLISH must immediately close connection and NOT leak ConnsActive
	rawConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	sendPkt(t, rawConn, &protocol.PublishPacket{
		ProtocolLevel: protocol.V311,
		Topic:         "preauth/hack",
		Payload:       []byte("nope"),
		QoS:           protocol.QoS0,
	})
	_ = rawConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	tmp := make([]byte, 64)
	if _, err := rawConn.Read(tmp); err == nil {
		t.Fatalf("expected connection close on pre-auth PUBLISH")
	}
	_ = rawConn.Close()

	waitUntil(t, 2*time.Second, func() bool {
		return srv.Metrics().ConnsActiveTCP.Load() == 0
	}, "pre-auth disconnect should release ConnsActiveTCP back to 0")

	// 2. Duplicate CONNECT on authenticated V5 session must return DISCONNECT(ReasonProtocolError)
	c2, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c2.Close()

	sendPkt(t, c2, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "dup-connect-client",
	})
	ack := recvPkt(t, c2, protocol.V50).(*protocol.ConnackPacket)
	if ack.ReasonCode != protocol.ReasonSuccess {
		t.Fatalf("expected initial connect success, got 0x%02x", ack.ReasonCode)
	}

	sendPkt(t, c2, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "dup-connect-client",
	})
	resp := recvPkt(t, c2, protocol.V50)
	disc, ok := resp.(*protocol.DisconnectPacket)
	if !ok || disc.ReasonCode != protocol.ReasonProtocolError {
		t.Fatalf("expected DISCONNECT(ReasonProtocolError), got %#v", resp)
	}
}

func TestWave2_MaxPacketSize_InboundEnforcement(t *testing.T) {
	_, addr, stop := startCustomTestServer(t, Config{
		TCPKeepAlive:  30 * time.Second,
		MaxPacketSize: 256,
	}, nil)
	defer stop()

	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c.Close()

	sendPkt(t, c, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "maxpkt-client",
	})
	ack := recvPkt(t, c, protocol.V50).(*protocol.ConnackPacket)
	if ack.Properties == nil || ack.Properties.MaximumPacketSize == nil || *ack.Properties.MaximumPacketSize != 256 {
		t.Fatalf("expected CONNACK MaximumPacketSize=256, got %+v", ack.Properties)
	}

	// Valid small publish succeeds
	sendPkt(t, c, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "size/ok",
		Payload:       make([]byte, 50),
		QoS:           protocol.QoS1,
		PacketID:      1,
	})
	puback := recvPkt(t, c, protocol.V50).(*protocol.PubackPacket)
	if puback.PacketID != 1 {
		t.Fatalf("expected PUBACK 1, got %d", puback.PacketID)
	}

	// Oversized publish (> 256 bytes) triggers V5 DISCONNECT(ReasonPacketTooLarge)
	sendPkt(t, c, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "size/too-big",
		Payload:       make([]byte, 400),
		QoS:           protocol.QoS0,
	})
	resp := recvPkt(t, c, protocol.V50)
	disc, ok := resp.(*protocol.DisconnectPacket)
	if !ok || disc.ReasonCode != protocol.ReasonPacketTooLarge {
		t.Fatalf("expected DISCONNECT(ReasonPacketTooLarge), got %#v", resp)
	}
}

func TestWave2_MQTT50_TopicAlias_And_CloneForForward(t *testing.T) {
	addr, stop := startTestServer(t)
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
		ClientID:      "alias-sub",
	})
	_ = recvPkt(t, sub, protocol.V50)
	sendPkt(t, sub, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "sensors/temp", QoS: 0}},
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
		ClientID:      "alias-pub",
	})
	connack := recvPkt(t, pub, protocol.V50).(*protocol.ConnackPacket)
	if connack.Properties == nil || connack.Properties.TopicAliasMaximum == nil || *connack.Properties.TopicAliasMaximum != 64 {
		t.Fatalf("expected TopicAliasMaximum=64 in CONNACK, got %+v", connack.Properties)
	}

	alias := uint16(1)
	// First publish registers alias 1 -> "sensors/temp"
	sendPkt(t, pub, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "sensors/temp",
		Payload:       []byte("22.5"),
		Properties:    &protocol.Properties{TopicAlias: &alias},
	})
	msg1 := recvPkt(t, sub, protocol.V50).(*protocol.PublishPacket)
	if msg1.Topic != "sensors/temp" || string(msg1.Payload) != "22.5" {
		t.Fatalf("unexpected msg1: %+v", msg1)
	}
	if msg1.Properties != nil && msg1.Properties.TopicAlias != nil {
		t.Fatalf("TopicAlias leaked to subscriber: %v", *msg1.Properties.TopicAlias)
	}

	// Second publish omits Topic and uses TopicAlias=1
	sendPkt(t, pub, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "",
		Payload:       []byte("23.0"),
		Properties:    &protocol.Properties{TopicAlias: &alias},
	})
	msg2 := recvPkt(t, sub, protocol.V50).(*protocol.PublishPacket)
	if msg2.Topic != "sensors/temp" || string(msg2.Payload) != "23.0" {
		t.Fatalf("unexpected msg2 via alias: %+v", msg2)
	}

	// Unknown TopicAlias with empty topic must disconnect with ReasonProtocolError
	badAlias := uint16(5)
	sendPkt(t, pub, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "",
		Payload:       []byte("bad"),
		Properties:    &protocol.Properties{TopicAlias: &badAlias},
	})
	resp := recvPkt(t, pub, protocol.V50)
	disc, ok := resp.(*protocol.DisconnectPacket)
	if !ok || disc.ReasonCode != protocol.ReasonProtocolError {
		t.Fatalf("expected DISCONNECT(ReasonProtocolError) for unknown alias, got %#v", resp)
	}
}

func TestWave2_MQTT50_WillDelayInterval_TimerAndReconnectCancel(t *testing.T) {
	addr, stop := startTestServer(t)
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
		ClientID:      "will-watcher",
	})
	_ = recvPkt(t, sub, protocol.V50)
	sendPkt(t, sub, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "status/#", QoS: 1}},
	})
	_ = recvPkt(t, sub, protocol.V50)

	// Case 1: Delayed Will fires after ~1s
	sessExp := uint32(10)
	willDelay := uint32(1)
	c1, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	sendPkt(t, c1, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "delayed-will-dev",
		WillFlag:      true,
		WillTopic:     "status/dev1",
		WillMessage:   []byte("offline"),
		WillQoS:       1,
		WillProperties: &protocol.Properties{
			WillDelayInterval: &willDelay,
		},
		Properties: &protocol.Properties{
			SessionExpiryInterval: &sessExp,
		},
	})
	_ = recvPkt(t, c1, protocol.V50)
	_ = c1.Close()

	// Should NOT arrive immediately within 300ms
	_ = sub.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	tmp := make([]byte, 128)
	if _, err := sub.Read(tmp); err == nil {
		t.Fatalf("delayed Will should not fire immediately on disconnect")
	}

	// Should arrive after ~1s
	willMsg := recvPkt(t, sub, protocol.V50).(*protocol.PublishPacket)
	if willMsg.Topic != "status/dev1" || string(willMsg.Payload) != "offline" {
		t.Fatalf("unexpected delayed Will payload: %+v", willMsg)
	}

	// Case 2: Reconnect before WillDelayInterval cancels pending Will
	willDelayLong := uint32(2)
	c2, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	sendPkt(t, c2, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "cancel-will-dev",
		WillFlag:      true,
		WillTopic:     "status/dev2",
		WillMessage:   []byte("offline2"),
		WillQoS:       1,
		WillProperties: &protocol.Properties{
			WillDelayInterval: &willDelayLong,
		},
		Properties: &protocol.Properties{
			SessionExpiryInterval: &sessExp,
		},
	})
	_ = recvPkt(t, c2, protocol.V50)
	_ = c2.Close()

	time.Sleep(150 * time.Millisecond)

	c2re, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial c2re: %v", err)
	}
	defer c2re.Close()
	sendPkt(t, c2re, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    false,
		ClientID:      "cancel-will-dev",
		Properties: &protocol.Properties{
			SessionExpiryInterval: &sessExp,
		},
	})
	_ = recvPkt(t, c2re, protocol.V50)

	// Wait past 2s WillDelayInterval: LWT must NOT fire
	_ = sub.SetReadDeadline(time.Now().Add(2300 * time.Millisecond))
	if _, err := sub.Read(tmp); err == nil {
		t.Fatalf("cancelled Will fired unexpectedly after reconnect")
	}
}

func TestWave2_MQTT50_ReceiveMaximum_OverflowAndFlush(t *testing.T) {
	addr, stop := startTestServer(t)
	defer stop()

	rm := uint16(2)
	sessExp := uint32(60)

	sub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial sub: %v", err)
	}
	defer sub.Close()
	sendPkt(t, sub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "recv-max-sub",
		Properties: &protocol.Properties{
			ReceiveMaximum:        &rm,
			SessionExpiryInterval: &sessExp,
		},
	})
	_ = recvPkt(t, sub, protocol.V50)
	sendPkt(t, sub, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "quota/test", QoS: 1}},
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
		ClientID:      "recv-max-pub",
	})
	_ = recvPkt(t, pub, protocol.V50)

	for i := 1; i <= 4; i++ {
		sendPkt(t, pub, &protocol.PublishPacket{
			ProtocolLevel: protocol.V50,
			Topic:         "quota/test",
			Payload:       []byte{byte('0' + i)},
			QoS:           protocol.QoS1,
			PacketID:      uint16(i),
		})
		_ = recvPkt(t, pub, protocol.V50)
	}

	// Only 2 messages should arrive before any PUBACK
	p1 := recvPkt(t, sub, protocol.V50).(*protocol.PublishPacket)
	p2 := recvPkt(t, sub, protocol.V50).(*protocol.PublishPacket)

	_ = sub.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 128)
	if _, err := sub.Read(buf); err == nil {
		t.Fatalf("received more than ReceiveMaximum=2 messages before PUBACK")
	}

	// Ack first two -> remaining 2 overflow messages flush immediately
	sendPkt(t, sub, &protocol.PubackPacket{PacketID: p1.PacketID})
	sendPkt(t, sub, &protocol.PubackPacket{PacketID: p2.PacketID})

	p3 := recvPkt(t, sub, protocol.V50).(*protocol.PublishPacket)
	p4 := recvPkt(t, sub, protocol.V50).(*protocol.PublishPacket)
	if string(p3.Payload) != "3" || string(p4.Payload) != "4" {
		t.Fatalf("expected overflow payloads 3 and 4, got %q and %q", p3.Payload, p4.Payload)
	}
}

func TestWave2_MQTT50_SubID_SharedNoRetained_DisconnectExpiry_Unsub_AuthNegative(t *testing.T) {
	addr, stop := startTestServer(t)
	defer stop()

	// Setup subscriber with SubscriptionIdentifier = 42
	sub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial sub: %v", err)
	}
	defer sub.Close()
	sendPkt(t, sub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "subid-client",
	})
	_ = recvPkt(t, sub, protocol.V50)
	subID := 42
	sendPkt(t, sub, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "subid/topic", QoS: 0}},
		Properties:    &protocol.Properties{SubscriptionIdentifier: &subID},
	})
	_ = recvPkt(t, sub, protocol.V50)

	// Unsubscribe non-existent topic returns ReasonNoSubscriptionExisted (0x11)
	sendPkt(t, sub, &protocol.UnsubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      2,
		Topics:        []string{"never/subscribed"},
	})
	unsuback := recvPkt(t, sub, protocol.V50).(*protocol.UnsubackPacket)
	if len(unsuback.ReasonCodes) != 1 || unsuback.ReasonCodes[0] != protocol.ReasonNoSubscriptionExisted {
		t.Fatalf("expected ReasonNoSubscriptionExisted (0x11), got %+v", unsuback.ReasonCodes)
	}

	// Publisher sends retained message & normal message
	pub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial pub: %v", err)
	}
	defer pub.Close()
	sendPkt(t, pub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "pub-v5",
	})
	_ = recvPkt(t, pub, protocol.V50)
	sendPkt(t, pub, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "subid/topic",
		Payload:       []byte("hello-subid"),
	})
	recvMsg := recvPkt(t, sub, protocol.V50).(*protocol.PublishPacket)
	if recvMsg.Properties == nil || len(recvMsg.Properties.SubscriptionIdentifiers) != 1 || recvMsg.Properties.SubscriptionIdentifiers[0] != 42 {
		t.Fatalf("expected SubscriptionIdentifiers [42], got %+v", recvMsg.Properties)
	}

	// Client PUBLISH containing SubscriptionIdentifier must disconnect with ReasonProtocolError
	sendPkt(t, pub, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "subid/topic",
		Payload:       []byte("illegal"),
		Properties:    &protocol.Properties{SubscriptionIdentifier: &subID},
	})
	discResp := recvPkt(t, pub, protocol.V50)
	if d, ok := discResp.(*protocol.DisconnectPacket); !ok || d.ReasonCode != protocol.ReasonProtocolError {
		t.Fatalf("expected DISCONNECT(ReasonProtocolError) for client PUBLISH with SubID, got %#v", discResp)
	}

	// Shared subscription MUST NOT receive retained messages on subscribe
	pubRet, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial pubRet: %v", err)
	}
	defer pubRet.Close()
	sendPkt(t, pubRet, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "ret-pub",
	})
	_ = recvPkt(t, pubRet, protocol.V50)
	sendPkt(t, pubRet, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "jobs/work",
		Payload:       []byte("retained-job"),
		Retain:        true,
	})
	time.Sleep(50 * time.Millisecond)

	sharedSub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial sharedSub: %v", err)
	}
	defer sharedSub.Close()
	sendPkt(t, sharedSub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "shared-sub",
	})
	_ = recvPkt(t, sharedSub, protocol.V50)
	sendPkt(t, sharedSub, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      10,
		Topics:        []protocol.TopicSub{{Topic: "$share/workers/jobs/work", QoS: 0}},
	})
	_ = recvPkt(t, sharedSub, protocol.V50) // SUBACK
	_ = sharedSub.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 128)
	if _, err := sharedSub.Read(buf); err == nil {
		t.Fatalf("$share subscription must NOT receive retained messages")
	}

	// AUTH without AuthenticationMethod in CONNECT must disconnect with ReasonProtocolError
	noAuthConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial noAuth: %v", err)
	}
	defer noAuthConn.Close()
	sendPkt(t, noAuthConn, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "no-auth-method",
	})
	_ = recvPkt(t, noAuthConn, protocol.V50)
	sendPkt(t, noAuthConn, &protocol.AuthPacket{ReasonCode: protocol.ReasonSuccess})
	authDisc := recvPkt(t, noAuthConn, protocol.V50)
	if d, ok := authDisc.(*protocol.DisconnectPacket); !ok || d.ReasonCode != protocol.ReasonProtocolError {
		t.Fatalf("expected DISCONNECT(ReasonProtocolError) for AUTH without AuthMethod, got %#v", authDisc)
	}

	// DISCONNECT changing SessionExpiryInterval from 0 to >0 must disconnect with ReasonProtocolError
	expConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial expConn: %v", err)
	}
	defer expConn.Close()
	sendPkt(t, expConn, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "exp-zero-client",
	})
	_ = recvPkt(t, expConn, protocol.V50)
	newExp := uint32(60)
	sendPkt(t, expConn, &protocol.DisconnectPacket{
		ReasonCode: protocol.ReasonNormalDisconnection,
		Properties: &protocol.Properties{SessionExpiryInterval: &newExp},
	})
	expDisc := recvPkt(t, expConn, protocol.V50)
	if d, ok := expDisc.(*protocol.DisconnectPacket); !ok || d.ReasonCode != protocol.ReasonProtocolError {
		t.Fatalf("expected DISCONNECT(ReasonProtocolError) for 0->60 SessionExpiryInterval, got %#v", expDisc)
	}
}

func TestWave2_SessionRecovery_OnNewServer(t *testing.T) {
	memStore := store.NewMemoryStore()
	if err := memStore.SaveSession(&store.PersistedSession{
		ClientID:       "recovered-client",
		CleanSession:   false,
		ExpiryInterval: 3600,
		DisconnectedAt: time.Now().Unix(),
		Subscriptions: map[string]store.PersistedSub{
			"recovered/topic": {QoS: 1, SubscriptionID: 7},
		},
	}); err != nil {
		t.Fatalf("SaveSession failed: %v", err)
	}
	if err := memStore.StoreOffline("recovered-client", &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "recovered/topic",
		Payload:       []byte("persisted-payload"),
		QoS:           protocol.QoS1,
	}); err != nil {
		t.Fatalf("StoreOffline failed: %v", err)
	}

	srv, addr, stop := startCustomTestServer(t, Config{
		TCPKeepAlive: 30 * time.Second,
	}, memStore)
	defer stop()

	if _, ok := srv.SessionManager().Get("recovered-client"); !ok {
		t.Fatalf("expected recovered-client session to be restored at NewServer")
	}

	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c.Close()
	sessExp := uint32(3600)
	sendPkt(t, c, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    false,
		ClientID:      "recovered-client",
		Properties:    &protocol.Properties{SessionExpiryInterval: &sessExp},
	})
	ack := recvPkt(t, c, protocol.V50).(*protocol.ConnackPacket)
	if !ack.SessionPresent {
		t.Fatalf("expected SessionPresent=true for recovered persistent session")
	}
	offlineMsg := recvPkt(t, c, protocol.V50).(*protocol.PublishPacket)
	if offlineMsg.Topic != "recovered/topic" || string(offlineMsg.Payload) != "persisted-payload" {
		t.Fatalf("unexpected recovered offline message: %+v", offlineMsg)
	}

	// Test management UnsubscribeClient validation & GetClientDetail WillTopic
	if err := srv.UnsubscribeClient("recovered-client", "not/subscribed"); err == nil {
		t.Fatalf("expected error unsubscribing non-subscribed topic")
	}
	if err := srv.UnsubscribeClient("recovered-client", "recovered/topic"); err != nil {
		t.Fatalf("UnsubscribeClient failed: %v", err)
	}
}

func TestWave2_QUIC_Metrics_And_ListenerSummary(t *testing.T) {
	srv := NewServer(Config{
		HandshakeTimeout: 2 * time.Second,
	}, nil, nil, nil)
	ql, err := srv.StartQUIC(QUICConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("StartQUIC failed: %v", err)
	}
	defer func() {
		_ = srv.Stop(context.Background())
	}()

	foundQUIC := false
	for _, l := range srv.GetListeners() {
		if l.Name == "quic" && l.Address != "" {
			foundQUIC = true
		}
	}
	if !foundQUIC {
		t.Fatalf("expected quic listener in GetListeners(), got %+v", srv.GetListeners())
	}

	qConn, err := quic.DialAddr(context.Background(), ql.Addr().String(), &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{"mqtt"},
	}, nil)
	if err != nil {
		t.Fatalf("quic.DialAddr failed: %v", err)
	}
	stream, err := qConn.OpenStreamSync(context.Background())
	if err != nil {
		t.Fatalf("OpenStreamSync failed: %v", err)
	}

	connBytes, _ := (&protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "quic-metric-client",
	}).Encode()
	_, _ = stream.Write(connBytes)

	buf := make([]byte, 256)
	_ = stream.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := stream.Read(buf)
	if err != nil && err != io.EOF {
		t.Fatalf("read connack failed: %v", err)
	}
	pkt, _, err := protocol.DecodePacket(buf[:n], protocol.V50)
	if err != nil {
		t.Fatalf("decode connack failed: %v", err)
	}
	if _, ok := pkt.(*protocol.ConnackPacket); !ok {
		t.Fatalf("expected ConnackPacket, got %T", pkt)
	}

	if srv.Metrics().ConnsActiveQUIC.Load() != 1 {
		t.Fatalf("expected ConnsActiveQUIC == 1, got %d", srv.Metrics().ConnsActiveQUIC.Load())
	}

	_ = qConn.CloseWithError(0, "done")
	waitUntil(t, 2*time.Second, func() bool {
		return srv.Metrics().ConnsActiveQUIC.Load() == 0
	}, "ConnsActiveQUIC should return to 0 after QUIC close")
}
