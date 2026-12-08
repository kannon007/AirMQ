package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/kannon007/AirMQ/pkg/cluster"
	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/pipeline"
	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/store"
)

func TestRegression_MQIsdp12ByteAndPanicImmunity(t *testing.T) {
	addr, stop := startTestServer(t)
	defer stop()

	// 12-byte MQIsdp v3.1 CONNECT packet (no ClientID field)
	mqisdp12 := []byte{0x10, 0x0A, 0x00, 0x06, 'M', 'Q', 'I', 's', 'd', 'p', 0x03, 0x02}
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	_, _ = conn.Write(mqisdp12)
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 64)
	_, _ = conn.Read(buf)
	_ = conn.Close()

	// Also send malformed garbage packet
	badConn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial badConn failed: %v", err)
	}
	_, _ = badConn.Write([]byte{0xF0, 0x02, 0x00, 0x00})
	_ = badConn.SetReadDeadline(time.Now().Add(time.Second))
	_, _ = badConn.Read(buf)
	_ = badConn.Close()

	// Broker must remain healthy for subsequent valid clients
	c2, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial c2 failed: %v", err)
	}
	defer c2.Close()
	sendPkt(t, c2, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V311,
		CleanSession:  true,
		ClientID:      "healthy-after-malformed",
	})
	ack := recvPkt(t, c2, protocol.V311).(*protocol.ConnackPacket)
	if ack.ReturnCode != 0 {
		t.Fatalf("expected healthy connect after malformed packets, got %d", ack.ReturnCode)
	}
}

func TestRegression_ClientIDTakeoverVsCloseClientRace(t *testing.T) {
	addr, stop := startTestServer(t)
	defer stop()

	// Watcher subscribes to LWT topic to verify evicted/taken-over sessions do NOT fire LWT
	watcher, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial watcher: %v", err)
	}
	defer watcher.Close()
	sendPkt(t, watcher, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "race-watcher",
	})
	_ = recvPkt(t, watcher, protocol.V50)
	sendPkt(t, watcher, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "race/lwt", QoS: 0}, {Topic: "race/live", QoS: 0}},
	})
	_ = recvPkt(t, watcher, protocol.V50)

	const clientID = "takeover-race-id"

	// 1. Evicted session must NEVER fire LWT even when closed abruptly right as takeover happens
	cOld, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial cOld: %v", err)
	}
	sendPkt(t, cOld, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      clientID,
		WillFlag:      true,
		WillTopic:     "race/lwt",
		WillMessage:   []byte("spurious-lwt"),
	})
	_ = recvPkt(t, cOld, protocol.V50)

	cNew, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial cNew: %v", err)
	}
	sendPkt(t, cNew, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      clientID,
	})
	ackNew := recvPkt(t, cNew, protocol.V50).(*protocol.ConnackPacket)
	if ackNew.ReasonCode != protocol.ReasonSuccess {
		t.Fatalf("expected cNew CONNACK success, got 0x%02x", ackNew.ReasonCode)
	}
	_ = cOld.Close()

	// 2. Hammer concurrent closeClient vs handleConnect races with the same ClientID
	prevConn := cNew
	for i := 0; i < 10; i++ {
		nextConn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("dial nextConn %d: %v", i, err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func(oldC net.Conn) {
			defer wg.Done()
			_ = oldC.Close()
		}(prevConn)
		go func(newC net.Conn) {
			defer wg.Done()
			sendPkt(t, newC, &protocol.ConnectPacket{
				ProtocolName:  "MQTT",
				ProtocolLevel: protocol.V50,
				CleanStart:    true,
				ClientID:      clientID,
			})
		}(nextConn)
		wg.Wait()
		ack := recvPkt(t, nextConn, protocol.V50).(*protocol.ConnackPacket)
		if ack.ReasonCode != protocol.ReasonSuccess {
			t.Fatalf("round %d CONNACK failed: 0x%02x", i, ack.ReasonCode)
		}
		prevConn = nextConn
	}
	defer prevConn.Close()
	time.Sleep(80 * time.Millisecond)

	// Final connection must still be alive and registered; stale closeClient must not have deleted it
	sendPkt(t, prevConn, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "race/live",
		Payload:       []byte("alive"),
	})

	msg := recvPkt(t, watcher, protocol.V50).(*protocol.PublishPacket)
	if msg.Topic != "race/live" || string(msg.Payload) != "alive" {
		t.Fatalf("unexpected message (possible spurious LWT): %+v", msg)
	}
}

func TestRegression_QUIC_WriteAndClose_And_UnauthedSecondaryStream(t *testing.T) {
	srv := NewServer(Config{
		HandshakeTimeout: 3 * time.Second,
	}, nil, nil, nil)
	ql, err := srv.StartQUIC(QUICConfig{Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("StartQUIC failed: %v", err)
	}
	defer func() { _ = srv.Stop(context.Background()) }()

	tcpGnet, tcpDial := getNextAddr()
	srv.cfg.Addr = tcpGnet
	srv.tcpAddr = tcpDial
	go func() { _ = srv.Start() }()
	time.Sleep(150 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	qConn, err := quic.DialAddr(ctx, ql.Addr().String(), &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{"mqtt"},
	}, nil)
	if err != nil {
		t.Fatalf("quic dial failed: %v", err)
	}
	defer qConn.CloseWithError(0, "done")

	// Stream 0 opened (but CONNECT not sent yet)
	s0, err := qConn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("OpenStreamSync s0 failed: %v", err)
	}
	// Secondary stream before CONNECT must be rejected/closed by server
	s1, err := qConn.OpenStreamSync(ctx)
	if err == nil {
		_, _ = s1.Write([]byte{0x30, 0x05, 0x00, 0x01, 'a', 'b', 'c'})
		_ = s1.SetReadDeadline(time.Now().Add(time.Second))
		tmp := make([]byte, 32)
		if _, rErr := s1.Read(tmp); rErr == nil {
			t.Fatalf("expected secondary stream before auth to be rejected")
		}
		_ = s1.Close()
	}

	// Authenticate Stream 0 as V5 client "quic-evict-me"
	connBytes, _ := (&protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "quic-evict-me",
	}).Encode()
	_, _ = s0.Write(connBytes)
	buf := make([]byte, 256)
	_ = s0.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := s0.Read(buf)
	if err != nil || n == 0 {
		t.Fatalf("failed to read QUIC CONNACK: %v", err)
	}

	// Take over ClientID from TCP -> triggers quicClientConn.WriteAndClose
	tcpConn, err := net.Dial("tcp", tcpDial)
	if err != nil {
		t.Fatalf("dial tcp takeover: %v", err)
	}
	defer tcpConn.Close()
	sendPkt(t, tcpConn, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "quic-evict-me",
	})
	_ = recvPkt(t, tcpConn, protocol.V50)

	// Verify QUIC connection itself terminates cleanly via WriteAndClose closing q.sess
	select {
	case <-qConn.Context().Done():
	case <-time.After(2 * time.Second):
		t.Fatalf("expected QUIC session to close on WriteAndClose takeover")
	}
}

func TestRegression_QoS1_QoS2_Retransmit_And_RestartRecovery(t *testing.T) {
	// Part A: Periodic inflight retransmission with DUP=true
	srv, addr, stop := startCustomTestServer(t, Config{
		InflightRetryInterval: 200 * time.Millisecond,
	}, nil)
	defer stop()

	sub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial sub: %v", err)
	}
	defer sub.Close()
	sendPkt(t, sub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V311,
		CleanSession:  true,
		ClientID:      "retransmit-sub",
	})
	_ = recvPkt(t, sub, protocol.V311)
	sendPkt(t, sub, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V311,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "retx/qos1", QoS: 1}},
	})
	_ = recvPkt(t, sub, protocol.V311)

	pub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial pub: %v", err)
	}
	defer pub.Close()
	sendPkt(t, pub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V311,
		CleanSession:  true,
		ClientID:      "retransmit-pub",
	})
	_ = recvPkt(t, pub, protocol.V311)
	sendPkt(t, pub, &protocol.PublishPacket{
		ProtocolLevel: protocol.V311,
		Topic:         "retx/qos1",
		Payload:       []byte("hello-retx"),
		QoS:           protocol.QoS1,
		PacketID:      1,
	})
	_ = recvPkt(t, pub, protocol.V311) // PUBACK

	first := recvPkt(t, sub, protocol.V311).(*protocol.PublishPacket)
	if first.Dup {
		t.Fatalf("expected initial delivery Dup=false")
	}
	// Do not send PUBACK -> expect retransmitted PUBLISH with Dup=true (MQTT 3.1.1)
	retx := recvPkt(t, sub, protocol.V311).(*protocol.PublishPacket)
	if !retx.Dup || retx.PacketID != first.PacketID || string(retx.Payload) != "hello-retx" {
		t.Fatalf("expected retransmitted DUP packet with same PacketID=%d, got %+v", first.PacketID, retx)
	}
	sendPkt(t, sub, &protocol.PubackPacket{ProtocolLevel: protocol.V311, PacketID: retx.PacketID})
	_ = srv

	// Part B: Restart recovery of outbound InflightPublish + InflightPubrel + inbound QoS2Inflight
	sharedStore := store.NewMemoryStore()
	gAddr1, dAddr1 := getNextAddr()
	srv1 := NewServer(Config{Addr: gAddr1, TCPKeepAlive: 30 * time.Second}, sharedStore, nil, nil)
	go func() { _ = srv1.Start() }()
	time.Sleep(150 * time.Millisecond)

	sessExp := uint32(3600)
	// Connect durable subscriber with QoS 2 subscription
	sub2, err := net.Dial("tcp", dAddr1)
	if err != nil {
		t.Fatalf("dial sub2: %v", err)
	}
	sendPkt(t, sub2, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    false,
		ClientID:      "durable-qos2-sub",
		Properties:    &protocol.Properties{SessionExpiryInterval: &sessExp},
	})
	_ = recvPkt(t, sub2, protocol.V50)
	sendPkt(t, sub2, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "dur/q2", QoS: 2}},
	})
	_ = recvPkt(t, sub2, protocol.V50)

	// Connect durable publisher and start inbound QoS 2 (send PUBLISH, recv PUBREC, do NOT send PUBREL yet)
	pub2, err := net.Dial("tcp", dAddr1)
	if err != nil {
		t.Fatalf("dial pub2: %v", err)
	}
	sendPkt(t, pub2, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    false,
		ClientID:      "durable-qos2-pub",
		Properties:    &protocol.Properties{SessionExpiryInterval: &sessExp},
	})
	_ = recvPkt(t, pub2, protocol.V50)

	// Publish two messages to sub2:
	// Msg 1: complete inbound QoS 2 -> sub2 receives PUBLISH, sends PUBREC, receives PUBREL, does NOT send PUBCOMP before Stop!
	sendPkt(t, pub2, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "dur/q2",
		Payload:       []byte("msg-pubrel-stage"),
		QoS:           protocol.QoS2,
		PacketID:      10,
	})
	_ = recvPkt(t, pub2, protocol.V50) // PUBREC
	sendPkt(t, pub2, &protocol.PubrelPacket{PacketID: 10})
	_ = recvPkt(t, pub2, protocol.V50) // PUBCOMP

	// Msg 2: sub2 receives PUBLISH, does NOT send PUBREC before Stop (stays InflightPublish)
	sendPkt(t, pub2, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "dur/q2",
		Payload:       []byte("msg-pub-stage"),
		QoS:           protocol.QoS2,
		PacketID:      11,
	})
	_ = recvPkt(t, pub2, protocol.V50) // PUBREC
	sendPkt(t, pub2, &protocol.PubrelPacket{PacketID: 11})
	_ = recvPkt(t, pub2, protocol.V50) // PUBCOMP

	out1 := recvPkt(t, sub2, protocol.V50).(*protocol.PublishPacket)
	out2 := recvPkt(t, sub2, protocol.V50).(*protocol.PublishPacket)
	// Advance out1 to PubrelSent state, leave out2 in InflightPublish state
	sendPkt(t, sub2, &protocol.PubrecPacket{PacketID: out1.PacketID})
	_ = recvPkt(t, sub2, protocol.V50).(*protocol.PubrelPacket)

	// Start inbound QoS 2 msg 3 on pub2 (send PUBLISH, recv PUBREC, stop BEFORE PUBREL)
	sendPkt(t, pub2, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "dur/q2",
		Payload:       []byte("inbound-awaiting-pubrel"),
		QoS:           protocol.QoS2,
		PacketID:      77,
	})
	_ = recvPkt(t, pub2, protocol.V50) // PUBREC

	// Stop server 1 without closing store (wrap Close so MemoryStore survives, actually MemoryStore.Close is no-op!)
	_ = srv1.Stop(context.Background())
	_ = sub2.Close()
	_ = pub2.Close()
	time.Sleep(100 * time.Millisecond)

	// Boot Server 2 with same store -> recovers sessions + inflight + QoS2Inflight
	gAddr2, dAddr2 := getNextAddr()
	srv2 := NewServer(Config{Addr: gAddr2, TCPKeepAlive: 30 * time.Second}, sharedStore, nil, nil)
	go func() { _ = srv2.Start() }()
	defer srv2.Stop(context.Background())
	time.Sleep(150 * time.Millisecond)

	// Reconnect sub2: must receive PUBREL for out1 (NOT fresh PUBLISH!) and PUBLISH(Dup=true) for out2
	sub2Re, err := net.Dial("tcp", dAddr2)
	if err != nil {
		t.Fatalf("dial sub2Re: %v", err)
	}
	defer sub2Re.Close()
	sendPkt(t, sub2Re, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    false,
		ClientID:      "durable-qos2-sub",
		Properties:    &protocol.Properties{SessionExpiryInterval: &sessExp},
	})
	ackSub := recvPkt(t, sub2Re, protocol.V50).(*protocol.ConnackPacket)
	if !ackSub.SessionPresent {
		t.Fatalf("expected SessionPresent=true for durable-qos2-sub")
	}

	gotPubrel := false
	gotDupPub := false
	for i := 0; i < 2; i++ {
		rp := recvPkt(t, sub2Re, protocol.V50)
		switch v := rp.(type) {
		case *protocol.PubrelPacket:
			if v.PacketID != out1.PacketID {
				t.Fatalf("expected PUBREL PacketID=%d, got %d", out1.PacketID, v.PacketID)
			}
			gotPubrel = true
			sendPkt(t, sub2Re, &protocol.PubcompPacket{PacketID: v.PacketID})
		case *protocol.PublishPacket:
			if !v.Dup || v.PacketID != out2.PacketID || string(v.Payload) != "msg-pub-stage" {
				t.Fatalf("unexpected replayed PUBLISH: %+v", v)
			}
			gotDupPub = true
			sendPkt(t, sub2Re, &protocol.PubrecPacket{PacketID: v.PacketID})
			pr := recvPkt(t, sub2Re, protocol.V50).(*protocol.PubrelPacket)
			sendPkt(t, sub2Re, &protocol.PubcompPacket{PacketID: pr.PacketID})
		default:
			t.Fatalf("unexpected replay packet type %T", rp)
		}
	}
	if !gotPubrel || !gotDupPub {
		t.Fatalf("expected both PUBREL and DUP PUBLISH after restart, gotPubrel=%v gotDupPub=%v", gotPubrel, gotDupPub)
	}

	// Reconnect pub2 and complete inbound QoS 2 PacketID 77 -> must get PUBCOMP(ReasonSuccess)
	pub2Re, err := net.Dial("tcp", dAddr2)
	if err != nil {
		t.Fatalf("dial pub2Re: %v", err)
	}
	defer pub2Re.Close()
	sendPkt(t, pub2Re, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    false,
		ClientID:      "durable-qos2-pub",
		Properties:    &protocol.Properties{SessionExpiryInterval: &sessExp},
	})
	_ = recvPkt(t, pub2Re, protocol.V50)
	sendPkt(t, pub2Re, &protocol.PubrelPacket{PacketID: 77})
	pc := recvPkt(t, pub2Re, protocol.V50).(*protocol.PubcompPacket)
	if pc.PacketID != 77 || pc.ReasonCode != protocol.ReasonSuccess {
		t.Fatalf("expected recovered inbound QoS 2 PUBCOMP(ReasonSuccess), got %+v", pc)
	}
}

type captureMTLSHook struct {
	hook.BaseHook
	mu          sync.Mutex
	connectCN   string
	connectSANs []string
	authCN      string
	authSANs    []string
	attrCN      string
	attrSANs    []string
}

func (h *captureMTLSHook) OnConnect(ctx *hook.ClientContext, _ *protocol.ConnectPacket) (bool, byte, error) {
	h.mu.Lock()
	h.connectCN = ctx.ClientCertCN
	h.connectSANs = append([]string(nil), ctx.ClientCertSANs...)
	if v, ok := ctx.Attrs["cert_cn"].(string); ok {
		h.attrCN = v
	}
	if v, ok := ctx.Attrs["cert_sans"].([]string); ok {
		h.attrSANs = append([]string(nil), v...)
	}
	h.mu.Unlock()
	return true, 0, nil
}

func (h *captureMTLSHook) OnAuthorize(ctx *hook.ClientContext, _ hook.AuthAction, _ string) (bool, error) {
	h.mu.Lock()
	h.authCN = ctx.ClientCertCN
	h.authSANs = append([]string(nil), ctx.ClientCertSANs...)
	h.mu.Unlock()
	return true, nil
}

func writeCertKeyFiles(t *testing.T, dir string, caTmpl *x509.Certificate, caKey *rsa.PrivateKey, serial int64) (certPath, keyPath string) {
	t.Helper()
	srvKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("srv key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caTmpl, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create srv cert: %v", err)
	}
	certPath = filepath.Join(dir, "server.crt")
	keyPath = filepath.Join(dir, "server.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(srvKey)}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath
}

func TestRegression_mTLS_CNSAN_HookForwarding_And_CertHotReload(t *testing.T) {
	tmpDir := t.TempDir()

	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("ca key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "mTLS Test CA"},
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
	caFile := filepath.Join(tmpDir, "ca.crt")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatalf("write ca: %v", err)
	}
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	certFile, keyFile := writeCertKeyFiles(t, tmpDir, caTmpl, caKey, 100)

	// Client cert with CN + DNS SAN + URI SAN
	cliKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	spiffeURI, _ := url.Parse("spiffe://cluster/ns/iot/sa/gw1")
	cliTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(200),
		Subject:      pkix.Name{CommonName: "edge-gw-1"},
		DNSNames:     []string{"gw1.example.com"},
		URIs:         []*url.URL{spiffeURI},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	cliDER, err := x509.CreateCertificate(rand.Reader, cliTmpl, caTmpl, &cliKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("client cert: %v", err)
	}
	cliTLSCert, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cliDER}),
		pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(cliKey)}),
	)
	if err != nil {
		t.Fatalf("client keypair: %v", err)
	}

	capHook := &captureMTLSHook{}
	hookMgr := hook.NewManager()
	hookMgr.Register(capHook)

	srv := NewServer(Config{}, nil, hookMgr, nil)
	ts, err := srv.StartTLS(TLSConfig{
		Addr:              "127.0.0.1:0",
		CertFile:          certFile,
		KeyFile:           keyFile,
		ClientCAFile:      caFile,
		RequireClientCert: true,
	})
	if err != nil {
		t.Fatalf("StartTLS failed: %v", err)
	}
	defer func() { _ = ts.Stop() }()

	cliTLS := &tls.Config{
		RootCAs:      caPool,
		Certificates: []tls.Certificate{cliTLSCert},
		ServerName:   "localhost",
	}

	c1, err := tls.Dial("tcp", ts.Addr().String(), cliTLS)
	if err != nil {
		t.Fatalf("tls dial 1 failed: %v", err)
	}
	serial1 := c1.ConnectionState().PeerCertificates[0].SerialNumber.Int64()
	if serial1 != 100 {
		t.Fatalf("expected initial server cert serial 100, got %d", serial1)
	}

	sendPkt(t, c1, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "mtls-gw1",
	})
	_ = recvPkt(t, c1, protocol.V50)
	sendPkt(t, c1, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "gw/1/status",
		Payload:       []byte("ok"),
	})
	time.Sleep(50 * time.Millisecond)
	_ = c1.Close()

	capHook.mu.Lock()
	if capHook.connectCN != "edge-gw-1" || capHook.authCN != "edge-gw-1" || capHook.attrCN != "edge-gw-1" {
		t.Fatalf("mTLS CN mismatch: connect=%q auth=%q attr=%q", capHook.connectCN, capHook.authCN, capHook.attrCN)
	}
	if len(capHook.connectSANs) != 2 || capHook.connectSANs[0] != "gw1.example.com" || capHook.connectSANs[1] != "spiffe://cluster/ns/iot/sa/gw1" {
		t.Fatalf("mTLS SANs mismatch: %+v", capHook.connectSANs)
	}
	if len(capHook.authSANs) != 2 || len(capHook.attrSANs) != 2 {
		t.Fatalf("mTLS Authorize/Attrs SANs mismatch: auth=%+v attr=%+v", capHook.authSANs, capHook.attrSANs)
	}
	capHook.mu.Unlock()

	// Hot-reload server certificate with serial 101 and advance mtime
	writeCertKeyFiles(t, tmpDir, caTmpl, caKey, 101)
	future := time.Now().Add(2 * time.Second)
	_ = os.Chtimes(certFile, future, future)
	_ = os.Chtimes(keyFile, future, future)

	c2, err := tls.Dial("tcp", ts.Addr().String(), cliTLS)
	if err != nil {
		t.Fatalf("tls dial 2 failed: %v", err)
	}
	defer c2.Close()
	serial2 := c2.ConnectionState().PeerCertificates[0].SerialNumber.Int64()
	if serial2 != 101 {
		t.Fatalf("expected hot-reloaded server cert serial 101, got %d", serial2)
	}
}

func TestRegression_Cluster_CrossNodeKick_SharedSingleDelivery_RetainAsPublished(t *testing.T) {
	g1, d1 := getNextAddr()
	srv1 := NewServer(Config{Addr: g1, TCPKeepAlive: 30 * time.Second}, nil, nil, nil)
	mesh1 := cluster.NewClusterMesh("cluster-n1", "127.0.0.1:0", srv1)
	if err := mesh1.Start(); err != nil {
		t.Fatalf("mesh1 start: %v", err)
	}
	defer mesh1.Close()
	srv1.SetClusterMesh(mesh1)
	go func() { _ = srv1.Start() }()
	defer srv1.Stop(context.Background())

	g2, d2 := getNextAddr()
	srv2 := NewServer(Config{Addr: g2, TCPKeepAlive: 30 * time.Second}, nil, nil, nil)
	mesh2 := cluster.NewClusterMesh("cluster-n2", "127.0.0.1:0", srv2)
	if err := mesh2.Start(); err != nil {
		t.Fatalf("mesh2 start: %v", err)
	}
	defer mesh2.Close()
	srv2.SetClusterMesh(mesh2)
	go func() { _ = srv2.Start() }()
	defer srv2.Stop(context.Background())

	time.Sleep(150 * time.Millisecond)
	if err := mesh2.Join([]string{mesh1.ListenAddr()}); err != nil {
		t.Fatalf("mesh2 join: %v", err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		return len(mesh1.Peers()) == 1 && len(mesh2.Peers()) == 1
	}, "2-node cluster mesh connect")

	// 1. RetainAsPublished preserved across cluster hops
	rapSub, err := net.Dial("tcp", d2)
	if err != nil {
		t.Fatalf("dial rapSub: %v", err)
	}
	defer rapSub.Close()
	sendPkt(t, rapSub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "rap-sub-n2",
	})
	_ = recvPkt(t, rapSub, protocol.V50)
	sendPkt(t, rapSub, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "rap/topic", QoS: 1, RetainAsPublished: true}},
	})
	_ = recvPkt(t, rapSub, protocol.V50)

	// 2. Cross-node $share single delivery (one sub on Node 1, one sub on Node 2)
	share1, err := net.Dial("tcp", d1)
	if err != nil {
		t.Fatalf("dial share1: %v", err)
	}
	defer share1.Close()
	sendPkt(t, share1, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "share-n1",
	})
	_ = recvPkt(t, share1, protocol.V50)
	sendPkt(t, share1, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "$share/workers/jobs/#", QoS: 0}},
	})
	_ = recvPkt(t, share1, protocol.V50)

	share2, err := net.Dial("tcp", d2)
	if err != nil {
		t.Fatalf("dial share2: %v", err)
	}
	defer share2.Close()
	sendPkt(t, share2, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "share-n2",
	})
	_ = recvPkt(t, share2, protocol.V50)
	sendPkt(t, share2, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "$share/workers/jobs/#", QoS: 0}},
	})
	_ = recvPkt(t, share2, protocol.V50)

	time.Sleep(150 * time.Millisecond)

	// Publisher on Node 1
	pub1, err := net.Dial("tcp", d1)
	if err != nil {
		t.Fatalf("dial pub1: %v", err)
	}
	defer pub1.Close()
	sendPkt(t, pub1, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "pub-n1",
	})
	_ = recvPkt(t, pub1, protocol.V50)

	// Verify RetainAsPublished across cluster
	sendPkt(t, pub1, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "rap/topic",
		Payload:       []byte("keep-retain"),
		QoS:           protocol.QoS1,
		PacketID:      1,
		Retain:        true,
	})
	_ = recvPkt(t, pub1, protocol.V50) // PUBACK
	rapMsg := recvPkt(t, rapSub, protocol.V50).(*protocol.PublishPacket)
	if !rapMsg.Retain || string(rapMsg.Payload) != "keep-retain" {
		t.Fatalf("expected Retain=true via RetainAsPublished across cluster, got %+v", rapMsg)
	}
	sendPkt(t, rapSub, &protocol.PubackPacket{PacketID: rapMsg.PacketID})

	// Publish 6 shared messages -> total received across share1 + share2 must equal 6
	for i := 0; i < 6; i++ {
		sendPkt(t, pub1, &protocol.PublishPacket{
			ProtocolLevel: protocol.V50,
			Topic:         fmt.Sprintf("jobs/task/%d", i),
			Payload:       []byte{byte('A' + i)},
			QoS:           protocol.QoS0,
		})
	}

	countConns := func(c net.Conn) int {
		cnt := 0
		val, _ := connBufMap.LoadOrStore(c, new(bytes.Buffer))
		buf := val.(*bytes.Buffer)
		_ = c.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
		tmp := make([]byte, 1024)
		for {
			for buf.Len() >= 2 {
				pkt, consumed, decErr := protocol.DecodePacket(buf.Bytes(), protocol.V50)
				if decErr != nil || pkt == nil {
					break
				}
				buf.Next(consumed)
				if _, ok := pkt.(*protocol.PublishPacket); ok {
					cnt++
				}
			}
			n, rErr := c.Read(tmp)
			if n > 0 {
				buf.Write(tmp[:n])
				continue
			}
			if rErr != nil {
				break
			}
		}
		return cnt
	}
	var c1Cnt, c2Cnt int
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); c1Cnt = countConns(share1) }()
	go func() { defer wg.Done(); c2Cnt = countConns(share2) }()
	wg.Wait()

	if c1Cnt+c2Cnt != 6 || c1Cnt == 0 || c2Cnt == 0 {
		t.Fatalf("expected total 6 $share deliveries split across nodes (got n1=%d, n2=%d)", c1Cnt, c2Cnt)
	}

	// 3. Cross-node ClientID kick
	roam1, err := net.Dial("tcp", d1)
	if err != nil {
		t.Fatalf("dial roam1: %v", err)
	}
	defer roam1.Close()
	sendPkt(t, roam1, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "roaming-client",
	})
	_ = recvPkt(t, roam1, protocol.V50)

	roam2, err := net.Dial("tcp", d2)
	if err != nil {
		t.Fatalf("dial roam2: %v", err)
	}
	defer roam2.Close()
	sendPkt(t, roam2, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "roaming-client",
	})
	ackRoam2 := recvPkt(t, roam2, protocol.V50).(*protocol.ConnackPacket)
	if ackRoam2.ReasonCode != protocol.ReasonSuccess {
		t.Fatalf("expected roam2 CONNACK success, got 0x%02x", ackRoam2.ReasonCode)
	}

	kickedPkt := recvPkt(t, roam1, protocol.V50)
	disc, ok := kickedPkt.(*protocol.DisconnectPacket)
	if !ok || disc.ReasonCode != protocol.ReasonSessionTakenOver {
		t.Fatalf("expected DISCONNECT(ReasonSessionTakenOver) on Node 1, got %#v", kickedPkt)
	}
}

type batchCountingStore struct {
	*store.MemoryStore
	fetchAllCalls   atomic.Int32
	fetchBatchCalls atomic.Int32
}

func (b *batchCountingStore) FetchOffline(clientID string) ([]*protocol.PublishPacket, error) {
	b.fetchAllCalls.Add(1)
	return b.MemoryStore.FetchOffline(clientID)
}

func (b *batchCountingStore) FetchOfflineBatch(clientID string, limit int) ([]*protocol.PublishPacket, bool, error) {
	b.fetchBatchCalls.Add(1)
	return b.MemoryStore.FetchOfflineBatch(clientID, limit)
}

func TestRegression_FetchOfflineBatch_ReceiveMax_And_MetricsGauges(t *testing.T) {
	countingStore := &batchCountingStore{MemoryStore: store.NewMemoryStore()}
	srv, addr, stop := startCustomTestServer(t, Config{}, countingStore)
	defer stop()

	// Create persistent session with offline subscription
	sessExp := uint32(3600)
	rm := uint16(2)
	c1, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	sendPkt(t, c1, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "batch-offline-sub",
		Properties: &protocol.Properties{
			SessionExpiryInterval: &sessExp,
		},
	})
	_ = recvPkt(t, c1, protocol.V50)
	sendPkt(t, c1, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V50,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: "batch/topic", QoS: 1}},
	})
	_ = recvPkt(t, c1, protocol.V50)
	sendPkt(t, c1, &protocol.DisconnectPacket{ReasonCode: protocol.ReasonNormalDisconnection})
	_ = c1.Close()
	time.Sleep(50 * time.Millisecond)

	// Publish retained + 5 QoS 1 messages while subscriber is offline
	pub, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial pub: %v", err)
	}
	defer pub.Close()
	sendPkt(t, pub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "batch-pub",
	})
	_ = recvPkt(t, pub, protocol.V50)
	sendPkt(t, pub, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "retained/gauge",
		Payload:       []byte("r1"),
		QoS:           protocol.QoS0,
		Retain:        true,
	})
	for i := 1; i <= 5; i++ {
		sendPkt(t, pub, &protocol.PublishPacket{
			ProtocolLevel: protocol.V50,
			Topic:         "batch/topic",
			Payload:       []byte{byte('0' + i)},
			QoS:           protocol.QoS1,
			PacketID:      uint16(i),
		})
		_ = recvPkt(t, pub, protocol.V50)
	}
	time.Sleep(50 * time.Millisecond)

	if srv.Metrics().RetainedMessagesCount.Load() != 1 {
		t.Fatalf("expected RetainedMessagesCount == 1, got %d", srv.Metrics().RetainedMessagesCount.Load())
	}
	if srv.Metrics().OfflineMessagesCount.Load() != 5 {
		t.Fatalf("expected OfflineMessagesCount == 5, got %d", srv.Metrics().OfflineMessagesCount.Load())
	}

	// Reconnect with ReceiveMaximum=2 -> must use FetchOfflineBatch, not FetchOffline
	c2, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()
	sendPkt(t, c2, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    false,
		ClientID:      "batch-offline-sub",
		Properties: &protocol.Properties{
			ReceiveMaximum:        &rm,
			SessionExpiryInterval: &sessExp,
		},
	})
	_ = recvPkt(t, c2, protocol.V50) // CONNACK

	p1 := recvPkt(t, c2, protocol.V50).(*protocol.PublishPacket)
	p2 := recvPkt(t, c2, protocol.V50).(*protocol.PublishPacket)
	if string(p1.Payload) != "1" || string(p2.Payload) != "2" {
		t.Fatalf("expected first batch 1,2, got %q,%q", p1.Payload, p2.Payload)
	}
	if countingStore.fetchAllCalls.Load() != 0 || countingStore.fetchBatchCalls.Load() == 0 {
		t.Fatalf("expected FetchOfflineBatch (0 FetchOffline calls), got batch=%d all=%d",
			countingStore.fetchBatchCalls.Load(), countingStore.fetchAllCalls.Load())
	}
	if srv.Metrics().InflightMessagesCount.Load() != 2 {
		t.Fatalf("expected InflightMessagesCount == 2, got %d", srv.Metrics().InflightMessagesCount.Load())
	}

	// Ack 1 and 2 -> next batch pops
	sendPkt(t, c2, &protocol.PubackPacket{PacketID: p1.PacketID})
	sendPkt(t, c2, &protocol.PubackPacket{PacketID: p2.PacketID})
	p3 := recvPkt(t, c2, protocol.V50).(*protocol.PublishPacket)
	p4 := recvPkt(t, c2, protocol.V50).(*protocol.PublishPacket)
	sendPkt(t, c2, &protocol.PubackPacket{PacketID: p3.PacketID})
	sendPkt(t, c2, &protocol.PubackPacket{PacketID: p4.PacketID})
	p5 := recvPkt(t, c2, protocol.V50).(*protocol.PublishPacket)
	sendPkt(t, c2, &protocol.PubackPacket{PacketID: p5.PacketID})

	waitUntil(t, 2*time.Second, func() bool {
		return srv.Metrics().InflightMessagesCount.Load() == 0 && srv.Metrics().OfflineMessagesCount.Load() == 0
	}, "gauges return to 0 after ACKs")
}

type preConnectAuthHook struct {
	hook.BaseHook
}

func (h *preConnectAuthHook) OnAuth(_ *hook.ClientContext, pkt *protocol.AuthPacket) (*protocol.AuthPacket, bool, error) {
	if pkt.ReasonCode == protocol.ReasonContinueAuth {
		if pkt.Properties != nil && string(pkt.Properties.AuthenticationData) == "client-proof" {
			return &protocol.AuthPacket{
				ReasonCode: protocol.ReasonSuccess,
				Properties: &protocol.Properties{
					AuthenticationMethod: "SCRAM-TEST",
					AuthenticationData:   []byte("server-final"),
				},
			}, true, nil
		}
		return &protocol.AuthPacket{
			ReasonCode: protocol.ReasonContinueAuth,
			Properties: &protocol.Properties{
				AuthenticationMethod: "SCRAM-TEST",
				AuthenticationData:   []byte("server-challenge"),
			},
		}, true, nil
	}
	// Post-connect re-auth with done=true, resp=nil
	return nil, true, nil
}

func TestRegression_Probes_Pagination_Auth_Guardrails_Stop_And_P2(t *testing.T) {
	// Pick ephemeral MetricsAddr
	mln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen metrics: %v", err)
	}
	metricsAddr := mln.Addr().String()
	_ = mln.Close()

	hookMgr := hook.NewManager()
	hookMgr.Register(&preConnectAuthHook{})

	gAddr, dAddr := getNextAddr()
	srv := NewServer(Config{
		Addr:             gAddr,
		MetricsAddr:      metricsAddr,
		MaxConnections:   4,
		MaxSubscriptions: 2,
		MaxTopicLevels:   3,
		TCPKeepAlive:     30 * time.Second,
	}, nil, hookMgr, nil)

	pr := pipeline.NewRouter()
	pr.AddFunc("fast/mutate", "inplace-mutator", nil, func(c *pipeline.Context) error {
		if len(c.Message.Payload) > 0 {
			c.Message.Payload[0] = 'X' // In-place mutation without reallocating slice
		}
		return nil
	})
	pr.AddFunc("deny/qos2", "deny-qos2", nil, func(_ *pipeline.Context) error {
		return pipeline.ErrUnauthorized
	})
	srv.SetPipelineRouter(pr)

	wsSrv, err := srv.StartWS(WSConfig{Addr: "127.0.0.1:0", Path: "/mqtt"})
	if err != nil {
		t.Fatalf("StartWS failed: %v", err)
	}
	go func() { _ = srv.Start() }()
	time.Sleep(150 * time.Millisecond)

	// 1. /healthz and /readyz on both metrics HTTP server and WS mux
	for _, base := range []string{"http://" + metricsAddr, "http://" + wsSrv.Addr().String()} {
		for _, path := range []string{"/healthz", "/readyz"} {
			resp, err := http.Get(base + path)
			if err != nil {
				t.Fatalf("GET %s%s failed: %v", base, path, err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("expected 200 for %s%s, got %d (%s)", base, path, resp.StatusCode, string(body))
			}
		}
	}

	// 2. Management pagination edge cases & BuildVersion
	if ov := srv.GetOverview(); ov.Version != BuildVersion {
		t.Fatalf("expected Version %q, got %q", BuildVersion, ov.Version)
	}
	if _, total := srv.GetClients(0, 0, ""); total < 0 {
		t.Fatalf("unexpected negative total")
	}
	if _, total := srv.GetClients(-2, -10, ""); total < 0 {
		t.Fatalf("unexpected negative total")
	}
	if _, total := srv.GetSubscriptions(0, 0, ""); total < 0 {
		t.Fatalf("unexpected negative total")
	}

	// 3. Pre-CONNACK Enhanced AUTH challenge-response + method mismatch + post-connect re-auth
	authConn, err := net.Dial("tcp", dAddr)
	if err != nil {
		t.Fatalf("dial authConn: %v", err)
	}
	defer authConn.Close()
	sendPkt(t, authConn, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "enhanced-auth-cli",
		Properties: &protocol.Properties{
			AuthenticationMethod: "SCRAM-TEST",
			AuthenticationData:   []byte("client-init"),
		},
	})
	chal := recvPkt(t, authConn, protocol.V50).(*protocol.AuthPacket)
	if chal.ReasonCode != protocol.ReasonContinueAuth || string(chal.Properties.AuthenticationData) != "server-challenge" {
		t.Fatalf("expected AUTH(0x18) challenge, got %+v", chal)
	}
	sendPkt(t, authConn, &protocol.AuthPacket{
		ReasonCode: protocol.ReasonContinueAuth,
		Properties: &protocol.Properties{
			AuthenticationMethod: "SCRAM-TEST",
			AuthenticationData:   []byte("client-proof"),
		},
	})
	connack := recvPkt(t, authConn, protocol.V50).(*protocol.ConnackPacket)
	if connack.ReasonCode != protocol.ReasonSuccess || string(connack.Properties.AuthenticationData) != "server-final" {
		t.Fatalf("expected CONNACK(ReasonSuccess) with server-final, got %+v", connack)
	}

	// Post-connect re-auth with done=true, resp=nil -> must emit AUTH(ReasonSuccess)
	sendPkt(t, authConn, &protocol.AuthPacket{
		ReasonCode: protocol.ReasonReAuthenticate,
		Properties: &protocol.Properties{AuthenticationMethod: "SCRAM-TEST"},
	})
	reauthResp := recvPkt(t, authConn, protocol.V50).(*protocol.AuthPacket)
	if reauthResp.ReasonCode != protocol.ReasonSuccess {
		t.Fatalf("expected AUTH(ReasonSuccess) on post-connect re-auth, got 0x%02x", reauthResp.ReasonCode)
	}

	// Method mismatch per MQTT 5.0 §4.12 -> DISCONNECT(ReasonProtocolError)
	sendPkt(t, authConn, &protocol.AuthPacket{
		ReasonCode: protocol.ReasonReAuthenticate,
		Properties: &protocol.Properties{AuthenticationMethod: "WRONG-METHOD"},
	})
	mismatchDisc := recvPkt(t, authConn, protocol.V50).(*protocol.DisconnectPacket)
	if mismatchDisc.ReasonCode != protocol.ReasonProtocolError {
		t.Fatalf("expected DISCONNECT(ReasonProtocolError) on AuthMethod mismatch, got 0x%02x", mismatchDisc.ReasonCode)
	}

	// 4. Guardrails (MaxSubscriptions=2, MaxTopicLevels=3) + V3 fast-path in-place mutation + QoS 2 ErrUnauthorized
	v3Sub, err := net.Dial("tcp", dAddr)
	if err != nil {
		t.Fatalf("dial v3Sub: %v", err)
	}
	defer v3Sub.Close()
	sendPkt(t, v3Sub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V311,
		CleanSession:  true,
		ClientID:      "v3-guard-sub",
		WillFlag:      true,
		WillTopic:     "lwt/stop",
		WillMessage:   []byte("must-not-fire-on-stop"),
	})
	_ = recvPkt(t, v3Sub, protocol.V311)
	sendPkt(t, v3Sub, &protocol.SubscribePacket{
		ProtocolLevel: protocol.V311,
		PacketID:      1,
		Topics: []protocol.TopicSub{
			{Topic: "fast/mutate", QoS: 0},
			{Topic: "lwt/stop", QoS: 0},
			{Topic: "exceed/max/subs", QoS: 0}, // 3rd sub > MaxSubscriptions=2
			{Topic: "a/b/c/d", QoS: 0},         // 4 levels > MaxTopicLevels=3
		},
	})
	suback := recvPkt(t, v3Sub, protocol.V311).(*protocol.SubackPacket)
	if len(suback.ReturnCodes) != 4 || suback.ReturnCodes[0] != 0 || suback.ReturnCodes[1] != 0 ||
		suback.ReturnCodes[2] != 0x80 || suback.ReturnCodes[3] != 0x80 {
		t.Fatalf("unexpected SUBACK guardrails: %+v", suback.ReturnCodes)
	}

	v3Pub, err := net.Dial("tcp", dAddr)
	if err != nil {
		t.Fatalf("dial v3Pub: %v", err)
	}
	defer v3Pub.Close()
	sendPkt(t, v3Pub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V311,
		CleanSession:  true,
		ClientID:      "v3-fast-pub",
	})
	_ = recvPkt(t, v3Pub, protocol.V311)
	sendPkt(t, v3Pub, &protocol.PublishPacket{
		ProtocolLevel: protocol.V311,
		Topic:         "fast/mutate",
		Payload:       []byte("hello"),
		QoS:           protocol.QoS0,
	})
	mutRecv := recvPkt(t, v3Sub, protocol.V311).(*protocol.PublishPacket)
	if string(mutRecv.Payload) != "Xello" {
		t.Fatalf("expected V3 fast-path in-place mutated payload 'Xello', got %q", mutRecv.Payload)
	}

	// QoS 2 pipelineRouter ErrUnauthorized -> PUBREC(ReasonNotAuthorized)
	v5Pub, err := net.Dial("tcp", dAddr)
	if err != nil {
		t.Fatalf("dial v5Pub: %v", err)
	}
	defer v5Pub.Close()
	sendPkt(t, v5Pub, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "v5-qos2-deny",
	})
	_ = recvPkt(t, v5Pub, protocol.V50)
	sendPkt(t, v5Pub, &protocol.PublishPacket{
		ProtocolLevel: protocol.V50,
		Topic:         "deny/qos2",
		Payload:       []byte("secret"),
		QoS:           protocol.QoS2,
		PacketID:      9,
	})
	pubrec := recvPkt(t, v5Pub, protocol.V50).(*protocol.PubrecPacket)
	if pubrec.PacketID != 9 || pubrec.ReasonCode != protocol.ReasonNotAuthorized {
		t.Fatalf("expected PUBREC(ReasonNotAuthorized), got %+v", pubrec)
	}

	// MaxConnections=4: 3 active right now (v3Sub, v3Pub, v5Pub), 4th succeeds, 5th is rejected
	c4, err := net.Dial("tcp", dAddr)
	if err != nil {
		t.Fatalf("dial c4: %v", err)
	}
	defer c4.Close()
	sendPkt(t, c4, &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V50,
		CleanStart:    true,
		ClientID:      "maxconn-4",
	})
	_ = recvPkt(t, c4, protocol.V50)

	c5, err := net.Dial("tcp", dAddr)
	if err == nil {
		_ = c5.SetReadDeadline(time.Now().Add(time.Second))
		sendPkt(t, c5, &protocol.ConnectPacket{
			ProtocolName:  "MQTT",
			ProtocolLevel: protocol.V50,
			CleanStart:    true,
			ClientID:      "maxconn-5",
		})
		tmp := make([]byte, 64)
		if n, rErr := c5.Read(tmp); rErr == nil && n > 0 {
			t.Fatalf("expected 5th connection exceeding MaxConnections=4 to be closed")
		}
		_ = c5.Close()
	}

	// 5. Server.Stop sends V5 DISCONNECT(ReasonServerShuttingDown) and suppresses LWT
	var stopWG sync.WaitGroup
	stopWG.Add(1)
	go func() {
		defer stopWG.Done()
		_ = srv.Stop(context.Background())
	}()

	shutDisc := recvPkt(t, v5Pub, protocol.V50).(*protocol.DisconnectPacket)
	if shutDisc.ReasonCode != protocol.ReasonServerShuttingDown {
		t.Fatalf("expected DISCONNECT(ReasonServerShuttingDown), got 0x%02x", shutDisc.ReasonCode)
	}

	// v3Sub should NOT receive its own LWT (or anything other than EOF) on Stop
	_ = v3Sub.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	var payloadCheck [64]byte
	if n, err := v3Sub.Read(payloadCheck[:]); err == nil && bytes.Contains(payloadCheck[:n], []byte("must-not-fire-on-stop")) {
		t.Fatalf("abnormal LWT fired during Server.Stop!")
	}
	stopWG.Wait()

	// Check /readyz helper returns false after Stop
	if srv.isReady() {
		t.Fatalf("expected isReady() == false after Server.Stop")
	}
	_ = json.NewEncoder(io.Discard)
}
