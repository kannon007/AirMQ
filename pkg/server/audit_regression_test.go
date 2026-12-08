package server

import (
	"context"
	"crypto/tls"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/trie"
	"github.com/quic-go/quic-go"
)

// TestMatchScopedSubscribersPreservesDualShareGroups verifies that cluster-scoped
// subscriber matching keys by (ClientID, ShareGroup) rather than ClientID alone.
func TestMatchScopedSubscribersPreservesDualShareGroups(t *testing.T) {
	srv := NewServer(Config{}, nil, nil, nil)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()

	cid := "dual-sub-client"
	srv.conns.Store(cid, &clientEntry{ctx: NewConnContext()})

	// Regular subscription + two distinct $share groups for the same client.
	srv.subscribeLocalRouter("sensors/+/temp", cid, 1, trie.SubOption{})
	srv.subscribeLocalRouter("$share/groupA/sensors/+/temp", cid, 1, trie.SubOption{})
	srv.subscribeLocalRouter("$share/groupB/sensors/+/temp", cid, 1, trie.SubOption{})

	allowed := map[string]bool{"groupA": true, "groupB": true}
	matched := srv.matchScopedSubscribers("sensors/1/temp", "pub-1", true, allowed)
	if len(matched) != 3 {
		t.Fatalf("expected 3 deliveries (regular + groupA + groupB), got %d: %+v", len(matched), matched)
	}

	seen := make(map[string]bool, 3)
	for _, sub := range matched {
		seen[sub.ShareGroup] = true
	}
	if !seen[""] || !seen["groupA"] || !seen["groupB"] {
		t.Fatalf("expected regular, groupA, and groupB in matches, got %+v", seen)
	}
}

// TestGetClientDetailOfflineNoCleanSessionRace checks that concurrent GetClientDetail
// and SessionManager.AcquireSession do not trigger a data race on CleanSession.
func TestGetClientDetailOfflineNoCleanSessionRace(t *testing.T) {
	srv := NewServer(Config{}, nil, nil, nil)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()

	cid := "race-offline-client"
	_, _ = srv.sessionMgr.AcquireSession(cid, false, true, 60)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_, _ = srv.GetClientDetail(cid)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_, _ = srv.sessionMgr.AcquireSession(cid, i%2 == 0, i%2 != 0, 60)
		}
	}()
	wg.Wait()
}

// TestTCPNonShortestVarintClosesConnection verifies that a TCP client sending a
// non-shortest variable-byte integer (0x80 0x00) is closed immediately instead of stalling.
func TestTCPNonShortestVarintClosesConnection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	srv := NewServer(Config{
		Addr:      "tcp://" + addr,
		Multicore: false,
	}, nil, nil, nil)
	go func() {
		_ = srv.Start()
	}()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()

	// Wait for listener readiness.
	var conn net.Conn
	for i := 0; i < 50; i++ {
		conn, err = net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("failed to connect to TCP broker: %v", err)
	}
	defer conn.Close()

	// PINGREQ (0xC0) with non-shortest remaining length 0 (0x80 0x00).
	if _, err := conn.Write([]byte{0xC0, 0x80, 0x00}); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 16)
	_, err = conn.Read(buf)
	if err == nil {
		t.Fatalf("expected server to close connection on non-shortest varint, but read succeeded")
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("server stalled instead of closing connection on non-shortest varint")
	}
}

// TestQUICSecondaryStreamNoGoroutineLeak verifies that opening and closing secondary
// QUIC data streams cleans up their asyncWriter goroutines without killing the session.
func TestQUICSecondaryStreamNoGoroutineLeak(t *testing.T) {
	quicAddr := "127.0.0.1:14598"
	srv := NewServer(Config{
		Addr:         "tcp://127.0.0.1:18898",
		Multicore:    false,
		TCPKeepAlive: 30 * time.Second,
	}, nil, nil, nil)

	ql, err := srv.StartQUIC(QUICConfig{Addr: quicAddr})
	if err != nil {
		t.Fatalf("StartQUIC failed: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = ql.Stop(ctx)
		_ = srv.Stop(ctx)
	}()

	time.Sleep(80 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	qConn, err := quic.DialAddr(ctx, quicAddr, &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{"mqtt", "hq-29"},
	}, &quic.Config{
		MaxIdleTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("quic.DialAddr failed: %v", err)
	}
	defer qConn.CloseWithError(0, "done")

	// Control stream: authenticate via CONNECT.
	ctrlStream, err := qConn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("OpenStreamSync ctrl failed: %v", err)
	}
	connectPkt := &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V311,
		CleanSession:  true,
		KeepAlive:     30,
		ClientID:      "quic-secondary-leak-test",
	}
	rawConn, _ := connectPkt.Encode()
	if _, err := ctrlStream.Write(rawConn); err != nil {
		t.Fatalf("write CONNECT failed: %v", err)
	}
	buf := make([]byte, 16)
	_ = ctrlStream.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := ctrlStream.Read(buf); err != nil {
		t.Fatalf("read CONNACK failed: %v", err)
	}

	// Let baseline goroutines settle.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	before := runtime.NumGoroutine()

	// Open and gracefully close 20 secondary streams (EOF on server side).
	pubPkt := &protocol.PublishPacket{Topic: "quic/sec", Payload: []byte("hi"), QoS: 0}
	rawPub, _ := pubPkt.Encode()
	for i := 0; i < 20; i++ {
		ds, err := qConn.OpenStreamSync(ctx)
		if err != nil {
			t.Fatalf("OpenStreamSync secondary %d failed: %v", i, err)
		}
		if _, err := ds.Write(rawPub); err != nil {
			t.Fatalf("write secondary %d failed: %v", i, err)
		}
		_ = ds.Close()
	}

	// Verify the control stream is still alive (PINGREQ -> PINGRESP).
	pingRaw, _ := (&protocol.PingreqPacket{}).Encode()
	if _, err := ctrlStream.Write(pingRaw); err != nil {
		t.Fatalf("control stream died after secondary stream EOF: %v", err)
	}
	_ = ctrlStream.SetReadDeadline(time.Now().Add(2 * time.Second))
	if n, err := ctrlStream.Read(buf); err != nil || n < 2 || buf[0] != protocol.PINGRESP<<4 {
		t.Fatalf("expected PINGRESP on control stream, got n=%d err=%v", n, err)
	}

	// Wait for secondary stream handlers & asyncWriters to exit.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before+4 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	after := runtime.NumGoroutine()
	if after > before+6 {
		t.Fatalf("secondary QUIC stream goroutine leak: before=%d after=%d (opened 20 streams)", before, after)
	}
}
