package core_test

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/core"
	"github.com/kannon007/AirMQ/pkg/protocol"
)

func allocFreeTCPAddr(t *testing.T) (gnetAddr, dialAddr string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to allocate free TCP port: %v", err)
	}
	dialAddr = ln.Addr().String()
	_ = ln.Close()
	return "tcp://" + dialAddr, dialAddr
}

func startBrokerAndWait(t *testing.T, b *core.Broker, dialAddr string) {
	t.Helper()
	errCh := make(chan error, 1)
	go func() {
		errCh <- b.Start()
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-errCh:
			t.Fatalf("broker exited unexpectedly during startup: %v", err)
		default:
		}
		conn, err := net.DialTimeout("tcp", dialAddr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = b.Stop(ctx)
	t.Fatalf("timed out waiting for broker on %s to listen", dialAddr)
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
	}
}

func sendPacket(t *testing.T, conn net.Conn, pkt protocol.Packet) {
	t.Helper()
	data, err := pkt.Encode()
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(data); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
}

func sendConnect(t *testing.T, conn net.Conn, clientID string, protoLevel byte) {
	t.Helper()
	pkt := &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protoLevel,
		CleanSession:  true,
		CleanStart:    true,
		ClientID:      clientID,
	}
	sendPacket(t, conn, pkt)
}

func readPacketFromConn(t *testing.T, conn net.Conn, protoLevel byte) protocol.Packet {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))

	var fixed [1]byte
	if _, err := io.ReadFull(conn, fixed[:]); err != nil {
		t.Fatalf("failed to read fixed header byte: %v", err)
	}

	var remBytes [4]byte
	var remLen int
	mult := 1
	remCount := 0
	for {
		if remCount >= len(remBytes) {
			t.Fatalf("malformed MQTT remaining length")
		}
		if _, err := io.ReadFull(conn, remBytes[remCount:remCount+1]); err != nil {
			t.Fatalf("failed to read remaining length byte: %v", err)
		}
		digit := remBytes[remCount]
		remCount++
		remLen += int(digit&0x7F) * mult
		mult *= 128
		if digit&0x80 == 0 {
			break
		}
	}

	frame := make([]byte, 1+remCount+remLen)
	frame[0] = fixed[0]
	copy(frame[1:1+remCount], remBytes[:remCount])
	if remLen > 0 {
		if _, err := io.ReadFull(conn, frame[1+remCount:]); err != nil {
			t.Fatalf("failed to read packet body (%d bytes): %v", remLen, err)
		}
	}

	pkt, _, err := protocol.DecodePacket(frame, protoLevel)
	if err != nil {
		t.Fatalf("failed to decode packet: %v", err)
	}
	return pkt
}

func readConnack(t *testing.T, conn net.Conn, protoLevel ...byte) *protocol.ConnackPacket {
	t.Helper()
	lvl := protocol.V311
	if len(protoLevel) > 0 {
		lvl = protoLevel[0]
	}
	pkt := readPacketFromConn(t, conn, lvl)
	ack, ok := pkt.(*protocol.ConnackPacket)
	if !ok {
		t.Fatalf("expected ConnackPacket, got %T", pkt)
	}
	return ack
}

func readSuback(t *testing.T, conn net.Conn, protoLevel byte) *protocol.SubackPacket {
	t.Helper()
	pkt := readPacketFromConn(t, conn, protoLevel)
	suback, ok := pkt.(*protocol.SubackPacket)
	if !ok {
		t.Fatalf("expected SubackPacket, got %T", pkt)
	}
	return suback
}

func readPuback(t *testing.T, conn net.Conn, protoLevel byte) *protocol.PubackPacket {
	t.Helper()
	pkt := readPacketFromConn(t, conn, protoLevel)
	puback, ok := pkt.(*protocol.PubackPacket)
	if !ok {
		t.Fatalf("expected PubackPacket, got %T", pkt)
	}
	return puback
}

func readPublish(t *testing.T, conn net.Conn, protoLevel byte) *protocol.PublishPacket {
	t.Helper()
	pkt := readPacketFromConn(t, conn, protoLevel)
	pub, ok := pkt.(*protocol.PublishPacket)
	if !ok {
		t.Fatalf("expected PublishPacket, got %T", pkt)
	}
	return pub
}

func assertNoData(t *testing.T, conn net.Conn, d time.Duration) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(d))
	buf := make([]byte, 256)
	n, err := conn.Read(buf)
	if n > 0 {
		t.Fatalf("Expected no data, but received %d bytes: %x", n, buf[:n])
	}
	if err == nil {
		t.Fatalf("Expected timeout error, got nil")
	}
}
