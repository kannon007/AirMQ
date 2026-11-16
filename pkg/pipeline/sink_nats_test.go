package pipeline

import (
	"bufio"
	"context"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type mockNATSMessage struct {
	Subject string
	Headers string
	Payload []byte
}

func startMockNATSServer(t *testing.T) (string, *[]mockNATSMessage, *sync.Mutex, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start mock NATS listener: %v", err)
	}

	var mu sync.Mutex
	var msgs []mockNATSMessage

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = c.Write([]byte("INFO {\"server_id\":\"mock-nats\",\"headers\":true}\r\n"))

				reader := bufio.NewReader(c)
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						return
					}
					trimmed := strings.TrimSpace(line)
					switch {
					case strings.HasPrefix(trimmed, "CONNECT "):
						// ok
					case trimmed == "PING":
						_, _ = c.Write([]byte("PONG\r\n"))
					case strings.HasPrefix(trimmed, "PUB "):
						parts := strings.Fields(trimmed)
						if len(parts) < 3 {
							_, _ = c.Write([]byte("-ERR 'Invalid PUB'\r\n"))
							return
						}
						subj := parts[1]
						sz, _ := strconv.Atoi(parts[len(parts)-1])
						buf := make([]byte, sz+2) // payload + \r\n
						if _, err := io.ReadFull(reader, buf); err != nil {
							return
						}
						mu.Lock()
						msgs = append(msgs, mockNATSMessage{
							Subject: subj,
							Payload: append([]byte(nil), buf[:sz]...),
						})
						mu.Unlock()
					case strings.HasPrefix(trimmed, "HPUB "):
						parts := strings.Fields(trimmed)
						if len(parts) < 4 {
							_, _ = c.Write([]byte("-ERR 'Invalid HPUB'\r\n"))
							return
						}
						subj := parts[1]
						hdrLen, _ := strconv.Atoi(parts[len(parts)-2])
						totalLen, _ := strconv.Atoi(parts[len(parts)-1])
						buf := make([]byte, totalLen+2)
						if _, err := io.ReadFull(reader, buf); err != nil {
							return
						}
						mu.Lock()
						msgs = append(msgs, mockNATSMessage{
							Subject: subj,
							Headers: string(buf[:hdrLen]),
							Payload: append([]byte(nil), buf[hdrLen:totalLen]...),
						})
						mu.Unlock()
					}
				}
			}(conn)
		}
	}()

	return listener.Addr().String(), &msgs, &mu, func() { _ = listener.Close() }
}

func TestNATSSink_RegistrationAndInit(t *testing.T) {
	sink, err := CreateSink("nats")
	if err != nil {
		t.Fatalf("expected nats sink to be registered, got error: %v", err)
	}
	defer sink.Close()

	if sink.Name() != "nats" {
		t.Errorf("expected sink name 'nats', got %s", sink.Name())
	}

	cfg := map[string]any{
		"servers": []string{"127.0.0.1:4222"},
		"subject": "iot.telemetry",
		"stream":  "IOT_STREAM",
	}

	if err := sink.Init(context.Background(), cfg); err != nil {
		t.Fatalf("failed to init nats sink: %v", err)
	}

	natsSink, ok := sink.(*NATSSink)
	if !ok {
		t.Fatalf("expected *NATSSink type")
	}

	servers := natsSink.GetServers()
	if len(servers) != 1 || servers[0] != "127.0.0.1:4222" {
		t.Errorf("unexpected servers: %v", servers)
	}
}

func TestNATSSink_MockProtocolPing(t *testing.T) {
	addr, _, _, stop := startMockNATSServer(t)
	defer stop()

	sink := NewNATSSink()
	defer sink.Close()
	_ = sink.Init(context.Background(), map[string]any{
		"servers": []string{addr},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := sink.Ping(ctx); err != nil {
		t.Errorf("expected Ping to succeed against mock NATS server, got: %v", err)
	}

	if err := sink.HealthCheck(ctx); err != nil {
		t.Errorf("expected HealthCheck to succeed, got: %v", err)
	}
}

func TestNATSSink_FakeTCPPortPingRejected(t *testing.T) {
	// Start a dummy TCP server that does not speak NATS INFO
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start dummy TCP listener: %v", err)
	}
	defer listener.Close()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\n\r\n"))
			_ = conn.Close()
		}
	}()

	sink := NewNATSSink()
	defer sink.Close()
	_ = sink.Init(context.Background(), map[string]any{
		"servers": []string{listener.Addr().String()},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := sink.Ping(ctx); err == nil {
		t.Fatalf("expected Ping to reject non-NATS TCP listener, got nil")
	}
}

func TestNATSSink_SendBatch_RealWire(t *testing.T) {
	addr, msgs, mu, stop := startMockNATSServer(t)
	defer stop()

	sink := NewNATSSink()
	defer sink.Close()
	_ = sink.Init(context.Background(), map[string]any{
		"servers": []string{addr},
		"subject": "default.subj",
	})

	rec1 := AcquireRecord()
	rec1.ID = 101
	rec1.Topic = "test/topic"
	rec1.Target = "test.target"
	rec1.Value = []byte("hello nats")

	rec2 := AcquireRecord()
	rec2.ID = 102
	rec2.Topic = "test/hdr"
	rec2.Target = "" // falls back to default.subj
	rec2.Headers["trace"] = "abc-123"
	rec2.Headers["_rule_id"] = "should_skip"
	rec2.Value = []byte("with headers")

	failed, err := sink.SendBatch(context.Background(), []*Record{rec1, rec2})
	if err != nil {
		t.Fatalf("expected SendBatch to succeed against mock NATS server, got: %v", err)
	}
	if len(failed) != 0 {
		t.Fatalf("expected 0 failed records, got %d", len(failed))
	}
	ReleaseRecord(rec1)
	ReleaseRecord(rec2)

	mu.Lock()
	defer mu.Unlock()
	if len(*msgs) != 2 {
		t.Fatalf("expected 2 published NATS messages, got %d", len(*msgs))
	}
	if (*msgs)[0].Subject != "test.target" || string((*msgs)[0].Payload) != "hello nats" {
		t.Errorf("unexpected first NATS msg: %+v", (*msgs)[0])
	}
	if (*msgs)[1].Subject != "default.subj" || string((*msgs)[1].Payload) != "with headers" || !strings.Contains((*msgs)[1].Headers, "trace:abc-123") || strings.Contains((*msgs)[1].Headers, "_rule_id") {
		t.Errorf("unexpected second NATS msg: %+v", (*msgs)[1])
	}
}

func TestNATSSink_SendBatch_UnreachableFails(t *testing.T) {
	// Bind and immediately close to get an unused local port
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := ln.Addr().String()
	_ = ln.Close()

	sink := NewNATSSink()
	defer sink.Close()
	_ = sink.Init(context.Background(), map[string]any{
		"servers": []string{closedAddr},
	})

	rec := AcquireRecord()
	rec.Value = []byte("unreachable")
	defer ReleaseRecord(rec)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	failed, err := sink.SendBatch(ctx, []*Record{rec})
	if err == nil {
		t.Fatalf("expected error when NATS server is unreachable")
	}
	if len(failed) != 1 {
		t.Fatalf("expected 1 failed record, got %d", len(failed))
	}
}
