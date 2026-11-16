package pipeline

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

func init() {
	RegisterSink("nats", func() Sink { return NewNATSSink() })
}

// NATSBatchWriter defines the interface for delivering batches to a NATS/JetStream server.
type NATSBatchWriter interface {
	WriteMessages(ctx context.Context, records []*Record) error
	Close() error
}

// NATSSink delivers records to a NATS JetStream server.
type NATSSink struct {
	mu             sync.RWMutex
	servers        []string
	defaultSubject string
	stream         string
	writer         NATSBatchWriter
	customWriter   bool
}

// NewNATSSink creates a new NATSSink with sensible defaults.
func NewNATSSink() *NATSSink {
	return &NATSSink{
		servers:        []string{"127.0.0.1:4222"},
		defaultSubject: "mqtt_telemetry",
		stream:         "MQTT_STREAM",
	}
}

func (n *NATSSink) Name() string {
	return "nats"
}

func (n *NATSSink) Init(ctx context.Context, config map[string]any) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if config != nil {
		if sList := extractStringList(config, "servers"); len(sList) > 0 {
			n.servers = sList
		} else if bList := extractStringList(config, "brokers"); len(bList) > 0 {
			n.servers = bList
		}
		if subject, ok := config["subject"].(string); ok && subject != "" {
			n.defaultSubject = subject
		} else if topic, ok := config["topic"].(string); ok && topic != "" {
			n.defaultSubject = topic
		}
		if stream, ok := config["stream"].(string); ok && stream != "" {
			n.stream = stream
		}
	}

	if !n.customWriter {
		if n.writer != nil {
			_ = n.writer.Close()
		}
		n.writer = newNATSWireWriter(n.servers, n.defaultSubject)
	}

	log.Printf("[NATSSink] Initialized for servers=%v, defaultSubject=%s, stream=%s", n.servers, n.defaultSubject, n.stream)
	return nil
}

// SetWriter allows injecting a custom or mock NATS writer for testing.
func (n *NATSSink) SetWriter(w NATSBatchWriter) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.writer != nil && !n.customWriter {
		_ = n.writer.Close()
	}
	n.writer = w
	n.customWriter = true
}

func (n *NATSSink) SendBatch(ctx context.Context, records []*Record) ([]*Record, error) {
	n.mu.RLock()
	w := n.writer
	n.mu.RUnlock()

	if w == nil {
		return records, fmt.Errorf("nats sink: writer not initialized")
	}

	if err := w.WriteMessages(ctx, records); err != nil {
		return records, err
	}

	return nil, nil
}

func (n *NATSSink) HealthCheck(ctx context.Context) error {
	return n.Ping(ctx)
}

// Ping performs a real NATS protocol handshake probe (INFO + CONNECT + PING/PONG).
func (n *NATSSink) Ping(ctx context.Context) error {
	n.mu.RLock()
	servers := make([]string, len(n.servers))
	copy(servers, n.servers)
	n.mu.RUnlock()

	if len(servers) == 0 {
		return fmt.Errorf("no nats servers configured")
	}

	var lastErr error
	for _, srv := range servers {
		addr := cleanServerAddr(srv, "4222")
		if err := probeNATSServer(ctx, addr); err == nil {
			return nil
		} else {
			lastErr = err
		}
	}

	return fmt.Errorf("all nats servers unreachable: %w", lastErr)
}

// GetServers returns configured NATS server endpoints.
func (n *NATSSink) GetServers() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	res := make([]string, len(n.servers))
	copy(res, n.servers)
	return res
}

// UpdateServers hot-reloads NATS server endpoints.
func (n *NATSSink) UpdateServers(servers []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(servers) > 0 {
		n.servers = append([]string(nil), servers...)
		if !n.customWriter {
			if n.writer != nil {
				_ = n.writer.Close()
			}
			n.writer = newNATSWireWriter(n.servers, n.defaultSubject)
		}
	}
}

func (n *NATSSink) Close() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.writer != nil {
		err := n.writer.Close()
		if !n.customWriter {
			n.writer = nil
		}
		return err
	}
	return nil
}

// probeNATSServer establishes a TCP connection and verifies a real NATS INFO + CONNECT + PING/PONG handshake.
func probeNATSServer(ctx context.Context, addr string) error {
	d := net.Dialer{Timeout: 3 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	setConnDeadline(conn, ctx, 3*time.Second)
	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	if err := performNATSHandshake(reader, writer); err != nil {
		return fmt.Errorf("nats handshake failed on %s: %w", addr, err)
	}
	return nil
}

func performNATSHandshake(reader *bufio.Reader, writer *bufio.Writer) error {
	line, err := reader.ReadString('\n')
	if err != nil {
		return fmt.Errorf("failed to read INFO: %w", err)
	}
	if !strings.HasPrefix(line, "INFO ") && !strings.HasPrefix(line, "INFO{") {
		return fmt.Errorf("unexpected NATS greeting: %q", strings.TrimSpace(line))
	}

	if _, err := writer.WriteString("CONNECT {\"verbose\":false,\"pedantic\":false,\"lang\":\"go\",\"version\":\"1.0.0\"}\r\nPING\r\n"); err != nil {
		return fmt.Errorf("failed to write CONNECT/PING: %w", err)
	}
	if err := writer.Flush(); err != nil {
		return fmt.Errorf("failed to flush CONNECT/PING: %w", err)
	}

	return waitForNATSPong(reader)
}

func waitForNATSPong(reader *bufio.Reader) error {
	for i := 0; i < 8; i++ {
		resp, err := reader.ReadString('\n')
		if err != nil {
			return fmt.Errorf("failed to read PONG: %w", err)
		}
		trimmed := strings.TrimSpace(resp)
		if trimmed == "PONG" {
			return nil
		}
		if trimmed == "+OK" || trimmed == "PING" {
			continue
		}
		if strings.HasPrefix(trimmed, "-ERR") {
			return fmt.Errorf("nats server error: %s", trimmed)
		}
		return fmt.Errorf("unexpected nats response: %q", trimmed)
	}
	return errors.New("nats server did not reply with PONG")
}

func cleanServerAddr(srv string, defaultPort string) string {
	srv = strings.TrimSpace(srv)
	srv = strings.TrimPrefix(srv, "nats://")
	srv = strings.TrimPrefix(srv, "tcp://")
	if !strings.Contains(srv, ":") {
		return srv + ":" + defaultPort
	}
	return srv
}

func setConnDeadline(conn net.Conn, ctx context.Context, fallback time.Duration) {
	if ctx != nil {
		if dl, ok := ctx.Deadline(); ok {
			_ = conn.SetDeadline(dl)
			return
		}
	}
	_ = conn.SetDeadline(time.Now().Add(fallback))
}

func extractStringList(cfg map[string]any, key string) []string {
	if cfg == nil {
		return nil
	}
	raw, ok := cfg[key]
	if !ok || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case []string:
		res := make([]string, 0, len(v))
		for _, item := range v {
			if item != "" {
				res = append(res, item)
			}
		}
		return res
	case []any:
		res := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && s != "" {
				res = append(res, s)
			}
		}
		return res
	case string:
		if v == "" {
			return nil
		}
		parts := strings.Split(v, ",")
		res := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p != "" {
				res = append(res, p)
			}
		}
		return res
	}
	return nil
}

// natsWireWriter is a persistent pure-Go NATS TCP wire-protocol client.
type natsWireWriter struct {
	mu             sync.Mutex
	servers        []string
	defaultSubject string
	conn           net.Conn
	br             *bufio.Reader
	bw             *bufio.Writer
	nextIdx        int
	hdrBuf         bytes.Buffer
}

func newNATSWireWriter(servers []string, defaultSubject string) *natsWireWriter {
	cp := make([]string, len(servers))
	copy(cp, servers)
	if defaultSubject == "" {
		defaultSubject = "mqtt_telemetry"
	}
	return &natsWireWriter{
		servers:        cp,
		defaultSubject: defaultSubject,
	}
}

func (w *natsWireWriter) dialAndHandshakeLocked(ctx context.Context) error {
	if len(w.servers) == 0 {
		return errors.New("nats writer: no servers configured")
	}

	var lastErr error
	n := len(w.servers)
	d := net.Dialer{Timeout: 3 * time.Second}

	for i := 0; i < n; i++ {
		idx := (w.nextIdx + i) % n
		addr := cleanServerAddr(w.servers[idx], "4222")
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			lastErr = err
			continue
		}

		setConnDeadline(conn, ctx, 3*time.Second)
		br := bufio.NewReaderSize(conn, 32*1024)
		bw := bufio.NewWriterSize(conn, 64*1024)

		if err := performNATSHandshake(br, bw); err != nil {
			_ = conn.Close()
			lastErr = err
			continue
		}

		_ = conn.SetDeadline(time.Time{})
		w.conn = conn
		w.br = br
		w.bw = bw
		w.nextIdx = (idx + 1) % n
		return nil
	}

	return fmt.Errorf("nats writer: all servers unreachable: %w", lastErr)
}

func (w *natsWireWriter) closeLocked() {
	if w.conn != nil {
		_ = w.conn.Close()
		w.conn = nil
		w.br = nil
		w.bw = nil
	}
}

func (w *natsWireWriter) WriteMessages(ctx context.Context, records []*Record) error {
	if len(records) == 0 {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if w.conn == nil {
			if err := w.dialAndHandshakeLocked(ctx); err != nil {
				return err
			}
		}

		setConnDeadline(w.conn, ctx, 5*time.Second)
		if err := w.sendBatchLocked(records); err != nil {
			lastErr = err
			w.closeLocked()
			if strings.Contains(err.Error(), "nats server error:") {
				return err
			}
			continue
		}
		_ = w.conn.SetDeadline(time.Time{})
		return nil
	}
	return lastErr
}

func (w *natsWireWriter) sendBatchLocked(records []*Record) error {
	for _, rec := range records {
		subj := rec.Target
		if subj == "" {
			subj = w.defaultSubject
		}
		subj = strings.ReplaceAll(subj, " ", "_")

		if len(rec.Headers) > 0 {
			w.hdrBuf.Reset()
			w.hdrBuf.WriteString("NATS/1.0\r\n")
			hasHdr := false
			for k, v := range rec.Headers {
				if k == "_rule_id" {
					continue
				}
				w.hdrBuf.WriteString(k)
				w.hdrBuf.WriteByte(':')
				w.hdrBuf.WriteString(v)
				w.hdrBuf.WriteString("\r\n")
				hasHdr = true
			}
			if hasHdr {
				w.hdrBuf.WriteString("\r\n")
				hdrBytes := w.hdrBuf.Bytes()
				totalLen := len(hdrBytes) + len(rec.Value)

				w.bw.WriteString("HPUB ")
				w.bw.WriteString(subj)
				w.bw.WriteByte(' ')
				w.bw.WriteString(strconv.Itoa(len(hdrBytes)))
				w.bw.WriteByte(' ')
				w.bw.WriteString(strconv.Itoa(totalLen))
				w.bw.WriteString("\r\n")
				_, _ = w.bw.Write(hdrBytes)
				_, _ = w.bw.Write(rec.Value)
				w.bw.WriteString("\r\n")
				continue
			}
		}

		w.bw.WriteString("PUB ")
		w.bw.WriteString(subj)
		w.bw.WriteByte(' ')
		w.bw.WriteString(strconv.Itoa(len(rec.Value)))
		w.bw.WriteString("\r\n")
		_, _ = w.bw.Write(rec.Value)
		w.bw.WriteString("\r\n")
	}

	w.bw.WriteString("PING\r\n")
	if err := w.bw.Flush(); err != nil {
		return err
	}
	return waitForNATSPong(w.br)
}

func (w *natsWireWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closeLocked()
	return nil
}
