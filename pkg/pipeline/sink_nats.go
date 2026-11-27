package pipeline

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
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

type natsWireOptions struct {
	tlsEnabled       bool
	tlsSkipVerify    bool
	tlsServerName    string
	token            string
	user             string
	pass             string
	stream           string
	requireJetStream bool
}

type natsServerInfo struct {
	ServerID     string `json:"server_id"`
	TLSRequired  bool   `json:"tls_required"`
	AuthRequired bool   `json:"auth_required"`
	Headers      bool   `json:"headers"`
	MaxPayload   int64  `json:"max_payload"`
	JetStream    bool   `json:"jetstream"`
}

// NATSSink delivers records to a NATS / JetStream server using pure-Go NATS wire protocol.
// Messages are published to NATS subjects via PUB/HPUB; when JetStream is enabled on the
// target server, any stream configured to capture those subjects persists them automatically.
type NATSSink struct {
	mu             sync.RWMutex
	servers        []string
	defaultSubject string
	stream         string
	opts           natsWireOptions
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
		if rawStream, exists := config["stream"]; exists {
			if stream, ok := rawStream.(string); ok {
				n.stream = stream
			}
		}
		n.opts = parseNATSOptions(config, n.stream)
	} else {
		n.opts.stream = n.stream
	}

	if !n.customWriter {
		if n.writer != nil {
			_ = n.writer.Close()
		}
		n.writer = newNATSWireWriterWithOptions(n.servers, n.defaultSubject, n.opts)
	}

	log.Printf("[NATSSink] Initialized for servers=%v, defaultSubject=%s, stream=%s, tls=%v",
		n.servers, n.defaultSubject, n.stream, n.opts.tlsEnabled)
	return nil
}

// Stream returns the configured JetStream stream name (for subject-capture metadata/diagnostics).
func (n *NATSSink) Stream() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.stream
}

func parseNATSOptions(cfg map[string]any, stream string) natsWireOptions {
	opts := natsWireOptions{
		stream:           stream,
		tlsEnabled:       extractBool(cfg, "tls"),
		tlsSkipVerify:    extractBool(cfg, "tls_insecure_skip_verify") || extractBool(cfg, "insecure_skip_verify"),
		requireJetStream: extractBool(cfg, "jetstream") || extractBool(cfg, "require_jetstream"),
	}
	if sn, ok := cfg["tls_server_name"].(string); ok {
		opts.tlsServerName = sn
	}
	if tok, ok := cfg["token"].(string); ok {
		opts.token = tok
	}
	if u, ok := cfg["user"].(string); ok && u != "" {
		opts.user = u
	} else if u, ok := cfg["username"].(string); ok && u != "" {
		opts.user = u
	}
	if p, ok := cfg["pass"].(string); ok && p != "" {
		opts.pass = p
	} else if p, ok := cfg["password"].(string); ok && p != "" {
		opts.pass = p
	}
	return opts
}

func extractBool(cfg map[string]any, key string) bool {
	if cfg == nil {
		return false
	}
	raw, ok := cfg[key]
	if !ok || raw == nil {
		return false
	}
	switch v := raw.(type) {
	case bool:
		return v
	case string:
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		return err == nil && b
	default:
		return false
	}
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
	opts := n.opts
	n.mu.RUnlock()

	if len(servers) == 0 {
		return fmt.Errorf("no nats servers configured")
	}

	var lastErr error
	for _, srv := range servers {
		addr := cleanServerAddr(srv, "4222")
		if err := probeNATSServer(ctx, addr, opts); err == nil {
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
			n.writer = newNATSWireWriterWithOptions(n.servers, n.defaultSubject, n.opts)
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

func buildNATSTLSConfig(addr string, opts natsWireOptions) *tls.Config {
	serverName := opts.tlsServerName
	if serverName == "" {
		host, _, err := net.SplitHostPort(addr)
		if err == nil {
			serverName = host
		}
	}
	return &tls.Config{
		InsecureSkipVerify: opts.tlsSkipVerify,
		ServerName:         serverName,
		MinVersion:         tls.VersionTLS12,
	}
}

func dialAndHandshakeNATS(ctx context.Context, addr string, opts natsWireOptions) (net.Conn, *bufio.Reader, *bufio.Writer, error) {
	d := net.Dialer{Timeout: 3 * time.Second}
	if opts.tlsEnabled {
		tlsCfg := buildNATSTLSConfig(addr, opts)
		tlsDialer := tls.Dialer{NetDialer: &d, Config: tlsCfg}
		tlsConn, err := tlsDialer.DialContext(ctx, "tcp", addr)
		if err == nil {
			setConnDeadline(tlsConn, ctx, 3*time.Second)
			br := bufio.NewReaderSize(tlsConn, 32*1024)
			bw := bufio.NewWriterSize(tlsConn, 64*1024)
			if _, _, _, hsErr := performNATSHandshake(tlsConn, br, bw, true, addr, opts); hsErr != nil {
				_ = tlsConn.Close()
				return nil, nil, nil, hsErr
			}
			return tlsConn, br, bw, nil
		}
		// If server sent plaintext INFO first (standard NATS STARTTLS), fall back to TCP + INFO -> tls.Client upgrade.
		var rhe tls.RecordHeaderError
		if !errors.As(err, &rhe) || (!bytes.HasPrefix(rhe.RecordHeader[:], []byte("INFO ")) && !bytes.HasPrefix(rhe.RecordHeader[:], []byte("INFO{"))) {
			return nil, nil, nil, err
		}
	}

	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, nil, nil, err
	}
	setConnDeadline(conn, ctx, 3*time.Second)
	br := bufio.NewReaderSize(conn, 32*1024)
	bw := bufio.NewWriterSize(conn, 64*1024)
	finalConn, br, bw, err := performNATSHandshake(conn, br, bw, false, addr, opts)
	if err != nil {
		_ = finalConn.Close()
		return nil, nil, nil, err
	}
	return finalConn, br, bw, nil
}

// probeNATSServer establishes a TCP/TLS connection and verifies a real NATS INFO + CONNECT + PING/PONG handshake.
func probeNATSServer(ctx context.Context, addr string, opts natsWireOptions) error {
	conn, _, _, err := dialAndHandshakeNATS(ctx, addr, opts)
	if err != nil {
		return fmt.Errorf("nats handshake failed on %s: %w", addr, err)
	}
	_ = conn.Close()
	return nil
}

func performNATSHandshake(conn net.Conn, reader *bufio.Reader, writer *bufio.Writer, alreadyTLS bool, addr string, opts natsWireOptions) (net.Conn, *bufio.Reader, *bufio.Writer, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return conn, reader, writer, fmt.Errorf("failed to read INFO: %w", err)
	}
	if !strings.HasPrefix(line, "INFO ") && !strings.HasPrefix(line, "INFO{") {
		return conn, reader, writer, fmt.Errorf("unexpected NATS greeting: %q", strings.TrimSpace(line))
	}

	infoPayload := strings.TrimSpace(strings.TrimPrefix(line, "INFO"))
	var info natsServerInfo
	if err := json.Unmarshal([]byte(infoPayload), &info); err != nil {
		return conn, reader, writer, fmt.Errorf("invalid NATS INFO JSON: %w", err)
	}

	if opts.requireJetStream && !info.JetStream {
		return conn, reader, writer, fmt.Errorf("nats server %s does not have JetStream enabled (stream=%q)", addr, opts.stream)
	}

	if (info.TLSRequired || opts.tlsEnabled) && !alreadyTLS {
		tlsConn := tls.Client(conn, buildNATSTLSConfig(addr, opts))
		if err := tlsConn.Handshake(); err != nil {
			return conn, reader, writer, fmt.Errorf("nats TLS upgrade failed: %w", err)
		}
		conn = tlsConn
		reader = bufio.NewReaderSize(conn, 32*1024)
		writer = bufio.NewWriterSize(conn, 64*1024)
	}

	connectPayload := struct {
		Verbose  bool   `json:"verbose"`
		Pedantic bool   `json:"pedantic"`
		Lang     string `json:"lang"`
		Version  string `json:"version"`
		Token    string `json:"auth_token,omitempty"`
		User     string `json:"user,omitempty"`
		Pass     string `json:"pass,omitempty"`
	}{
		Verbose:  false,
		Pedantic: false,
		Lang:     "go",
		Version:  "1.0.0",
		Token:    opts.token,
		User:     opts.user,
		Pass:     opts.pass,
	}
	connectJSON, err := json.Marshal(connectPayload)
	if err != nil {
		return conn, reader, writer, fmt.Errorf("failed to marshal CONNECT: %w", err)
	}

	if _, err := writer.WriteString("CONNECT "); err != nil {
		return conn, reader, writer, fmt.Errorf("failed to write CONNECT: %w", err)
	}
	if _, err := writer.Write(connectJSON); err != nil {
		return conn, reader, writer, fmt.Errorf("failed to write CONNECT payload: %w", err)
	}
	if _, err := writer.WriteString("\r\nPING\r\n"); err != nil {
		return conn, reader, writer, fmt.Errorf("failed to write PING: %w", err)
	}
	if err := writer.Flush(); err != nil {
		return conn, reader, writer, fmt.Errorf("failed to flush CONNECT/PING: %w", err)
	}

	if err := waitForNATSPong(reader, writer); err != nil {
		return conn, reader, writer, err
	}
	return conn, reader, writer, nil
}

func waitForNATSPong(reader *bufio.Reader, writer *bufio.Writer) error {
	for i := 0; i < 64; i++ {
		resp, err := reader.ReadString('\n')
		if err != nil {
			return fmt.Errorf("failed to read PONG: %w", err)
		}
		trimmed := strings.TrimSpace(resp)
		if trimmed == "PONG" {
			return nil
		}
		if trimmed == "+OK" {
			continue
		}
		if trimmed == "PING" {
			if _, err := writer.WriteString("PONG\r\n"); err != nil {
				return fmt.Errorf("failed to write PONG for server PING: %w", err)
			}
			if err := writer.Flush(); err != nil {
				return fmt.Errorf("failed to flush PONG for server PING: %w", err)
			}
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

// natsWireWriter is a persistent pure-Go NATS TCP/TLS wire-protocol client.
type natsWireWriter struct {
	mu             sync.Mutex
	servers        []string
	defaultSubject string
	opts           natsWireOptions
	conn           net.Conn
	br             *bufio.Reader
	bw             *bufio.Writer
	nextIdx        int
	hdrBuf         bytes.Buffer
}

func newNATSWireWriter(servers []string, defaultSubject string) *natsWireWriter {
	return newNATSWireWriterWithOptions(servers, defaultSubject, natsWireOptions{})
}

func newNATSWireWriterWithOptions(servers []string, defaultSubject string, opts natsWireOptions) *natsWireWriter {
	cp := make([]string, len(servers))
	copy(cp, servers)
	if defaultSubject == "" {
		defaultSubject = "mqtt_telemetry"
	}
	return &natsWireWriter{
		servers:        cp,
		defaultSubject: defaultSubject,
		opts:           opts,
	}
}

func (w *natsWireWriter) dialAndHandshakeLocked(ctx context.Context) error {
	if len(w.servers) == 0 {
		return errors.New("nats writer: no servers configured")
	}

	var lastErr error
	n := len(w.servers)

	for i := 0; i < n; i++ {
		idx := (w.nextIdx + i) % n
		addr := cleanServerAddr(w.servers[idx], "4222")
		conn, br, bw, err := dialAndHandshakeNATS(ctx, addr, w.opts)
		if err != nil {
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

func validateNATSBatch(records []*Record, defaultSubject string) error {
	for _, rec := range records {
		subj := rec.Target
		if subj == "" {
			subj = defaultSubject
		}
		if strings.ContainsAny(subj, "\r\n\t\x00") {
			return fmt.Errorf("nats: invalid control characters in subject %q", subj)
		}
		subj = strings.ReplaceAll(subj, " ", "_")
		if subj == "" {
			return errors.New("nats: empty subject")
		}
		for k, v := range rec.Headers {
			if k == "_rule_id" {
				continue
			}
			if k == "" || strings.ContainsAny(k, "\r\n:\x00") {
				return fmt.Errorf("nats: invalid header key %q", k)
			}
			if strings.ContainsAny(v, "\r\n\x00") {
				return fmt.Errorf("nats: invalid header value for key %q", k)
			}
		}
	}
	return nil
}

func (w *natsWireWriter) WriteMessages(ctx context.Context, records []*Record) error {
	if len(records) == 0 {
		return nil
	}
	if err := validateNATSBatch(records, w.defaultSubject); err != nil {
		return err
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
	return waitForNATSPong(w.br, w.bw)
}

func (w *natsWireWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closeLocked()
	return nil
}
