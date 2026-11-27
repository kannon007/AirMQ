package pipeline

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	kafkaAPIProduce       int16 = 0
	kafkaAPIMetadata      int16 = 3
	kafkaAPISaslHandshake int16 = 17
	kafkaAPISaslAuth      int16 = 36
)

type brokerConn struct {
	mu   sync.Mutex
	conn net.Conn
}

type kafkaWireOptions struct {
	tlsEnabled    bool
	tlsSkipVerify bool
	tlsServerName string
	saslUser      string
	saslPass      string
	acks          int16
}

func defaultKafkaOptions() kafkaWireOptions {
	return kafkaWireOptions{
		acks: 1,
	}
}

func parseKafkaOptions(cfg map[string]any) kafkaWireOptions {
	opts := defaultKafkaOptions()
	if cfg == nil {
		return opts
	}
	opts.tlsEnabled = extractBool(cfg, "tls")
	opts.tlsSkipVerify = extractBool(cfg, "tls_insecure_skip_verify") || extractBool(cfg, "insecure_skip_verify")
	if sn, ok := cfg["tls_server_name"].(string); ok {
		opts.tlsServerName = sn
	}
	if u, ok := cfg["sasl_username"].(string); ok && u != "" {
		opts.saslUser = u
	} else if u, ok := cfg["username"].(string); ok && u != "" {
		opts.saslUser = u
	}
	if p, ok := cfg["sasl_password"].(string); ok && p != "" {
		opts.saslPass = p
	} else if p, ok := cfg["password"].(string); ok && p != "" {
		opts.saslPass = p
	}
	if rawAcks, exists := cfg["acks"]; exists && rawAcks != nil {
		switch v := rawAcks.(type) {
		case int:
			opts.acks = int16(v)
		case int16:
			opts.acks = v
		case int32:
			opts.acks = int16(v)
		case int64:
			opts.acks = int16(v)
		case float64:
			opts.acks = int16(v)
		case string:
			s := strings.ToLower(strings.TrimSpace(v))
			if s == "all" {
				opts.acks = -1
			} else if n, err := strconv.Atoi(s); err == nil {
				opts.acks = int16(n)
			}
		}
	}
	return opts
}

type kafkaBatchError struct {
	failed []*Record
	err    error
}

func (e *kafkaBatchError) Error() string {
	if e.err != nil {
		return e.err.Error()
	}
	return "kafka produce batch error"
}

func (e *kafkaBatchError) Unwrap() error {
	return e.err
}

type kafkaBrokerMeta struct {
	nodeID int32
	host   string
	port   int32
}

type kafkaPartitionMeta struct {
	errorCode int16
	id        int32
	leader    int32
}

type kafkaTopicMeta struct {
	errorCode  int16
	name       string
	partitions []kafkaPartitionMeta
}

// kafkaWireClient is a pure-Go (CGO_ENABLED=0) Kafka binary wire-protocol client
// implementing Metadata (ApiKey 3, v0), Produce (ApiKey 0, v2), and SASL/PLAIN (ApiKey 17/36).
type kafkaWireClient struct {
	brokers      []string
	defaultTopic string
	clientID     string
	opts         kafkaWireOptions
	corrSeq      atomic.Int32

	mu            sync.Mutex
	conns         map[string]*brokerConn
	brokerAddrs   map[int32]string
	topicMeta     map[string][]kafkaPartitionMeta
	metaFetchedAt map[string]time.Time
}

func newKafkaWireClient(brokers []string, defaultTopic, clientID string) *kafkaWireClient {
	return newKafkaWireClientWithOptions(brokers, defaultTopic, clientID, defaultKafkaOptions())
}

func newKafkaWireClientWithOptions(brokers []string, defaultTopic, clientID string, opts kafkaWireOptions) *kafkaWireClient {
	cleaned := make([]string, 0, len(brokers))
	for _, b := range brokers {
		addr := cleanKafkaAddr(b)
		if addr != "" {
			cleaned = append(cleaned, addr)
		}
	}
	if defaultTopic == "" {
		defaultTopic = "mqtt_events"
	}
	if clientID == "" {
		clientID = "airmq-pipeline"
	}
	return &kafkaWireClient{
		brokers:       cleaned,
		defaultTopic:  defaultTopic,
		clientID:      clientID,
		opts:          opts,
		conns:         make(map[string]*brokerConn),
		brokerAddrs:   make(map[int32]string),
		topicMeta:     make(map[string][]kafkaPartitionMeta),
		metaFetchedAt: make(map[string]time.Time),
	}
}

func cleanKafkaAddr(addr string) string {
	addr = strings.TrimSpace(addr)
	addr = strings.TrimPrefix(addr, "kafka://")
	addr = strings.TrimPrefix(addr, "tcp://")
	if addr == "" {
		return ""
	}
	if !strings.Contains(addr, ":") {
		return addr + ":9092"
	}
	return addr
}

// Ping verifies connectivity using Kafka Metadata API (ApiKey 3, ApiVersion 0).
func (c *kafkaWireClient) Ping(ctx context.Context) error {
	if len(c.brokers) == 0 {
		return errors.New("kafka: no brokers configured")
	}
	var probeTopics []string
	if c.defaultTopic != "" {
		probeTopics = []string{c.defaultTopic}
	}
	var lastErr error
	for _, addr := range c.brokers {
		brokers, _, err := c.fetchMetadataFromAddr(ctx, addr, probeTopics)
		if err == nil && len(brokers) > 0 {
			return nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = errors.New("kafka: empty broker metadata response")
		}
	}
	return fmt.Errorf("all kafka brokers unreachable: %w", lastErr)
}

func (c *kafkaWireClient) WriteMessages(ctx context.Context, records []*Record) error {
	if len(records) == 0 {
		return nil
	}
	if len(c.brokers) == 0 {
		return errors.New("kafka: no brokers configured")
	}

	// Collect unique target topics
	topicSet := make(map[string]struct{}, 4)
	for _, rec := range records {
		t := rec.Target
		if t == "" {
			t = c.defaultTopic
		}
		topicSet[t] = struct{}{}
	}
	topics := make([]string, 0, len(topicSet))
	for t := range topicSet {
		topics = append(topics, t)
	}

	if err := c.ensureMetadata(ctx, topics); err != nil {
		return err
	}

	// Group records: brokerAddr -> topic -> partition -> []*Record
	type partMap = map[int32][]*Record
	type topicMap = map[string]partMap
	byBroker := make(map[string]topicMap, 2)

	c.mu.Lock()
	for _, rec := range records {
		topic := rec.Target
		if topic == "" {
			topic = c.defaultTopic
		}

		partID := int32(0)
		brokerAddr := c.brokers[0]

		if parts := c.topicMeta[topic]; len(parts) > 0 {
			idx := int(crc32.ChecksumIEEE(rec.Key) % uint32(len(parts)))
			partID = parts[idx].id
			if addr, ok := c.brokerAddrs[parts[idx].leader]; ok && addr != "" {
				brokerAddr = addr
			}
		}

		tm, ok := byBroker[brokerAddr]
		if !ok {
			tm = make(topicMap)
			byBroker[brokerAddr] = tm
		}
		pm, ok := tm[topic]
		if !ok {
			pm = make(partMap)
			tm[topic] = pm
		}
		pm[partID] = append(pm[partID], rec)
	}
	c.mu.Unlock()

	var failedRecords []*Record
	var errs []error

	for brokerAddr, tm := range byBroker {
		partErrs, err := c.sendProduceToBroker(ctx, brokerAddr, tm)
		if err != nil {
			// Invalidate metadata cache for affected topics on transport/protocol failure
			c.mu.Lock()
			for t := range tm {
				delete(c.topicMeta, t)
				delete(c.metaFetchedAt, t)
			}
			c.mu.Unlock()
			for _, parts := range tm {
				for _, recs := range parts {
					failedRecords = append(failedRecords, recs...)
				}
			}
			errs = append(errs, err)
			continue
		}

		if len(partErrs) > 0 {
			c.mu.Lock()
			for t := range partErrs {
				delete(c.topicMeta, t)
				delete(c.metaFetchedAt, t)
			}
			c.mu.Unlock()

			for topic, parts := range tm {
				pMap := partErrs[topic]
				for partID, recs := range parts {
					if errCode, failed := pMap[partID]; failed && errCode != 0 {
						failedRecords = append(failedRecords, recs...)
						errs = append(errs, fmt.Errorf("kafka produce broker error topic=%s partition=%d error_code=%d", topic, partID, errCode))
					}
				}
			}
		}
	}

	if len(failedRecords) > 0 || len(errs) > 0 {
		return &kafkaBatchError{
			failed: failedRecords,
			err:    errors.Join(errs...),
		}
	}

	return nil
}

func (c *kafkaWireClient) ensureMetadata(ctx context.Context, topics []string) error {
	now := time.Now()
	c.mu.Lock()
	var missing []string
	for _, t := range topics {
		fetchedAt, ok := c.metaFetchedAt[t]
		if !ok || now.Sub(fetchedAt) > 60*time.Second {
			missing = append(missing, t)
		}
	}
	c.mu.Unlock()

	if len(missing) == 0 {
		return nil
	}

	var lastErr error
	for _, addr := range c.brokers {
		brokers, tMeta, err := c.fetchMetadataFromAddr(ctx, addr, missing)
		if err != nil {
			lastErr = err
			continue
		}

		c.mu.Lock()
		for _, b := range brokers {
			if b.host != "" && b.port > 0 {
				c.brokerAddrs[b.nodeID] = fmt.Sprintf("%s:%d", b.host, b.port)
			}
		}
		for _, tm := range tMeta {
			if tm.errorCode == 0 && len(tm.partitions) > 0 {
				c.topicMeta[tm.name] = tm.partitions
				c.metaFetchedAt[tm.name] = now
			}
		}
		c.mu.Unlock()
		return nil
	}

	return fmt.Errorf("kafka metadata fetch failed: %w", lastErr)
}

func (c *kafkaWireClient) dialConn(ctx context.Context, addr string) (net.Conn, error) {
	d := net.Dialer{Timeout: 3 * time.Second}
	var conn net.Conn
	var err error
	if c.opts.tlsEnabled {
		serverName := c.opts.tlsServerName
		if serverName == "" {
			if host, _, splitErr := net.SplitHostPort(addr); splitErr == nil {
				serverName = host
			}
		}
		tlsCfg := &tls.Config{
			InsecureSkipVerify: c.opts.tlsSkipVerify,
			ServerName:         serverName,
			MinVersion:         tls.VersionTLS12,
		}
		tlsDialer := tls.Dialer{NetDialer: &d, Config: tlsCfg}
		conn, err = tlsDialer.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = d.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, err
	}

	if c.opts.saslUser != "" {
		if err := c.authenticateSASLPlain(ctx, conn); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

func (c *kafkaWireClient) authenticateSASLPlain(ctx context.Context, conn net.Conn) error {
	setConnDeadline(conn, ctx, 3*time.Second)
	defer func() { _ = conn.SetDeadline(time.Time{}) }()

	// Try SaslHandshake v1 + SaslAuthenticate v0 (standard KIP-152)
	corrID := c.corrSeq.Add(1)
	hsReq := encodeKafkaSaslHandshake(corrID, c.clientID, 1, "PLAIN")
	if _, err := conn.Write(hsReq); err != nil {
		return fmt.Errorf("kafka sasl handshake write: %w", err)
	}
	respCorr, body, err := readKafkaResponse(conn)
	if err != nil {
		return fmt.Errorf("kafka sasl handshake read: %w", err)
	}
	if respCorr != corrID {
		return fmt.Errorf("kafka sasl handshake correlation mismatch: got %d, want %d", respCorr, corrID)
	}
	if len(body) < 2 {
		return errors.New("kafka sasl handshake: truncated response")
	}
	hsErr := int16(binary.BigEndian.Uint16(body[0:2]))
	if hsErr == 35 { // UNSUPPORTED_VERSION -> fall back to SaslHandshake v0
		corrID = c.corrSeq.Add(1)
		hsReq0 := encodeKafkaSaslHandshake(corrID, c.clientID, 0, "PLAIN")
		if _, err := conn.Write(hsReq0); err != nil {
			return fmt.Errorf("kafka sasl handshake v0 write: %w", err)
		}
		respCorr0, body0, err := readKafkaResponse(conn)
		if err != nil {
			return fmt.Errorf("kafka sasl handshake v0 read: %w", err)
		}
		if respCorr0 != corrID || len(body0) < 2 {
			return errors.New("kafka sasl handshake v0: invalid response")
		}
		if e0 := int16(binary.BigEndian.Uint16(body0[0:2])); e0 != 0 {
			return fmt.Errorf("kafka sasl handshake v0 failed: error_code=%d", e0)
		}
		authToken := append(append(append([]byte{0}, c.opts.saslUser...), 0), c.opts.saslPass...)
		frame := make([]byte, 4+len(authToken))
		binary.BigEndian.PutUint32(frame[:4], uint32(len(authToken)))
		copy(frame[4:], authToken)
		if _, err := conn.Write(frame); err != nil {
			return fmt.Errorf("kafka sasl v0 auth write: %w", err)
		}
		var respLen [4]byte
		if _, err := io.ReadFull(conn, respLen[:]); err != nil {
			return fmt.Errorf("kafka sasl v0 auth failed: %w", err)
		}
		n := int(binary.BigEndian.Uint32(respLen[:]))
		if n > 0 && n <= 1024*1024 {
			discard := make([]byte, n)
			if _, err := io.ReadFull(conn, discard); err != nil {
				return fmt.Errorf("kafka sasl v0 auth read: %w", err)
			}
		}
		return nil
	}
	if hsErr != 0 {
		return fmt.Errorf("kafka sasl handshake failed: error_code=%d", hsErr)
	}

	authCorr := c.corrSeq.Add(1)
	authReq := encodeKafkaSaslAuthenticateV0(authCorr, c.clientID, c.opts.saslUser, c.opts.saslPass)
	if _, err := conn.Write(authReq); err != nil {
		return fmt.Errorf("kafka sasl authenticate write: %w", err)
	}
	respCorr, authBody, err := readKafkaResponse(conn)
	if err != nil {
		return fmt.Errorf("kafka sasl authenticate read: %w", err)
	}
	if respCorr != authCorr {
		return fmt.Errorf("kafka sasl authenticate correlation mismatch: got %d, want %d", respCorr, authCorr)
	}
	if len(authBody) < 4 {
		return errors.New("kafka sasl authenticate: truncated response")
	}
	authErr := int16(binary.BigEndian.Uint16(authBody[0:2]))
	if authErr != 0 {
		msgLen := int(int16(binary.BigEndian.Uint16(authBody[2:4])))
		errMsg := ""
		if msgLen > 0 && 4+msgLen <= len(authBody) {
			errMsg = string(authBody[4 : 4+msgLen])
		}
		return fmt.Errorf("kafka sasl authentication failed (error_code=%d): %s", authErr, errMsg)
	}
	return nil
}

func (c *kafkaWireClient) fetchMetadataFromAddr(ctx context.Context, addr string, topics []string) ([]kafkaBrokerMeta, []kafkaTopicMeta, error) {
	conn, err := c.dialConn(ctx, addr)
	if err != nil {
		return nil, nil, err
	}
	defer conn.Close()

	corrID := c.corrSeq.Add(1)
	req := encodeKafkaMetadataRequest(corrID, c.clientID, topics)

	setConnDeadline(conn, ctx, 3*time.Second)

	if _, err := conn.Write(req); err != nil {
		return nil, nil, err
	}

	respCorrID, body, err := readKafkaResponse(conn)
	if err != nil {
		return nil, nil, err
	}
	if respCorrID != corrID {
		return nil, nil, fmt.Errorf("kafka metadata correlation mismatch: got %d, want %d", respCorrID, corrID)
	}

	return decodeKafkaMetadataResponse(body)
}

func (c *kafkaWireClient) sendProduceToBroker(ctx context.Context, addr string, topicParts map[string]map[int32][]*Record) (map[string]map[int32]int16, error) {
	for attempt := 0; attempt < 2; attempt++ {
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}

		bc, err := c.getOrDialConn(ctx, addr)
		if err != nil {
			return nil, err
		}

		bc.mu.Lock()
		if bc.conn == nil {
			bc.mu.Unlock()
			c.dropConn(addr, bc)
			if attempt == 0 {
				continue
			}
			return nil, errors.New("kafka produce connection closed")
		}

		corrID := c.corrSeq.Add(1)
		req := encodeKafkaProduceRequestV2(corrID, c.clientID, c.opts.acks, 5000, topicParts)

		setConnDeadline(bc.conn, ctx, 5*time.Second)
		if _, err := bc.conn.Write(req); err != nil {
			_ = bc.conn.Close()
			bc.conn = nil
			bc.mu.Unlock()
			c.dropConn(addr, bc)
			if attempt == 0 {
				continue
			}
			return nil, err
		}

		if c.opts.acks == 0 {
			_ = bc.conn.SetDeadline(time.Time{})
			bc.mu.Unlock()
			return nil, nil
		}

		respCorrID, body, err := readKafkaResponse(bc.conn)
		if err != nil {
			_ = bc.conn.Close()
			bc.conn = nil
			bc.mu.Unlock()
			c.dropConn(addr, bc)
			if attempt == 0 {
				continue
			}
			return nil, err
		}
		_ = bc.conn.SetDeadline(time.Time{})

		if respCorrID != corrID {
			_ = bc.conn.Close()
			bc.conn = nil
			bc.mu.Unlock()
			c.dropConn(addr, bc)
			return nil, fmt.Errorf("kafka produce correlation mismatch: got %d, want %d", respCorrID, corrID)
		}
		bc.mu.Unlock()

		return decodeKafkaProduceResponseV2(body)
	}
	return nil, errors.New("kafka produce failed after reconnect")
}

func (c *kafkaWireClient) getOrDialConn(ctx context.Context, addr string) (*brokerConn, error) {
	c.mu.Lock()
	bc, ok := c.conns[addr]
	c.mu.Unlock()
	if ok && bc != nil {
		return bc, nil
	}

	newConn, err := c.dialConn(ctx, addr)
	if err != nil {
		return nil, err
	}

	newBC := &brokerConn{conn: newConn}
	c.mu.Lock()
	if existing, exists := c.conns[addr]; exists && existing != nil {
		c.mu.Unlock()
		_ = newConn.Close()
		return existing, nil
	}
	c.conns[addr] = newBC
	c.mu.Unlock()
	return newBC, nil
}

func (c *kafkaWireClient) dropConn(addr string, target *brokerConn) {
	c.mu.Lock()
	if cur, ok := c.conns[addr]; ok && cur == target {
		delete(c.conns, addr)
	}
	c.mu.Unlock()
}

func (c *kafkaWireClient) Close() error {
	c.mu.Lock()
	conns := make([]*brokerConn, 0, len(c.conns))
	for addr, bc := range c.conns {
		if bc != nil {
			conns = append(conns, bc)
		}
		delete(c.conns, addr)
	}
	c.mu.Unlock()

	for _, bc := range conns {
		bc.mu.Lock()
		if bc.conn != nil {
			_ = bc.conn.Close()
			bc.conn = nil
		}
		bc.mu.Unlock()
	}
	return nil
}

func encodeKafkaSaslHandshake(corrID int32, clientID string, apiVer int16, mechanism string) []byte {
	buf := make([]byte, 0, 48)
	buf = appendKafkaRequestHeader(buf, kafkaAPISaslHandshake, apiVer, corrID, clientID)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(mechanism)))
	buf = append(buf, mechanism...)
	return finalizeKafkaFrame(buf)
}

func encodeKafkaSaslAuthenticateV0(corrID int32, clientID, user, pass string) []byte {
	authLen := 1 + len(user) + 1 + len(pass)
	buf := make([]byte, 0, 48+authLen)
	buf = appendKafkaRequestHeader(buf, kafkaAPISaslAuth, 0, corrID, clientID)
	buf = binary.BigEndian.AppendUint32(buf, uint32(authLen))
	buf = append(buf, 0)
	buf = append(buf, user...)
	buf = append(buf, 0)
	buf = append(buf, pass...)
	return finalizeKafkaFrame(buf)
}

func appendKafkaRequestHeader(buf []byte, apiKey, apiVer int16, corrID int32, clientID string) []byte {
	// Reserve 4 bytes for total length prefix
	buf = append(buf, 0, 0, 0, 0)
	buf = binary.BigEndian.AppendUint16(buf, uint16(apiKey))
	buf = binary.BigEndian.AppendUint16(buf, uint16(apiVer))
	buf = binary.BigEndian.AppendUint32(buf, uint32(corrID))
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(clientID)))
	buf = append(buf, clientID...)
	return buf
}

func finalizeKafkaFrame(buf []byte) []byte {
	binary.BigEndian.PutUint32(buf[:4], uint32(len(buf)-4))
	return buf
}

func encodeKafkaMetadataRequest(corrID int32, clientID string, topics []string) []byte {
	buf := make([]byte, 0, 64)
	buf = appendKafkaRequestHeader(buf, kafkaAPIMetadata, 0, corrID, clientID)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(topics)))
	for _, t := range topics {
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(t)))
		buf = append(buf, t...)
	}
	return finalizeKafkaFrame(buf)
}

func encodeKafkaProduceRequestV2(corrID int32, clientID string, acks int16, timeoutMs int32, topicParts map[string]map[int32][]*Record) []byte {
	buf := make([]byte, 0, 4096)
	buf = appendKafkaRequestHeader(buf, kafkaAPIProduce, 2, corrID, clientID)
	buf = binary.BigEndian.AppendUint16(buf, uint16(acks))
	buf = binary.BigEndian.AppendUint32(buf, uint32(timeoutMs))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(topicParts)))

	nowMs := time.Now().UnixMilli()
	for topic, parts := range topicParts {
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(topic)))
		buf = append(buf, topic...)
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(parts)))

		for partID, recs := range parts {
			buf = binary.BigEndian.AppendUint32(buf, uint32(partID))
			// Reserve 4 bytes for MessageSet byte length
			msgSetLenPos := len(buf)
			buf = append(buf, 0, 0, 0, 0)
			msgSetStart := len(buf)

			for _, rec := range recs {
				buf = appendKafkaMessageV1(buf, rec, nowMs)
			}

			binary.BigEndian.PutUint32(buf[msgSetLenPos:msgSetLenPos+4], uint32(len(buf)-msgSetStart))
		}
	}

	return finalizeKafkaFrame(buf)
}

func appendKafkaMessageV1(buf []byte, rec *Record, fallbackTsMs int64) []byte {
	tsMs := fallbackTsMs
	if !rec.Timestamp.IsZero() {
		tsMs = rec.Timestamp.UnixMilli()
	}

	keyLen := len(rec.Key)
	valLen := len(rec.Value)
	// Message = CRC(4) + Magic(1) + Attr(1) + Ts(8) + KeyLen(4) + Key + ValLen(4) + Val
	msgSize := 4 + 1 + 1 + 8 + 4 + keyLen + 4 + valLen

	// MessageSet entry: Offset(8) + MessageSize(4)
	buf = binary.BigEndian.AppendUint64(buf, 0)
	buf = binary.BigEndian.AppendUint32(buf, uint32(msgSize))

	crcPos := len(buf)
	buf = append(buf, 0, 0, 0, 0)
	crcStart := len(buf)

	buf = append(buf, 1) // MagicByte = 1 (Produce v2)
	buf = append(buf, 0) // Attributes = 0 (uncompressed)
	buf = binary.BigEndian.AppendUint64(buf, uint64(tsMs))

	if keyLen == 0 {
		buf = binary.BigEndian.AppendUint32(buf, 0xFFFFFFFF) // -1 null key
	} else {
		buf = binary.BigEndian.AppendUint32(buf, uint32(keyLen))
		buf = append(buf, rec.Key...)
	}

	if rec.Value == nil {
		buf = binary.BigEndian.AppendUint32(buf, 0xFFFFFFFF) // -1 null value
	} else {
		buf = binary.BigEndian.AppendUint32(buf, uint32(valLen))
		buf = append(buf, rec.Value...)
	}

	checksum := crc32.ChecksumIEEE(buf[crcStart:])
	binary.BigEndian.PutUint32(buf[crcPos:crcPos+4], checksum)
	return buf
}

func readKafkaResponse(r io.Reader) (int32, []byte, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return 0, nil, err
	}
	respLen := int(binary.BigEndian.Uint32(lenBuf[:]))
	if respLen < 4 || respLen > 32*1024*1024 {
		return 0, nil, fmt.Errorf("kafka: invalid response length %d", respLen)
	}
	payload := make([]byte, respLen)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	corrID := int32(binary.BigEndian.Uint32(payload[:4]))
	return corrID, payload[4:], nil
}

func decodeKafkaMetadataResponse(body []byte) ([]kafkaBrokerMeta, []kafkaTopicMeta, error) {
	off := 0
	if len(body) < 4 {
		return nil, nil, errors.New("kafka metadata: truncated broker count")
	}
	brokerCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
	off += 4
	if brokerCount < 0 || brokerCount > 10000 {
		return nil, nil, fmt.Errorf("kafka metadata: invalid broker count %d", brokerCount)
	}

	brokers := make([]kafkaBrokerMeta, 0, brokerCount)
	for i := 0; i < brokerCount; i++ {
		if off+6 > len(body) {
			return nil, nil, errors.New("kafka metadata: truncated broker entry")
		}
		nodeID := int32(binary.BigEndian.Uint32(body[off : off+4]))
		off += 4
		hostLen := int(int16(binary.BigEndian.Uint16(body[off : off+2])))
		off += 2
		if hostLen < 0 || off+hostLen+4 > len(body) {
			return nil, nil, errors.New("kafka metadata: truncated broker host")
		}
		host := string(body[off : off+hostLen])
		off += hostLen
		port := int32(binary.BigEndian.Uint32(body[off : off+4]))
		off += 4
		brokers = append(brokers, kafkaBrokerMeta{nodeID: nodeID, host: host, port: port})
	}

	if off+4 > len(body) {
		return nil, nil, errors.New("kafka metadata: truncated topic count")
	}
	topicCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
	off += 4
	if topicCount < 0 || topicCount > 100000 {
		return nil, nil, fmt.Errorf("kafka metadata: invalid topic count %d", topicCount)
	}

	topics := make([]kafkaTopicMeta, 0, topicCount)
	for i := 0; i < topicCount; i++ {
		if off+4 > len(body) {
			return nil, nil, errors.New("kafka metadata: truncated topic entry")
		}
		tErr := int16(binary.BigEndian.Uint16(body[off : off+2]))
		off += 2
		nameLen := int(int16(binary.BigEndian.Uint16(body[off : off+2])))
		off += 2
		if nameLen < 0 || off+nameLen+4 > len(body) {
			return nil, nil, errors.New("kafka metadata: truncated topic name")
		}
		name := string(body[off : off+nameLen])
		off += nameLen

		partCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
		off += 4
		if partCount < 0 || partCount > 100000 {
			return nil, nil, fmt.Errorf("kafka metadata: invalid partition count %d", partCount)
		}

		parts := make([]kafkaPartitionMeta, 0, partCount)
		for j := 0; j < partCount; j++ {
			if off+10 > len(body) {
				return nil, nil, errors.New("kafka metadata: truncated partition entry")
			}
			pErr := int16(binary.BigEndian.Uint16(body[off : off+2]))
			off += 2
			pID := int32(binary.BigEndian.Uint32(body[off : off+4]))
			off += 4
			leader := int32(binary.BigEndian.Uint32(body[off : off+4]))
			off += 4

			// replicas array
			if off+4 > len(body) {
				return nil, nil, errors.New("kafka metadata: truncated replicas count")
			}
			repCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
			off += 4
			if repCount < 0 || off+repCount*4 > len(body) {
				return nil, nil, errors.New("kafka metadata: truncated replicas")
			}
			off += repCount * 4

			// isr array
			if off+4 > len(body) {
				return nil, nil, errors.New("kafka metadata: truncated isr count")
			}
			isrCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
			off += 4
			if isrCount < 0 || off+isrCount*4 > len(body) {
				return nil, nil, errors.New("kafka metadata: truncated isr")
			}
			off += isrCount * 4

			parts = append(parts, kafkaPartitionMeta{errorCode: pErr, id: pID, leader: leader})
		}

		topics = append(topics, kafkaTopicMeta{errorCode: tErr, name: name, partitions: parts})
	}

	return brokers, topics, nil
}

func decodeKafkaProduceResponseV2(body []byte) (map[string]map[int32]int16, error) {
	off := 0
	if len(body) < 4 {
		return nil, errors.New("kafka produce: truncated response")
	}
	topicCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
	off += 4
	if topicCount < 0 || topicCount > 100000 {
		return nil, fmt.Errorf("kafka produce: invalid topic response count %d", topicCount)
	}

	var partErrs map[string]map[int32]int16

	for i := 0; i < topicCount; i++ {
		if off+2 > len(body) {
			return nil, errors.New("kafka produce: truncated topic name len")
		}
		nameLen := int(int16(binary.BigEndian.Uint16(body[off : off+2])))
		off += 2
		if nameLen < 0 || off+nameLen+4 > len(body) {
			return nil, errors.New("kafka produce: truncated topic name")
		}
		topic := string(body[off : off+nameLen])
		off += nameLen

		partCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
		off += 4
		if partCount < 0 || partCount > 100000 {
			return nil, fmt.Errorf("kafka produce: invalid partition response count %d", partCount)
		}

		for j := 0; j < partCount; j++ {
			if off+22 > len(body) {
				return nil, errors.New("kafka produce: truncated partition response")
			}
			partID := int32(binary.BigEndian.Uint32(body[off : off+4]))
			off += 4
			errCode := int16(binary.BigEndian.Uint16(body[off : off+2]))
			off += 2
			// base_offset (8) + log_append_time_ms (8)
			off += 16

			if errCode != 0 {
				if partErrs == nil {
					partErrs = make(map[string]map[int32]int16)
				}
				if partErrs[topic] == nil {
					partErrs[topic] = make(map[int32]int16)
				}
				partErrs[topic][partID] = errCode
			}
		}
	}

	// throttle_time_ms (4 bytes)
	if off+4 > len(body) {
		return nil, errors.New("kafka produce: truncated throttle_time_ms")
	}
	return partErrs, nil
}
