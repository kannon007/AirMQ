package pipeline

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	kafkaAPIProduce  int16 = 0
	kafkaAPIMetadata int16 = 3
)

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
// implementing Metadata (ApiKey 3, v0) and Produce (ApiKey 0, v2).
type kafkaWireClient struct {
	brokers      []string
	defaultTopic string
	clientID     string
	corrSeq      atomic.Int32

	mu            sync.Mutex
	conns         map[string]net.Conn
	brokerAddrs   map[int32]string
	topicMeta     map[string][]kafkaPartitionMeta
	metaFetchedAt map[string]time.Time
}

func newKafkaWireClient(brokers []string, defaultTopic, clientID string) *kafkaWireClient {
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
		conns:         make(map[string]net.Conn),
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
	var lastErr error
	for _, addr := range c.brokers {
		brokers, _, err := c.fetchMetadataFromAddr(ctx, addr, nil)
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

	for brokerAddr, tm := range byBroker {
		if err := c.sendProduceToBroker(ctx, brokerAddr, tm); err != nil {
			// Invalidate metadata cache for affected topics on failure
			c.mu.Lock()
			for t := range tm {
				delete(c.topicMeta, t)
				delete(c.metaFetchedAt, t)
			}
			c.mu.Unlock()
			return err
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
			}
			c.metaFetchedAt[tm.name] = now
		}
		c.mu.Unlock()
		return nil
	}

	return fmt.Errorf("kafka metadata fetch failed: %w", lastErr)
}

func (c *kafkaWireClient) fetchMetadataFromAddr(ctx context.Context, addr string, topics []string) ([]kafkaBrokerMeta, []kafkaTopicMeta, error) {
	corrID := c.corrSeq.Add(1)
	req := encodeKafkaMetadataRequest(corrID, c.clientID, topics)

	d := net.Dialer{Timeout: 3 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	defer conn.Close()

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

func (c *kafkaWireClient) sendProduceToBroker(ctx context.Context, addr string, topicParts map[string]map[int32][]*Record) error {
	for attempt := 0; attempt < 2; attempt++ {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}

		conn, err := c.getOrDialConn(ctx, addr)
		if err != nil {
			return err
		}

		corrID := c.corrSeq.Add(1)
		req := encodeKafkaProduceRequestV2(corrID, c.clientID, 1, 5000, topicParts)

		setConnDeadline(conn, ctx, 5*time.Second)
		if _, err := conn.Write(req); err != nil {
			c.dropConn(addr, conn)
			if attempt == 0 {
				continue
			}
			return err
		}

		respCorrID, body, err := readKafkaResponse(conn)
		if err != nil {
			c.dropConn(addr, conn)
			if attempt == 0 {
				continue
			}
			return err
		}
		_ = conn.SetDeadline(time.Time{})

		if respCorrID != corrID {
			c.dropConn(addr, conn)
			return fmt.Errorf("kafka produce correlation mismatch: got %d, want %d", respCorrID, corrID)
		}

		return decodeKafkaProduceResponseV2(body)
	}
	return errors.New("kafka produce failed after reconnect")
}

func (c *kafkaWireClient) getOrDialConn(ctx context.Context, addr string) (net.Conn, error) {
	c.mu.Lock()
	conn, ok := c.conns[addr]
	c.mu.Unlock()
	if ok && conn != nil {
		return conn, nil
	}

	d := net.Dialer{Timeout: 3 * time.Second}
	newConn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	if existing, exists := c.conns[addr]; exists && existing != nil {
		c.mu.Unlock()
		_ = newConn.Close()
		return existing, nil
	}
	c.conns[addr] = newConn
	c.mu.Unlock()
	return newConn, nil
}

func (c *kafkaWireClient) dropConn(addr string, target net.Conn) {
	c.mu.Lock()
	if cur, ok := c.conns[addr]; ok && cur == target {
		delete(c.conns, addr)
	}
	c.mu.Unlock()
	if target != nil {
		_ = target.Close()
	}
}

func (c *kafkaWireClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for addr, conn := range c.conns {
		if conn != nil {
			_ = conn.Close()
		}
		delete(c.conns, addr)
	}
	return nil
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

func decodeKafkaProduceResponseV2(body []byte) error {
	off := 0
	if len(body) < 4 {
		return errors.New("kafka produce: truncated response")
	}
	topicCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
	off += 4
	if topicCount < 0 || topicCount > 100000 {
		return fmt.Errorf("kafka produce: invalid topic response count %d", topicCount)
	}

	for i := 0; i < topicCount; i++ {
		if off+2 > len(body) {
			return errors.New("kafka produce: truncated topic name len")
		}
		nameLen := int(int16(binary.BigEndian.Uint16(body[off : off+2])))
		off += 2
		if nameLen < 0 || off+nameLen+4 > len(body) {
			return errors.New("kafka produce: truncated topic name")
		}
		topic := string(body[off : off+nameLen])
		off += nameLen

		partCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
		off += 4
		if partCount < 0 || partCount > 100000 {
			return fmt.Errorf("kafka produce: invalid partition response count %d", partCount)
		}

		for j := 0; j < partCount; j++ {
			if off+22 > len(body) {
				return errors.New("kafka produce: truncated partition response")
			}
			partID := int32(binary.BigEndian.Uint32(body[off : off+4]))
			off += 4
			errCode := int16(binary.BigEndian.Uint16(body[off : off+2]))
			off += 2
			// base_offset (8) + log_append_time_ms (8)
			off += 16

			if errCode != 0 {
				return fmt.Errorf("kafka produce broker error topic=%s partition=%d error_code=%d", topic, partID, errCode)
			}
		}
	}

	// throttle_time_ms (4 bytes)
	if off+4 > len(body) {
		return errors.New("kafka produce: truncated throttle_time_ms")
	}
	return nil
}
