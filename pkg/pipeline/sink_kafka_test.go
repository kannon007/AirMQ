package pipeline

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math/big"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type mockKafkaMessage struct {
	Topic     string
	Partition int32
	Key       []byte
	Value     []byte
}

type mockKafkaServer struct {
	listener   net.Listener
	addr       string
	host       string
	port       int32
	partitions int32
	mu         sync.Mutex
	messages   []mockKafkaMessage
	produceErr int16
}

func startMockKafkaServer(t *testing.T, numPartitions int32) *mockKafkaServer {
	t.Helper()
	if numPartitions <= 0 {
		numPartitions = 1
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to start mock kafka server: %v", err)
	}
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	portNum, _ := strconv.Atoi(portStr)

	srv := &mockKafkaServer{
		listener:   ln,
		addr:       ln.Addr().String(),
		host:       host,
		port:       int32(portNum),
		partitions: numPartitions,
	}

	go srv.serve()
	return srv
}

func (s *mockKafkaServer) Close() {
	_ = s.listener.Close()
}

func (s *mockKafkaServer) SetProduceError(code int16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.produceErr = code
}

func (s *mockKafkaServer) Messages() []mockKafkaMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]mockKafkaMessage, len(s.messages))
	copy(cp, s.messages)
	return cp
}

func (s *mockKafkaServer) serve() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		go s.handleConn(conn)
	}
}

func (s *mockKafkaServer) handleConn(conn net.Conn) {
	defer conn.Close()
	for {
		var lenBuf [4]byte
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			return
		}
		reqLen := int(binary.BigEndian.Uint32(lenBuf[:]))
		if reqLen < 10 || reqLen > 16*1024*1024 {
			return
		}
		req := make([]byte, reqLen)
		if _, err := io.ReadFull(conn, req); err != nil {
			return
		}

		apiKey := int16(binary.BigEndian.Uint16(req[0:2]))
		// apiVer := int16(binary.BigEndian.Uint16(req[2:4]))
		corrID := int32(binary.BigEndian.Uint32(req[4:8]))
		clientLen := int(int16(binary.BigEndian.Uint16(req[8:10])))
		off := 10
		if clientLen > 0 {
			off += clientLen
		}
		body := req[off:]

		var respBody []byte
		switch apiKey {
		case kafkaAPIMetadata:
			respBody = s.handleMetadata(body)
		case kafkaAPIProduce:
			respBody = s.handleProduce(body)
		default:
			return
		}

		frame := make([]byte, 8+len(respBody))
		binary.BigEndian.PutUint32(frame[0:4], uint32(4+len(respBody)))
		binary.BigEndian.PutUint32(frame[4:8], uint32(corrID))
		copy(frame[8:], respBody)
		if _, err := conn.Write(frame); err != nil {
			return
		}
	}
}

func (s *mockKafkaServer) handleMetadata(body []byte) []byte {
	var topics []string
	if len(body) >= 4 {
		count := int(int32(binary.BigEndian.Uint32(body[0:4])))
		off := 4
		for i := 0; i < count && off+2 <= len(body); i++ {
			tLen := int(int16(binary.BigEndian.Uint16(body[off : off+2])))
			off += 2
			if off+tLen <= len(body) {
				topics = append(topics, string(body[off:off+tLen]))
				off += tLen
			}
		}
	}

	var buf []byte
	// Brokers: 1 broker
	buf = binary.BigEndian.AppendUint32(buf, 1)
	buf = binary.BigEndian.AppendUint32(buf, 0) // node_id
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(s.host)))
	buf = append(buf, s.host...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(s.port))

	// Topics
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(topics)))
	for _, t := range topics {
		buf = binary.BigEndian.AppendUint16(buf, 0) // error_code
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(t)))
		buf = append(buf, t...)
		buf = binary.BigEndian.AppendUint32(buf, uint32(s.partitions))
		for p := int32(0); p < s.partitions; p++ {
			buf = binary.BigEndian.AppendUint16(buf, 0)         // partition error_code
			buf = binary.BigEndian.AppendUint32(buf, uint32(p)) // partition_id
			buf = binary.BigEndian.AppendUint32(buf, 0)         // leader node_id
			buf = binary.BigEndian.AppendUint32(buf, 1)         // replicas count
			buf = binary.BigEndian.AppendUint32(buf, 0)         // replica 0
			buf = binary.BigEndian.AppendUint32(buf, 1)         // isr count
			buf = binary.BigEndian.AppendUint32(buf, 0)         // isr 0
		}
	}
	return buf
}

func (s *mockKafkaServer) handleProduce(body []byte) []byte {
	off := 0
	// acks(2) + timeout(4) + topic_count(4)
	off += 6
	topicCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
	off += 4

	s.mu.Lock()
	errCode := s.produceErr
	s.mu.Unlock()

	var resp []byte
	resp = binary.BigEndian.AppendUint32(resp, uint32(topicCount))

	for i := 0; i < topicCount; i++ {
		tLen := int(int16(binary.BigEndian.Uint16(body[off : off+2])))
		off += 2
		topic := string(body[off : off+tLen])
		off += tLen

		partCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
		off += 4

		resp = binary.BigEndian.AppendUint16(resp, uint16(len(topic)))
		resp = append(resp, topic...)
		resp = binary.BigEndian.AppendUint32(resp, uint32(partCount))

		for j := 0; j < partCount; j++ {
			partID := int32(binary.BigEndian.Uint32(body[off : off+4]))
			off += 4
			setLen := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
			off += 4
			msgSet := body[off : off+setLen]
			off += setLen

			// Parse MessageSet entries (MagicByte=1) and verify CRC32
			mOff := 0
			for mOff+12 <= len(msgSet) {
				// offset(8)
				mOff += 8
				msgSize := int(int32(binary.BigEndian.Uint32(msgSet[mOff : mOff+4])))
				mOff += 4
				msgBytes := msgSet[mOff : mOff+msgSize]
				mOff += msgSize

				gotCRC := binary.BigEndian.Uint32(msgBytes[0:4])
				wantCRC := crc32.ChecksumIEEE(msgBytes[4:])
				if gotCRC != wantCRC {
					errCode = 2 // corrupt message
					continue
				}
				// crc(4) + magic(1) + attr(1) + ts(8)
				p := 14
				kLen := int(int32(binary.BigEndian.Uint32(msgBytes[p : p+4])))
				p += 4
				var key []byte
				if kLen > 0 {
					key = append([]byte(nil), msgBytes[p:p+kLen]...)
					p += kLen
				}
				vLen := int(int32(binary.BigEndian.Uint32(msgBytes[p : p+4])))
				p += 4
				var val []byte
				if vLen >= 0 {
					val = append([]byte(nil), msgBytes[p:p+vLen]...)
				}

				if errCode == 0 {
					s.mu.Lock()
					s.messages = append(s.messages, mockKafkaMessage{
						Topic:     topic,
						Partition: partID,
						Key:       key,
						Value:     val,
					})
					s.mu.Unlock()
				}
			}

			resp = binary.BigEndian.AppendUint32(resp, uint32(partID))
			resp = binary.BigEndian.AppendUint16(resp, uint16(errCode))
			resp = binary.BigEndian.AppendUint64(resp, 0) // base_offset
			resp = binary.BigEndian.AppendUint64(resp, 0) // log_append_time_ms
		}
	}

	resp = binary.BigEndian.AppendUint32(resp, 0) // throttle_time_ms
	return resp
}

func TestKafkaSink_MetadataPingAndProduceRoundTrip(t *testing.T) {
	srv := startMockKafkaServer(t, 4)
	defer srv.Close()

	sink := NewKafkaSink()
	defer sink.Close()
	if err := sink.Init(context.Background(), map[string]any{
		"brokers": []string{srv.addr},
		"topic":   "default.topic",
	}); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := sink.Ping(ctx); err != nil {
		t.Fatalf("KafkaSink.Ping failed against local Kafka wire server: %v", err)
	}

	r1 := AcquireRecord()
	r1.Target = "telemetry.events"
	r1.Key = []byte("device-alpha")
	r1.Value = []byte(`{"temp":24.5}`)
	r1.Timestamp = time.Now()

	r2 := AcquireRecord()
	r2.Target = "" // fallback to default.topic
	r2.Key = nil
	r2.Value = []byte("plain")
	r2.Timestamp = time.Now()

	failed, err := sink.SendBatch(ctx, []*Record{r1, r2})
	if err != nil {
		t.Fatalf("SendBatch failed: %v", err)
	}
	if len(failed) != 0 {
		t.Fatalf("expected 0 failed records, got %d", len(failed))
	}
	ReleaseRecord(r1)
	ReleaseRecord(r2)

	msgs := srv.Messages()
	if len(msgs) != 2 {
		t.Fatalf("expected 2 produced messages on mock Kafka server, got %d", len(msgs))
	}

	expectedPart := int32(crc32.ChecksumIEEE([]byte("device-alpha")) % 4)
	foundAlpha := false
	foundDefault := false
	for _, m := range msgs {
		if m.Topic == "telemetry.events" && string(m.Key) == "device-alpha" && string(m.Value) == `{"temp":24.5}` {
			if m.Partition != expectedPart {
				t.Errorf("partition mismatch: got %d, want %d", m.Partition, expectedPart)
			}
			foundAlpha = true
		}
		if m.Topic == "default.topic" && string(m.Value) == "plain" && m.Partition == 0 {
			foundDefault = true
		}
	}
	if !foundAlpha || !foundDefault {
		t.Fatalf("missing expected messages: %+v", msgs)
	}

	// Broker error code != 0 must fail SendBatch
	srv.SetProduceError(7) // e.g. REQUEST_TIMED_OUT
	r3 := AcquireRecord()
	r3.Target = "telemetry.events"
	r3.Value = []byte("fail_me")
	defer ReleaseRecord(r3)
	failed, err = sink.SendBatch(ctx, []*Record{r3})
	if err == nil || !strings.Contains(err.Error(), "error_code=7") {
		t.Fatalf("expected broker error_code=7, got err=%v", err)
	}
	if len(failed) != 1 {
		t.Fatalf("expected 1 failed record, got %d", len(failed))
	}
}

func TestKafkaSink_FakeTCPPortPingRejected(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			// Send non-Kafka garbage and close
			_, _ = c.Write([]byte(fmt.Sprintf("NOT_KAFKA\r\n")))
			_ = c.Close()
		}
	}()

	sink := NewKafkaSink()
	defer sink.Close()
	_ = sink.Init(context.Background(), map[string]any{
		"brokers": []string{ln.Addr().String()},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sink.Ping(ctx); err == nil {
		t.Fatalf("expected KafkaSink.Ping to reject non-Kafka TCP endpoint")
	}
}

func TestKafkaSink_ConcurrentProduce_Race(t *testing.T) {
	srv := startMockKafkaServer(t, 4)
	defer srv.Close()

	sink := NewKafkaSink()
	defer sink.Close()
	if err := sink.Init(context.Background(), map[string]any{
		"brokers": []string{srv.addr},
		"topic":   "concurrent.topic",
	}); err != nil {
		t.Fatal(err)
	}

	const workers = 8
	const perWorker = 10
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				r := AcquireRecord()
				r.Target = "concurrent.topic"
				r.Key = []byte(fmt.Sprintf("k-%d-%d", id, i))
				r.Value = []byte(fmt.Sprintf("v-%d-%d", id, i))
				failed, err := sink.SendBatch(context.Background(), []*Record{r})
				ReleaseRecord(r)
				if err != nil || len(failed) != 0 {
					t.Errorf("concurrent SendBatch failed: err=%v failed=%d", err, len(failed))
					return
				}
			}
		}(w)
	}
	wg.Wait()

	if got := len(srv.Messages()); got != workers*perWorker {
		t.Fatalf("expected %d concurrent messages, got %d", workers*perWorker, got)
	}
}

func TestKafkaSink_NegativeMetadataNotCached(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	portNum, _ := strconv.Atoi(portStr)

	var metaCalls sync.Mutex
	callNum := 0

	srv := &mockKafkaServer{
		listener:   ln,
		addr:       ln.Addr().String(),
		host:       host,
		port:       int32(portNum),
		partitions: 2,
	}

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				for {
					var lenBuf [4]byte
					if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
						return
					}
					reqLen := int(binary.BigEndian.Uint32(lenBuf[:]))
					req := make([]byte, reqLen)
					if _, err := io.ReadFull(conn, req); err != nil {
						return
					}
					apiKey := int16(binary.BigEndian.Uint16(req[0:2]))
					corrID := int32(binary.BigEndian.Uint32(req[4:8]))
					clientLen := int(int16(binary.BigEndian.Uint16(req[8:10])))
					body := req[10+clientLen:]

					var respBody []byte
					if apiKey == kafkaAPIMetadata {
						metaCalls.Lock()
						callNum++
						curCall := callNum
						metaCalls.Unlock()
						if curCall == 1 {
							// First metadata response: UNKNOWN_TOPIC_OR_PARTITION (error_code=3, 0 partitions)
							var buf []byte
							buf = binary.BigEndian.AppendUint32(buf, 1)
							buf = binary.BigEndian.AppendUint32(buf, 0)
							buf = binary.BigEndian.AppendUint16(buf, uint16(len(host)))
							buf = append(buf, host...)
							buf = binary.BigEndian.AppendUint32(buf, uint32(portNum))
							buf = binary.BigEndian.AppendUint32(buf, 1) // 1 topic
							buf = binary.BigEndian.AppendUint16(buf, 3) // error_code=3
							tName := "dyn.topic"
							buf = binary.BigEndian.AppendUint16(buf, uint16(len(tName)))
							buf = append(buf, tName...)
							buf = binary.BigEndian.AppendUint32(buf, 0) // 0 partitions
							respBody = buf
						} else {
							respBody = srv.handleMetadata(body)
						}
					} else {
						respBody = srv.handleProduce(body)
					}

					frame := make([]byte, 8+len(respBody))
					binary.BigEndian.PutUint32(frame[0:4], uint32(4+len(respBody)))
					binary.BigEndian.PutUint32(frame[4:8], uint32(corrID))
					copy(frame[8:], respBody)
					_, _ = conn.Write(frame)
				}
			}(c)
		}
	}()

	sink := NewKafkaSink()
	defer sink.Close()
	_ = sink.Init(context.Background(), map[string]any{"brokers": []string{srv.addr}})

	// First send hits error_code=3 metadata (must NOT cache negative metadata)
	r1 := AcquireRecord()
	r1.Target = "dyn.topic"
	r1.Key = []byte("part-key")
	r1.Value = []byte("m1")
	defer ReleaseRecord(r1)
	if _, err := sink.SendBatch(context.Background(), []*Record{r1}); err != nil {
		t.Fatal(err)
	}

	// Second send must re-fetch metadata and see 2 partitions!
	r2 := AcquireRecord()
	r2.Target = "dyn.topic"
	r2.Key = []byte("part-key")
	r2.Value = []byte("m2")
	defer ReleaseRecord(r2)
	if _, err := sink.SendBatch(context.Background(), []*Record{r2}); err != nil {
		t.Fatal(err)
	}

	metaCalls.Lock()
	totalMeta := callNum
	metaCalls.Unlock()
	if totalMeta < 2 {
		t.Fatalf("expected negative metadata NOT to be cached (metadata calls >= 2), got %d", totalMeta)
	}
}

func TestKafkaSink_PartialPartitionFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	portNum, _ := strconv.Atoi(portStr)
	srv := &mockKafkaServer{listener: ln, addr: ln.Addr().String(), host: host, port: int32(portNum), partitions: 2}

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				for {
					var lenBuf [4]byte
					if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
						return
					}
					reqLen := int(binary.BigEndian.Uint32(lenBuf[:]))
					req := make([]byte, reqLen)
					if _, err := io.ReadFull(conn, req); err != nil {
						return
					}
					apiKey := int16(binary.BigEndian.Uint16(req[0:2]))
					corrID := int32(binary.BigEndian.Uint32(req[4:8]))
					clientLen := int(int16(binary.BigEndian.Uint16(req[8:10])))
					body := req[10+clientLen:]

					var respBody []byte
					if apiKey == kafkaAPIMetadata {
						respBody = srv.handleMetadata(body)
					} else {
						// Fail ONLY partition 1, succeed partition 0
						off := 6
						topicCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
						off += 4
						var resp []byte
						resp = binary.BigEndian.AppendUint32(resp, uint32(topicCount))
						for i := 0; i < topicCount; i++ {
							tLen := int(int16(binary.BigEndian.Uint16(body[off : off+2])))
							off += 2
							topic := string(body[off : off+tLen])
							off += tLen
							partCount := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
							off += 4
							resp = binary.BigEndian.AppendUint16(resp, uint16(len(topic)))
							resp = append(resp, topic...)
							resp = binary.BigEndian.AppendUint32(resp, uint32(partCount))
							for j := 0; j < partCount; j++ {
								partID := int32(binary.BigEndian.Uint32(body[off : off+4]))
								off += 4
								setLen := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
								off += 4 + setLen
								var ec int16
								if partID == 1 {
									ec = 7
								}
								resp = binary.BigEndian.AppendUint32(resp, uint32(partID))
								resp = binary.BigEndian.AppendUint16(resp, uint16(ec))
								resp = binary.BigEndian.AppendUint64(resp, 0)
								resp = binary.BigEndian.AppendUint64(resp, 0)
							}
						}
						resp = binary.BigEndian.AppendUint32(resp, 0)
						respBody = resp
					}
					frame := make([]byte, 8+len(respBody))
					binary.BigEndian.PutUint32(frame[0:4], uint32(4+len(respBody)))
					binary.BigEndian.PutUint32(frame[4:8], uint32(corrID))
					copy(frame[8:], respBody)
					_, _ = conn.Write(frame)
				}
			}(c)
		}
	}()

	// Find two keys that hash to partition 0 and partition 1 under 2 partitions
	var keyP0, keyP1 []byte
	for i := 0; i < 100; i++ {
		k := []byte(fmt.Sprintf("k%d", i))
		p := crc32.ChecksumIEEE(k) % 2
		if p == 0 && keyP0 == nil {
			keyP0 = k
		} else if p == 1 && keyP1 == nil {
			keyP1 = k
		}
	}

	sink := NewKafkaSink()
	defer sink.Close()
	_ = sink.Init(context.Background(), map[string]any{"brokers": []string{srv.addr}})

	r0 := AcquireRecord()
	r0.Target = "partial.topic"
	r0.Key = keyP0
	r0.Value = []byte("p0")
	r1 := AcquireRecord()
	r1.Target = "partial.topic"
	r1.Key = keyP1
	r1.Value = []byte("p1")
	defer ReleaseRecord(r0)
	defer ReleaseRecord(r1)

	failed, err := sink.SendBatch(context.Background(), []*Record{r0, r1})
	if err == nil || len(failed) != 1 || failed[0] != r1 {
		t.Fatalf("expected ONLY partition 1 record (r1) returned as failed, got failed=%+v err=%v", failed, err)
	}
}

func generateSelfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}
}

func TestKafkaSink_TLS_SASL_And_Acks0(t *testing.T) {
	cert := generateSelfSignedCert(t)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	portNum, _ := strconv.Atoi(portStr)
	srv := &mockKafkaServer{listener: ln, addr: ln.Addr().String(), host: host, port: int32(portNum), partitions: 1}

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				authed := false
				for {
					var lenBuf [4]byte
					if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
						return
					}
					reqLen := int(binary.BigEndian.Uint32(lenBuf[:]))
					req := make([]byte, reqLen)
					if _, err := io.ReadFull(conn, req); err != nil {
						return
					}
					apiKey := int16(binary.BigEndian.Uint16(req[0:2]))
					corrID := int32(binary.BigEndian.Uint32(req[4:8]))
					clientLen := int(int16(binary.BigEndian.Uint16(req[8:10])))
					body := req[10+clientLen:]

					var respBody []byte
					switch apiKey {
					case kafkaAPISaslHandshake:
						respBody = binary.BigEndian.AppendUint16(respBody, 0)
						respBody = binary.BigEndian.AppendUint32(respBody, 1)
						respBody = binary.BigEndian.AppendUint16(respBody, 5)
						respBody = append(respBody, "PLAIN"...)
					case kafkaAPISaslAuth:
						aLen := int(binary.BigEndian.Uint32(body[0:4]))
						token := string(body[4 : 4+aLen])
						if token == "\x00alice\x00secret" {
							authed = true
							respBody = binary.BigEndian.AppendUint16(respBody, 0)
							respBody = binary.BigEndian.AppendUint16(respBody, 0xFFFF)
							respBody = binary.BigEndian.AppendUint32(respBody, 0)
						} else {
							respBody = binary.BigEndian.AppendUint16(respBody, 58)
							msg := "bad credentials"
							respBody = binary.BigEndian.AppendUint16(respBody, uint16(len(msg)))
							respBody = append(respBody, msg...)
							respBody = binary.BigEndian.AppendUint32(respBody, 0)
						}
					case kafkaAPIMetadata:
						if !authed {
							return
						}
						respBody = srv.handleMetadata(body)
					case kafkaAPIProduce:
						if !authed {
							return
						}
						acks := int16(binary.BigEndian.Uint16(body[0:2]))
						_ = srv.handleProduce(body)
						if acks == 0 {
							continue // No response for acks=0
						}
						respBody = srv.handleProduce(body)
					}

					frame := make([]byte, 8+len(respBody))
					binary.BigEndian.PutUint32(frame[0:4], uint32(4+len(respBody)))
					binary.BigEndian.PutUint32(frame[4:8], uint32(corrID))
					copy(frame[8:], respBody)
					_, _ = conn.Write(frame)
				}
			}(c)
		}
	}()

	sink := NewKafkaSink()
	defer sink.Close()
	_ = sink.Init(context.Background(), map[string]any{
		"brokers":                  []string{srv.addr},
		"tls":                      true,
		"tls_insecure_skip_verify": true,
		"sasl_username":            "alice",
		"sasl_password":            "secret",
		"acks":                     0,
	})

	if err := sink.Ping(context.Background()); err != nil {
		t.Fatalf("TLS+SASL Ping failed: %v", err)
	}
	r := AcquireRecord()
	r.Target = "tls.topic"
	r.Value = []byte("fire-and-forget")
	defer ReleaseRecord(r)
	if failed, err := sink.SendBatch(context.Background(), []*Record{r}); err != nil || len(failed) != 0 {
		t.Fatalf("TLS+SASL+acks=0 SendBatch failed: err=%v failed=%d", err, len(failed))
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(srv.Messages()) >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(srv.Messages()) != 1 {
		t.Fatalf("expected 1 message received on TLS+SASL server, got %d", len(srv.Messages()))
	}
}
