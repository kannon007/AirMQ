package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/kannon007/AirMQ/core"
)

// MockKafkaProducer demonstrates a custom in-process Kafka client alternative.
type MockKafkaProducer struct{}

func (k *MockKafkaProducer) SendMessage(topic, key string, payload []byte) error {
	log.Printf("[MockKafkaProducer] Forwarded -> Topic: %s | Key: %s | Size: %d bytes | Data: %s",
		topic, key, len(payload), string(payload))
	return nil
}

// startLocalMockKafka starts a minimal pure-Go TCP listener implementing Kafka Metadata (ApiKey 3)
// and Produce (ApiKey 0) responses so the example runs end-to-end without external Kafka.
func startLocalMockKafka() (addr string, produceBatches *atomic.Int64, closeFn func()) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("Failed to start local mock Kafka listener: %v", err)
	}
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	portNum, _ := strconv.Atoi(portStr)
	batches := &atomic.Int64{}

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				for {
					var lenBuf [4]byte
					if _, err := io.ReadFull(c, lenBuf[:]); err != nil {
						return
					}
					reqLen := int(binary.BigEndian.Uint32(lenBuf[:]))
					if reqLen < 10 || reqLen > 16*1024*1024 {
						return
					}
					req := make([]byte, reqLen)
					if _, err := io.ReadFull(c, req); err != nil {
						return
					}
					apiKey := int16(binary.BigEndian.Uint16(req[0:2]))
					corrID := int32(binary.BigEndian.Uint32(req[4:8]))
					clientLen := int(int16(binary.BigEndian.Uint16(req[8:10])))
					off := 10
					if clientLen > 0 {
						off += clientLen
					}
					body := req[off:]

					var respBody []byte
					switch apiKey {
					case 3: // Metadata v0
						respBody = buildMockMetadataResp(host, int32(portNum), body)
					case 0: // Produce v2
						batches.Add(1)
						respBody = buildMockProduceResp(body)
					default:
						return
					}

					frame := make([]byte, 8+len(respBody))
					binary.BigEndian.PutUint32(frame[0:4], uint32(4+len(respBody)))
					binary.BigEndian.PutUint32(frame[4:8], uint32(corrID))
					copy(frame[8:], respBody)
					if _, err := c.Write(frame); err != nil {
						return
					}
				}
			}(conn)
		}
	}()

	return ln.Addr().String(), batches, func() { _ = ln.Close() }
}

func buildMockMetadataResp(host string, port int32, body []byte) []byte {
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
	buf = binary.BigEndian.AppendUint32(buf, 1)
	buf = binary.BigEndian.AppendUint32(buf, 0)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(host)))
	buf = append(buf, host...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(port))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(topics)))
	for _, t := range topics {
		buf = binary.BigEndian.AppendUint16(buf, 0)
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(t)))
		buf = append(buf, t...)
		buf = binary.BigEndian.AppendUint32(buf, 1)
		buf = binary.BigEndian.AppendUint16(buf, 0)
		buf = binary.BigEndian.AppendUint32(buf, 0)
		buf = binary.BigEndian.AppendUint32(buf, 0)
		buf = binary.BigEndian.AppendUint32(buf, 1)
		buf = binary.BigEndian.AppendUint32(buf, 0)
		buf = binary.BigEndian.AppendUint32(buf, 1)
		buf = binary.BigEndian.AppendUint32(buf, 0)
	}
	return buf
}

func buildMockProduceResp(body []byte) []byte {
	off := 6 // acks(2) + timeout(4)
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
			partID := binary.BigEndian.Uint32(body[off : off+4])
			off += 4
			setLen := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
			off += 4 + setLen
			resp = binary.BigEndian.AppendUint32(resp, partID)
			resp = binary.BigEndian.AppendUint16(resp, 0)  // error_code = 0
			resp = binary.BigEndian.AppendUint64(resp, 0)  // base_offset
			resp = binary.BigEndian.AppendUint64(resp, ^uint64(0))
		}
	}
	resp = binary.BigEndian.AppendUint32(resp, 0) // throttle_time_ms
	return resp
}

func allocFreeAddr() string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("Failed to allocate free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func main() {
	// Mode A: Built-in pure-Go (CGO_ENABLED=0) Kafka Wire streaming pipeline against local mock Kafka TCP listener
	mockKafkaAddr, produceBatches, closeMockKafka := startLocalMockKafka()
	defer closeMockKafka()

	spoolDir, err := os.MkdirTemp("", "airmq-kafka-spool-*")
	if err != nil {
		log.Fatalf("Failed to create temp spool dir: %v", err)
	}
	defer os.RemoveAll(spoolDir)

	addrA := allocFreeAddr()
	brokerWithPipeline, err := core.NewBroker(
		core.WithTCP(addrA),
		core.WithMemoryStore(),
		core.WithMulticore(false),
		core.WithPipeline("kafka", map[string]any{
			"brokers": []string{mockKafkaAddr},
			"topic":   "iot_raw_telemetry",
		}, []string{"telemetry/#", "events/#"}, spoolDir),
		core.WithPipelineSpool(10, 20, 5),
	)
	if err != nil {
		log.Fatalf("Failed to initialize broker (built-in Kafka pipeline): %v", err)
	}

	go func() {
		log.Printf("MQTT Broker (Mode A: pure-Go Kafka Wire pipeline -> %s) listening on %s", mockKafkaAddr, addrA)
		_ = brokerWithPipeline.Start()
	}()
	readyCtxA, readyCancelA := context.WithTimeout(context.Background(), 5*time.Second)
	if err := brokerWithPipeline.WaitReady(readyCtxA); err != nil {
		readyCancelA()
		log.Fatalf("Broker A failed to become ready: %v", err)
	}
	readyCancelA()

	for i := 1; i <= 5; i++ {
		payload := []byte(`{"device":"dev-001","temp":26.4}`)
		if err := brokerWithPipeline.Publish("telemetry/devices/dev-001/temp", payload, 0, false); err != nil {
			log.Fatalf("Publish failed: %v", err)
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && produceBatches.Load() == 0 {
		time.Sleep(20 * time.Millisecond)
	}
	status := brokerWithPipeline.GetPipelineStatus()
	log.Printf(">>> Mode A Pipeline delivered batches=%d status=%+v", produceBatches.Load(), status)

	ctxA, cancelA := context.WithTimeout(context.Background(), 2*time.Second)
	_ = brokerWithPipeline.Stop(ctxA)
	cancelA()

	// Mode B: Custom in-process Subscribe + enrichment + forwarding
	addrB := allocFreeAddr()
	brokerCustom, err := core.NewBroker(
		core.WithTCP(addrB),
		core.WithMemoryStore(),
		core.WithMulticore(false),
	)
	if err != nil {
		log.Fatalf("Failed to initialize broker (Mode B): %v", err)
	}

	kafkaProducer := &MockKafkaProducer{}
	unsub, err := brokerCustom.Subscribe("telemetry/#", 0, func(topic string, payload []byte) {
		partitionKey := "dev-001"
		var event map[string]any
		if err := json.Unmarshal(payload, &event); err == nil {
			event["_broker_recv_time"] = time.Now().UnixMilli()
			if transformed, err := json.Marshal(event); err == nil {
				payload = transformed
			}
		}
		_ = kafkaProducer.SendMessage("kafka_sensor_stream", partitionKey, payload)
	})
	if err != nil {
		log.Fatalf("Subscribe failed: %v", err)
	}
	defer unsub()

	go func() {
		log.Printf("MQTT Broker (Mode B: in-process custom Kafka forwarder) listening on %s", addrB)
		_ = brokerCustom.Start()
	}()
	readyCtxB, readyCancelB := context.WithTimeout(context.Background(), 5*time.Second)
	if err := brokerCustom.WaitReady(readyCtxB); err != nil {
		readyCancelB()
		log.Fatalf("Broker B failed to become ready: %v", err)
	}
	readyCancelB()

	if err := brokerCustom.Publish("telemetry/devices/dev-001/temperature", []byte(`{"temp":28.5,"hum":65}`), 0, false); err != nil {
		log.Fatalf("Publish failed: %v", err)
	}

	time.Sleep(100 * time.Millisecond)
	ctxB, cancelB := context.WithTimeout(context.Background(), 2*time.Second)
	_ = brokerCustom.Stop(ctxB)
	cancelB()
}
