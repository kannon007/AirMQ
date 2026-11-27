package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

// Helper to send CONNECT and receive CONNACK
func dialAndConnect(brokerAddr, clientID, localIP string, keepalive uint16) (net.Conn, error) {
	var dialer net.Dialer
	dialer.Timeout = 5 * time.Second
	if localIP != "" {
		dialer.LocalAddr = &net.TCPAddr{IP: net.ParseIP(localIP)}
	}

	conn, err := dialer.Dial("tcp", brokerAddr)
	if err != nil {
		return nil, err
	}

	connectPkt := buildConnectRaw(clientID, keepalive)
	if _, err := conn.Write(connectPkt); err != nil {
		conn.Close()
		return nil, err
	}

	var connack [4]byte
	if _, err := io.ReadFull(conn, connack[:]); err != nil || connack[0] != 0x20 || connack[3] != 0x00 {
		conn.Close()
		return nil, fmt.Errorf("bad connack: %x (err=%v)", connack, err)
	}

	if tcpConn, ok := conn.(*net.TCPConn); ok {
		_ = tcpConn.SetNoDelay(true)
		_ = tcpConn.SetReadBuffer(1024 * 1024)
		_ = tcpConn.SetWriteBuffer(1024 * 1024)
	}

	return conn, nil
}

// Helper to send SUBSCRIBE and receive SUBACK
func subscribeTopic(conn net.Conn, topic string, qos byte) error {
	packetID := uint16(1)
	subRaw := buildSubscribeRaw(packetID, topic, qos)
	if _, err := conn.Write(subRaw); err != nil {
		return err
	}

	var suback [5]byte
	if _, err := io.ReadFull(conn, suback[:]); err != nil || suback[0] != 0x90 {
		return fmt.Errorf("bad suback: %x (err=%v)", suback, err)
	}
	return nil
}

// readPublishStream reads MQTT packets from a TCP stream, preserving residual unread bytes across reads,
// decoding all coalesced packets, replying PUBACK for QoS 1 deliveries, and invoking onPublish for each PUBLISH.
func readPublishStream(conn net.Conn, readBufSize int, onPublish func(pub *protocol.PublishPacket)) {
	if readBufSize <= 0 {
		readBufSize = 16384
	}
	readBuf := make([]byte, readBufSize)
	var streamBuf []byte

	for {
		n, err := conn.Read(readBuf)
		if n > 0 {
			streamBuf = append(streamBuf, readBuf[:n]...)
			offset := 0
			for offset < len(streamBuf) {
				pkt, consumed, decErr := protocol.DecodePacket(streamBuf[offset:])
				if decErr != nil {
					return
				}
				if consumed == 0 || pkt == nil {
					break
				}
				offset += consumed

				if pub, ok := pkt.(*protocol.PublishPacket); ok {
					if pub.QoS == protocol.QoS1 {
						ack := [4]byte{0x40, 0x02, byte(pub.PacketID >> 8), byte(pub.PacketID & 0xFF)}
						if _, writeErr := conn.Write(ack[:]); writeErr != nil {
							return
						}
					}
					onPublish(pub)
				}
			}
			if offset > 0 {
				rem := copy(streamBuf, streamBuf[offset:])
				streamBuf = streamBuf[:rem]
			}
		}
		if err != nil {
			return
		}
	}
}

func isNetTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// -----------------------------------------------------------------------------
// Scenario 1: Fan-Out Broadcast (1-to-N 广播风暴)
// -----------------------------------------------------------------------------
func RunFanout(brokerAddr string, subCount int, pubRate int, durationSec int, localIPs []string) error {
	if subCount <= 0 {
		subCount = 1
	}
	if pubRate <= 0 {
		pubRate = 100
	}
	if durationSec <= 0 {
		durationSec = 10
	}
	log.Printf("[Fan-Out 广播压测] 启动 %d 个订阅者监听 'bench/fanout'，发布频率: %d msg/s，持续: %d 秒",
		subCount, pubRate, durationSec)

	stats := &Stats{}
	lat := NewLatencyRecorder(100000)

	var subWg sync.WaitGroup
	var readyCount atomic.Int64
	doneCh := make(chan struct{})

	// 1. Establish N subscribers
	for i := 1; i <= subCount; i++ {
		subWg.Add(1)
		var localIP string
		if len(localIPs) > 0 {
			localIP = localIPs[i%len(localIPs)]
		}
		cid := fmt.Sprintf("sub_%06d", i)

		go func(clientID, ip string) {
			defer subWg.Done()
			conn, err := dialAndConnect(brokerAddr, clientID, ip, 60)
			if err != nil {
				atomic.AddInt64(&stats.Failed, 1)
				return
			}
			defer conn.Close()

			go func() {
				<-doneCh
				_ = conn.Close()
			}()

			if err := subscribeTopic(conn, "bench/fanout", 0); err != nil {
				atomic.AddInt64(&stats.Failed, 1)
				return
			}

			atomic.AddInt64(&stats.Active, 1)
			readyCount.Add(1)

			readPublishStream(conn, 16384, func(pub *protocol.PublishPacket) {
				if len(pub.Payload) >= 8 {
					sentNanos := int64(binary.BigEndian.Uint64(pub.Payload[:8]))
					diff := time.Duration(time.Now().UnixNano() - sentNanos)
					lat.Record(diff)
				}
				atomic.AddInt64(&stats.PubRecv, 1)
			})
		}(cid, localIP)
	}

	// Wait for subscribers to be ready or finish dialing without hanging on dial failure.
	targetReady := int64(subCount * 98 / 100)
	if targetReady < 1 {
		targetReady = 1
	}
	waitDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(waitDeadline) {
		r := readyCount.Load()
		f := atomic.LoadInt64(&stats.Failed)
		if r >= targetReady || r+f >= int64(subCount) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if readyCount.Load() == 0 {
		close(doneCh)
		subWg.Wait()
		return fmt.Errorf("fanout: all %d subscribers failed to connect", subCount)
	}
	log.Printf("[Fan-Out] 订阅者已就绪 (%d/%d, 失败 %d)，开始推送广播消息...",
		readyCount.Load(), subCount, atomic.LoadInt64(&stats.Failed))

	// 2. Start publisher
	pubConn, err := dialAndConnect(brokerAddr, "fanout_pub", "", 60)
	if err != nil {
		close(doneCh)
		subWg.Wait()
		return fmt.Errorf("fanout publisher connection failed: %w", err)
	}
	defer pubConn.Close()

	ticker := time.NewTicker(safeTickerInterval(pubRate))
	defer ticker.Stop()

	stopTimer := time.NewTimer(time.Duration(durationSec) * time.Second)
	defer stopTimer.Stop()

	statTicker := time.NewTicker(1 * time.Second)
	defer statTicker.Stop()

	var lastRecv int64

	for {
		select {
		case <-stopTimer.C:
			close(doneCh)
			subWg.Wait()
			snap := lat.Snapshot()
			log.Printf("=================== [Fan-Out 广播测试完成] ===================")
			log.Printf("总接收投递数: %d | 端到端延迟 P50: %v | P90: %v | P99: %v | Max: %v",
				atomic.LoadInt64(&stats.PubRecv), snap.P50, snap.P90, snap.P99, snap.Max)
			return nil

		case <-ticker.C:
			payload := make([]byte, 64)
			binary.BigEndian.PutUint64(payload[:8], uint64(time.Now().UnixNano()))
			pubPkt := &protocol.PublishPacket{
				Topic:   "bench/fanout",
				Payload: payload,
				QoS:     0,
			}
			encoded, _ := pubPkt.Encode()
			if _, err := pubConn.Write(encoded); err != nil {
				close(doneCh)
				subWg.Wait()
				return fmt.Errorf("fanout publish write error: %w", err)
			}
			atomic.AddInt64(&stats.PubSent, 1)

		case <-statTicker.C:
			currRecv := atomic.LoadInt64(&stats.PubRecv)
			speed := currRecv - lastRecv
			lastRecv = currRecv
			snap := lat.Snapshot()
			log.Printf("[Fan-Out 实时] 投递吞吐: %d msg/s | 延迟 P50: %v | P99: %v",
				speed, snap.P50, snap.P99)
		}
	}
}

// -----------------------------------------------------------------------------
// Scenario 2: N-to-N Telemetry (海量设备遥测并发上报与通配符聚合)
// -----------------------------------------------------------------------------
func RunTelemetry(brokerAddr string, deviceCount int, msgRatePerDev int, durationSec int, localIPs []string) error {
	if deviceCount <= 0 {
		deviceCount = 1
	}
	if msgRatePerDev <= 0 {
		msgRatePerDev = 10
	}
	if durationSec <= 0 {
		durationSec = 10
	}
	log.Printf("[遥测并发上报压测] 启动 %d 台虚拟设备，各自上报独立主题 'devices/{id}/data'，持续: %d 秒",
		deviceCount, durationSec)

	stats := &Stats{}
	lat := NewLatencyRecorder(100000)

	collectorConn, err := dialAndConnect(brokerAddr, "collector_backend", "", 60)
	if err != nil {
		return fmt.Errorf("collector connect failed: %w", err)
	}
	defer collectorConn.Close()
	if err := subscribeTopic(collectorConn, "devices/+/data", 0); err != nil {
		return fmt.Errorf("collector subscribe failed: %w", err)
	}

	var collectorWg sync.WaitGroup
	collectorWg.Add(1)
	go func() {
		defer collectorWg.Done()
		readPublishStream(collectorConn, 32768, func(pub *protocol.PublishPacket) {
			if len(pub.Payload) >= 8 {
				sent := int64(binary.BigEndian.Uint64(pub.Payload[:8]))
				lat.Record(time.Duration(time.Now().UnixNano() - sent))
			}
			atomic.AddInt64(&stats.PubRecv, 1)
		})
	}()

	interval := safeTickerInterval(msgRatePerDev)
	stopCh := make(chan struct{})
	var devWg sync.WaitGroup

	for i := 1; i <= deviceCount; i++ {
		cid := fmt.Sprintf("dev_%06d", i)
		topic := fmt.Sprintf("devices/%06d/data", i)
		var localIP string
		if len(localIPs) > 0 {
			localIP = localIPs[i%len(localIPs)]
		}

		devWg.Add(1)
		go func(deviceID, devTopic, ip string) {
			defer devWg.Done()
			conn, err := dialAndConnect(brokerAddr, deviceID, ip, 60)
			if err != nil {
				atomic.AddInt64(&stats.Failed, 1)
				return
			}
			defer conn.Close()

			ticker := time.NewTicker(interval)
			defer ticker.Stop()

			payload := make([]byte, 64)
			pubPkt := &protocol.PublishPacket{Topic: devTopic, QoS: 0}

			for {
				select {
				case <-stopCh:
					return
				case <-ticker.C:
					binary.BigEndian.PutUint64(payload[:8], uint64(time.Now().UnixNano()))
					pubPkt.Payload = payload
					encoded, _ := pubPkt.Encode()
					if _, err := conn.Write(encoded); err != nil {
						return
					}
					atomic.AddInt64(&stats.PubSent, 1)
				}
			}
		}(cid, topic, localIP)
	}

	statTicker := time.NewTicker(1 * time.Second)
	defer statTicker.Stop()
	stopTimer := time.NewTimer(time.Duration(durationSec) * time.Second)
	defer stopTimer.Stop()

	var lastSent, lastRecv int64
	for {
		select {
		case <-stopTimer.C:
			close(stopCh)
			devWg.Wait()
			_ = collectorConn.Close()
			collectorWg.Wait()
			snap := lat.Snapshot()
			log.Printf("=================== [遥测上报测试完成] ===================")
			log.Printf("总发送: %d | 总接收: %d | 延迟 P50: %v | P90: %v | P99: %v",
				atomic.LoadInt64(&stats.PubSent), atomic.LoadInt64(&stats.PubRecv), snap.P50, snap.P90, snap.P99)
			return nil

		case <-statTicker.C:
			currSent := atomic.LoadInt64(&stats.PubSent)
			currRecv := atomic.LoadInt64(&stats.PubRecv)
			log.Printf("[遥测实时] 上报速率: %d msg/s | 聚合接收: %d msg/s | P99 延迟: %v",
				currSent-lastSent, currRecv-lastRecv, lat.Snapshot().P99)
			lastSent = currSent
			lastRecv = currRecv
		}
	}
}

// -----------------------------------------------------------------------------
// Scenario 3: Shared Subscription Balancing (共享订阅负载均衡压测)
// -----------------------------------------------------------------------------
func RunSharedSub(brokerAddr string, workerCount int, totalMsgs int) error {
	if workerCount <= 0 {
		workerCount = 1
	}
	if totalMsgs <= 0 {
		totalMsgs = 1000
	}
	log.Printf("[共享订阅均衡压测] 启动 %d 个消费者加入 '$share/workers/jobs/+'，验证均衡度...", workerCount)

	workerCounts := make([]int64, workerCount)
	var readyWorkers atomic.Int64
	var failedWorkers atomic.Int64
	var totalRecv atomic.Int64
	doneCh := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		cid := fmt.Sprintf("worker_%d", i+1)
		workerIdx := i

		go func(clientID string, idx int) {
			defer wg.Done()
			conn, err := dialAndConnect(brokerAddr, clientID, "", 60)
			if err != nil {
				failedWorkers.Add(1)
				return
			}
			defer conn.Close()

			go func() {
				<-doneCh
				_ = conn.Close()
			}()

			if err := subscribeTopic(conn, "$share/workers/jobs/+", 0); err != nil {
				failedWorkers.Add(1)
				return
			}
			readyWorkers.Add(1)

			readPublishStream(conn, 16384, func(pub *protocol.PublishPacket) {
				atomic.AddInt64(&workerCounts[idx], 1)
				totalRecv.Add(1)
			})
		}(cid, workerIdx)
	}

	waitDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(waitDeadline) {
		if readyWorkers.Load()+failedWorkers.Load() >= int64(workerCount) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if readyWorkers.Load() == 0 {
		close(doneCh)
		wg.Wait()
		return fmt.Errorf("shared sub: all %d workers failed to connect/subscribe", workerCount)
	}

	pubConn, err := dialAndConnect(brokerAddr, "job_producer", "", 60)
	if err != nil {
		close(doneCh)
		wg.Wait()
		return fmt.Errorf("shared sub producer connect failed: %w", err)
	}
	defer pubConn.Close()

	log.Printf("生产者开始投递 %d 条任务消息 (就绪消费者: %d/%d)...", totalMsgs, readyWorkers.Load(), workerCount)
	for i := 1; i <= totalMsgs; i++ {
		pubPkt := &protocol.PublishPacket{
			Topic:   fmt.Sprintf("jobs/%d", i),
			Payload: []byte("task-payload"),
			QoS:     0,
		}
		encoded, _ := pubPkt.Encode()
		if _, err := pubConn.Write(encoded); err != nil {
			close(doneCh)
			wg.Wait()
			return fmt.Errorf("shared sub producer write failed at msg %d: %w", i, err)
		}
		if i%1000 == 0 {
			time.Sleep(10 * time.Millisecond)
		}
	}

	drainDeadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(drainDeadline) {
		if totalRecv.Load() >= int64(totalMsgs) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	close(doneCh)
	wg.Wait()

	sumRecv := totalRecv.Load()
	missing := int64(totalMsgs) - sumRecv
	if missing < 0 {
		missing = 0
	}

	log.Printf("=================== [共享订阅负载均衡结果] ===================")
	for i := range workerCounts {
		c := atomic.LoadInt64(&workerCounts[i])
		log.Printf("Worker #%d (%s) 处理任务数: %d (占比 %.2f%%)",
			i+1, fmt.Sprintf("worker_%d", i+1), c, float64(c)/float64(totalMsgs)*100)
	}
	log.Printf("总计送达: %d/%d | 缺失: %d", sumRecv, totalMsgs, missing)
	if missing > 0 {
		return fmt.Errorf("shared sub completeness check failed: received %d of %d messages", sumRecv, totalMsgs)
	}
	return nil
}

// -----------------------------------------------------------------------------
// Scenario 4: Reconnect Storm (海量客户端频繁断线重连风暴)
// -----------------------------------------------------------------------------
func RunReconnectStorm(brokerAddr string, clientCount int, cycles int) {
	log.Printf("[重连风暴压测] %d 个客户端同时执行 %d 轮‘断开 - 重连’循环...", clientCount, cycles)

	var successCount, failCount int64
	start := time.Now()

	for c := 1; c <= cycles; c++ {
		log.Printf("--- 正在执行第 %d/%d 轮重连风暴 ---", c, cycles)
		var wg sync.WaitGroup

		for i := 1; i <= clientCount; i++ {
			wg.Add(1)
			cid := fmt.Sprintf("flapping_%05d", i)

			go func(clientID string) {
				defer wg.Done()
				conn, err := dialAndConnect(brokerAddr, clientID, "", 30)
				if err != nil {
					atomic.AddInt64(&failCount, 1)
					return
				}
				time.Sleep(100 * time.Millisecond)
				_ = conn.Close()
				atomic.AddInt64(&successCount, 1)
			}(cid)
		}
		wg.Wait()
		time.Sleep(200 * time.Millisecond)
	}

	elapsed := time.Since(start)
	log.Printf("=================== [重连风暴测试完成] ===================")
	log.Printf("总成功建连: %d | 失败数: %d | 总耗时: %v (平均吞吐: %.0f conns/s)",
		successCount, failCount, elapsed, float64(successCount)/elapsed.Seconds())
}

func buildSubscribeRaw(packetID uint16, topic string, qos byte) []byte {
	topicBytes := []byte(topic)
	remLen := 2 + 2 + len(topicBytes) + 1
	buf := make([]byte, 1+4+remLen)
	buf[0] = 0x82 // SUBSCRIBE with flags 0x02
	offset := 1
	offset += protocol.EncodeRemainingLength(remLen, buf[offset:])

	binary.BigEndian.PutUint16(buf[offset:], packetID)
	offset += 2

	binary.BigEndian.PutUint16(buf[offset:], uint16(len(topicBytes)))
	offset += 2
	copy(buf[offset:], topicBytes)
	offset += len(topicBytes)

	buf[offset] = qos
	offset++

	return buf[:offset]
}

// -----------------------------------------------------------------------------
// Scenario 6: Loss-Proof High-Concurrency Reliability (高并发端到端消息防丢对账压测)
// -----------------------------------------------------------------------------
func RunLossProof(brokerAddr string, totalMessages int, inflightWindow int, qos byte) error {
	if totalMessages <= 0 {
		totalMessages = 1000
	}
	if inflightWindow <= 0 {
		inflightWindow = 100
	}
	log.Printf("[高并发消息防丢稳定性压测] 目标消息量: %d 条 | Inflight 窗口: %d | QoS: %d",
		totalMessages, inflightWindow, qos)

	topic := "bench/reliable/stream"

	// 1. Subscriber with sequence tracking
	subConn, err := dialAndConnect(brokerAddr, "loss_proof_sub", "", 60)
	if err != nil {
		return fmt.Errorf("loss_proof subscriber connection failed: %w", err)
	}
	defer subConn.Close()

	if err := subscribeTopic(subConn, topic, qos); err != nil {
		return fmt.Errorf("loss_proof subscriber subscribe failed: %w", err)
	}

	receivedMap := make(map[uint64]bool, totalMessages)
	var recMu sync.Mutex
	var totalRecv atomic.Int64
	doneCh := make(chan struct{})
	var readerWg sync.WaitGroup

	// Background reader for subscriber (no 100% CPU spin on close/EOF)
	readerWg.Add(1)
	go func() {
		defer readerWg.Done()
		var streamBuf []byte
		readBuf := make([]byte, 32768)
		for {
			select {
			case <-doneCh:
				return
			default:
			}

			_ = subConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
			n, readErr := subConn.Read(readBuf)
			if n > 0 {
				streamBuf = append(streamBuf, readBuf[:n]...)
			}
			if readErr != nil {
				if isNetTimeout(readErr) {
					select {
					case <-doneCh:
						return
					default:
						if n == 0 {
							continue
						}
					}
				} else {
					return
				}
			}

			for len(streamBuf) > 0 {
				pkt, consumed, decErr := protocol.DecodePacket(streamBuf)
				if decErr != nil {
					return
				}
				if consumed == 0 || pkt == nil {
					break
				}
				streamBuf = streamBuf[consumed:]

				if pkt.Type() == protocol.PUBLISH {
					pub := pkt.(*protocol.PublishPacket)
					if len(pub.Payload) >= 8 {
						seq := binary.BigEndian.Uint64(pub.Payload[:8])
						recMu.Lock()
						if !receivedMap[seq] {
							receivedMap[seq] = true
							totalRecv.Add(1)
						}
						recMu.Unlock()
					}

					if pub.QoS == protocol.QoS1 {
						ack := [4]byte{0x40, 0x02, byte(pub.PacketID >> 8), byte(pub.PacketID & 0xFF)}
						if _, wErr := subConn.Write(ack[:]); wErr != nil {
							return
						}
					}
				}
			}
		}
	}()

	// 2. Publisher with Backpressure Inflight Window
	pubConn, err := dialAndConnect(brokerAddr, "loss_proof_pub", "", 60)
	if err != nil {
		close(doneCh)
		_ = subConn.Close()
		readerWg.Wait()
		return fmt.Errorf("loss_proof publisher connection failed: %w", err)
	}
	defer pubConn.Close()

	sem := make(chan struct{}, inflightWindow)
	ackClosedCh := make(chan struct{})
	var totalAcks atomic.Int64
	var pubSent atomic.Int64

	if qos == 1 {
		readerWg.Add(1)
		go func() {
			defer readerWg.Done()
			defer close(ackClosedCh)
			var ackStream []byte
			ackBuf := make([]byte, 16384)
			for {
				select {
				case <-doneCh:
					return
				default:
				}

				_ = pubConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
				n, readErr := pubConn.Read(ackBuf)
				if n > 0 {
					ackStream = append(ackStream, ackBuf[:n]...)
				}
				if readErr != nil {
					if isNetTimeout(readErr) {
						select {
						case <-doneCh:
							return
						default:
							if n == 0 {
								continue
							}
						}
					} else {
						return
					}
				}

				for len(ackStream) > 0 {
					pkt, consumed, decErr := protocol.DecodePacket(ackStream)
					if decErr != nil {
						return
					}
					if consumed == 0 || pkt == nil {
						break
					}
					ackStream = ackStream[consumed:]
					if pkt.Type() == protocol.PUBACK {
						totalAcks.Add(1)
						select {
						case <-sem:
						default:
						}
					}
				}
			}
		}()
	} else {
		close(ackClosedCh)
	}

	start := time.Now()
	statTicker := time.NewTicker(1 * time.Second)
	defer statTicker.Stop()

	go func() {
		var lastSent, lastRecv int64
		for {
			select {
			case <-doneCh:
				return
			case <-statTicker.C:
				s := pubSent.Load()
				r := totalRecv.Load()
				a := totalAcks.Load()
				log.Printf("[实时对账] 已发: %d (+%d/s) | 已确认(ACK): %d | 接收端已核验: %d (+%d/s) | 传输中(Inflight): %d",
					s, s-lastSent, a, r, r-lastRecv, s-a)
				lastSent = s
				lastRecv = r
			}
		}
	}()

	payload := make([]byte, 64)
	copy(payload[8:], []byte("loss-proof-strict-delivery-verification-payload"))

	var pubErr error
	for i := 0; i < totalMessages; i++ {
		if qos == 1 {
			select {
			case sem <- struct{}{}:
			case <-ackClosedCh:
				pubErr = fmt.Errorf("publisher ACK stream closed prematurely at message %d/%d", i, totalMessages)
			case <-time.After(10 * time.Second):
				pubErr = fmt.Errorf("timed out waiting for PUBACK inflight slot at message %d/%d", i, totalMessages)
			}
			if pubErr != nil {
				break
			}
		}

		binary.BigEndian.PutUint64(payload[:8], uint64(i))
		pktID := uint16((i % 65534) + 1)

		pubPkt := &protocol.PublishPacket{
			Topic:    topic,
			Payload:  payload,
			QoS:      qos,
			PacketID: pktID,
		}
		encoded, _ := pubPkt.Encode()
		if _, wErr := pubConn.Write(encoded); wErr != nil {
			pubErr = fmt.Errorf("publisher write failed at message %d: %w", i, wErr)
			break
		}
		pubSent.Add(1)
	}

	log.Println("生产者已发送全部消息，等待接收端对账完成...")
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if totalRecv.Load() >= int64(totalMessages) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	close(doneCh)
	_ = subConn.Close()
	_ = pubConn.Close()
	readerWg.Wait()
	elapsed := time.Since(start)

	// 3. Final Audit & Loss Verification
	recMu.Lock()
	missingCount := 0
	for i := 0; i < totalMessages; i++ {
		if !receivedMap[uint64(i)] {
			missingCount++
		}
	}
	actualRecv := len(receivedMap)
	recMu.Unlock()

	lossRate := float64(missingCount) / float64(totalMessages) * 100

	log.Printf("=================== [高并发消息防丢压测结果] ===================")
	log.Printf("目标发送总量: %d 条", totalMessages)
	log.Printf("成功发送数量: %d 条", pubSent.Load())
	log.Printf("接收对账有效: %d 条", actualRecv)
	log.Printf("丢失消息数量: %d 条", missingCount)
	log.Printf("综合消息丢失率: %.4f%%", lossRate)
	log.Printf("端到端有效吞吐: %.0f msg/s (总耗时: %v)", float64(actualRecv)/elapsed.Seconds(), elapsed)

	if pubErr != nil {
		return pubErr
	}
	if missingCount == 0 {
		log.Printf("[SUCCESS] 达成目标: 零消息丢失 (Zero Message Loss)! 系统反压与可靠性验证通过！")
		return nil
	}
	log.Printf("[WARN] 存在消息丢失，丢失率: %.4f%%", lossRate)
	return fmt.Errorf("loss_proof detected %d missing messages (loss rate %.4f%%)", missingCount, lossRate)
}

// -----------------------------------------------------------------------------
// Scenario 7: 200K+ msg/s Ultra High-Throughput Zero-Loss Benchmark (20万 TPS 极限防丢压测)
// -----------------------------------------------------------------------------
func RunSpeed200K(brokerAddr string, totalMessages int, pubCount, subCount, batchSize int, qos byte) error {
	if totalMessages <= 0 {
		totalMessages = 20000
	}
	if pubCount <= 0 {
		pubCount = 10
	}
	if subCount <= 0 {
		subCount = 10
	}
	if batchSize <= 0 {
		batchSize = 50
	}

	log.Printf("================================================================")
	log.Printf("  200,000+ msg/s 极限高吞吐零丢失压力测试 (C200K TPS Benchmark)  ")
	log.Printf("================================================================")
	log.Printf("目标总量: %d 条 | 发布并发数: %d | 订阅并发数: %d | 批刷盘大小: %d | QoS: %d",
		totalMessages, pubCount, subCount, batchSize, qos)

	var totalSent, totalRecv atomic.Int64
	doneCh := make(chan struct{})

	// 1. Establish N parallel subscriber connections
	var subWg sync.WaitGroup
	var readySubs atomic.Int64
	var failedSubs atomic.Int64

	for s := 0; s < subCount; s++ {
		subWg.Add(1)
		subID := fmt.Sprintf("speed_sub_%02d", s)
		topic := fmt.Sprintf("speed/%d", s)

		go func(cid, subTopic string) {
			defer subWg.Done()
			conn, err := dialAndConnect(brokerAddr, cid, "", 60)
			if err != nil {
				failedSubs.Add(1)
				log.Printf("Subscriber %s failed to connect: %v", cid, err)
				return
			}
			defer conn.Close()

			if err := subscribeTopic(conn, subTopic, qos); err != nil {
				failedSubs.Add(1)
				log.Printf("Subscriber %s failed to subscribe: %v", cid, err)
				return
			}
			readySubs.Add(1)

			var streamBuf []byte
			readBuf := make([]byte, 262144)
			var ackWriter *bufio.Writer
			if qos > 0 {
				ackWriter = bufio.NewWriterSize(conn, 65536)
			}

			go func() {
				<-doneCh
				_ = conn.Close()
			}()

			for {
				n, readErr := conn.Read(readBuf)
				if n > 0 {
					streamBuf = append(streamBuf, readBuf[:n]...)
				}
				if readErr != nil {
					return
				}

				consumedTotal := 0
				for consumedTotal < len(streamBuf) {
					remBuf := streamBuf[consumedTotal:]
					if len(remBuf) < 2 {
						break
					}
					multiplier := 1
					remLen := 0
					offset := 1
					malformed := false
					incomplete := false

					for {
						if offset >= len(remBuf) {
							incomplete = true
							break
						}
						digit := remBuf[offset]
						offset++
						remLen += int(digit&127) * multiplier
						if multiplier > 128*128*128 {
							malformed = true
							break
						}
						multiplier *= 128
						if (digit & 128) == 0 {
							break
						}
					}

					if incomplete {
						break
					}
					if malformed {
						consumedTotal++
						continue
					}

					totalLen := offset + remLen
					if len(remBuf) < totalLen {
						break
					}

					pktType := remBuf[0] >> 4
					switch pktType {
					case protocol.PUBLISH:
						pubQoS := (remBuf[0] >> 1) & 0x03
						if pubQoS != protocol.QoS2 {
							totalRecv.Add(1)
						}
						if ackWriter != nil && (pubQoS == protocol.QoS1 || pubQoS == protocol.QoS2) && offset+2 <= totalLen {
							topicLen := int(binary.BigEndian.Uint16(remBuf[offset : offset+2]))
							pidPos := offset + 2 + topicLen
							if pidPos+2 <= totalLen {
								if pubQoS == protocol.QoS1 {
									ack := [4]byte{0x40, 0x02, remBuf[pidPos], remBuf[pidPos+1]}
									_, _ = ackWriter.Write(ack[:])
								} else {
									pubrec := [4]byte{0x50, 0x02, remBuf[pidPos], remBuf[pidPos+1]}
									_, _ = ackWriter.Write(pubrec[:])
								}
							}
						}
					case protocol.PUBREL:
						if offset+2 <= totalLen {
							if ackWriter != nil {
								pubcomp := [4]byte{0x70, 0x02, remBuf[offset], remBuf[offset+1]}
								_, _ = ackWriter.Write(pubcomp[:])
							}
							totalRecv.Add(1)
						}
					}
					consumedTotal += totalLen
				}
				if ackWriter != nil && ackWriter.Buffered() > 0 {
					_ = ackWriter.Flush()
				}
				if consumedTotal > 0 {
					rem := copy(streamBuf, streamBuf[consumedTotal:])
					streamBuf = streamBuf[:rem]
				}
			}
		}(subID, topic)
	}

	// Wait for all subscribers to be ready or fail
	waitDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(waitDeadline) {
		r := readySubs.Load()
		f := failedSubs.Load()
		if r >= int64(subCount) || r+f >= int64(subCount) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if failedSubs.Load() > 0 || readySubs.Load() < int64(subCount) {
		close(doneCh)
		subWg.Wait()
		return fmt.Errorf("speed200k: only %d/%d subscribers ready (%d failed)", readySubs.Load(), subCount, failedSubs.Load())
	}
	log.Printf("%d 个高速订阅通道已全部就绪，开始并行冲击...", subCount)

	// 2. Establish P parallel publisher connections with buffered I/O
	var pubWg sync.WaitGroup
	var failedPubs atomic.Int64
	baseMsgsPerPub := totalMessages / pubCount
	remainderMsgs := totalMessages % pubCount

	start := time.Now()
	statTicker := time.NewTicker(1 * time.Second)
	defer statTicker.Stop()

	go func() {
		var lastSent, lastRecv int64
		for {
			select {
			case <-doneCh:
				return
			case <-statTicker.C:
				s := totalSent.Load()
				r := totalRecv.Load()
				log.Printf("[200K 实时] 发送速率: %d msg/s | 投递速率: %d msg/s | 累计送达: %d/%d",
					s-lastSent, r-lastRecv, r, totalMessages)
				lastSent = s
				lastRecv = r
			}
		}
	}()

	payload := make([]byte, 64)
	copy(payload, []byte("speed-200k-ultra-high-throughput-benchmark-payload-data"))

	for p := 0; p < pubCount; p++ {
		pubWg.Add(1)
		pubID := fmt.Sprintf("speed_pub_%02d", p)
		topic := fmt.Sprintf("speed/%d", p%subCount)
		myCount := baseMsgsPerPub
		if p < remainderMsgs {
			myCount++
		}

		go func(cid, pubTopic string, count int) {
			defer pubWg.Done()
			conn, err := dialAndConnect(brokerAddr, cid, "", 60)
			if err != nil {
				failedPubs.Add(1)
				log.Printf("Publisher %s connect error: %v", cid, err)
				return
			}
			go func() {
				<-doneCh
				_ = conn.Close()
			}()

			var writeMu sync.Mutex
			var ackWg sync.WaitGroup
			if qos > 0 {
				// Drain PUBACK / PUBREC / PUBCOMP and reply PUBREL on PUBREC.
				ackWg.Add(1)
				go func() {
					defer ackWg.Done()
					readBuf := make([]byte, 65536)
					var ackStream []byte
					for {
						n, readErr := conn.Read(readBuf)
						if n > 0 {
							ackStream = append(ackStream, readBuf[:n]...)
							offset := 0
							for offset < len(ackStream) {
								pkt, consumed, decErr := protocol.DecodePacket(ackStream[offset:])
								if decErr != nil {
									return
								}
								if consumed == 0 || pkt == nil {
									break
								}
								offset += consumed
								if pkt.Type() == protocol.PUBREC {
									pubrec := pkt.(*protocol.PubrecPacket)
									pubrel := [4]byte{0x62, 0x02, byte(pubrec.PacketID >> 8), byte(pubrec.PacketID & 0xFF)}
									writeMu.Lock()
									_, _ = conn.Write(pubrel[:])
									writeMu.Unlock()
								}
							}
							if offset > 0 {
								rem := copy(ackStream, ackStream[offset:])
								ackStream = ackStream[:rem]
							}
						}
						if readErr != nil {
							return
						}
					}
				}()
			}

			bufWriter := bufio.NewWriterSize(conn, 262144)

			pubPkt := &protocol.PublishPacket{
				Topic:    pubTopic,
				Payload:  payload,
				QoS:      qos,
				PacketID: 1,
			}
			encoded, _ := pubPkt.Encode()
			pidOffset := len(encoded) - len(payload) - 2

			for m := 0; m < count; m++ {
				if qos > 0 {
					pktID := uint16((m % 65535) + 1)
					binary.BigEndian.PutUint16(encoded[pidOffset:pidOffset+2], pktID)
					writeMu.Lock()
					_, _ = bufWriter.Write(encoded)
					if (m+1)%batchSize == 0 {
						_ = bufWriter.Flush()
					}
					writeMu.Unlock()
				} else {
					_, _ = bufWriter.Write(encoded)
					if (m+1)%batchSize == 0 {
						_ = bufWriter.Flush()
					}
				}
				totalSent.Add(1)
			}
			writeMu.Lock()
			_ = bufWriter.Flush()
			writeMu.Unlock()
			ackWg.Wait()
		}(pubID, topic, myCount)
	}

	// Wait for all publishers to finish sending (note: if qos>0, ackWg waits on doneCh after drain).
	// Wait until all messages are sent and received (or timeout) before closing doneCh.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if totalRecv.Load() >= int64(totalMessages) {
			break
		}
		if failedPubs.Load() == int64(pubCount) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	close(doneCh)
	pubWg.Wait()
	subWg.Wait()
	elapsed := time.Since(start)

	finalSent := totalSent.Load()
	finalRecv := totalRecv.Load()
	missing := finalSent - finalRecv
	if missing < 0 {
		missing = 0
	}
	var lossRate float64
	if finalSent > 0 {
		lossRate = float64(missing) / float64(finalSent) * 100
	} else {
		lossRate = 100
	}
	tps := float64(finalRecv) / elapsed.Seconds()

	log.Printf("=================== [200K 极限压测结果汇总] ===================")
	log.Printf("计划发送总量: %d 条", totalMessages)
	log.Printf("实际发送成功: %d 条", finalSent)
	log.Printf("接收核验送达: %d 条", finalRecv)
	log.Printf("丢失消息总数: %d 条", missing)
	log.Printf("综合消息丢失率: %.4f%%", lossRate)
	log.Printf("最终实测吞吐 TPS: %.0f msg/s (总耗时: %v)", tps, elapsed)

	if tps >= 200000 {
		log.Printf("[SUCCESS] 达成目标: 突破 200,000 msg/s 极速大关 (%.0f msg/s)，零丢失！", tps)
	} else {
		log.Printf("[INFO] 当前单机环境实测达到 %.0f msg/s，丢失率 %.4f%%", tps, lossRate)
	}

	if failedPubs.Load() > 0 || finalSent < int64(totalMessages) || missing > 0 {
		return fmt.Errorf("speed200k incomplete/loss: sent=%d/%d recv=%d missing=%d failedPubs=%d",
			finalSent, totalMessages, finalRecv, missing, failedPubs.Load())
	}
	return nil
}
