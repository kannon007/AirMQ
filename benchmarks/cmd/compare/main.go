package main

import (
	"bufio"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kannon007/AirMQ/pkg/protocol"
)

type benchResult struct {
	Name          string
	BaseRSSMB     float64
	IdleRSSMB     float64
	IdleDeltaMB   float64
	IdleKBPerConn float64
	QoS0B1MsgS    float64
	QoS0B32MsgS   float64
	FanoutMsgS    float64
	FanoutP50Ms   float64
	FanoutP99Ms   float64
	FanoutP999Ms  float64
	QoS1MsgS      float64
	QoS1P50Ms     float64
	QoS1P99Ms     float64
}

func main() {
	airmqBin := flag.String("airmq-bin", "", "Path to compiled airmq_bench_srv binary")
	mochiBin := flag.String("mochi-bin", "", "Path to compiled mochi_bench_srv binary")
	extName := flag.String("external-name", "", "Optional external broker name (e.g. Mosquitto)")
	extAddr := flag.String("external-addr", "", "Optional external broker host:port")
	extPID := flag.Int("external-pid", 0, "Optional external broker PID for RSS measurement")
	brokerProcs := flag.Int("broker-procs", 0, "GOMAXPROCS for broker subprocess (0 = NumCPU/2)")
	idleConns := flag.Int("idle-conns", 2000, "Number of concurrent idle subscribed connections")
	qos0Pairs := flag.Int("qos0-pairs", 50, "Number of pub/sub pairs for QoS 0 P2P")
	qos0PerPair := flag.Int("qos0-per-pair", 2000, "Messages per pair for QoS 0 P2P")
	fanoutSubs := flag.Int("fanout-subs", 100, "Number of wildcard subscribers for 1-to-N fanout")
	fanoutMsgs := flag.Int("fanout-msgs", 2000, "Messages published in fanout test")
	qos1Pairs := flag.Int("qos1-pairs", 20, "Number of pub/sub pairs for QoS 1")
	qos1PerPair := flag.Int("qos1-per-pair", 1000, "Messages per pair for QoS 1")
	qos1Inflight := flag.Int("qos1-inflight", 64, "Max inflight per publisher for QoS 1")
	flag.Parse()

	totalCPU := runtime.NumCPU()
	bProcs := *brokerProcs
	if bProcs <= 0 {
		bProcs = totalCPU / 2
		if bProcs < 1 {
			bProcs = 1
		}
	}
	loadProcs := totalCPU - bProcs
	if loadProcs < 1 {
		loadProcs = 1
	}
	runtime.GOMAXPROCS(loadProcs)

	fmt.Printf("=== AirMQ Head-to-Head Benchmark ===\n")
	fmt.Printf("OS/Arch: %s/%s | Go: %s | Host CPUs: %d | Broker GOMAXPROCS: %d | LoadGen GOMAXPROCS: %d\n",
		runtime.GOOS, runtime.GOARCH, runtime.Version(), totalCPU, bProcs, loadProcs)
	fmt.Printf("Workloads: Idle=%d conns | QoS0 P2P=%dx%d (128B) | Fanout=1->%dx%d (128B) | QoS1=%dx%d (Inflight=%d, 128B)\n\n",
		*idleConns, *qos0Pairs, *qos0PerPair, *fanoutSubs, *fanoutMsgs, *qos1Pairs, *qos1PerPair, *qos1Inflight)

	var results []benchResult

	if *airmqBin != "" {
		res, err := runManagedBroker("AirMQ", *airmqBin, bProcs, *idleConns, *qos0Pairs, *qos0PerPair, *fanoutSubs, *fanoutMsgs, *qos1Pairs, *qos1PerPair, *qos1Inflight)
		if err != nil {
			fmt.Fprintf(os.Stderr, "AirMQ benchmark failed: %v\n", err)
			os.Exit(1)
		}
		results = append(results, res)
	}

	if *mochiBin != "" {
		res, err := runManagedBroker("Mochi-MQTT v2", *mochiBin, bProcs, *idleConns, *qos0Pairs, *qos0PerPair, *fanoutSubs, *fanoutMsgs, *qos1Pairs, *qos1PerPair, *qos1Inflight)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Mochi-MQTT v2 benchmark failed: %v\n", err)
			os.Exit(1)
		}
		results = append(results, res)
	}

	if *extName != "" && *extAddr != "" {
		res, err := runSuite(*extName, *extAddr, *extPID, *idleConns, *qos0Pairs, *qos0PerPair, *fanoutSubs, *fanoutMsgs, *qos1Pairs, *qos1PerPair, *qos1Inflight)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s benchmark failed: %v\n", *extName, err)
			os.Exit(1)
		}
		results = append(results, res)
	}

	if len(results) == 0 {
		fmt.Println("No broker specified. Pass -airmq-bin, -mochi-bin, or -external-name/-external-addr.")
		return
	}

	printMarkdownSummary(results, *idleConns)
}

func runManagedBroker(name, binPath string, procs, idleConns, qos0Pairs, qos0PerPair, fanoutSubs, fanoutMsgs, qos1Pairs, qos1PerPair, qos1Inflight int) (benchResult, error) {
	addr, err := pickFreeAddr()
	if err != nil {
		return benchResult{}, err
	}

	cmd := exec.Command(binPath, "-addr", addr, "-procs", strconv.Itoa(procs))
	cmd.Stdout = io.Discard
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return benchResult{}, fmt.Errorf("start %s: %w", name, err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}()

	if err := waitPortReady(addr, 10*time.Second); err != nil {
		return benchResult{}, fmt.Errorf("%s not ready on %s: %w", name, addr, err)
	}
	time.Sleep(300 * time.Millisecond)

	return runSuite(name, addr, cmd.Process.Pid, idleConns, qos0Pairs, qos0PerPair, fanoutSubs, fanoutMsgs, qos1Pairs, qos1PerPair, qos1Inflight)
}

func runSuite(name, addr string, pid, idleConns, qos0Pairs, qos0PerPair, fanoutSubs, fanoutMsgs, qos1Pairs, qos1PerPair, qos1Inflight int) (benchResult, error) {
	fmt.Printf("--- Running: %s (%s, pid=%d) ---\n", name, addr, pid)
	res := benchResult{Name: name}

	// 1. Idle Connection Memory
	if idleConns > 0 {
		baseRSS := readRSSBytes(pid)
		loadedRSS, err := benchIdleMemory(addr, pid, idleConns)
		if err != nil {
			return res, fmt.Errorf("idle memory: %w", err)
		}
		res.BaseRSSMB = float64(baseRSS) / (1024 * 1024)
		res.IdleRSSMB = float64(loadedRSS) / (1024 * 1024)
		if loadedRSS > baseRSS {
			res.IdleDeltaMB = float64(loadedRSS-baseRSS) / (1024 * 1024)
			res.IdleKBPerConn = float64(loadedRSS-baseRSS) / 1024.0 / float64(idleConns)
		}
		fmt.Printf("  [1] Idle %d conns: Base=%.1f MB, Loaded=%.1f MB, Delta=%.1f MB (%.2f KB/conn)\n",
			idleConns, res.BaseRSSMB, res.IdleRSSMB, res.IdleDeltaMB, res.IdleKBPerConn)
		time.Sleep(500 * time.Millisecond)
	}

	// 2. QoS 0 P2P (Batch=1 and Batch=32)
	b1Rate, err := benchQoS0P2P(addr, qos0Pairs, qos0PerPair, 1)
	if err != nil {
		return res, fmt.Errorf("qos0 batch=1: %w", err)
	}
	res.QoS0B1MsgS = b1Rate
	fmt.Printf("  [2a] QoS 0 P2P (Batch=1,  128B): %.0f msg/s\n", res.QoS0B1MsgS)
	time.Sleep(300 * time.Millisecond)

	b32Rate, err := benchQoS0P2P(addr, qos0Pairs, qos0PerPair, 32)
	if err != nil {
		return res, fmt.Errorf("qos0 batch=32: %w", err)
	}
	res.QoS0B32MsgS = b32Rate
	fmt.Printf("  [2b] QoS 0 P2P (Batch=32, 128B): %.0f msg/s\n", res.QoS0B32MsgS)
	time.Sleep(300 * time.Millisecond)

	// 3. QoS 0 1-to-N Wildcard Fanout
	fanRate, p50, p99, p999, err := benchFanout(addr, fanoutSubs, fanoutMsgs)
	if err != nil {
		return res, fmt.Errorf("fanout: %w", err)
	}
	res.FanoutMsgS = fanRate
	res.FanoutP50Ms = p50
	res.FanoutP99Ms = p99
	res.FanoutP999Ms = p999
	fmt.Printf("  [3] QoS 0 Fanout (1->%d wildcard, 128B): %.0f deliv/s | P50=%.2fms P99=%.2fms P999=%.2fms\n",
		fanoutSubs, res.FanoutMsgS, res.FanoutP50Ms, res.FanoutP99Ms, res.FanoutP999Ms)
	time.Sleep(300 * time.Millisecond)

	// 4. QoS 1 Reliable Round-Trip
	q1Rate, q1P50, q1P99, err := benchQoS1(addr, qos1Pairs, qos1PerPair, qos1Inflight)
	if err != nil {
		return res, fmt.Errorf("qos1: %w", err)
	}
	res.QoS1MsgS = q1Rate
	res.QoS1P50Ms = q1P50
	res.QoS1P99Ms = q1P99
	fmt.Printf("  [4] QoS 1 Round-Trip (Inflight=%d, 128B): %.0f msg/s | P50=%.2fms P99=%.2fms\n\n",
		qos1Inflight, res.QoS1MsgS, res.QoS1P50Ms, res.QoS1P99Ms)

	return res, nil
}

// --- Minimal MQTT 3.1.1 Client ---

type rawClient struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func dialMQTT(addr, clientID string) (*rawClient, error) {
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	rc := &rawClient{
		conn: c,
		r:    bufio.NewReaderSize(c, 32*1024),
		w:    bufio.NewWriterSize(c, 32*1024),
	}
	connPkt := &protocol.ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: protocol.V311,
		CleanSession:  true,
		KeepAlive:     120,
		ClientID:      clientID,
	}
	b, _ := connPkt.Encode()
	if _, err := rc.conn.Write(b); err != nil {
		_ = c.Close()
		return nil, err
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	pkt, err := rc.readPacket()
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	ack, ok := pkt.(*protocol.ConnackPacket)
	if !ok || ack.ReturnCode != 0 {
		_ = c.Close()
		return nil, fmt.Errorf("unexpected connack: %T", pkt)
	}
	_ = c.SetReadDeadline(time.Time{})
	return rc, nil
}

func (c *rawClient) subscribe(topic string, qos byte) error {
	sub := &protocol.SubscribePacket{
		ProtocolLevel: protocol.V311,
		PacketID:      1,
		Topics:        []protocol.TopicSub{{Topic: topic, QoS: qos}},
	}
	b, _ := sub.Encode()
	if _, err := c.conn.Write(b); err != nil {
		return err
	}
	_ = c.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	pkt, err := c.readPacket()
	if err != nil {
		return err
	}
	if _, ok := pkt.(*protocol.SubackPacket); !ok {
		return fmt.Errorf("expected SUBACK, got %T", pkt)
	}
	_ = c.conn.SetReadDeadline(time.Time{})
	return nil
}

func (c *rawClient) readPacket() (protocol.Packet, error) {
	first, err := c.r.ReadByte()
	if err != nil {
		return nil, err
	}
	var remLen int
	mult := 1
	var header [5]byte
	header[0] = first
	hlen := 1
	for {
		b, err := c.r.ReadByte()
		if err != nil {
			return nil, err
		}
		header[hlen] = b
		hlen++
		remLen += int(b&0x7F) * mult
		if (b & 0x80) == 0 {
			break
		}
		mult *= 128
	}
	frame := make([]byte, hlen+remLen)
	copy(frame[:hlen], header[:hlen])
	if remLen > 0 {
		if _, err := io.ReadFull(c.r, frame[hlen:]); err != nil {
			return nil, err
		}
	}
	pkt, _, err := protocol.DecodePacket(frame)
	return pkt, err
}

func (c *rawClient) close() {
	_ = c.conn.Close()
}

// --- Workloads ---

func benchIdleMemory(addr string, pid int, count int) (uint64, error) {
	conns := make([]*rawClient, 0, count)
	defer func() {
		for _, c := range conns {
			c.close()
		}
	}()

	const concurrency = 50
	var mu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup
	sem := make(chan struct{}, concurrency)

	for i := 0; i < count; i++ {
		sem <- struct{}{}
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			defer func() { <-sem }()
			rc, err := dialMQTT(addr, fmt.Sprintf("idle-%d", idx))
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			if err := rc.subscribe(fmt.Sprintf("idle/topic/%d", idx), 0); err != nil {
				rc.close()
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			mu.Lock()
			conns = append(conns, rc)
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	if firstErr != nil {
		return 0, firstErr
	}
	time.Sleep(1 * time.Second)
	return readRSSBytes(pid), nil
}

func benchQoS0P2P(addr string, pairs, msgsPerPair, batchSize int) (float64, error) {
	subs := make([]*rawClient, pairs)
	pubs := make([]*rawClient, pairs)
	defer func() {
		for _, c := range subs {
			if c != nil {
				c.close()
			}
		}
		for _, c := range pubs {
			if c != nil {
				c.close()
			}
		}
	}()

	for i := 0; i < pairs; i++ {
		sc, err := dialMQTT(addr, fmt.Sprintf("q0sub-%d-%d", batchSize, i))
		if err != nil {
			return 0, err
		}
		topic := fmt.Sprintf("bench/q0/%d", i)
		if err := sc.subscribe(topic, 0); err != nil {
			return 0, err
		}
		subs[i] = sc

		pc, err := dialMQTT(addr, fmt.Sprintf("q0pub-%d-%d", batchSize, i))
		if err != nil {
			return 0, err
		}
		pubs[i] = pc
	}

	payload := make([]byte, 128)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}

	var recvTotal atomic.Int64
	var subWg sync.WaitGroup
	var subErr atomic.Value

	for i := 0; i < pairs; i++ {
		subWg.Add(1)
		go func(c *rawClient) {
			defer subWg.Done()
			_ = c.conn.SetReadDeadline(time.Now().Add(30 * time.Second))
			for got := 0; got < msgsPerPair; got++ {
				pkt, err := c.readPacket()
				if err != nil {
					subErr.Store(err)
					return
				}
				if _, ok := pkt.(*protocol.PublishPacket); ok {
					recvTotal.Add(1)
				}
			}
		}(subs[i])
	}

	start := time.Now()
	var pubWg sync.WaitGroup
	for i := 0; i < pairs; i++ {
		pubWg.Add(1)
		go func(idx int, c *rawClient) {
			defer pubWg.Done()
			topic := fmt.Sprintf("bench/q0/%d", idx)
			pub := &protocol.PublishPacket{
				ProtocolLevel: protocol.V311,
				QoS:           0,
				Topic:         topic,
				Payload:       payload,
			}
			frame, _ := pub.Encode()
			for sent := 0; sent < msgsPerPair; {
				n := batchSize
				if sent+n > msgsPerPair {
					n = msgsPerPair - sent
				}
				for k := 0; k < n; k++ {
					_, _ = c.w.Write(frame)
				}
				_ = c.w.Flush()
				sent += n
			}
		}(i, pubs[i])
	}

	pubWg.Wait()
	subWg.Wait()
	elapsed := time.Since(start)

	if v := subErr.Load(); v != nil {
		return 0, v.(error)
	}
	return float64(recvTotal.Load()) / elapsed.Seconds(), nil
}

func benchFanout(addr string, numSubs, numMsgs int) (rate, p50, p99, p999 float64, err error) {
	subs := make([]*rawClient, numSubs)
	defer func() {
		for _, c := range subs {
			if c != nil {
				c.close()
			}
		}
	}()

	for i := 0; i < numSubs; i++ {
		sc, derr := dialMQTT(addr, fmt.Sprintf("fansub-%d", i))
		if derr != nil {
			return 0, 0, 0, 0, derr
		}
		if serr := sc.subscribe("bench/fanout/+", 0); serr != nil {
			return 0, 0, 0, 0, serr
		}
		subs[i] = sc
	}

	pub, err := dialMQTT(addr, "fanpub-0")
	if err != nil {
		return 0, 0, 0, 0, err
	}
	defer pub.close()

	latSlices := make([][]int64, numSubs)
	var subWg sync.WaitGroup
	var subErr atomic.Value

	for i := 0; i < numSubs; i++ {
		latSlices[i] = make([]int64, 0, numMsgs)
		subWg.Add(1)
		go func(idx int, c *rawClient) {
			defer subWg.Done()
			_ = c.conn.SetReadDeadline(time.Now().Add(30 * time.Second))
			local := latSlices[idx]
			for got := 0; got < numMsgs; got++ {
				pkt, rerr := c.readPacket()
				if rerr != nil {
					subErr.Store(rerr)
					return
				}
				if p, ok := pkt.(*protocol.PublishPacket); ok && len(p.Payload) >= 8 {
					sentNs := int64(binary.BigEndian.Uint64(p.Payload[:8]))
					d := time.Now().UnixNano() - sentNs
					if d < 0 {
						d = 0
					}
					local = append(local, d)
				}
			}
			latSlices[idx] = local
		}(i, subs[i])
	}

	payload := make([]byte, 128)
	start := time.Now()
	for i := 0; i < numMsgs; i++ {
		binary.BigEndian.PutUint64(payload[:8], uint64(time.Now().UnixNano()))
		pkt := &protocol.PublishPacket{
			ProtocolLevel: protocol.V311,
			QoS:           0,
			Topic:         "bench/fanout/ch1",
			Payload:       payload,
		}
		frame, _ := pkt.Encode()
		if _, werr := pub.conn.Write(frame); werr != nil {
			return 0, 0, 0, 0, werr
		}
	}

	subWg.Wait()
	elapsed := time.Since(start)
	if v := subErr.Load(); v != nil {
		return 0, 0, 0, 0, v.(error)
	}

	all := make([]int64, 0, numSubs*numMsgs)
	for _, s := range latSlices {
		all = append(all, s...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	total := len(all)
	return float64(total) / elapsed.Seconds(),
		percentileMs(all, 0.50),
		percentileMs(all, 0.99),
		percentileMs(all, 0.999),
		nil
}

func benchQoS1(addr string, pairs, msgsPerPair, maxInflight int) (rate, p50, p99 float64, err error) {
	subs := make([]*rawClient, pairs)
	pubs := make([]*rawClient, pairs)
	defer func() {
		for _, c := range subs {
			if c != nil {
				c.close()
			}
		}
		for _, c := range pubs {
			if c != nil {
				c.close()
			}
		}
	}()

	for i := 0; i < pairs; i++ {
		sc, derr := dialMQTT(addr, fmt.Sprintf("q1sub-%d", i))
		if derr != nil {
			return 0, 0, 0, derr
		}
		topic := fmt.Sprintf("bench/q1/%d", i)
		if serr := sc.subscribe(topic, 1); serr != nil {
			return 0, 0, 0, serr
		}
		subs[i] = sc

		pc, derr := dialMQTT(addr, fmt.Sprintf("q1pub-%d", i))
		if derr != nil {
			return 0, 0, 0, derr
		}
		pubs[i] = pc
	}

	latSlices := make([][]int64, pairs)
	var subWg sync.WaitGroup
	var subErr atomic.Value

	for i := 0; i < pairs; i++ {
		latSlices[i] = make([]int64, 0, msgsPerPair)
		subWg.Add(1)
		go func(idx int, c *rawClient) {
			defer subWg.Done()
			_ = c.conn.SetReadDeadline(time.Now().Add(45 * time.Second))
			local := latSlices[idx]
			for got := 0; got < msgsPerPair; got++ {
				pkt, rerr := c.readPacket()
				if rerr != nil {
					subErr.Store(rerr)
					return
				}
				if p, ok := pkt.(*protocol.PublishPacket); ok {
					if len(p.Payload) >= 8 {
						sentNs := int64(binary.BigEndian.Uint64(p.Payload[:8]))
						d := time.Now().UnixNano() - sentNs
						if d < 0 {
							d = 0
						}
						local = append(local, d)
					}
					if p.QoS == 1 {
						ack := &protocol.PubackPacket{PacketID: p.PacketID}
						ab, _ := ack.Encode()
						_, _ = c.conn.Write(ab)
					}
				}
			}
			latSlices[idx] = local
		}(i, subs[i])
	}

	start := time.Now()
	var pubWg sync.WaitGroup
	var pubErr atomic.Value

	for i := 0; i < pairs; i++ {
		pubWg.Add(1)
		go func(idx int, c *rawClient) {
			defer pubWg.Done()
			topic := fmt.Sprintf("bench/q1/%d", idx)
			sem := make(chan struct{}, maxInflight)
			ackDone := make(chan error, 1)

			go func() {
				_ = c.conn.SetReadDeadline(time.Now().Add(45 * time.Second))
				for acked := 0; acked < msgsPerPair; acked++ {
					pkt, rerr := c.readPacket()
					if rerr != nil {
						ackDone <- rerr
						return
					}
					if _, ok := pkt.(*protocol.PubackPacket); ok {
						<-sem
					}
				}
				ackDone <- nil
			}()

			payload := make([]byte, 128)
			var pid uint16 = 1
			for sent := 0; sent < msgsPerPair; sent++ {
				sem <- struct{}{}
				binary.BigEndian.PutUint64(payload[:8], uint64(time.Now().UnixNano()))
				pkt := &protocol.PublishPacket{
					ProtocolLevel: protocol.V311,
					QoS:           1,
					PacketID:      pid,
					Topic:         topic,
					Payload:       payload,
				}
				pid++
				if pid == 0 {
					pid = 1
				}
				frame, _ := pkt.Encode()
				if _, werr := c.conn.Write(frame); werr != nil {
					pubErr.Store(werr)
					return
				}
			}
			if aerr := <-ackDone; aerr != nil {
				pubErr.Store(aerr)
			}
		}(i, pubs[i])
	}

	pubWg.Wait()
	subWg.Wait()
	elapsed := time.Since(start)

	if v := pubErr.Load(); v != nil {
		return 0, 0, 0, v.(error)
	}
	if v := subErr.Load(); v != nil {
		return 0, 0, 0, v.(error)
	}

	all := make([]int64, 0, pairs*msgsPerPair)
	for _, s := range latSlices {
		all = append(all, s...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	return float64(len(all)) / elapsed.Seconds(),
		percentileMs(all, 0.50),
		percentileMs(all, 0.99),
		nil
}

func percentileMs(sortedNs []int64, p float64) float64 {
	if len(sortedNs) == 0 {
		return 0
	}
	idx := int(float64(len(sortedNs)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sortedNs) {
		idx = len(sortedNs) - 1
	}
	return float64(sortedNs[idx]) / 1e6
}

func pickFreeAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr, nil
}

func waitPortReady(addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", addr)
}

func readRSSBytes(pid int) uint64 {
	if pid <= 0 {
		return 0
	}
	if runtime.GOOS == "linux" {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
		if err != nil {
			return 0
		}
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "VmRSS:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					kb, _ := strconv.ParseUint(fields[1], 10, 64)
					return kb * 1024
				}
			}
		}
		return 0
	}
	if runtime.GOOS == "windows" {
		out, err := exec.Command("powershell", "-NoProfile", "-Command",
			fmt.Sprintf("(Get-Process -Id %d).WorkingSet64", pid)).Output()
		if err != nil {
			return 0
		}
		v, _ := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
		return v
	}
	return 0
}

func printMarkdownSummary(results []benchResult, idleConns int) {
	fmt.Println("=== Markdown Summary Table ===")
	fmt.Printf("| Broker | Idle %d Conns Delta RSS (KB/conn) | QoS0 P2P Batch=1 (msg/s) | QoS0 P2P Batch=32 (msg/s) | Fanout 1->100 (deliv/s) | Fanout P50/P99/P999 (ms) | QoS1 Inflight=64 (msg/s) | QoS1 P50/P99 (ms) |\n", idleConns)
	fmt.Println("| --- | --- | --- | --- | --- | --- | --- | --- |")
	for _, r := range results {
		fmt.Printf("| %s | %.1f MB (%.2f KB) | %.0f | %.0f | %.0f | %.2f / %.2f / %.2f | %.0f | %.2f / %.2f |\n",
			r.Name, r.IdleDeltaMB, r.IdleKBPerConn, r.QoS0B1MsgS, r.QoS0B32MsgS,
			r.FanoutMsgS, r.FanoutP50Ms, r.FanoutP99Ms, r.FanoutP999Ms,
			r.QoS1MsgS, r.QoS1P50Ms, r.QoS1P99Ms)
	}
}
