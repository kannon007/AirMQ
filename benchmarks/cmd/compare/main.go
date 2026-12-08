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
	Name              string
	BaseRSSMB         float64
	IdleRSSMB         float64
	IdleDeltaMB       float64
	IdleKBPerConn     float64
	QoS0B1MsgS        float64
	QoS0B32MsgS       float64
	FanoutMaxDelivS   float64
	FanoutPacedDelivS float64
	FanoutPacedP50Ms  float64
	FanoutPacedP99Ms  float64
	FanoutPacedP999Ms float64
	QoS1MsgS          float64
	QoS1P50Ms         float64
	QoS1P99Ms         float64
}

type fileStoreResult struct {
	Name      string
	SyncWrite bool
	QoS1MsgS  float64
	QoS1P50Ms float64
	QoS1P99Ms float64
}

type suiteConfig struct {
	idleConns       int
	qos0Pairs       int
	qos0PerPair     int
	fanoutSubs      int
	fanoutMaxMsgs   int
	fanoutPacedMsgs int
	fanoutPacedRate int
	qos1Pairs       int
	qos1PerPair     int
	qos1Inflight    int
	fsQoS1PerPair   int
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
	fanoutMaxMsgs := flag.Int("fanout-msgs", 2000, "Messages published in unthrottled fanout throughput test")
	fanoutPacedMsgs := flag.Int("fanout-paced-msgs", 1000, "Messages published in paced fanout latency test")
	fanoutPacedRate := flag.Int("fanout-paced-rate", 500, "Fixed publish rate (pub/s) for paced fanout latency test")
	qos1Pairs := flag.Int("qos1-pairs", 20, "Number of pub/sub pairs for QoS 1")
	qos1PerPair := flag.Int("qos1-per-pair", 1000, "Messages per pair for QoS 1 (Memory mode)")
	qos1Inflight := flag.Int("qos1-inflight", 64, "Max inflight per publisher for QoS 1")
	fsQoS1PerPair := flag.Int("fs-qos1-per-pair", 500, "Messages per pair for AirMQ FileStore QoS 1")
	runFileStore := flag.Bool("run-filestore", true, "Run AirMQ FileStore persistent QoS 1 benchmark")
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

	cfg := suiteConfig{
		idleConns:       *idleConns,
		qos0Pairs:       *qos0Pairs,
		qos0PerPair:     *qos0PerPair,
		fanoutSubs:      *fanoutSubs,
		fanoutMaxMsgs:   *fanoutMaxMsgs,
		fanoutPacedMsgs: *fanoutPacedMsgs,
		fanoutPacedRate: *fanoutPacedRate,
		qos1Pairs:       *qos1Pairs,
		qos1PerPair:     *qos1PerPair,
		qos1Inflight:    *qos1Inflight,
		fsQoS1PerPair:   *fsQoS1PerPair,
	}

	fmt.Printf("=== AirMQ Fair Head-to-Head Benchmark (CO-Corrected) ===\n")
	fmt.Printf("OS/Arch: %s/%s | Go: %s | Host CPUs: %d | Broker GOMAXPROCS: %d | LoadGen GOMAXPROCS: %d\n",
		runtime.GOOS, runtime.GOARCH, runtime.Version(), totalCPU, bProcs, loadProcs)
	fmt.Printf("Workloads: Idle=%d conns | QoS0 P2P=%dx%d (128B) | FanoutMax=1->%dx%d | FanoutPaced=%d pub/s x %d | QoS1=%dx%d (Inflight=%d)\n\n",
		cfg.idleConns, cfg.qos0Pairs, cfg.qos0PerPair, cfg.fanoutSubs, cfg.fanoutMaxMsgs,
		cfg.fanoutPacedRate, cfg.fanoutPacedMsgs, cfg.qos1Pairs, cfg.qos1PerPair, cfg.qos1Inflight)

	var results []benchResult
	var fsResults []fileStoreResult

	if *airmqBin != "" {
		res, err := runManagedBroker("AirMQ", *airmqBin, bProcs, cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "AirMQ benchmark failed: %v\n", err)
			os.Exit(1)
		}
		results = append(results, res)
	}

	if *mochiBin != "" {
		res, err := runManagedBroker("Mochi-MQTT v2", *mochiBin, bProcs, cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Mochi-MQTT v2 benchmark failed: %v\n", err)
			os.Exit(1)
		}
		results = append(results, res)
	}

	if *extName != "" && *extAddr != "" {
		res, err := runSuite(*extName, *extAddr, *extPID, cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s benchmark failed: %v\n", *extName, err)
			os.Exit(1)
		}
		results = append(results, res)
	}

	if *airmqBin != "" && *runFileStore {
		for _, syncWrites := range []bool{false, true} {
			label := "AirMQ FileStore (sync_writes=false)"
			if syncWrites {
				label = "AirMQ FileStore (sync_writes=true)"
			}
			fsRes, err := runAirMQFileStoreQoS1(label, *airmqBin, bProcs, syncWrites, cfg)
			if err != nil {
				fmt.Fprintf(os.Stderr, "%s benchmark failed: %v\n", label, err)
				os.Exit(1)
			}
			fsResults = append(fsResults, fsRes)
		}
	}

	if len(results) == 0 && len(fsResults) == 0 {
		fmt.Println("No broker specified. Pass -airmq-bin, -mochi-bin, or -external-name/-external-addr.")
		return
	}

	if len(results) > 0 {
		printMarkdownSummary(results, cfg)
	}
	if len(fsResults) > 0 {
		printFileStoreSummary(fsResults, cfg)
	}
}

func runManagedBroker(name, binPath string, procs int, cfg suiteConfig) (benchResult, error) {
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

	return runSuite(name, addr, cmd.Process.Pid, cfg)
}

func runAirMQFileStoreQoS1(label, binPath string, procs int, syncWrites bool, cfg suiteConfig) (fileStoreResult, error) {
	tmpDir, err := os.MkdirTemp("", "airmq-bench-fs-*")
	if err != nil {
		return fileStoreResult{}, fmt.Errorf("create temp data dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(tmpDir)
	}()

	addr, err := pickFreeAddr()
	if err != nil {
		return fileStoreResult{}, err
	}

	args := []string{
		"-addr", addr,
		"-procs", strconv.Itoa(procs),
		"-store", "file",
		"-data-dir", tmpDir,
		fmt.Sprintf("-sync-writes=%t", syncWrites),
	}
	cmd := exec.Command(binPath, args...)
	cmd.Stdout = io.Discard
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return fileStoreResult{}, fmt.Errorf("start %s: %w", label, err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}()

	if err := waitPortReady(addr, 10*time.Second); err != nil {
		return fileStoreResult{}, fmt.Errorf("%s not ready on %s: %w", label, addr, err)
	}
	time.Sleep(300 * time.Millisecond)

	fmt.Printf("--- Running: %s (%s, CleanSession=false, %dx%d, Inflight=%d) ---\n",
		label, addr, cfg.qos1Pairs, cfg.fsQoS1PerPair, cfg.qos1Inflight)

	rate, p50, p99, err := benchQoS1(addr, cfg.qos1Pairs, cfg.fsQoS1PerPair, cfg.qos1Inflight, false)
	if err != nil {
		return fileStoreResult{}, err
	}
	fmt.Printf("  [6] Persistent QoS 1 (CleanSession=false, 128B): %.0f msg/s | CO P50=%.2fms P99=%.2fms\n\n",
		rate, p50, p99)

	return fileStoreResult{
		Name:      label,
		SyncWrite: syncWrites,
		QoS1MsgS:  rate,
		QoS1P50Ms: p50,
		QoS1P99Ms: p99,
	}, nil
}

func runSuite(name, addr string, pid int, cfg suiteConfig) (benchResult, error) {
	fmt.Printf("--- Running: %s (%s, pid=%d) ---\n", name, addr, pid)
	res := benchResult{Name: name}

	// 1. Idle Connection Memory
	if cfg.idleConns > 0 {
		baseRSS := readRSSBytes(pid)
		loadedRSS, err := benchIdleMemory(addr, pid, cfg.idleConns)
		if err != nil {
			return res, fmt.Errorf("idle memory: %w", err)
		}
		res.BaseRSSMB = float64(baseRSS) / (1024 * 1024)
		res.IdleRSSMB = float64(loadedRSS) / (1024 * 1024)
		if loadedRSS > baseRSS {
			res.IdleDeltaMB = float64(loadedRSS-baseRSS) / (1024 * 1024)
			res.IdleKBPerConn = float64(loadedRSS-baseRSS) / 1024.0 / float64(cfg.idleConns)
		}
		fmt.Printf("  [1] Idle %d conns: Base=%.1f MB, Loaded=%.1f MB, Delta=%.1f MB (%.2f KB/conn)\n",
			cfg.idleConns, res.BaseRSSMB, res.IdleRSSMB, res.IdleDeltaMB, res.IdleKBPerConn)
		time.Sleep(500 * time.Millisecond)
	}

	// 2. QoS 0 P2P Max Throughput (Batch=1 and Batch=32)
	b1Rate, err := benchQoS0P2P(addr, cfg.qos0Pairs, cfg.qos0PerPair, 1)
	if err != nil {
		return res, fmt.Errorf("qos0 batch=1: %w", err)
	}
	res.QoS0B1MsgS = b1Rate
	fmt.Printf("  [2a] QoS 0 P2P (Batch=1,  128B): %.0f msg/s\n", res.QoS0B1MsgS)
	time.Sleep(300 * time.Millisecond)

	b32Rate, err := benchQoS0P2P(addr, cfg.qos0Pairs, cfg.qos0PerPair, 32)
	if err != nil {
		return res, fmt.Errorf("qos0 batch=32: %w", err)
	}
	res.QoS0B32MsgS = b32Rate
	fmt.Printf("  [2b] QoS 0 P2P (Batch=32, 128B): %.0f msg/s\n", res.QoS0B32MsgS)
	time.Sleep(300 * time.Millisecond)

	// 3. QoS 0 1-to-N Wildcard Fanout Max Throughput (unthrottled)
	fanMaxRate, err := benchFanoutMax(addr, cfg.fanoutSubs, cfg.fanoutMaxMsgs)
	if err != nil {
		return res, fmt.Errorf("fanout max: %w", err)
	}
	res.FanoutMaxDelivS = fanMaxRate
	fmt.Printf("  [3] QoS 0 Fanout Max (1->%d wildcard, 128B): %.0f deliv/s\n",
		cfg.fanoutSubs, res.FanoutMaxDelivS)
	time.Sleep(300 * time.Millisecond)

	// 4. QoS 0 1-to-N Wildcard Fanout Paced Steady-State Latency (CO-free)
	pacedRate, p50, p99, p999, err := benchFanoutPaced(addr, cfg.fanoutSubs, cfg.fanoutPacedMsgs, cfg.fanoutPacedRate)
	if err != nil {
		return res, fmt.Errorf("fanout paced: %w", err)
	}
	res.FanoutPacedDelivS = pacedRate
	res.FanoutPacedP50Ms = p50
	res.FanoutPacedP99Ms = p99
	res.FanoutPacedP999Ms = p999
	fmt.Printf("  [4] QoS 0 Fanout Paced (%d pub/s -> %.0f deliv/s): CO P50=%.2fms P99=%.2fms P999=%.2fms\n",
		cfg.fanoutPacedRate, res.FanoutPacedDelivS, res.FanoutPacedP50Ms, res.FanoutPacedP99Ms, res.FanoutPacedP999Ms)
	time.Sleep(300 * time.Millisecond)

	// 5. QoS 1 Reliable Round-Trip (CO-corrected: stamp sentNs before sem acquire)
	q1Rate, q1P50, q1P99, err := benchQoS1(addr, cfg.qos1Pairs, cfg.qos1PerPair, cfg.qos1Inflight, true)
	if err != nil {
		return res, fmt.Errorf("qos1: %w", err)
	}
	res.QoS1MsgS = q1Rate
	res.QoS1P50Ms = q1P50
	res.QoS1P99Ms = q1P99
	fmt.Printf("  [5] QoS 1 Round-Trip (Inflight=%d, 128B): %.0f msg/s | CO P50=%.2fms P99=%.2fms\n\n",
		cfg.qos1Inflight, res.QoS1MsgS, res.QoS1P50Ms, res.QoS1P99Ms)

	return res, nil
}

// --- Minimal MQTT 3.1.1 Client ---

type rawClient struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

func dialMQTT(addr, clientID string, cleanSession bool) (*rawClient, error) {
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
		CleanSession:  cleanSession,
		KeepAlive:     120,
		ClientID:      clientID,
	}
	b, _ := connPkt.Encode()
	if _, err := rc.w.Write(b); err != nil {
		_ = c.Close()
		return nil, err
	}
	if err := rc.w.Flush(); err != nil {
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
	if _, err := c.w.Write(b); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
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
			rc, err := dialMQTT(addr, fmt.Sprintf("idle-%d", idx), true)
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
	frames := make([][]byte, pairs)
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

	payload := make([]byte, 128)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}

	for i := 0; i < pairs; i++ {
		sc, err := dialMQTT(addr, fmt.Sprintf("q0sub-%d-%d", batchSize, i), true)
		if err != nil {
			return 0, err
		}
		topic := fmt.Sprintf("bench/q0/%d", i)
		if err := sc.subscribe(topic, 0); err != nil {
			return 0, err
		}
		subs[i] = sc

		pc, err := dialMQTT(addr, fmt.Sprintf("q0pub-%d-%d", batchSize, i), true)
		if err != nil {
			return 0, err
		}
		pubs[i] = pc

		pub := &protocol.PublishPacket{
			ProtocolLevel: protocol.V311,
			QoS:           0,
			Topic:         topic,
			Payload:       payload,
		}
		frames[i], _ = pub.Encode()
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
	var pubErr atomic.Value
	for i := 0; i < pairs; i++ {
		pubWg.Add(1)
		go func(c *rawClient, frame []byte) {
			defer pubWg.Done()
			for sent := 0; sent < msgsPerPair; {
				n := batchSize
				if sent+n > msgsPerPair {
					n = msgsPerPair - sent
				}
				for k := 0; k < n; k++ {
					if _, err := c.w.Write(frame); err != nil {
						pubErr.Store(err)
						return
					}
				}
				if err := c.w.Flush(); err != nil {
					pubErr.Store(err)
					return
				}
				sent += n
			}
		}(pubs[i], frames[i])
	}

	pubWg.Wait()
	subWg.Wait()
	elapsed := time.Since(start)

	if v := pubErr.Load(); v != nil {
		return 0, v.(error)
	}
	if v := subErr.Load(); v != nil {
		return 0, v.(error)
	}
	return float64(recvTotal.Load()) / elapsed.Seconds(), nil
}

// benchFanoutMax measures unthrottled 1->N wildcard fanout peak delivery throughput.
func benchFanoutMax(addr string, numSubs, numMsgs int) (float64, error) {
	subs := make([]*rawClient, numSubs)
	defer func() {
		for _, c := range subs {
			if c != nil {
				c.close()
			}
		}
	}()

	for i := 0; i < numSubs; i++ {
		sc, derr := dialMQTT(addr, fmt.Sprintf("fanmax-sub-%d", i), true)
		if derr != nil {
			return 0, derr
		}
		if serr := sc.subscribe("bench/fanmax/+", 0); serr != nil {
			return 0, serr
		}
		subs[i] = sc
	}

	pub, err := dialMQTT(addr, "fanmax-pub-0", true)
	if err != nil {
		return 0, err
	}
	defer pub.close()

	payload := make([]byte, 128)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	pkt := &protocol.PublishPacket{
		ProtocolLevel: protocol.V311,
		QoS:           0,
		Topic:         "bench/fanmax/ch1",
		Payload:       payload,
	}
	frame, _ := pkt.Encode()

	var recvTotal atomic.Int64
	var subWg sync.WaitGroup
	var subErr atomic.Value

	for i := 0; i < numSubs; i++ {
		subWg.Add(1)
		go func(c *rawClient) {
			defer subWg.Done()
			_ = c.conn.SetReadDeadline(time.Now().Add(30 * time.Second))
			for got := 0; got < numMsgs; got++ {
				p, rerr := c.readPacket()
				if rerr != nil {
					subErr.Store(rerr)
					return
				}
				if _, ok := p.(*protocol.PublishPacket); ok {
					recvTotal.Add(1)
				}
			}
		}(subs[i])
	}

	start := time.Now()
	const flushEvery = 32
	for i := 0; i < numMsgs; i++ {
		if _, werr := pub.w.Write(frame); werr != nil {
			return 0, werr
		}
		if (i+1)%flushEvery == 0 {
			if ferr := pub.w.Flush(); ferr != nil {
				return 0, ferr
			}
		}
	}
	if ferr := pub.w.Flush(); ferr != nil {
		return 0, ferr
	}

	subWg.Wait()
	elapsed := time.Since(start)
	if v := subErr.Load(); v != nil {
		return 0, v.(error)
	}
	return float64(recvTotal.Load()) / elapsed.Seconds(), nil
}

// benchFanoutPaced measures steady-state 1->N wildcard fanout latency at a fixed publish rate,
// stamping each packet with its scheduled send time (t0 + i*interval) to avoid Coordinated Omission.
func benchFanoutPaced(addr string, numSubs, numMsgs, pubRatePerSec int) (rate, p50, p99, p999 float64, err error) {
	subs := make([]*rawClient, numSubs)
	defer func() {
		for _, c := range subs {
			if c != nil {
				c.close()
			}
		}
	}()

	for i := 0; i < numSubs; i++ {
		sc, derr := dialMQTT(addr, fmt.Sprintf("fanpaced-sub-%d", i), true)
		if derr != nil {
			return 0, 0, 0, 0, derr
		}
		if serr := sc.subscribe("bench/fanpaced/+", 0); serr != nil {
			return 0, 0, 0, 0, serr
		}
		subs[i] = sc
	}

	pub, err := dialMQTT(addr, "fanpaced-pub-0", true)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	defer pub.close()

	payload := make([]byte, 128)
	pkt := &protocol.PublishPacket{
		ProtocolLevel: protocol.V311,
		QoS:           0,
		Topic:         "bench/fanpaced/ch1",
		Payload:       payload,
	}
	frame, _ := pkt.Encode()
	payloadOff := len(frame) - len(payload)

	latSlices := make([][]int64, numSubs)
	var subWg sync.WaitGroup
	var subErr atomic.Value

	for i := 0; i < numSubs; i++ {
		latSlices[i] = make([]int64, 0, numMsgs)
		subWg.Add(1)
		go func(idx int, c *rawClient) {
			defer subWg.Done()
			_ = c.conn.SetReadDeadline(time.Now().Add(45 * time.Second))
			local := latSlices[idx]
			for got := 0; got < numMsgs; got++ {
				p, rerr := c.readPacket()
				if rerr != nil {
					subErr.Store(rerr)
					return
				}
				if pp, ok := p.(*protocol.PublishPacket); ok && len(pp.Payload) >= 8 {
					sentNs := int64(binary.BigEndian.Uint64(pp.Payload[:8]))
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

	interval := time.Second / time.Duration(pubRatePerSec)
	t0 := time.Now()
	for i := 0; i < numMsgs; i++ {
		scheduled := t0.Add(time.Duration(i) * interval)
		for {
			rem := time.Until(scheduled)
			if rem <= 0 {
				break
			}
			if rem > 1500*time.Microsecond {
				time.Sleep(rem - time.Millisecond)
			} else {
				runtime.Gosched()
			}
		}
		// Stamp intended scheduled time (t0 + i*interval), not actual write time (CO-free).
		binary.BigEndian.PutUint64(frame[payloadOff:payloadOff+8], uint64(scheduled.UnixNano()))
		if _, werr := pub.w.Write(frame); werr != nil {
			return 0, 0, 0, 0, werr
		}
		if ferr := pub.w.Flush(); ferr != nil {
			return 0, 0, 0, 0, ferr
		}
	}

	subWg.Wait()
	elapsed := time.Since(t0)
	if v := subErr.Load(); v != nil {
		return 0, 0, 0, 0, v.(error)
	}

	all := make([]int64, 0, numSubs*numMsgs)
	for _, s := range latSlices {
		all = append(all, s...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	return float64(len(all)) / elapsed.Seconds(),
		percentileMs(all, 0.50),
		percentileMs(all, 0.99),
		percentileMs(all, 0.999),
		nil
}

// benchQoS1 measures QoS 1 round-trip throughput and CO-corrected latency (stamping sentNs before sem acquire).
func benchQoS1(addr string, pairs, msgsPerPair, maxInflight int, cleanSession bool) (rate, p50, p99 float64, err error) {
	subs := make([]*rawClient, pairs)
	pubs := make([]*rawClient, pairs)
	frames := make([][]byte, pairs)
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

	payload := make([]byte, 128)
	for i := 0; i < pairs; i++ {
		sc, derr := dialMQTT(addr, fmt.Sprintf("q1sub-%t-%d", cleanSession, i), cleanSession)
		if derr != nil {
			return 0, 0, 0, derr
		}
		topic := fmt.Sprintf("bench/q1/%d", i)
		if serr := sc.subscribe(topic, 1); serr != nil {
			return 0, 0, 0, serr
		}
		subs[i] = sc

		pc, derr := dialMQTT(addr, fmt.Sprintf("q1pub-%t-%d", cleanSession, i), cleanSession)
		if derr != nil {
			return 0, 0, 0, derr
		}
		pubs[i] = pc

		pkt := &protocol.PublishPacket{
			ProtocolLevel: protocol.V311,
			QoS:           1,
			PacketID:      1,
			Topic:         topic,
			Payload:       payload,
		}
		frames[i], _ = pkt.Encode()
	}

	latSlices := make([][]int64, pairs)
	var subWg sync.WaitGroup
	var subErr atomic.Value

	for i := 0; i < pairs; i++ {
		latSlices[i] = make([]int64, 0, msgsPerPair)
		subWg.Add(1)
		go func(idx int, c *rawClient) {
			defer subWg.Done()
			_ = c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
			local := latSlices[idx]
			var ackBuf [4]byte
			ackBuf[0] = 0x40 // PUBACK
			ackBuf[1] = 0x02 // Remaining length = 2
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
						ackBuf[2] = byte(p.PacketID >> 8)
						ackBuf[3] = byte(p.PacketID)
						if _, werr := c.w.Write(ackBuf[:]); werr != nil {
							subErr.Store(werr)
							return
						}
						if ferr := c.w.Flush(); ferr != nil {
							subErr.Store(ferr)
							return
						}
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
		go func(c *rawClient, tmpl []byte) {
			defer pubWg.Done()
			frame := append([]byte(nil), tmpl...)
			payloadOff := len(frame) - 128
			pidOff := payloadOff - 2

			sem := make(chan struct{}, maxInflight)
			ackDone := make(chan error, 1)

			go func() {
				_ = c.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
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

			var pid uint16 = 1
			for sent := 0; sent < msgsPerPair; sent++ {
				// Stamp sentNs BEFORE acquiring inflight semaphore (true queuing + wire CO-corrected latency).
				sentNs := time.Now().UnixNano()
				sem <- struct{}{}

				binary.BigEndian.PutUint16(frame[pidOff:pidOff+2], pid)
				binary.BigEndian.PutUint64(frame[payloadOff:payloadOff+8], uint64(sentNs))
				pid++
				if pid == 0 {
					pid = 1
				}
				if _, werr := c.w.Write(frame); werr != nil {
					pubErr.Store(werr)
					return
				}
				if ferr := c.w.Flush(); ferr != nil {
					pubErr.Store(ferr)
					return
				}
			}
			if aerr := <-ackDone; aerr != nil {
				pubErr.Store(aerr)
			}
		}(pubs[i], frames[i])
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

func printMarkdownSummary(results []benchResult, cfg suiteConfig) {
	fmt.Println("=== Markdown Summary Table (Memory Mode, CO-Corrected) ===")
	fmt.Printf("| Broker | Idle %d Conns Delta RSS (KB/conn) | QoS0 P2P Batch=1 (msg/s) | QoS0 P2P Batch=32 (msg/s) | Fanout 1->%d Max (deliv/s) | Fanout Paced %d pub/s CO P50/P99/P999 (ms) | QoS1 Inflight=%d (msg/s) | QoS1 CO P50/P99 (ms) |\n",
		cfg.idleConns, cfg.fanoutSubs, cfg.fanoutPacedRate, cfg.qos1Inflight)
	fmt.Println("| --- | --- | --- | --- | --- | --- | --- | --- |")
	for _, r := range results {
		fmt.Printf("| %s | %.1f MB (%.2f KB) | %.0f | %.0f | %.0f | %.2f / %.2f / %.2f | %.0f | %.2f / %.2f |\n",
			r.Name, r.IdleDeltaMB, r.IdleKBPerConn, r.QoS0B1MsgS, r.QoS0B32MsgS,
			r.FanoutMaxDelivS, r.FanoutPacedP50Ms, r.FanoutPacedP99Ms, r.FanoutPacedP999Ms,
			r.QoS1MsgS, r.QoS1P50Ms, r.QoS1P99Ms)
	}
	fmt.Println()
}

func printFileStoreSummary(results []fileStoreResult, cfg suiteConfig) {
	fmt.Println("=== AirMQ Persistent FileStore QoS 1 (CleanSession=false) ===")
	fmt.Printf("| Mode | Workload | Throughput (msg/s) | CO P50 / P99 (ms) |\n")
	fmt.Println("| --- | --- | --- | --- |")
	for _, r := range results {
		fmt.Printf("| %s | %dx%d, Inflight=%d, 128B | %.0f | %.2f / %.2f |\n",
			r.Name, cfg.qos1Pairs, cfg.fsQoS1PerPair, cfg.qos1Inflight, r.QoS1MsgS, r.QoS1P50Ms, r.QoS1P99Ms)
	}
	fmt.Println()
}
