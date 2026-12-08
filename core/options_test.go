package core

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/protocol"
	"github.com/kannon007/AirMQ/pkg/server"
	"github.com/kannon007/AirMQ/pkg/store"
)

func TestOptions_WithPipelineSpool_OrderIndependent(t *testing.T) {
	cfg := defaultBrokerConfig()
	WithPipelineSpool(250, 50, 2)(cfg)
	WithPipeline("mock", nil, []string{"#"}, t.TempDir())(cfg)

	if cfg.pipelineConfig == nil {
		t.Fatalf("expected pipelineConfig to be initialized")
	}
	if cfg.pipelineConfig.batchSize != 250 || cfg.pipelineConfig.flushMs != 50 || cfg.pipelineConfig.maxQuotaGB != 2 {
		t.Fatalf("expected spool tuning 250/50/2, got %d/%d/%d",
			cfg.pipelineConfig.batchSize, cfg.pipelineConfig.flushMs, cfg.pipelineConfig.maxQuotaGB)
	}
	if cfg.pipelineConfig.driver != "mock" {
		t.Fatalf("expected driver mock, got %q", cfg.pipelineConfig.driver)
	}
}

func TestOptions_WithProcessor_ChainingSameFilter(t *testing.T) {
	var order []string
	var p1Count, p2Count atomic.Int32

	b, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithProcessor("sensors/#", "step1", NewFuncProcessor(nil, func(c *Context) error {
			p1Count.Add(1)
			order = append(order, "step1")
			c.Message.Payload = append(c.Message.Payload, []byte("-p1")...)
			return nil
		})),
		WithProcessor("sensors/#", "step2", NewFuncProcessor(nil, func(c *Context) error {
			p2Count.Add(1)
			order = append(order, "step2")
			c.Message.Payload = append(c.Message.Payload, []byte("-p2")...)
			return nil
		})),
	)
	if err != nil {
		t.Fatalf("NewBroker failed: %v", err)
	}
	defer func() { _ = b.Stop(context.Background()) }()

	var received string
	_, err = b.Subscribe("sensors/#", 0, func(_ string, payload []byte) {
		received = string(payload)
	})
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	if err := b.Publish("sensors/temp", []byte("init"), 0, false); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	if p1Count.Load() != 1 || p2Count.Load() != 1 {
		t.Fatalf("expected both chained processors to run once, got p1=%d p2=%d", p1Count.Load(), p2Count.Load())
	}
	if len(order) != 2 || order[0] != "step1" || order[1] != "step2" {
		t.Fatalf("unexpected processor execution order: %v", order)
	}
	if received != "init-p1-p2" {
		t.Fatalf("expected chained payload 'init-p1-p2', got %q", received)
	}
}

func TestOptions_WithClusterSecret(t *testing.T) {
	b, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithCluster("node-secret-test", "127.0.0.1:0", nil),
		WithClusterSecret("super-secret-hmac-key"),
	)
	if err != nil {
		t.Fatalf("NewBroker with cluster secret failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = b.Stop(ctx)
}

func TestOptions_HardeningAndNewOptions(t *testing.T) {
	prevVer := server.BuildVersion

	dataDir := filepath.Join(t.TempDir(), "filestore")
	srvTLS := &tls.Config{MinVersion: tls.VersionTLS12}
	cliTLS := &tls.Config{MinVersion: tls.VersionTLS12}

	b, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithFileStore(dataDir),
		WithSyncWrites(true),
		WithMaxOfflinePerClient(7),
		WithIPRateLimit(50, 10),
		WithMaxConnections(128),
		WithMaxSubscriptions(16),
		WithMaxTopicLevels(8),
		WithMaxPacketSize(65536),
		WithWriteTimeout(3*time.Second),
		WithCluster("node-opt", "127.0.0.1:0", nil),
		WithClusterTLS(srvTLS, cliTLS),
		WithWebSocketTLS("127.0.0.1:0", "/ws", "cert.pem", "key.pem"),
		WithStaticAuth(StaticAuthConfig{
			Users: []StaticUser{{Username: "alice", Password: "secret"}},
			Rules: []StaticACLRule{{Username: "alice", Action: "all", Topic: "alice/#", Allow: true}},
		}),
		WithBuildVersion("2.9.9-test"),
	)
	if err != nil {
		t.Fatalf("NewBroker with new options failed: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := b.Stop(ctx); err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
		// Calling Stop a second time must be idempotent.
		if err := b.Stop(ctx); err != nil {
			t.Fatalf("second Stop failed: %v", err)
		}
	}()

	if server.BuildVersion != prevVer {
		t.Fatalf("WithBuildVersion must NOT mutate global server.BuildVersion (was %q, now %q)", prevVer, server.BuildVersion)
	}
	if ov := b.GetOverview(); ov.Version != "2.9.9-test" {
		t.Fatalf("expected BuildVersion 2.9.9-test, got %q", ov.Version)
	}

	ok, code, err := b.hookMgr.FireConnect(hook.NewClientContext("c1", "alice", "127.0.0.1:1"), &protocol.ConnectPacket{
		ClientID: "c1",
		Username: "alice",
		Password: []byte("wrong"),
	})
	if err != nil || ok || code != protocol.CodeBadUsernameOrPassword {
		t.Fatalf("expected StaticAuthHook to reject wrong password, got ok=%v code=0x%x err=%v", ok, code, err)
	}

	// Verify MaxOfflinePerClient=7 was applied to FileStore.
	for i := 0; i < 10; i++ {
		if err := b.store.StoreOffline("c1", &protocol.PublishPacket{Topic: "t", Payload: []byte{byte(i)}, QoS: 1}); err != nil {
			t.Fatalf("StoreOffline failed: %v", err)
		}
	}
	off, err := b.store.FetchOffline("c1")
	if err != nil {
		t.Fatalf("FetchOffline failed: %v", err)
	}
	if len(off) != 7 {
		t.Fatalf("expected MaxOfflinePerClient=7, got %d", len(off))
	}
}

type trackingCloseStore struct {
	*store.MemoryStore
	closes atomic.Int32
}

func (s *trackingCloseStore) Close() error {
	s.closes.Add(1)
	return s.MemoryStore.Close()
}

func TestBroker_NewBrokerAndStartErrorCleanup_AndSingleStoreClose(t *testing.T) {
	// 1. NewBroker error path closes previously initialized FileStore (no file lock leak).
	dataDir := filepath.Join(t.TempDir(), "filestore-cleanup")
	_, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithFileStore(dataDir),
		WithPipeline("nonexistent-driver", nil, []string{"#"}, t.TempDir()),
	)
	if err == nil {
		t.Fatal("expected NewBroker to fail for invalid pipeline driver")
	}
	// Re-opening the same FileStore directory must succeed because NewBroker closed the store on error.
	reopened, err := store.NewFileStore(dataDir)
	if err != nil {
		t.Fatalf("expected FileStore dir to be unlocked after NewBroker error cleanup: %v", err)
	}
	_ = reopened.Close()

	// 2. Broker.Stop closes store exactly once.
	ts := &trackingCloseStore{MemoryStore: store.NewMemoryStore()}
	b, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithStore(ts),
	)
	if err != nil {
		t.Fatalf("NewBroker failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := b.Stop(ctx); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if got := ts.closes.Load(); got != 1 {
		t.Fatalf("expected store.Close() to be called exactly once, got %d", got)
	}

	// 3. Broker.Start error path cleans up already-started ClusterMesh listener.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	occupiedAddr := ln.Addr().String()
	defer ln.Close()

	ts2 := &trackingCloseStore{MemoryStore: store.NewMemoryStore()}
	bErr, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithStore(ts2),
		WithCluster("node-cleanup", "127.0.0.1:0", nil),
		WithWebSocket(occupiedAddr, "/mqtt"), // Will fail because occupiedAddr is already bound
	)
	if err != nil {
		t.Fatalf("NewBroker failed: %v", err)
	}
	if err := bErr.Start(); err == nil {
		_ = bErr.Stop(ctx)
		t.Fatal("expected Broker.Start to fail when WS address is already occupied")
	}
	if got := ts2.closes.Load(); got != 1 {
		t.Fatalf("expected Start error cleanup to close store once, got %d", got)
	}
}

func TestOptions_WithWebSocketTLS_RealWSS(t *testing.T) {
	certFile, keyFile := writeSelfSignedTestCert(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	wsAddr := ln.Addr().String()
	_ = ln.Close()

	b, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithMulticore(false),
		WithWebSocketTLS(wsAddr, "/mqtt", certFile, keyFile),
	)
	if err != nil {
		t.Fatalf("NewBroker failed: %v", err)
	}
	errCh := make(chan error, 1)
	go func() { errCh <- b.Start() }()

	readyCtx, readyCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer readyCancel()
	if err := b.WaitReady(readyCtx); err != nil {
		t.Fatalf("WaitReady failed: %v", err)
	}

	c, dialErr := tls.Dial("tcp", wsAddr, &tls.Config{InsecureSkipVerify: true})
	if dialErr != nil {
		t.Fatalf("WSS TLS dial failed after WaitReady: %v", dialErr)
	}
	_ = c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = b.Stop(ctx)
}

func writeSelfSignedTestCert(t *testing.T) (certPath, keyPath string) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	dir := t.TempDir()
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)}), 0600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath
}

type mockTransportListener struct {
	started atomic.Bool
	stopped atomic.Bool
}

func (m *mockTransportListener) Name() string     { return "mock-transport" }
func (m *mockTransportListener) Protocol() string { return "mock" }
func (m *mockTransportListener) Addr() net.Addr   { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0} }
func (m *mockTransportListener) Start(_ server.PacketDispatcher) error {
	m.started.Store(true)
	return nil
}
func (m *mockTransportListener) Stop(_ context.Context) error {
	m.stopped.Store(true)
	return nil
}

func TestWithTransportOption(t *testing.T) {
	mt := &mockTransportListener{}
	b, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithMemoryStore(),
		WithTransport(mt),
	)
	if err != nil {
		t.Fatalf("NewBroker with WithTransport failed: %v", err)
	}
	if len(b.cfg.extraTransports) != 1 || b.cfg.extraTransports[0] != mt {
		t.Fatalf("expected custom transport to be registered in brokerConfig")
	}
	b.srv.RegisterListener(mt)
	if err := mt.Start(b.srv); err != nil {
		t.Fatalf("mock transport Start failed: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := b.Stop(ctx); err != nil {
		t.Fatalf("Broker.Stop failed: %v", err)
	}
	if !mt.started.Load() || !mt.stopped.Load() {
		t.Fatalf("expected mock transport started=%v stopped=%v", mt.started.Load(), mt.stopped.Load())
	}
}

func TestOptions_WithMiddleware_Chaining(t *testing.T) {
	b, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithMiddleware("mw/#",
			NewFuncProcessor(nil, func(c *Context) error {
				c.Message.Payload = append(c.Message.Payload, []byte("-a")...)
				return nil
			}),
			NewFuncProcessor(nil, func(c *Context) error {
				c.Message.Payload = append(c.Message.Payload, []byte("-b")...)
				return nil
			}),
		),
	)
	if err != nil {
		t.Fatalf("NewBroker with WithMiddleware failed: %v", err)
	}
	defer func() { _ = b.Stop(context.Background()) }()

	var got string
	_, err = b.Subscribe("mw/#", 0, func(_ string, payload []byte) {
		got = string(payload)
	})
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	if err := b.Publish("mw/test", []byte("start"), 0, false); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}
	if got != "start-a-b" {
		t.Fatalf("expected middleware output 'start-a-b', got %q", got)
	}
}

func TestOptions_WithPipeline_RegistersUnifiedBridgeAndRule(t *testing.T) {
	b, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithPipeline("mock", map[string]any{"topic": "telemetry_out"}, []string{"telemetry/#"}, t.TempDir()),
	)
	if err != nil {
		t.Fatalf("NewBroker with WithPipeline failed: %v", err)
	}
	defer func() { _ = b.Stop(context.Background()) }()

	bridges := b.GetBridges()
	if len(bridges) == 0 {
		t.Fatalf("expected unified Bridge to be registered by WithPipeline")
	}
	rules := b.GetRules()
	if len(rules) == 0 {
		t.Fatalf("expected unified Rule to be registered by WithPipeline")
	}
	if matched := b.TestMatchTopic("telemetry/temp"); len(matched) == 0 {
		t.Fatalf("expected unified Rule to match telemetry/temp")
	}
}

func TestOptions_FileStoreOptionsAppliedBeforeRecovery(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "fs-recover")

	// Seed a persisted session and 3 offline messages using WithFileStoreOptions.
	b1, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithFileStoreOptions(dataDir, FileStoreOptions{
			SyncWrites:          true,
			MaxOfflinePerClient: 20,
		}),
	)
	if err != nil {
		t.Fatalf("b1 NewBroker failed: %v", err)
	}
	if err := b1.store.SaveSession(&store.PersistedSession{
		ClientID:       "c-recover",
		ExpiryInterval: 0xFFFFFFFF,
	}); err != nil {
		t.Fatalf("SaveSession failed: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := b1.store.StoreOffline("c-recover", &protocol.PublishPacket{Topic: "t", Payload: []byte{byte(i)}, QoS: 1}); err != nil {
			t.Fatalf("StoreOffline %d failed: %v", i, err)
		}
	}
	if err := b1.Stop(context.Background()); err != nil {
		t.Fatalf("b1 Stop failed: %v", err)
	}

	// Reopen with WithFileStore + WithSyncWrites + WithMaxOfflinePerClient(4).
	b2, err := NewBroker(
		WithTCP("tcp://127.0.0.1:0"),
		WithFileStore(dataDir),
		WithSyncWrites(true),
		WithMaxOfflinePerClient(4),
	)
	if err != nil {
		t.Fatalf("b2 NewBroker failed: %v", err)
	}
	defer func() { _ = b2.Stop(context.Background()) }()

	// Append 3 more messages (total 6 -> capped at 4).
	for i := 3; i < 6; i++ {
		if err := b2.store.StoreOffline("c-recover", &protocol.PublishPacket{Topic: "t", Payload: []byte{byte(i)}, QoS: 1}); err != nil {
			t.Fatalf("b2 StoreOffline %d failed: %v", i, err)
		}
	}

	off, err := b2.store.FetchOffline("c-recover")
	if err != nil {
		t.Fatalf("FetchOffline failed: %v", err)
	}
	if len(off) != 4 {
		t.Fatalf("expected FileStore MaxOfflinePerClient=4 after recovery+append, got %d", len(off))
	}
	if off[0].Payload[0] != 2 || off[3].Payload[0] != 5 {
		t.Fatalf("expected FIFO eviction keeping payloads 2..5, got first=%d last=%d", off[0].Payload[0], off[3].Payload[0])
	}
}

func TestBroker_WaitReady_CanceledBeforeStart(t *testing.T) {
	b, err := NewBroker(WithTCP("tcp://127.0.0.1:0"), WithMemoryStore())
	if err != nil {
		t.Fatalf("NewBroker failed: %v", err)
	}
	defer func() { _ = b.Stop(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := b.WaitReady(ctx); err == nil {
		t.Fatalf("expected WaitReady to return context error before Start")
	}
}
