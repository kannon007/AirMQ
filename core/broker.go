package core

import (
	"context"
	"fmt"
	"log"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/kannon007/AirMQ/pkg/cluster"
	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/limiter"
	"github.com/kannon007/AirMQ/pkg/pipeline"
	"github.com/kannon007/AirMQ/pkg/server"
	"github.com/kannon007/AirMQ/pkg/store"
)

type syncWritesSetter interface {
	SetSyncWrites(sync bool)
}

type maxOfflineSetter interface {
	SetMaxOfflinePerClient(limit int)
}

// Broker is the core headless MQTT Broker facade.
// It can be run standalone as an embedded Go dependency in external services,
// or wrapped by the cmd/broker binary with Prometheus metrics and health probes.
type Broker struct {
	cfg            *brokerConfig
	srv            *server.Server
	store          store.MessageStore
	hookMgr        *hook.Manager
	pipelineRouter *pipeline.Router
	clusterMesh    *cluster.ClusterMesh
	stopOnce       sync.Once
	stopErr        error
}

// NewBroker instantiates an MQTT broker engine with the provided options.
func NewBroker(opts ...Option) (*Broker, error) {
	cfg := defaultBrokerConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}

	cleanupOnInitErr := func() {
		if cfg.hookMgr != nil {
			_ = cfg.hookMgr.Close()
		}
		if cfg.store != nil {
			_ = cfg.store.Close()
		}
	}

	if cfg.initErr != nil {
		cleanupOnInitErr()
		return nil, cfg.initErr
	}

	if cfg.useFileStore {
		fsOpts := store.FileStoreOptions{
			MaxOfflinePerClient: store.DefaultMaxOfflinePerClient,
		}
		if cfg.fileStoreOpts != nil {
			fsOpts = *cfg.fileStoreOpts
		}
		if cfg.syncWritesSet {
			fsOpts.SyncWrites = cfg.syncWrites
		}
		if cfg.maxOfflineSet {
			fsOpts.MaxOfflinePerClient = cfg.maxOffline
		}
		fs, err := store.NewFileStoreWithOptions(cfg.fileStoreDir, fsOpts)
		if err != nil {
			cleanupOnInitErr()
			return nil, fmt.Errorf("failed to initialize file store at %q: %w", cfg.fileStoreDir, err)
		}
		replaceStore(cfg, fs)
	} else if cfg.store != nil {
		if cfg.syncWritesSet {
			if sw, ok := cfg.store.(syncWritesSetter); ok {
				sw.SetSyncWrites(cfg.syncWrites)
			}
		}
		if cfg.maxOfflineSet {
			if mo, ok := cfg.store.(maxOfflineSetter); ok {
				mo.SetMaxOfflinePerClient(cfg.maxOffline)
			}
		}
	}

	if cfg.hookMgr == nil {
		cfg.hookMgr = hook.NewManager()
	}
	if cfg.staticAuth != nil {
		cfg.hookMgr.Register(hook.NewStaticAuthHook(*cfg.staticAuth))
	}
	for _, h := range cfg.extraHooks {
		cfg.hookMgr.Register(h)
	}

	var pipe *pipeline.Pipeline
	if cfg.pipelineConfig != nil && cfg.pipelineConfig.driver != "" {
		driver, err := pipeline.CreateSink(cfg.pipelineConfig.driver)
		if err != nil {
			cleanupOnInitErr()
			return nil, fmt.Errorf("failed to create pipeline sink '%s': %w", cfg.pipelineConfig.driver, err)
		}

		spoolDir := cfg.pipelineConfig.spoolDir
		if spoolDir == "" {
			spoolDir = "./data/pipeline_spool"
		}
		maxQuota := int64(cfg.pipelineConfig.maxQuotaGB) * 1024 * 1024 * 1024
		if maxQuota <= 0 {
			maxQuota = 5 * 1024 * 1024 * 1024
		}
		batchSize := cfg.pipelineConfig.batchSize
		if batchSize <= 0 {
			batchSize = 1000
		}
		flushTimeout := time.Duration(cfg.pipelineConfig.flushMs) * time.Millisecond
		if flushTimeout <= 0 {
			flushTimeout = 20 * time.Millisecond
		}

		p, err := pipeline.NewPipeline(pipeline.Config{
			SinkDriver:     cfg.pipelineConfig.driver,
			BatchSize:      batchSize,
			FlushTimeout:   flushTimeout,
			RingBufferSize: 65536,
			NumShards:      runtime.NumCPU(),
			SpoolDir:       spoolDir,
			MaxSegmentSize: 16 * 1024 * 1024,
			MaxDiskQuota:   maxQuota,
			TopicFilters:   cfg.pipelineConfig.filters,
			SinkConfig:     cfg.pipelineConfig.driverConfig,
		}, driver)
		if err != nil {
			cleanupOnInitErr()
			return nil, fmt.Errorf("failed to initialize streaming pipeline: %w", err)
		}
		pipe = p
	}

	tcpAddr := cfg.tcpAddr
	if tcpAddr != "" && !strings.Contains(tcpAddr, "://") {
		tcpAddr = "tcp://" + tcpAddr
	}

	srvCfg := server.Config{
		Addr:             tcpAddr,
		BuildVersion:     cfg.buildVersion,
		Multicore:        cfg.multicore,
		ReusePort:        cfg.reusePort,
		TCPKeepAlive:     cfg.tcpKeepAlive,
		MaxPacketSize:    cfg.maxPacketSize,
		MaxConnections:   cfg.maxConnections,
		MaxSubscriptions: cfg.maxSubscriptions,
		MaxTopicLevels:   cfg.maxTopicLevels,
		WriteTimeout:     cfg.writeTimeout,
		MetricsAddr:      cfg.metricsAddr,
		ConnLimit: limiter.ConnLimiterConfig{
			GlobalRate:  cfg.rateLimitConn,
			GlobalBurst: cfg.rateLimitConnBst,
			IPRate:      cfg.rateLimitIP,
			IPBurst:     cfg.rateLimitIPBst,
		},
		PublishLimit: limiter.PublishLimiterConfig{
			Rate:  cfg.rateLimitPub,
			Burst: cfg.rateLimitPubBst,
		},
	}

	srv := server.NewServer(srvCfg, cfg.store, cfg.hookMgr, nil)
	if pipe != nil {
		srv.SetPipeline(pipe)
	}

	var mesh *cluster.ClusterMesh
	if cfg.clusterConfig != nil && cfg.clusterConfig.nodeID != "" && cfg.clusterConfig.listenAddr != "" {
		mesh = cluster.NewClusterMesh(cfg.clusterConfig.nodeID, cfg.clusterConfig.listenAddr, srv)
		if cfg.clusterConfig.secret != "" {
			mesh.SetSecret(cfg.clusterConfig.secret)
		}
		if cfg.clusterConfig.serverTLS != nil || cfg.clusterConfig.clientTLS != nil {
			mesh.SetTLSConfig(cfg.clusterConfig.serverTLS, cfg.clusterConfig.clientTLS)
		}
		srv.SetClusterMesh(mesh)
	}

	pr := srv.PipelineRouter()
	for _, pb := range cfg.pipelines {
		pr.Handle(pb.topicFilter, pb.pipeline)
	}

	return &Broker{
		cfg:            cfg,
		srv:            srv,
		store:          cfg.store,
		hookMgr:        cfg.hookMgr,
		pipelineRouter: pr,
		clusterMesh:    mesh,
	}, nil
}

// Start boots all configured listeners (Cluster Mesh, TLS, WebSocket, QUIC) and the core TCP engine.
// This call blocks until the broker is stopped or encounters an error.
func (b *Broker) Start() error {
	cleanupOnStartErr := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = b.Stop(ctx)
	}

	if b.clusterMesh != nil {
		if err := b.clusterMesh.Start(); err != nil {
			cleanupOnStartErr()
			return fmt.Errorf("cluster mesh startup failed: %w", err)
		}
		if len(b.cfg.clusterConfig.seeds) > 0 {
			if err := b.clusterMesh.Join(b.cfg.clusterConfig.seeds); err != nil {
				log.Printf("[Broker] Notice: cluster seed join: %v", err)
			}
		}
		for _, p := range b.cfg.clusterConfig.peers {
			parts := strings.Split(p, "=")
			if len(parts) == 2 {
				peerID, peerAddr := parts[0], parts[1]
				if err := b.clusterMesh.ConnectPeer(peerID, peerAddr); err != nil {
					log.Printf("[Broker] Warning: failed to connect to peer %s: %v", peerID, err)
				}
			}
		}
	}

	if b.cfg.tlsConfig != nil {
		if _, err := b.srv.StartTLS(*b.cfg.tlsConfig); err != nil {
			cleanupOnStartErr()
			return fmt.Errorf("failed to start TLS listener: %w", err)
		}
	}

	if b.cfg.wsConfig != nil {
		if _, err := b.srv.StartWS(*b.cfg.wsConfig); err != nil {
			cleanupOnStartErr()
			return fmt.Errorf("failed to start WebSocket listener: %w", err)
		}
	}

	if b.cfg.quicConfig != nil {
		if _, err := b.srv.StartQUIC(*b.cfg.quicConfig); err != nil {
			cleanupOnStartErr()
			return fmt.Errorf("failed to start QUIC listener: %w", err)
		}
	}

	for _, tr := range b.cfg.extraTransports {
		b.srv.RegisterListener(tr)
		if err := tr.Start(b.srv); err != nil {
			cleanupOnStartErr()
			return fmt.Errorf("failed to start custom transport %q: %w", tr.Name(), err)
		}
	}

	if err := b.srv.Start(); err != nil {
		cleanupOnStartErr()
		return err
	}
	return nil
}

// Ready returns a channel that is closed once the broker's transport listeners are accepting connections.
func (b *Broker) Ready() <-chan struct{} {
	return b.srv.Ready()
}

// WaitReady blocks until the broker is ready to accept connections or ctx is canceled.
func (b *Broker) WaitReady(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-b.srv.Ready():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stop gracefully shuts down the broker and all active transport listeners, cluster mesh, and storage.
// It is idempotent and safe to call multiple times.
func (b *Broker) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b.stopOnce.Do(func() {
		if b.clusterMesh != nil {
			b.clusterMesh.BroadcastPeerLeave()
		}
		if b.srv != nil {
			// Server.Stop shuts down listeners, metrics HTTP server, gnet engine, pipeline, hookMgr, and store.
			b.stopErr = b.srv.Stop(ctx)
		} else if b.store != nil {
			b.stopErr = b.store.Close()
		}
		if b.clusterMesh != nil {
			_ = b.clusterMesh.Close()
		}
	})
	return b.stopErr
}

// In-Process Pub/Sub APIs

// Publish publishes a message into the broker engine directly.
// The message is delivered to matching local subscribers, persisted if retain=true,
// sent to data streaming pipeline, and routed across cluster mesh if clustered.
func (b *Broker) Publish(topic string, payload []byte, qos byte, retain bool) error {
	return b.srv.PublishMessage(topic, qos, retain, payload)
}

// PublishMessage sends a message into the broker directly (implements BrokerInterface).
func (b *Broker) PublishMessage(topic string, qos byte, retain bool, payload []byte) error {
	return b.srv.PublishMessage(topic, qos, retain, payload)
}

// Subscribe registers an in-process topic subscriber.
// Filter supports exact topics or MQTT wildcards (+, #).
// Returns an unsubscribe function and an error if subscription fails.
func (b *Broker) Subscribe(filter string, qos byte, handler MessageHandler) (func(), error) {
	_, unsub, err := b.srv.SubscribeInternal(filter, handler)
	return unsub, err
}

// SubscribeInternal registers an in-process topic subscriber returning the unique subscription ID.
func (b *Broker) SubscribeInternal(filter string, handler func(topic string, payload []byte)) (string, func(), error) {
	return b.srv.SubscribeInternal(filter, handler)
}

// UnsubscribeInternal unregisters an in-process topic subscriber by ID.
func (b *Broker) UnsubscribeInternal(id string) error {
	return b.srv.UnsubscribeInternal(id)
}

// Server returns the underlying Server instance.
func (b *Broker) Server() *server.Server {
	return b.srv
}

// Telemetry & Management APIs (delegated directly to Server)

// GetOverview returns a snapshot of broker runtime, connection, message, and resource statistics.
func (b *Broker) GetOverview() OverviewStats {
	return b.srv.GetOverview()
}

// GetClients returns a paginated, optionally filtered slice of connected client summaries and total count.
func (b *Broker) GetClients(page, limit int, query string) ([]ClientSummary, int) {
	return b.srv.GetClients(page, limit, query)
}

// GetClientDetail returns detailed session, subscription, and mTLS certificate info for clientID.
func (b *Broker) GetClientDetail(clientID string) (*ClientDetail, bool) {
	return b.srv.GetClientDetail(clientID)
}

// KickClient forcefully disconnects the active client identified by clientID.
func (b *Broker) KickClient(clientID string) error {
	return b.srv.KickClient(clientID)
}

// GetSubscriptions returns a paginated, optionally filtered slice of active subscriptions and total count.
func (b *Broker) GetSubscriptions(page, limit int, query string) ([]SubscriptionSummary, int) {
	return b.srv.GetSubscriptions(page, limit, query)
}

// UnsubscribeClient forcibly removes a client's subscription to topic.
func (b *Broker) UnsubscribeClient(clientID, topic string) error {
	return b.srv.UnsubscribeClient(clientID, topic)
}

// GetRetainedMessages returns summaries of all non-expired retained messages stored on the broker.
func (b *Broker) GetRetainedMessages() ([]RetainedSummary, error) {
	return b.srv.GetRetainedMessages()
}

// DeleteRetainedMessage deletes any retained message stored for topic.
func (b *Broker) DeleteRetainedMessage(topic string) error {
	return b.srv.DeleteRetainedMessage(topic)
}

// GetListeners returns summaries of all registered transport listeners.
func (b *Broker) GetListeners() []ListenerSummary {
	return b.srv.GetListeners()
}

// GetClusterNodes returns a snapshot of the cluster mesh node and peer states.
func (b *Broker) GetClusterNodes() ClusterSummary {
	return b.srv.GetClusterNodes()
}

// GetPipelineStatus returns runtime metrics and configuration status for the streaming pipeline, if enabled.
func (b *Broker) GetPipelineStatus() *PipelineSummary {
	return b.srv.GetPipelineStatus()
}

// GetRules returns status snapshots for all configured forwarding rules.
func (b *Broker) GetRules() []RuleStatus {
	return b.srv.GetRules()
}

// GetRule returns the status snapshot for the forwarding rule identified by id.
func (b *Broker) GetRule(id string) (*RuleStatus, error) {
	return b.srv.GetRule(id)
}

// UpdateRule creates or updates a forwarding rule dynamically.
func (b *Broker) UpdateRule(r Rule) error {
	return b.srv.UpdateRule(r)
}

// DeleteRule removes the forwarding rule identified by id.
func (b *Broker) DeleteRule(id string) error {
	return b.srv.DeleteRule(id)
}

// PingRule probes connectivity of the sink bridge bound to the forwarding rule id.
func (b *Broker) PingRule(ctx context.Context, id string) (*RulePingResult, error) {
	return b.srv.PingRule(ctx, id)
}

// TestMatchTopic returns the IDs of all forwarding rules whose topic filters match topic.
func (b *Broker) TestMatchTopic(topic string) []string {
	return b.srv.TestMatchTopic(topic)
}

// GetBridges returns status snapshots for all configured external data bridges.
func (b *Broker) GetBridges() []BridgeStatus {
	return b.srv.GetBridges()
}

// GetBridge returns the status snapshot for the data bridge identified by id.
func (b *Broker) GetBridge(id string) (*BridgeStatus, error) {
	return b.srv.GetBridge(id)
}

// UpdateBridge creates or updates an external data bridge dynamically.
func (b *Broker) UpdateBridge(br Bridge) error {
	return b.srv.UpdateBridge(br)
}

// DeleteBridge removes the data bridge identified by id.
func (b *Broker) DeleteBridge(id string) error {
	return b.srv.DeleteBridge(id)
}

// PingBridge probes live connectivity for the data bridge identified by id.
func (b *Broker) PingBridge(ctx context.Context, id string) (*RulePingResult, error) {
	return b.srv.PingBridge(ctx, id)
}

// GetRegisteredDrivers returns the names of all registered streaming sink drivers.
func (b *Broker) GetRegisteredDrivers() []string {
	return b.srv.GetRegisteredDrivers()
}

// Idiomatic Go Pipeline & Middleware APIs

// AddProcessor attaches a named Processor to a topic pattern's pipeline.
func (b *Broker) AddProcessor(topicFilter, name string, proc Processor) {
	if b.pipelineRouter != nil {
		b.pipelineRouter.Add(topicFilter, name, proc)
	}
}

// AddProcessorFunc attaches a functional processor to a topic pattern's pipeline.
func (b *Broker) AddProcessorFunc(topicFilter, name string, matchFn func(c *Context) bool, processFn func(c *Context) error) {
	if b.pipelineRouter != nil {
		b.pipelineRouter.AddFunc(topicFilter, name, matchFn, processFn)
	}
}

// Handle registers a Pipeline for a topic pattern.
func (b *Broker) Handle(topicFilter string, p *Pipeline) {
	if b.pipelineRouter != nil {
		b.pipelineRouter.Handle(topicFilter, p)
	}
}

// RemovePipeline unregisters a pipeline for a topic pattern.
func (b *Broker) RemovePipeline(topicFilter string) bool {
	if b.pipelineRouter != nil {
		return b.pipelineRouter.Remove(topicFilter)
	}
	return false
}

// GetPipeline retrieves the pipeline for a topic pattern.
func (b *Broker) GetPipeline(topicFilter string) (*Pipeline, bool) {
	if b.pipelineRouter != nil {
		return b.pipelineRouter.Get(topicFilter)
	}
	return nil, false
}

// PipelineRouter returns the underlying pipeline Router.
func (b *Broker) PipelineRouter() *Router {
	return b.pipelineRouter
}
