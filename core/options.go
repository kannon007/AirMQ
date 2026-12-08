package core

import (
	"crypto/tls"
	"time"

	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/store"
)

type brokerConfig struct {
	initErr          error
	tcpAddr          string
	multicore        bool
	reusePort        bool
	tcpKeepAlive     time.Duration
	store            store.MessageStore
	useFileStore     bool
	fileStoreDir     string
	fileStoreOpts    *store.FileStoreOptions
	syncWritesSet    bool
	syncWrites       bool
	maxOfflineSet    bool
	maxOffline       int
	hookMgr          *hook.Manager
	extraHooks       []Hook
	staticAuth       *StaticAuthConfig
	buildVersion     string
	metricsAddr      string
	rateLimitConn    float64
	rateLimitConnBst int64
	rateLimitIP      float64
	rateLimitIPBst   int64
	rateLimitPub     float64
	rateLimitPubBst  int64
	maxConnections   int
	maxSubscriptions int
	maxTopicLevels   int
	maxPacketSize    uint32
	writeTimeout     time.Duration
	tlsConfig        *TLSConfig
	wsConfig         *WSConfig
	quicConfig       *QUICConfig
	extraTransports  []TransportListener
	pipelineConfig   *pipelineConfigWrapper
	clusterConfig    *clusterConfigWrapper
	pipelines        []pipelineBindingConfig
}

type pipelineBindingConfig struct {
	topicFilter string
	pipeline    *Pipeline
}

type pipelineConfigWrapper struct {
	driver       string
	driverConfig map[string]any
	filters      []string
	spoolDir     string
	batchSize    int
	flushMs      int
	maxQuotaGB   int
}

type clusterConfigWrapper struct {
	nodeID     string
	listenAddr string
	seeds      []string
	peers      []string
	secret     string
	serverTLS  *tls.Config
	clientTLS  *tls.Config
}

// Option configures the Broker during initialization.
type Option func(*brokerConfig)

func defaultBrokerConfig() *brokerConfig {
	return &brokerConfig{
		tcpAddr:          ":1883",
		multicore:        true,
		reusePort:        true,
		tcpKeepAlive:     60 * time.Second,
		store:            store.NewMemoryStore(),
		hookMgr:          hook.NewManager(),
		rateLimitConnBst: 1000,
		rateLimitIPBst:   100,
		rateLimitPubBst:  500,
	}
}

func replaceStore(c *brokerConfig, next store.MessageStore) {
	if c.store != nil && c.store != next {
		_ = c.store.Close()
	}
	c.store = next
}

// WithTCP sets the listening TCP address for standard MQTT (default: ":1883").
func WithTCP(addr string) Option {
	return func(c *brokerConfig) {
		c.tcpAddr = addr
	}
}

// WithMulticore configures whether gnet reactor uses multiple CPU event loops.
func WithMulticore(multicore bool) Option {
	return func(c *brokerConfig) {
		c.multicore = multicore
	}
}

// WithReusePort enables SO_REUSEPORT socket option.
func WithReusePort(reusePort bool) Option {
	return func(c *brokerConfig) {
		c.reusePort = reusePort
	}
}

// WithTransport registers a custom transport listener (implementing TransportListener)
// that will be started alongside TCP/TLS/WS/QUIC and stopped cleanly on Broker.Stop.
func WithTransport(l TransportListener) Option {
	return func(c *brokerConfig) {
		if l != nil {
			c.extraTransports = append(c.extraTransports, l)
		}
	}
}

// WithStore injects a custom storage engine implementing MessageStore.
func WithStore(s MessageStore) Option {
	return func(c *brokerConfig) {
		if s != nil {
			c.useFileStore = false
			c.fileStoreDir = ""
			c.fileStoreOpts = nil
			replaceStore(c, s)
		}
	}
}

// WithMemoryStore uses ultra-fast in-memory storage (default).
func WithMemoryStore() Option {
	return func(c *brokerConfig) {
		c.useFileStore = false
		c.fileStoreDir = ""
		c.fileStoreOpts = nil
		replaceStore(c, store.NewMemoryStore())
	}
}

// WithFileStore configures the built-in zero-dependency pure-Go binary FileStore at dataDir.
// FileStore initialization is deferred until NewBroker so WithSyncWrites and WithMaxOfflinePerClient
// take effect before WAL/segment recovery runs.
func WithFileStore(dataDir string) Option {
	return func(c *brokerConfig) {
		c.useFileStore = true
		c.fileStoreDir = dataDir
		c.fileStoreOpts = nil
	}
}

// WithFileStoreOptions configures the built-in binary FileStore at dataDir with explicit FileStoreOptions
// applied before WAL/segment recovery runs.
func WithFileStoreOptions(dataDir string, opts FileStoreOptions) Option {
	return func(c *brokerConfig) {
		cp := opts
		c.useFileStore = true
		c.fileStoreDir = dataDir
		c.fileStoreOpts = &cp
	}
}

// WithSyncWrites configures whether persistent storage engines flush writes synchronously to disk.
func WithSyncWrites(sync bool) Option {
	return func(c *brokerConfig) {
		c.syncWritesSet = true
		c.syncWrites = sync
	}
}

// WithMaxOfflinePerClient configures the maximum number of queued offline messages per client.
// Values <= 0 disable the per-client cap.
func WithMaxOfflinePerClient(limit int) Option {
	return func(c *brokerConfig) {
		c.maxOfflineSet = true
		c.maxOffline = limit
	}
}

// WithHookManager configures custom authentication and lifecycle hooks.
func WithHookManager(mgr *hook.Manager) Option {
	return func(c *brokerConfig) {
		if mgr != nil {
			c.hookMgr = mgr
		}
	}
}

// WithHook registers a lifecycle, authentication, or validator hook into the broker.
func WithHook(h Hook) Option {
	return func(c *brokerConfig) {
		if h != nil {
			c.extraHooks = append(c.extraHooks, h)
		}
	}
}

// WithStaticAuth enables built-in static user authentication and ordered topic ACLs.
func WithStaticAuth(cfg StaticAuthConfig) Option {
	return func(c *brokerConfig) {
		cp := cfg
		c.staticAuth = &cp
	}
}

// WithBuildVersion sets the reported broker build version string via server.Config.BuildVersion.
func WithBuildVersion(version string) Option {
	return func(c *brokerConfig) {
		if version != "" {
			c.buildVersion = version
		}
	}
}

// WithWebSocket enables MQTT over WebSocket listener (e.g. ":8083", "/mqtt").
func WithWebSocket(addr, path string) Option {
	return func(c *brokerConfig) {
		if addr != "" {
			if c.wsConfig == nil {
				c.wsConfig = &WSConfig{}
			}
			c.wsConfig.Addr = addr
			c.wsConfig.Path = path
		}
	}
}

// WithWebSocketTLS enables MQTT over secure WebSocket (WSS) listener using certFile and keyFile.
func WithWebSocketTLS(addr, path, certFile, keyFile string) Option {
	return func(c *brokerConfig) {
		if addr == "" && c.wsConfig == nil {
			return
		}
		if c.wsConfig == nil {
			c.wsConfig = &WSConfig{}
		}
		if addr != "" {
			c.wsConfig.Addr = addr
		}
		if path != "" {
			c.wsConfig.Path = path
		}
		c.wsConfig.CertFile = certFile
		c.wsConfig.KeyFile = keyFile
	}
}

// WithTLS enables MQTT over TLS listener with optional mutual TLS (mTLS).
func WithTLS(cfg TLSConfig) Option {
	return func(c *brokerConfig) {
		c.tlsConfig = &cfg
	}
}

// WithQUIC enables MQTT over QUIC (UDP) listener.
func WithQUIC(cfg QUICConfig) Option {
	return func(c *brokerConfig) {
		c.quicConfig = &cfg
	}
}

// WithRateLimit configures connection and publish token-bucket rate limiters.
func WithRateLimit(connRate, connBurst, pubRate, pubBurst float64) Option {
	return func(c *brokerConfig) {
		c.rateLimitConn = connRate
		c.rateLimitConnBst = int64(connBurst)
		c.rateLimitPub = pubRate
		c.rateLimitPubBst = int64(pubBurst)
	}
}

// WithIPRateLimit configures per-source-IP connection handshake rate limiting.
func WithIPRateLimit(ipRate float64, ipBurst int64) Option {
	return func(c *brokerConfig) {
		c.rateLimitIP = ipRate
		c.rateLimitIPBst = ipBurst
	}
}

// WithMaxConnections sets the maximum concurrent connections across all listeners (0 = unlimited).
func WithMaxConnections(n int) Option {
	return func(c *brokerConfig) {
		c.maxConnections = n
	}
}

// WithMaxSubscriptions sets the maximum active subscriptions per session (0 = unlimited).
func WithMaxSubscriptions(n int) Option {
	return func(c *brokerConfig) {
		c.maxSubscriptions = n
	}
}

// WithMaxTopicLevels sets the maximum allowed topic hierarchy levels separated by '/' (0 = unlimited).
func WithMaxTopicLevels(n int) Option {
	return func(c *brokerConfig) {
		c.maxTopicLevels = n
	}
}

// WithMaxPacketSize sets the maximum inbound MQTT packet size post-authentication (0 = default 4MB).
func WithMaxPacketSize(size uint32) Option {
	return func(c *brokerConfig) {
		c.maxPacketSize = size
	}
}

// WithWriteTimeout sets the write deadline applied to TLS and WebSocket connections.
func WithWriteTimeout(d time.Duration) Option {
	return func(c *brokerConfig) {
		c.writeTimeout = d
	}
}

// WithMetrics enables dedicated Prometheus HTTP metrics endpoint (e.g. ":8080").
func WithMetrics(addr string) Option {
	return func(c *brokerConfig) {
		c.metricsAddr = addr
	}
}

// WithPipeline enables the industrial streaming pipeline (Kafka, NATS, Redpanda, stdout, mock).
func WithPipeline(driver string, driverConfig map[string]any, topicFilters []string, spoolDir string) Option {
	return func(c *brokerConfig) {
		if driver == "" {
			driver = "stdout"
		}
		if spoolDir == "" {
			spoolDir = "./data/pipeline_spool"
		}
		batchSize, flushMs, maxQuotaGB := 1000, 20, 5
		if c.pipelineConfig != nil {
			if c.pipelineConfig.batchSize > 0 {
				batchSize = c.pipelineConfig.batchSize
			}
			if c.pipelineConfig.flushMs > 0 {
				flushMs = c.pipelineConfig.flushMs
			}
			if c.pipelineConfig.maxQuotaGB > 0 {
				maxQuotaGB = c.pipelineConfig.maxQuotaGB
			}
		}
		c.pipelineConfig = &pipelineConfigWrapper{
			driver:       driver,
			driverConfig: driverConfig,
			filters:      topicFilters,
			spoolDir:     spoolDir,
			batchSize:    batchSize,
			flushMs:      flushMs,
			maxQuotaGB:   maxQuotaGB,
		}
	}
}

// WithPipelineSpool configures pipeline spool tuning (batch size, flush timeout ms, max quota GB).
func WithPipelineSpool(batchSize, flushMs, maxQuotaGB int) Option {
	return func(c *brokerConfig) {
		if c.pipelineConfig == nil {
			c.pipelineConfig = &pipelineConfigWrapper{
				batchSize:  1000,
				flushMs:    20,
				maxQuotaGB: 5,
			}
		}
		if batchSize > 0 {
			c.pipelineConfig.batchSize = batchSize
		}
		if flushMs > 0 {
			c.pipelineConfig.flushMs = flushMs
		}
		if maxQuotaGB > 0 {
			c.pipelineConfig.maxQuotaGB = maxQuotaGB
		}
	}
}

// WithCluster enables dynamic decentralized Gossip mesh clustering.
func WithCluster(nodeID, listenAddr string, seeds []string) Option {
	return func(c *brokerConfig) {
		if c.clusterConfig == nil {
			c.clusterConfig = &clusterConfigWrapper{}
		}
		c.clusterConfig.nodeID = nodeID
		c.clusterConfig.listenAddr = listenAddr
		c.clusterConfig.seeds = seeds
	}
}

// WithClusterPeers specifies static cluster peers (e.g. ["node-2=127.0.0.1:19992"]).
func WithClusterPeers(peers []string) Option {
	return func(c *brokerConfig) {
		if c.clusterConfig == nil {
			c.clusterConfig = &clusterConfigWrapper{}
		}
		c.clusterConfig.peers = peers
	}
}

// WithClusterSecret sets the shared HMAC secret used to authenticate cluster mesh frames.
func WithClusterSecret(secret string) Option {
	return func(c *brokerConfig) {
		if c.clusterConfig == nil {
			c.clusterConfig = &clusterConfigWrapper{}
		}
		c.clusterConfig.secret = secret
	}
}

// WithClusterTLS configures optional TLS encryption for inter-node cluster mesh connections.
func WithClusterTLS(serverTLS, clientTLS *tls.Config) Option {
	return func(c *brokerConfig) {
		if c.clusterConfig == nil {
			c.clusterConfig = &clusterConfigWrapper{}
		}
		if serverTLS != nil {
			c.clusterConfig.serverTLS = serverTLS.Clone()
		} else {
			c.clusterConfig.serverTLS = nil
		}
		if clientTLS != nil {
			c.clusterConfig.clientTLS = clientTLS.Clone()
		} else {
			c.clusterConfig.clientTLS = nil
		}
	}
}

// WithPipe binds a topic filter to a composable in-process Pipe (Pipeline) for synchronous message processing.
func WithPipe(topicFilter string, p *Pipeline) Option {
	return func(c *brokerConfig) {
		if p != nil && topicFilter != "" {
			c.pipelines = append(c.pipelines, pipelineBindingConfig{
				topicFilter: topicFilter,
				pipeline:    p,
			})
		}
	}
}

// WithMiddleware binds one or more synchronous in-process Processors to a topic filter.
// Multiple calls targeting the same topicFilter append sequentially to a shared Pipe.
func WithMiddleware(topicFilter string, processors ...Processor) Option {
	return func(c *brokerConfig) {
		if topicFilter == "" || len(processors) == 0 {
			return
		}
		var target *Pipe
		for _, binding := range c.pipelines {
			if binding.topicFilter == topicFilter && binding.pipeline != nil {
				target = binding.pipeline
				break
			}
		}
		for _, proc := range processors {
			if proc == nil {
				continue
			}
			if target == nil {
				target = NewPipe()
				c.pipelines = append(c.pipelines, pipelineBindingConfig{
					topicFilter: topicFilter,
					pipeline:    target,
				})
			}
			target.Add("", proc)
		}
	}
}

// WithProcessor binds a named processor directly to a topic filter.
// Multiple processors bound to the same topicFilter are chained sequentially in a shared Pipe.
func WithProcessor(topicFilter string, name string, proc Processor) Option {
	return func(c *brokerConfig) {
		if proc != nil && topicFilter != "" {
			for _, binding := range c.pipelines {
				if binding.topicFilter == topicFilter && binding.pipeline != nil {
					binding.pipeline.Add(name, proc)
					return
				}
			}
			p := NewPipe()
			p.Add(name, proc)
			c.pipelines = append(c.pipelines, pipelineBindingConfig{
				topicFilter: topicFilter,
				pipeline:    p,
			})
		}
	}
}
