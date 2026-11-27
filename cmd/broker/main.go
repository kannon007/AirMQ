package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kannon007/AirMQ/core"
	"github.com/kannon007/AirMQ/pkg/hook"
	"github.com/kannon007/AirMQ/pkg/plugin/auth_http"
	"github.com/kannon007/AirMQ/pkg/server"
	"github.com/kannon007/AirMQ/pkg/store"
)

// Build metadata injected via -ldflags.
var (
	Version   = "dev"
	Commit    = "none"
	BuildDate = "unknown"
)

type jsonDuration time.Duration

func (d *jsonDuration) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		if s == "" {
			return nil
		}
		parsed, err := time.ParseDuration(s)
		if err != nil {
			return err
		}
		*d = jsonDuration(parsed)
		return nil
	}
	var ns int64
	if err := json.Unmarshal(b, &ns); err != nil {
		return err
	}
	*d = jsonDuration(time.Duration(ns))
	return nil
}

type brokerCLIConfig struct {
	ShowVersion bool   `json:"-"`
	ConfigFile  string `json:"-"`

	Addr      string `json:"addr"`
	Multicore bool   `json:"multicore"`
	ReusePort bool   `json:"reuseport"`

	AuthURL    string                 `json:"auth_url"`
	ACLURL     string                 `json:"acl_url"`
	StaticAuth *hook.StaticAuthConfig `json:"static_auth,omitempty"`

	StoreType  string `json:"store"`
	PebbleDir  string `json:"pebble_dir"`
	BadgerDir  string `json:"badger_dir"`
	SyncWrites bool   `json:"sync_writes"`
	MaxOffline int    `json:"max_offline"`

	ClusterNodeID  string `json:"cluster_node"`
	ClusterListen  string `json:"cluster_listen"`
	ClusterPeers   string `json:"cluster_peers"`
	ClusterSeeds   string `json:"cluster_seeds"`
	ClusterSecret  string `json:"cluster_secret"`
	ClusterTLSCert string `json:"cluster_tls_cert"`
	ClusterTLSKey  string `json:"cluster_tls_key"`
	ClusterTLSCA   string `json:"cluster_tls_ca"`

	TLSAddr         string `json:"tls_addr"`
	TLSCert         string `json:"tls_cert"`
	TLSKey          string `json:"tls_key"`
	TLSCA           string `json:"tls_ca"`
	TLSVerifyClient bool   `json:"tls_verify_client"`

	WSAddr string `json:"ws_addr"`
	WSPath string `json:"ws_path"`
	WSCert string `json:"ws_cert"`
	WSKey  string `json:"ws_key"`

	QUICEnable bool   `json:"quic_enable"`
	QUICAddr   string `json:"quic_addr"`
	QUICCert   string `json:"quic_cert"`
	QUICKey    string `json:"quic_key"`

	MetricsAddr string `json:"metrics_addr"`

	RateLimitConn      float64      `json:"rate_limit_conn"`
	RateLimitConnBurst int64        `json:"rate_limit_conn_burst"`
	RateLimitPub       float64      `json:"rate_limit_pub"`
	RateLimitPubBurst  int64        `json:"rate_limit_pub_burst"`
	IPRate             float64      `json:"ip_rate"`
	IPBurst            int64        `json:"ip_burst"`
	MaxConns           int          `json:"max_conns"`
	MaxSubs            int          `json:"max_subs"`
	MaxTopicLevels     int          `json:"max_topic_levels"`
	MaxPacketSize      uint64       `json:"max_packet_size"`
	WriteTimeout       jsonDuration `json:"write_timeout"`
	ShutdownTimeout    jsonDuration `json:"shutdown_timeout"`

	LogLevel  string `json:"log_level"`
	LogFormat string `json:"log_format"`

	PipelineEnable       bool   `json:"pipeline_enable"`
	PipelineSink         string `json:"pipeline_sink"`
	PipelineTopic        string `json:"pipeline_topic"`
	PipelineSpoolDir     string `json:"pipeline_spool_dir"`
	PipelineBatchSize    int    `json:"pipeline_batch_size"`
	PipelineFlushMs      int    `json:"pipeline_flush_ms"`
	PipelineSpoolMaxGB   int    `json:"pipeline_spool_max_gb"`
	PipelineKafkaBrokers string `json:"pipeline_kafka_brokers"`
	PipelineNatsServers  string `json:"pipeline_nats_servers"`
	PipelineNatsSubject  string `json:"pipeline_nats_subject"`
	PipelineFilter       string `json:"pipeline_filter"`
}

func defaultCLIConfig() brokerCLIConfig {
	return brokerCLIConfig{
		Addr:                 "tcp://0.0.0.0:1883",
		Multicore:            true,
		ReusePort:            false,
		StoreType:            "pebble",
		PebbleDir:            "./pebble_data",
		BadgerDir:            "./badger_data",
		MaxOffline:           store.DefaultMaxOfflinePerClient,
		WSPath:               "/mqtt",
		QUICAddr:             ":14567",
		RateLimitConnBurst:   100,
		RateLimitPubBurst:    500,
		IPBurst:              100,
		WriteTimeout:         jsonDuration(5 * time.Second),
		ShutdownTimeout:      jsonDuration(5 * time.Second),
		LogLevel:             "info",
		LogFormat:            "text",
		PipelineSink:         "stdout",
		PipelineTopic:        "mqtt_telemetry",
		PipelineSpoolDir:     "./data/pipeline_spool",
		PipelineBatchSize:    1000,
		PipelineFlushMs:      20,
		PipelineSpoolMaxGB:   5,
		PipelineKafkaBrokers: "127.0.0.1:9092",
		PipelineNatsServers:  "127.0.0.1:4222",
		PipelineNatsSubject:  "mqtt_telemetry",
		PipelineFilter:       "#",
	}
}

func loadBrokerConfig(args []string, getenv func(string) string, stderr io.Writer) (brokerCLIConfig, error) {
	cfg := defaultCLIConfig()
	flagCfg := cfg

	fs := flag.NewFlagSet("airmq", flag.ContinueOnError)
	if stderr != nil {
		fs.SetOutput(stderr)
	}

	fs.BoolVar(&flagCfg.ShowVersion, "version", false, "Print version information and exit")
	fs.StringVar(&flagCfg.ConfigFile, "config", "", "Path to JSON configuration file")

	fs.StringVar(&flagCfg.Addr, "addr", flagCfg.Addr, "MQTT broker listen address")
	fs.BoolVar(&flagCfg.Multicore, "multicore", flagCfg.Multicore, "Enable multi-reactor multicore event loops")
	fs.BoolVar(&flagCfg.ReusePort, "reuseport", flagCfg.ReusePort, "Enable SO_REUSEPORT (Linux only)")

	fs.StringVar(&flagCfg.AuthURL, "auth-url", flagCfg.AuthURL, "HTTP Auth webhook endpoint (optional)")
	fs.StringVar(&flagCfg.ACLURL, "acl-url", flagCfg.ACLURL, "HTTP ACL webhook endpoint (optional)")

	fs.StringVar(&flagCfg.StoreType, "store", flagCfg.StoreType, "Storage engine: 'memory', 'pebble' (recommended), or 'badger'")
	fs.StringVar(&flagCfg.PebbleDir, "pebble-dir", flagCfg.PebbleDir, "Pebble LSM-Tree storage directory")
	fs.StringVar(&flagCfg.BadgerDir, "badger-dir", flagCfg.BadgerDir, "BadgerDB data directory")
	fs.BoolVar(&flagCfg.SyncWrites, "sync-writes", flagCfg.SyncWrites, "Enable synchronous fsync writes on Pebble/Badger storage")
	fs.IntVar(&flagCfg.MaxOffline, "max-offline", flagCfg.MaxOffline, "Max queued offline messages per client (0 = unlimited)")

	fs.StringVar(&flagCfg.ClusterNodeID, "cluster-node", flagCfg.ClusterNodeID, "Unique Cluster Node ID (e.g. 'node-1')")
	fs.StringVar(&flagCfg.ClusterListen, "cluster-listen", flagCfg.ClusterListen, "Cluster RPC mesh listen address (e.g. '127.0.0.1:19991')")
	fs.StringVar(&flagCfg.ClusterPeers, "cluster-peers", flagCfg.ClusterPeers, "Comma-separated static peer addresses (e.g. 'node-2=127.0.0.1:19992')")
	fs.StringVar(&flagCfg.ClusterSeeds, "cluster-seeds", flagCfg.ClusterSeeds, "Comma-separated seed RPC addresses for dynamic discovery")
	fs.StringVar(&flagCfg.ClusterSecret, "cluster-secret", flagCfg.ClusterSecret, "Shared HMAC secret for cluster mesh authentication")
	fs.StringVar(&flagCfg.ClusterTLSCert, "cluster-tls-cert", flagCfg.ClusterTLSCert, "Path to cluster mesh TLS certificate PEM file")
	fs.StringVar(&flagCfg.ClusterTLSKey, "cluster-tls-key", flagCfg.ClusterTLSKey, "Path to cluster mesh TLS private key PEM file")
	fs.StringVar(&flagCfg.ClusterTLSCA, "cluster-tls-ca", flagCfg.ClusterTLSCA, "Path to cluster mesh CA certificate PEM file")

	fs.StringVar(&flagCfg.TLSAddr, "tls-addr", flagCfg.TLSAddr, "MQTT over TLS listen address (e.g. ':8883')")
	fs.StringVar(&flagCfg.TLSCert, "tls-cert", flagCfg.TLSCert, "Path to TLS server certificate PEM file")
	fs.StringVar(&flagCfg.TLSKey, "tls-key", flagCfg.TLSKey, "Path to TLS server private key PEM file")
	fs.StringVar(&flagCfg.TLSCA, "tls-ca", flagCfg.TLSCA, "Path to client CA certificate PEM file for mTLS")
	fs.BoolVar(&flagCfg.TLSVerifyClient, "tls-verify-client", flagCfg.TLSVerifyClient, "Require and verify client certificate (mTLS)")

	fs.StringVar(&flagCfg.WSAddr, "ws-addr", flagCfg.WSAddr, "MQTT over WebSocket listen address (e.g. ':8083')")
	fs.StringVar(&flagCfg.WSPath, "ws-path", flagCfg.WSPath, "MQTT over WebSocket HTTP path (e.g. '/mqtt')")
	fs.StringVar(&flagCfg.WSCert, "ws-cert", flagCfg.WSCert, "Path to WSS TLS server certificate PEM file")
	fs.StringVar(&flagCfg.WSKey, "ws-key", flagCfg.WSKey, "Path to WSS TLS server private key PEM file")

	fs.BoolVar(&flagCfg.QUICEnable, "quic-enable", flagCfg.QUICEnable, "Enable MQTT over QUIC (UDP) listener")
	fs.StringVar(&flagCfg.QUICAddr, "quic-addr", flagCfg.QUICAddr, "MQTT over QUIC listen UDP address (e.g. ':14567')")
	fs.StringVar(&flagCfg.QUICCert, "quic-cert", flagCfg.QUICCert, "Path to QUIC TLS 1.3 server certificate PEM file")
	fs.StringVar(&flagCfg.QUICKey, "quic-key", flagCfg.QUICKey, "Path to QUIC TLS 1.3 server private key PEM file")

	fs.StringVar(&flagCfg.MetricsAddr, "metrics-addr", flagCfg.MetricsAddr, "Dedicated Prometheus metrics HTTP listen address (e.g. ':8080')")

	fs.Float64Var(&flagCfg.RateLimitConn, "rate-limit-conn", flagCfg.RateLimitConn, "Max new connections/sec globally (0 for unlimited)")
	fs.Int64Var(&flagCfg.RateLimitConnBurst, "rate-limit-conn-burst", flagCfg.RateLimitConnBurst, "Global connection rate limiter burst capacity")
	fs.Float64Var(&flagCfg.RateLimitPub, "rate-limit-pub", flagCfg.RateLimitPub, "Max publish msg/sec per client (0 for unlimited)")
	fs.Int64Var(&flagCfg.RateLimitPubBurst, "rate-limit-pub-burst", flagCfg.RateLimitPubBurst, "Publish rate limiter burst capacity")
	fs.Float64Var(&flagCfg.IPRate, "ip-rate", flagCfg.IPRate, "Max new connections/sec per IP (0 for unlimited)")
	fs.Int64Var(&flagCfg.IPBurst, "ip-burst", flagCfg.IPBurst, "Per-IP connection rate limiter burst capacity")

	fs.IntVar(&flagCfg.MaxConns, "max-conns", flagCfg.MaxConns, "Max concurrent connections across all transports (0 = unlimited)")
	fs.IntVar(&flagCfg.MaxSubs, "max-subs", flagCfg.MaxSubs, "Max active subscriptions per session (0 = unlimited)")
	fs.IntVar(&flagCfg.MaxTopicLevels, "max-topic-levels", flagCfg.MaxTopicLevels, "Max topic hierarchy levels (0 = unlimited)")
	fs.Uint64Var(&flagCfg.MaxPacketSize, "max-packet-size", flagCfg.MaxPacketSize, "Max inbound MQTT packet size in bytes (0 = default 4MB)")

	writeTimeout := time.Duration(flagCfg.WriteTimeout)
	shutdownTimeout := time.Duration(flagCfg.ShutdownTimeout)
	fs.DurationVar(&writeTimeout, "write-timeout", writeTimeout, "Write deadline for TLS/WS connections")
	fs.DurationVar(&shutdownTimeout, "shutdown-timeout", shutdownTimeout, "Graceful shutdown timeout")

	fs.StringVar(&flagCfg.LogLevel, "log-level", flagCfg.LogLevel, "Log level: debug, info, warn, error")
	fs.StringVar(&flagCfg.LogFormat, "log-format", flagCfg.LogFormat, "Log format: text, json")

	fs.BoolVar(&flagCfg.PipelineEnable, "pipeline-enable", flagCfg.PipelineEnable, "Enable industrial streaming pipeline (Kafka/Redpanda/NATS)")
	fs.StringVar(&flagCfg.PipelineSink, "pipeline-sink", flagCfg.PipelineSink, "Pipeline sink driver: 'stdout', 'mock', 'kafka', 'redpanda', 'nats'")
	fs.StringVar(&flagCfg.PipelineTopic, "pipeline-topic", flagCfg.PipelineTopic, "Target sink topic / table")
	fs.StringVar(&flagCfg.PipelineSpoolDir, "pipeline-spool-dir", flagCfg.PipelineSpoolDir, "Segmented disk RingBuffer spool directory")
	fs.IntVar(&flagCfg.PipelineBatchSize, "pipeline-batch-size", flagCfg.PipelineBatchSize, "Max batch size for downstream streaming")
	fs.IntVar(&flagCfg.PipelineFlushMs, "pipeline-flush-ms", flagCfg.PipelineFlushMs, "Max flush timeout in milliseconds")
	fs.IntVar(&flagCfg.PipelineSpoolMaxGB, "pipeline-spool-max-gb", flagCfg.PipelineSpoolMaxGB, "Max disk spool storage quota in GB")
	fs.StringVar(&flagCfg.PipelineKafkaBrokers, "pipeline-kafka-brokers", flagCfg.PipelineKafkaBrokers, "Comma-separated Kafka/Redpanda brokers")
	fs.StringVar(&flagCfg.PipelineNatsServers, "pipeline-nats-servers", flagCfg.PipelineNatsServers, "Comma-separated NATS servers")
	fs.StringVar(&flagCfg.PipelineNatsSubject, "pipeline-nats-subject", flagCfg.PipelineNatsSubject, "Target NATS JetStream subject")
	fs.StringVar(&flagCfg.PipelineFilter, "pipeline-filter", flagCfg.PipelineFilter, "Comma-separated MQTT topic filters to stream")

	if err := fs.Parse(args); err != nil {
		return cfg, err
	}

	explicit := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		explicit[f.Name] = true
	})

	if flagCfg.ShowVersion {
		cfg.ShowVersion = true
		return cfg, nil
	}

	configPath := flagCfg.ConfigFile
	if configPath == "" && getenv != nil {
		configPath = getenv("AIRMQ_CONFIG")
	}
	if configPath != "" {
		raw, err := os.ReadFile(configPath)
		if err != nil {
			return cfg, fmt.Errorf("failed to read config file %q: %w", configPath, err)
		}
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return cfg, fmt.Errorf("failed to parse JSON config file %q: %w", configPath, err)
		}
		cfg.ConfigFile = configPath
	}

	if getenv != nil {
		if err := applyEnvOverrides(&cfg, getenv); err != nil {
			return cfg, err
		}
	}

	applyExplicitFlags(&cfg, &flagCfg, explicit, writeTimeout, shutdownTimeout)

	if err := validateConfig(&cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func applyEnvOverrides(cfg *brokerCLIConfig, getenv func(string) string) error {
	setStr := func(key string, dst *string) {
		if v := getenv(key); v != "" {
			*dst = v
		}
	}
	setBool := func(key string, dst *bool) error {
		if v := getenv(key); v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				return fmt.Errorf("invalid boolean for %s=%q: %w", key, v, err)
			}
			*dst = b
		}
		return nil
	}
	setInt := func(key string, dst *int) error {
		if v := getenv(key); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				return fmt.Errorf("invalid integer for %s=%q: %w", key, v, err)
			}
			*dst = n
		}
		return nil
	}
	setInt64 := func(key string, dst *int64) error {
		if v := getenv(key); v != "" {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return fmt.Errorf("invalid int64 for %s=%q: %w", key, v, err)
			}
			*dst = n
		}
		return nil
	}
	setUint64 := func(key string, dst *uint64) error {
		if v := getenv(key); v != "" {
			n, err := strconv.ParseUint(v, 10, 64)
			if err != nil {
				return fmt.Errorf("invalid uint64 for %s=%q: %w", key, v, err)
			}
			*dst = n
		}
		return nil
	}
	setFloat := func(key string, dst *float64) error {
		if v := getenv(key); v != "" {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				return fmt.Errorf("invalid float for %s=%q: %w", key, v, err)
			}
			*dst = f
		}
		return nil
	}
	setDur := func(key string, dst *jsonDuration) error {
		if v := getenv(key); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil {
				return fmt.Errorf("invalid duration for %s=%q: %w", key, v, err)
			}
			*dst = jsonDuration(d)
		}
		return nil
	}

	setStr("AIRMQ_ADDR", &cfg.Addr)
	setStr("AIRMQ_AUTH_URL", &cfg.AuthURL)
	setStr("AIRMQ_ACL_URL", &cfg.ACLURL)
	setStr("AIRMQ_STORE", &cfg.StoreType)
	setStr("AIRMQ_PEBBLE_DIR", &cfg.PebbleDir)
	setStr("AIRMQ_BADGER_DIR", &cfg.BadgerDir)
	setStr("AIRMQ_CLUSTER_NODE", &cfg.ClusterNodeID)
	setStr("AIRMQ_CLUSTER_LISTEN", &cfg.ClusterListen)
	setStr("AIRMQ_CLUSTER_PEERS", &cfg.ClusterPeers)
	setStr("AIRMQ_CLUSTER_SEEDS", &cfg.ClusterSeeds)
	setStr("AIRMQ_CLUSTER_SECRET", &cfg.ClusterSecret)
	setStr("AIRMQ_CLUSTER_TLS_CERT", &cfg.ClusterTLSCert)
	setStr("AIRMQ_CLUSTER_TLS_KEY", &cfg.ClusterTLSKey)
	setStr("AIRMQ_CLUSTER_TLS_CA", &cfg.ClusterTLSCA)
	setStr("AIRMQ_TLS_ADDR", &cfg.TLSAddr)
	setStr("AIRMQ_TLS_CERT", &cfg.TLSCert)
	setStr("AIRMQ_TLS_KEY", &cfg.TLSKey)
	setStr("AIRMQ_TLS_CA", &cfg.TLSCA)
	setStr("AIRMQ_WS_ADDR", &cfg.WSAddr)
	setStr("AIRMQ_WS_PATH", &cfg.WSPath)
	setStr("AIRMQ_WS_CERT", &cfg.WSCert)
	setStr("AIRMQ_WS_KEY", &cfg.WSKey)
	setStr("AIRMQ_QUIC_ADDR", &cfg.QUICAddr)
	setStr("AIRMQ_QUIC_CERT", &cfg.QUICCert)
	setStr("AIRMQ_QUIC_KEY", &cfg.QUICKey)
	setStr("AIRMQ_METRICS_ADDR", &cfg.MetricsAddr)
	setStr("AIRMQ_LOG_LEVEL", &cfg.LogLevel)
	setStr("AIRMQ_LOG_FORMAT", &cfg.LogFormat)
	setStr("AIRMQ_PIPELINE_SINK", &cfg.PipelineSink)
	setStr("AIRMQ_PIPELINE_TOPIC", &cfg.PipelineTopic)
	setStr("AIRMQ_PIPELINE_SPOOL_DIR", &cfg.PipelineSpoolDir)
	setStr("AIRMQ_PIPELINE_KAFKA_BROKERS", &cfg.PipelineKafkaBrokers)
	setStr("AIRMQ_PIPELINE_NATS_SERVERS", &cfg.PipelineNatsServers)
	setStr("AIRMQ_PIPELINE_NATS_SUBJECT", &cfg.PipelineNatsSubject)
	setStr("AIRMQ_PIPELINE_FILTER", &cfg.PipelineFilter)

	for _, check := range []error{
		setBool("AIRMQ_MULTICORE", &cfg.Multicore),
		setBool("AIRMQ_REUSEPORT", &cfg.ReusePort),
		setBool("AIRMQ_SYNC_WRITES", &cfg.SyncWrites),
		setBool("AIRMQ_TLS_VERIFY_CLIENT", &cfg.TLSVerifyClient),
		setBool("AIRMQ_QUIC_ENABLE", &cfg.QUICEnable),
		setBool("AIRMQ_PIPELINE_ENABLE", &cfg.PipelineEnable),
		setInt("AIRMQ_MAX_OFFLINE", &cfg.MaxOffline),
		setInt("AIRMQ_MAX_CONNS", &cfg.MaxConns),
		setInt("AIRMQ_MAX_SUBS", &cfg.MaxSubs),
		setInt("AIRMQ_MAX_TOPIC_LEVELS", &cfg.MaxTopicLevels),
		setInt("AIRMQ_PIPELINE_BATCH_SIZE", &cfg.PipelineBatchSize),
		setInt("AIRMQ_PIPELINE_FLUSH_MS", &cfg.PipelineFlushMs),
		setInt("AIRMQ_PIPELINE_SPOOL_MAX_GB", &cfg.PipelineSpoolMaxGB),
		setInt64("AIRMQ_RATE_LIMIT_CONN_BURST", &cfg.RateLimitConnBurst),
		setInt64("AIRMQ_RATE_LIMIT_PUB_BURST", &cfg.RateLimitPubBurst),
		setInt64("AIRMQ_IP_BURST", &cfg.IPBurst),
		setUint64("AIRMQ_MAX_PACKET_SIZE", &cfg.MaxPacketSize),
		setFloat("AIRMQ_RATE_LIMIT_CONN", &cfg.RateLimitConn),
		setFloat("AIRMQ_RATE_LIMIT_PUB", &cfg.RateLimitPub),
		setFloat("AIRMQ_IP_RATE", &cfg.IPRate),
		setDur("AIRMQ_WRITE_TIMEOUT", &cfg.WriteTimeout),
		setDur("AIRMQ_SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout),
	} {
		if check != nil {
			return check
		}
	}
	return nil
}

func applyExplicitFlags(cfg, flagCfg *brokerCLIConfig, explicit map[string]bool, writeTimeout, shutdownTimeout time.Duration) {
	if explicit["addr"] {
		cfg.Addr = flagCfg.Addr
	}
	if explicit["multicore"] {
		cfg.Multicore = flagCfg.Multicore
	}
	if explicit["reuseport"] {
		cfg.ReusePort = flagCfg.ReusePort
	}
	if explicit["auth-url"] {
		cfg.AuthURL = flagCfg.AuthURL
	}
	if explicit["acl-url"] {
		cfg.ACLURL = flagCfg.ACLURL
	}
	if explicit["store"] {
		cfg.StoreType = flagCfg.StoreType
	}
	if explicit["pebble-dir"] {
		cfg.PebbleDir = flagCfg.PebbleDir
	}
	if explicit["badger-dir"] {
		cfg.BadgerDir = flagCfg.BadgerDir
	}
	if explicit["sync-writes"] {
		cfg.SyncWrites = flagCfg.SyncWrites
	}
	if explicit["max-offline"] {
		cfg.MaxOffline = flagCfg.MaxOffline
	}
	if explicit["cluster-node"] {
		cfg.ClusterNodeID = flagCfg.ClusterNodeID
	}
	if explicit["cluster-listen"] {
		cfg.ClusterListen = flagCfg.ClusterListen
	}
	if explicit["cluster-peers"] {
		cfg.ClusterPeers = flagCfg.ClusterPeers
	}
	if explicit["cluster-seeds"] {
		cfg.ClusterSeeds = flagCfg.ClusterSeeds
	}
	if explicit["cluster-secret"] {
		cfg.ClusterSecret = flagCfg.ClusterSecret
	}
	if explicit["cluster-tls-cert"] {
		cfg.ClusterTLSCert = flagCfg.ClusterTLSCert
	}
	if explicit["cluster-tls-key"] {
		cfg.ClusterTLSKey = flagCfg.ClusterTLSKey
	}
	if explicit["cluster-tls-ca"] {
		cfg.ClusterTLSCA = flagCfg.ClusterTLSCA
	}
	if explicit["tls-addr"] {
		cfg.TLSAddr = flagCfg.TLSAddr
	}
	if explicit["tls-cert"] {
		cfg.TLSCert = flagCfg.TLSCert
	}
	if explicit["tls-key"] {
		cfg.TLSKey = flagCfg.TLSKey
	}
	if explicit["tls-ca"] {
		cfg.TLSCA = flagCfg.TLSCA
	}
	if explicit["tls-verify-client"] {
		cfg.TLSVerifyClient = flagCfg.TLSVerifyClient
	}
	if explicit["ws-addr"] {
		cfg.WSAddr = flagCfg.WSAddr
	}
	if explicit["ws-path"] {
		cfg.WSPath = flagCfg.WSPath
	}
	if explicit["ws-cert"] {
		cfg.WSCert = flagCfg.WSCert
	}
	if explicit["ws-key"] {
		cfg.WSKey = flagCfg.WSKey
	}
	if explicit["quic-enable"] {
		cfg.QUICEnable = flagCfg.QUICEnable
	}
	if explicit["quic-addr"] {
		cfg.QUICAddr = flagCfg.QUICAddr
	}
	if explicit["quic-cert"] {
		cfg.QUICCert = flagCfg.QUICCert
	}
	if explicit["quic-key"] {
		cfg.QUICKey = flagCfg.QUICKey
	}
	if explicit["metrics-addr"] {
		cfg.MetricsAddr = flagCfg.MetricsAddr
	}
	if explicit["rate-limit-conn"] {
		cfg.RateLimitConn = flagCfg.RateLimitConn
	}
	if explicit["rate-limit-conn-burst"] {
		cfg.RateLimitConnBurst = flagCfg.RateLimitConnBurst
	}
	if explicit["rate-limit-pub"] {
		cfg.RateLimitPub = flagCfg.RateLimitPub
	}
	if explicit["rate-limit-pub-burst"] {
		cfg.RateLimitPubBurst = flagCfg.RateLimitPubBurst
	}
	if explicit["ip-rate"] {
		cfg.IPRate = flagCfg.IPRate
	}
	if explicit["ip-burst"] {
		cfg.IPBurst = flagCfg.IPBurst
	}
	if explicit["max-conns"] {
		cfg.MaxConns = flagCfg.MaxConns
	}
	if explicit["max-subs"] {
		cfg.MaxSubs = flagCfg.MaxSubs
	}
	if explicit["max-topic-levels"] {
		cfg.MaxTopicLevels = flagCfg.MaxTopicLevels
	}
	if explicit["max-packet-size"] {
		cfg.MaxPacketSize = flagCfg.MaxPacketSize
	}
	if explicit["write-timeout"] {
		cfg.WriteTimeout = jsonDuration(writeTimeout)
	}
	if explicit["shutdown-timeout"] {
		cfg.ShutdownTimeout = jsonDuration(shutdownTimeout)
	}
	if explicit["log-level"] {
		cfg.LogLevel = flagCfg.LogLevel
	}
	if explicit["log-format"] {
		cfg.LogFormat = flagCfg.LogFormat
	}
	if explicit["pipeline-enable"] {
		cfg.PipelineEnable = flagCfg.PipelineEnable
	}
	if explicit["pipeline-sink"] {
		cfg.PipelineSink = flagCfg.PipelineSink
	}
	if explicit["pipeline-topic"] {
		cfg.PipelineTopic = flagCfg.PipelineTopic
	}
	if explicit["pipeline-spool-dir"] {
		cfg.PipelineSpoolDir = flagCfg.PipelineSpoolDir
	}
	if explicit["pipeline-batch-size"] {
		cfg.PipelineBatchSize = flagCfg.PipelineBatchSize
	}
	if explicit["pipeline-flush-ms"] {
		cfg.PipelineFlushMs = flagCfg.PipelineFlushMs
	}
	if explicit["pipeline-spool-max-gb"] {
		cfg.PipelineSpoolMaxGB = flagCfg.PipelineSpoolMaxGB
	}
	if explicit["pipeline-kafka-brokers"] {
		cfg.PipelineKafkaBrokers = flagCfg.PipelineKafkaBrokers
	}
	if explicit["pipeline-nats-servers"] {
		cfg.PipelineNatsServers = flagCfg.PipelineNatsServers
	}
	if explicit["pipeline-nats-subject"] {
		cfg.PipelineNatsSubject = flagCfg.PipelineNatsSubject
	}
	if explicit["pipeline-filter"] {
		cfg.PipelineFilter = flagCfg.PipelineFilter
	}
}

func validateConfig(cfg *brokerCLIConfig) error {
	if cfg.TLSAddr != "" && (cfg.TLSCert == "" || cfg.TLSKey == "") {
		return fmt.Errorf("-tls-addr requires both -tls-cert and -tls-key")
	}
	if (cfg.WSCert != "") != (cfg.WSKey != "") {
		return fmt.Errorf("-ws-cert and -ws-key must both be specified together")
	}
	if (cfg.ClusterNodeID != "") != (cfg.ClusterListen != "") {
		return fmt.Errorf("-cluster-node and -cluster-listen must both be specified together")
	}
	if (cfg.ClusterTLSCert != "") != (cfg.ClusterTLSKey != "") {
		return fmt.Errorf("-cluster-tls-cert and -cluster-tls-key must both be specified together")
	}
	if cfg.MaxPacketSize > uint64(^uint32(0)) {
		return fmt.Errorf("-max-packet-size exceeds uint32 maximum (%d)", ^uint32(0))
	}
	if _, err := parseLogLevel(cfg.LogLevel); err != nil {
		return err
	}
	switch strings.ToLower(strings.TrimSpace(cfg.LogFormat)) {
	case "", "text", "json":
	default:
		return fmt.Errorf("unknown -log-format %q (supported: text, json)", cfg.LogFormat)
	}
	return nil
}

func parseLogLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("unknown -log-level %q (supported: debug, info, warn, error)", s)
	}
}

func buildLogger(levelStr, formatStr string, out io.Writer) (*slog.Logger, error) {
	lvl, err := parseLogLevel(levelStr)
	if err != nil {
		return nil, err
	}
	opts := &slog.HandlerOptions{Level: lvl}
	var h slog.Handler
	switch strings.ToLower(strings.TrimSpace(formatStr)) {
	case "", "text":
		h = slog.NewTextHandler(out, opts)
	case "json":
		h = slog.NewJSONHandler(out, opts)
	default:
		return nil, fmt.Errorf("unknown -log-format %q (supported: text, json)", formatStr)
	}
	return slog.New(h), nil
}

func loadClusterTLSConfig(certFile, keyFile, caFile string) (serverTLS, clientTLS *tls.Config, err error) {
	if certFile == "" && keyFile == "" && caFile == "" {
		return nil, nil, nil
	}
	if (certFile != "") != (keyFile != "") {
		return nil, nil, fmt.Errorf("-cluster-tls-cert and -cluster-tls-key must both be specified")
	}

	var certs []tls.Certificate
	if certFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to load cluster TLS key pair: %w", err)
		}
		certs = []tls.Certificate{cert}
	}

	var caPool *x509.CertPool
	if caFile != "" {
		caPEM, err := os.ReadFile(caFile)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to read cluster TLS CA file %q: %w", caFile, err)
		}
		caPool = x509.NewCertPool()
		if !caPool.AppendCertsFromPEM(caPEM) {
			return nil, nil, fmt.Errorf("failed to parse cluster TLS CA file %q", caFile)
		}
	}

	if len(certs) > 0 || caPool != nil {
		serverTLS = &tls.Config{
			Certificates: certs,
			MinVersion:   tls.VersionTLS12,
		}
		if caPool != nil {
			serverTLS.ClientCAs = caPool
			serverTLS.ClientAuth = tls.RequireAndVerifyClientCert
		}
		clientTLS = &tls.Config{
			Certificates: certs,
			RootCAs:      caPool,
			MinVersion:   tls.VersionTLS12,
		}
	}
	return serverTLS, clientTLS, nil
}

func main() {
	server.BuildVersion = Version

	cfg, err := loadBrokerConfig(os.Args[1:], os.Getenv, os.Stderr)
	if err != nil {
		if err == flag.ErrHelp {
			os.Exit(0)
		}
		fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
		os.Exit(2)
	}

	if cfg.ShowVersion {
		fmt.Printf("AirMQ %s (commit=%s, built=%s, go=%s)\n", Version, Commit, BuildDate, runtime.Version())
		return
	}

	logger, err := buildLogger(cfg.LogLevel, cfg.LogFormat, os.Stderr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "logger initialization error: %v\n", err)
		os.Exit(2)
	}
	slog.SetDefault(logger)

	slog.Info("Starting AirMQ broker",
		"version", Version,
		"commit", Commit,
		"addr", cfg.Addr,
		"cpus", runtime.NumCPU(),
		"multicore", cfg.Multicore,
		"store", strings.ToLower(cfg.StoreType),
	)

	// 1. Initialize Storage Engine
	var msgStore store.MessageStore
	switch strings.ToLower(cfg.StoreType) {
	case "pebble":
		slog.Info("Initializing Pebble LSM-Tree storage", "dir", cfg.PebbleDir, "sync_writes", cfg.SyncWrites, "max_offline", cfg.MaxOffline)
		ps, err := store.NewPebbleStore(cfg.PebbleDir)
		if err != nil {
			slog.Error("Failed to initialize PebbleStore", "error", err)
			os.Exit(1)
		}
		msgStore = ps
	case "badger":
		slog.Info("Initializing BadgerDB storage", "dir", cfg.BadgerDir, "sync_writes", cfg.SyncWrites, "max_offline", cfg.MaxOffline)
		bs, err := store.NewBadgerStore(cfg.BadgerDir)
		if err != nil {
			slog.Error("Failed to initialize BadgerStore", "error", err)
			os.Exit(1)
		}
		msgStore = bs
	case "memory":
		slog.Info("Initializing in-memory storage", "max_offline", cfg.MaxOffline)
		msgStore = store.NewMemoryStore()
	default:
		slog.Error("Unknown storage engine (supported: memory, pebble, badger)", "store", cfg.StoreType)
		os.Exit(1)
	}

	// 2. Initialize Hook Manager & Plugins
	hookMgr := hook.NewManager()
	if cfg.AuthURL != "" || cfg.ACLURL != "" {
		slog.Info("Activating HTTP Auth/ACL plugin", "auth_url", cfg.AuthURL, "acl_url", cfg.ACLURL)
		httpHook := auth_http.NewHTTPAuthHook(auth_http.HTTPAuthConfig{
			AuthURL:  cfg.AuthURL,
			ACLURL:   cfg.ACLURL,
			CacheTTL: 5 * time.Minute,
		})
		hookMgr.Register(httpHook)
	}

	// 3. Assemble Core Broker Options
	brokerOpts := []core.Option{
		core.WithBuildVersion(Version),
		core.WithTCP(cfg.Addr),
		core.WithMulticore(cfg.Multicore),
		core.WithReusePort(cfg.ReusePort),
		core.WithStore(msgStore),
		core.WithSyncWrites(cfg.SyncWrites),
		core.WithMaxOfflinePerClient(cfg.MaxOffline),
		core.WithHookManager(hookMgr),
		core.WithRateLimit(cfg.RateLimitConn, float64(cfg.RateLimitConnBurst), cfg.RateLimitPub, float64(cfg.RateLimitPubBurst)),
		core.WithIPRateLimit(cfg.IPRate, cfg.IPBurst),
		core.WithMaxConnections(cfg.MaxConns),
		core.WithMaxSubscriptions(cfg.MaxSubs),
		core.WithMaxTopicLevels(cfg.MaxTopicLevels),
		core.WithMaxPacketSize(uint32(cfg.MaxPacketSize)),
		core.WithWriteTimeout(time.Duration(cfg.WriteTimeout)),
	}

	if cfg.StaticAuth != nil {
		slog.Info("Activating StaticAuthHook", "users", len(cfg.StaticAuth.Users), "rules", len(cfg.StaticAuth.Rules))
		brokerOpts = append(brokerOpts, core.WithStaticAuth(*cfg.StaticAuth))
	}

	if cfg.MetricsAddr != "" {
		slog.Info("Enabling Prometheus metrics & health probes", "addr", cfg.MetricsAddr)
		brokerOpts = append(brokerOpts, core.WithMetrics(cfg.MetricsAddr))
	}

	if cfg.PipelineEnable {
		slog.Info("Activating industrial streaming pipeline",
			"sink", cfg.PipelineSink,
			"batch_size", cfg.PipelineBatchSize,
			"spool_dir", cfg.PipelineSpoolDir,
			"max_disk_gb", cfg.PipelineSpoolMaxGB,
		)

		var sinkCfg map[string]any
		switch strings.ToLower(cfg.PipelineSink) {
		case "nats":
			sinkCfg = map[string]any{
				"servers": strings.Split(cfg.PipelineNatsServers, ","),
				"subject": cfg.PipelineNatsSubject,
				"topic":   cfg.PipelineNatsSubject,
			}
		default:
			sinkCfg = map[string]any{
				"brokers": strings.Split(cfg.PipelineKafkaBrokers, ","),
				"servers": strings.Split(cfg.PipelineKafkaBrokers, ","),
				"topic":   cfg.PipelineTopic,
			}
		}

		var topicFilters []string
		if cfg.PipelineFilter != "" {
			topicFilters = strings.Split(cfg.PipelineFilter, ",")
		}

		brokerOpts = append(brokerOpts,
			core.WithPipeline(cfg.PipelineSink, sinkCfg, topicFilters, cfg.PipelineSpoolDir),
			core.WithPipelineSpool(cfg.PipelineBatchSize, cfg.PipelineFlushMs, cfg.PipelineSpoolMaxGB),
		)
	}

	if cfg.TLSAddr != "" && cfg.TLSCert != "" && cfg.TLSKey != "" {
		slog.Info("Enabling MQTT over TLS listener", "addr", cfg.TLSAddr, "mtls", cfg.TLSVerifyClient)
		brokerOpts = append(brokerOpts, core.WithTLS(server.TLSConfig{
			Addr:              cfg.TLSAddr,
			CertFile:          cfg.TLSCert,
			KeyFile:           cfg.TLSKey,
			ClientCAFile:      cfg.TLSCA,
			RequireClientCert: cfg.TLSVerifyClient,
		}))
	}

	if cfg.WSAddr != "" {
		if cfg.WSCert != "" && cfg.WSKey != "" {
			slog.Info("Enabling MQTT over WSS listener", "addr", cfg.WSAddr, "path", cfg.WSPath)
			brokerOpts = append(brokerOpts, core.WithWebSocketTLS(cfg.WSAddr, cfg.WSPath, cfg.WSCert, cfg.WSKey))
		} else {
			slog.Info("Enabling MQTT over WS listener", "addr", cfg.WSAddr, "path", cfg.WSPath)
			brokerOpts = append(brokerOpts, core.WithWebSocket(cfg.WSAddr, cfg.WSPath))
		}
	}

	if cfg.QUICEnable {
		slog.Info("Enabling MQTT over QUIC listener", "addr", cfg.QUICAddr)
		brokerOpts = append(brokerOpts, core.WithQUIC(server.QUICConfig{
			Addr:     cfg.QUICAddr,
			CertFile: cfg.QUICCert,
			KeyFile:  cfg.QUICKey,
		}))
	}

	if cfg.ClusterNodeID != "" && cfg.ClusterListen != "" {
		slog.Info("Initializing cluster mesh", "node_id", cfg.ClusterNodeID, "listen", cfg.ClusterListen)
		var seeds []string
		if cfg.ClusterSeeds != "" {
			seeds = strings.Split(cfg.ClusterSeeds, ",")
		}
		brokerOpts = append(brokerOpts, core.WithCluster(cfg.ClusterNodeID, cfg.ClusterListen, seeds))
		if cfg.ClusterPeers != "" {
			brokerOpts = append(brokerOpts, core.WithClusterPeers(strings.Split(cfg.ClusterPeers, ",")))
		}
		if cfg.ClusterSecret != "" {
			brokerOpts = append(brokerOpts, core.WithClusterSecret(cfg.ClusterSecret))
		}
		srvTLS, cliTLS, err := loadClusterTLSConfig(cfg.ClusterTLSCert, cfg.ClusterTLSKey, cfg.ClusterTLSCA)
		if err != nil {
			_ = msgStore.Close()
			slog.Error("Failed to load cluster TLS configuration", "error", err)
			os.Exit(1)
		}
		if srvTLS != nil || cliTLS != nil {
			slog.Info("Enabling cluster mesh TLS", "mtls", cfg.ClusterTLSCA != "")
			brokerOpts = append(brokerOpts, core.WithClusterTLS(srvTLS, cliTLS))
		}
	}

	// 4. Instantiate Core Broker
	broker, err := core.NewBroker(brokerOpts...)
	if err != nil {
		slog.Error("Failed to initialize broker engine", "error", err)
		os.Exit(1)
	}

	// 5. Graceful shutdown handler
	shutdownTimeout := time.Duration(cfg.ShutdownTimeout)
	if shutdownTimeout <= 0 {
		shutdownTimeout = 5 * time.Second
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	doneCh := make(chan struct{})
	exitCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		select {
		case sig := <-sigCh:
			slog.Info("Received termination signal, shutting down broker", "signal", sig.String(), "timeout", shutdownTimeout)
			ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()
			if err := broker.Stop(ctx); err != nil {
				slog.Error("Broker stop error", "error", err)
			}
		case <-exitCh:
		}
	}()

	if err := broker.Start(); err != nil {
		close(exitCh)
		<-doneCh
		slog.Error("Broker startup failed", "error", err)
		os.Exit(1)
	}
	close(exitCh)
	<-doneCh
	slog.Info("AirMQ broker stopped cleanly")
}
