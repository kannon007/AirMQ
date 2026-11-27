package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadBrokerConfig_PrecedenceJSONEnvFlags(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "airmq.json")
	jsonData := `{
		"addr": "tcp://127.0.0.1:2883",
		"store": "memory",
		"acl_url": "http://127.0.0.1:9001/acl",
		"ip_rate": 25.5,
		"ip_burst": 40,
		"max_conns": 500,
		"max_subs": 12,
		"max_topic_levels": 6,
		"max_packet_size": 1048576,
		"write_timeout": "3s",
		"shutdown_timeout": "9s",
		"sync_writes": true,
		"max_offline": 42,
		"log_level": "warn",
		"log_format": "json",
		"static_auth": {
			"users": [{"username": "u1", "password": "p1"}],
			"allow_anonymous": false
		}
	}`
	if err := os.WriteFile(cfgPath, []byte(jsonData), 0600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	env := map[string]string{
		"AIRMQ_ADDR":      "tcp://127.0.0.1:3883",
		"AIRMQ_MAX_CONNS": "777",
		"AIRMQ_LOG_LEVEL": "debug",
		"AIRMQ_ACL_URL":   "http://127.0.0.1:9002/acl",
	}
	getenv := func(k string) string { return env[k] }

	// CLI flag -max-conns overrides env (777) and JSON (500); env overrides JSON for addr/log_level/acl_url;
	// JSON overrides defaults for ip_rate, write_timeout, static_auth, etc.
	var errBuf bytes.Buffer
	cfg, err := loadBrokerConfig([]string{
		"-config", cfgPath,
		"-max-conns", "999",
		"-ws-cert", "ws.crt",
		"-ws-key", "ws.key",
	}, getenv, &errBuf)
	if err != nil {
		t.Fatalf("loadBrokerConfig failed: %v", err)
	}

	if cfg.Addr != "tcp://127.0.0.1:3883" {
		t.Errorf("expected env override Addr, got %q", cfg.Addr)
	}
	if cfg.ACLURL != "http://127.0.0.1:9002/acl" {
		t.Errorf("expected env override ACLURL, got %q", cfg.ACLURL)
	}
	if cfg.MaxConns != 999 {
		t.Errorf("expected CLI flag MaxConns=999, got %d", cfg.MaxConns)
	}
	if cfg.MaxSubs != 12 || cfg.MaxTopicLevels != 6 || cfg.MaxPacketSize != 1048576 {
		t.Errorf("unexpected JSON limits: subs=%d levels=%d pkt=%d", cfg.MaxSubs, cfg.MaxTopicLevels, cfg.MaxPacketSize)
	}
	if cfg.IPRate != 25.5 || cfg.IPBurst != 40 {
		t.Errorf("unexpected IP rate limits: rate=%v burst=%d", cfg.IPRate, cfg.IPBurst)
	}
	if time.Duration(cfg.WriteTimeout) != 3*time.Second || time.Duration(cfg.ShutdownTimeout) != 9*time.Second {
		t.Errorf("unexpected durations: write=%v shutdown=%v", time.Duration(cfg.WriteTimeout), time.Duration(cfg.ShutdownTimeout))
	}
	if !cfg.SyncWrites || cfg.MaxOffline != 42 {
		t.Errorf("unexpected storage flags: sync=%v offline=%d", cfg.SyncWrites, cfg.MaxOffline)
	}
	if cfg.LogLevel != "debug" || cfg.LogFormat != "json" {
		t.Errorf("unexpected log settings: level=%q format=%q", cfg.LogLevel, cfg.LogFormat)
	}
	if cfg.WSCert != "ws.crt" || cfg.WSKey != "ws.key" {
		t.Errorf("unexpected WS TLS paths: %q / %q", cfg.WSCert, cfg.WSKey)
	}
	if cfg.StaticAuth == nil || len(cfg.StaticAuth.Users) != 1 || cfg.StaticAuth.Users[0].Username != "u1" {
		t.Errorf("expected static_auth parsed from JSON, got %+v", cfg.StaticAuth)
	}
}

func TestLoadBrokerConfig_VersionAndValidation(t *testing.T) {
	var errBuf bytes.Buffer
	cfg, err := loadBrokerConfig([]string{"-version"}, nil, &errBuf)
	if err != nil {
		t.Fatalf("expected -version to succeed, got %v", err)
	}
	if !cfg.ShowVersion {
		t.Fatalf("expected ShowVersion=true")
	}

	// Mismatched -ws-cert without -ws-key must fail validation.
	if _, err := loadBrokerConfig([]string{"-ws-cert", "only.crt"}, nil, &errBuf); err == nil {
		t.Fatalf("expected validation error for -ws-cert without -ws-key")
	}

	// Mismatched -cluster-tls-cert without -cluster-tls-key must fail validation.
	if _, err := loadBrokerConfig([]string{"-cluster-tls-cert", "only.crt"}, nil, &errBuf); err == nil {
		t.Fatalf("expected validation error for -cluster-tls-cert without -cluster-tls-key")
	}

	// Invalid log format must fail.
	if _, err := loadBrokerConfig([]string{"-log-format", "xml"}, nil, &errBuf); err == nil {
		t.Fatalf("expected validation error for invalid -log-format")
	}
}

func TestBuildLogger_TextAndJSON(t *testing.T) {
	var buf bytes.Buffer
	l, err := buildLogger("debug", "json", &buf)
	if err != nil {
		t.Fatalf("buildLogger failed: %v", err)
	}
	l.Debug("hello", "k", 1)
	if !strings.Contains(buf.String(), `"msg":"hello"`) || !strings.Contains(buf.String(), `"level":"DEBUG"`) {
		t.Fatalf("expected JSON slog output, got %s", buf.String())
	}
}
