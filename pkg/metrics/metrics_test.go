package metrics

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestMetrics_AtomicOperations(t *testing.T) {
	reg := NewRegistry()

	// Concurrent increments
	var wg sync.WaitGroup
	workers := 10
	iterations := 1000

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				reg.IncConnActive("tcp")
				reg.IncMsgReceived(0)
				reg.IncMsgReceived(1)
				reg.IncMsgSent(0)
				reg.AddBytesReceived(100)
			}
		}()
	}
	wg.Wait()

	if expected := int64(workers * iterations); reg.ConnsActiveTCP.Load() != expected {
		t.Fatalf("expected ConnsActiveTCP %d, got %d", expected, reg.ConnsActiveTCP.Load())
	}
	if expected := uint64(workers * iterations); reg.MsgsReceivedQoS0.Load() != expected {
		t.Fatalf("expected MsgsReceivedQoS0 %d, got %d", expected, reg.MsgsReceivedQoS0.Load())
	}
	if expected := uint64(workers * iterations * 100); reg.BytesReceivedTotal.Load() != expected {
		t.Fatalf("expected BytesReceivedTotal %d, got %d", expected, reg.BytesReceivedTotal.Load())
	}
}

func TestMetrics_PrometheusExpositionFormat(t *testing.T) {
	reg := NewRegistry()
	reg.IncConnActive("tcp")
	reg.IncConnActive("tls")
	reg.IncConnActive("ws")
	reg.IncConnect("success")
	reg.IncConnect("rejected")
	reg.IncMsgReceived(0)
	reg.IncMsgReceived(1)
	reg.IncMsgReceived(2)
	reg.SetRetainedCount(42)
	reg.SetOfflineCount(99)
	reg.SetInflightCount(17)
	reg.IncRateLimitDropped("publish")

	var buf bytes.Buffer
	err := reg.WritePrometheus(&buf)
	if err != nil {
		t.Fatalf("WritePrometheus error: %v", err)
	}

	out := buf.String()
	requiredSnippets := []string{
		`# HELP mqtt_connections_active`,
		`# TYPE mqtt_connections_active gauge`,
		`mqtt_connections_active{transport="tcp"} 1`,
		`mqtt_connections_active{transport="tls"} 1`,
		`mqtt_connections_active{transport="ws"} 1`,
		`mqtt_connect_total{status="success"} 1`,
		`mqtt_connect_total{status="rejected"} 1`,
		`mqtt_messages_received_total{qos="0"} 1`,
		`mqtt_messages_received_total{qos="1"} 1`,
		`mqtt_messages_received_total{qos="2"} 1`,
		`mqtt_retained_messages_count 42`,
		`mqtt_offline_messages_count 99`,
		`mqtt_inflight_messages_count 17`,
		`mqtt_rate_limit_dropped_total{type="publish"} 1`,
	}

	for _, snippet := range requiredSnippets {
		if !strings.Contains(out, snippet) {
			t.Errorf("expected output to contain %q, but not found", snippet)
		}
	}
}

func TestMetrics_HTTPHandler(t *testing.T) {
	reg := NewRegistry()
	reg.IncConnActive("tcp")

	req := httptest.NewRequest("GET", "/metrics", nil)
	rr := httptest.NewRecorder()

	handler := reg.Handler()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rr.Code)
	}

	ct := rr.Header().Get("Content-Type")
	if !strings.Contains(ct, "text/plain") {
		t.Fatalf("expected Content-Type text/plain, got %s", ct)
	}

	body := rr.Body.String()
	if !strings.Contains(body, `mqtt_connections_active{transport="tcp"} 1`) {
		t.Fatalf("expected metrics body to contain connection count: %s", body)
	}
}

func BenchmarkMetrics_Inc(b *testing.B) {
	reg := NewRegistry()
	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			reg.IncMsgReceived(0)
			reg.AddBytesReceived(64)
		}
	})
}

func TestMetrics_SetSampleRate(t *testing.T) {
	reg := NewRegistry()

	cases := []struct {
		rate     uint64
		wantMask uint64
		wantRate uint64
	}{
		{0, 0, 1},
		{1, 0, 1},
		{2, 1, 2},
		{3, 3, 4},
		{4, 3, 4},
		{5, 7, 8},
		{16, 15, 16},
		{17, 31, 32},
		{1 << 63, (1 << 63) - 1, 1 << 63},
		{^uint64(0), (1 << 63) - 1, 1 << 63},
	}

	for _, tc := range cases {
		reg.SetSampleRate(tc.rate)
		if got := reg.sampleMask.Load(); got != tc.wantMask {
			t.Errorf("SetSampleRate(%d): sampleMask=%d, want %d", tc.rate, got, tc.wantMask)
		}
		if got := reg.SampleRate(); got != tc.wantRate {
			t.Errorf("SetSampleRate(%d): SampleRate()=%d, want %d", tc.rate, got, tc.wantRate)
		}
	}

	// Verify ShouldSample rate=4 samples 1 in 4 events
	reg.SetSampleRate(3) // rounds up to 4
	sampled := 0
	for i := 0; i < 400; i++ {
		if reg.ShouldSample() {
			sampled++
		}
	}
	if sampled != 100 {
		t.Fatalf("Expected 100/400 samples for rate=4, got %d", sampled)
	}

	// rate=1 samples 100%
	reg.SetSampleRate(1)
	for i := 0; i < 10; i++ {
		if !reg.ShouldSample() {
			t.Fatalf("Expected ShouldSample=true when rate<=1")
		}
	}
}

func TestMetrics_HealthLivenessReadinessHandlers(t *testing.T) {
	// Liveness always returns 200 OK
	rrLive := httptest.NewRecorder()
	LivenessHandler().ServeHTTP(rrLive, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rrLive.Code != http.StatusOK {
		t.Fatalf("LivenessHandler status=%d, want 200", rrLive.Code)
	}

	// Readiness returns 200 when ready=true, 503 when ready=false
	ready := false
	readiness := ReadinessHandler(func() bool { return ready })
	rrNotReady := httptest.NewRecorder()
	readiness.ServeHTTP(rrNotReady, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rrNotReady.Code != http.StatusServiceUnavailable {
		t.Fatalf("ReadinessHandler(false) status=%d, want 503", rrNotReady.Code)
	}

	ready = true
	rrReady := httptest.NewRecorder()
	readiness.ServeHTTP(rrReady, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rrReady.Code != http.StatusOK {
		t.Fatalf("ReadinessHandler(true) status=%d, want 200", rrReady.Code)
	}

	// HealthHandler with nil readyFn defaults to 200 OK; with false returns 503
	rrHealthNil := httptest.NewRecorder()
	HealthHandler(nil).ServeHTTP(rrHealthNil, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rrHealthNil.Code != http.StatusOK {
		t.Fatalf("HealthHandler(nil) status=%d, want 200", rrHealthNil.Code)
	}
	rrHealthFalse := httptest.NewRecorder()
	HealthHandler(func() bool { return false }).ServeHTTP(rrHealthFalse, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rrHealthFalse.Code != http.StatusServiceUnavailable {
		t.Fatalf("HealthHandler(false) status=%d, want 503", rrHealthFalse.Code)
	}
}
