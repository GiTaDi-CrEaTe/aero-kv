package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/core"
)

func TestTelemetry_MetricsRecording(t *testing.T) {
	m := NewMetrics()

	m.IncActiveConnections()
	m.IncActiveConnections()
	if m.ActiveConnections() != 2 {
		t.Fatalf("Expected 2 active conns, got %d", m.ActiveConnections())
	}
	if m.TotalConnections() != 2 {
		t.Fatalf("Expected 2 total conns, got %d", m.TotalConnections())
	}

	m.DecActiveConnections()
	if m.ActiveConnections() != 1 {
		t.Fatalf("Expected 1 active conn, got %d", m.ActiveConnections())
	}

	m.RecordCommand("GET", 100*time.Microsecond)
	m.RecordCommand("get", 200*time.Microsecond)
	m.RecordCommand("SET", 500*time.Microsecond)
	m.RecordCommand("INCR", 1*time.Millisecond)

	if m.TotalCommands() != 4 {
		t.Fatalf("Expected 4 total commands, got %d", m.TotalCommands())
	}

	breakdown := m.CommandBreakdown()
	if breakdown["GET"] != 2 {
		t.Fatalf("Expected 2 GETs, got %d", breakdown["GET"])
	}
	if breakdown["SET"] != 1 {
		t.Fatalf("Expected 1 SET, got %d", breakdown["SET"])
	}
	if breakdown["INCR"] != 1 {
		t.Fatalf("Expected 1 INCR, got %d", breakdown["INCR"])
	}
}

func TestTelemetry_PrometheusOutput(t *testing.T) {
	m := NewMetrics()
	store := core.NewStore(100)
	defer store.Close()

	store.Set("key1", []byte("val1"), 0)
	store.Get("key1")
	store.Get("missing")

	m.RecordCommand("GET", 150*time.Microsecond)
	m.RecordCommand("SET", 300*time.Microsecond)

	var buf bytes.Buffer
	err := m.WritePrometheus(&buf, store)
	if err != nil {
		t.Fatalf("WritePrometheus failed: %v", err)
	}

	out := buf.String()
	requiredSubstrings := []string{
		"aerokv_uptime_seconds",
		"aerokv_keys_total 1",
		"aerokv_hits_total 1",
		"aerokv_misses_total 1",
		"aerokv_commands_total{cmd=\"GET\"} 1",
		"aerokv_commands_total{cmd=\"SET\"} 1",
		"aerokv_command_duration_seconds_bucket",
		"go_goroutines",
		"go_memstats_alloc_bytes",
	}

	for _, sub := range requiredSubstrings {
		if !strings.Contains(out, sub) {
			t.Errorf("Prometheus output missing expected substring: %q\nFull output:\n%s", sub, out)
		}
	}
}

func TestTelemetry_HTTPServerEndpoints(t *testing.T) {
	m := NewMetrics()
	store := core.NewStore(100)
	defer store.Close()

	store.Set("hello", []byte("world"), 0)

	server := NewHTTPServer("127.0.0.1:0", m, store)
	go func() {
		_ = server.Start()
	}()

	// Wait for listener to be active
	time.Sleep(50 * time.Millisecond)
	addr := server.Addr()

	// 1. GET /metrics
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Expected 200 for /metrics, got %d", resp.StatusCode)
	}
	if !strings.Contains(string(body), "aerokv_uptime_seconds") {
		t.Fatalf("/metrics missing expected content")
	}

	// 2. GET /healthz
	resp, err = http.Get("http://" + addr + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	var health HealthResponse
	_ = json.NewDecoder(resp.Body).Decode(&health)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || health.Status != "healthy" || health.ActiveKeys != 1 {
		t.Fatalf("Invalid /healthz response: %+v", health)
	}

	// 3. GET /livez
	resp, err = http.Get("http://" + addr + "/livez")
	if err != nil {
		t.Fatalf("GET /livez failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "OK" {
		t.Fatalf("Invalid /livez response: %s", body)
	}

	// 4. GET /readyz
	resp, err = http.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "OK" {
		t.Fatalf("Invalid /readyz response: %s", body)
	}

	// 5. GET /stats
	resp, err = http.Get("http://" + addr + "/stats")
	if err != nil {
		t.Fatalf("GET /stats failed: %v", err)
	}
	var stats StatsResponse
	_ = json.NewDecoder(resp.Body).Decode(&stats)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || stats.Version != "1.0.2" || stats.Store.Keys != 1 {
		t.Fatalf("Invalid /stats response: %+v", stats)
	}

	// Shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
}
