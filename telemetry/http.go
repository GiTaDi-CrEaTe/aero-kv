package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/core"
)

// HTTPServer represents the HTTP telemetry & health probe server.
type HTTPServer struct {
	server   *http.Server
	listener net.Listener
	mu       sync.RWMutex
	metrics  *Metrics
	store    *core.Store
	isClosed atomic.Bool
}

// HealthResponse represents the healthz JSON response.
type HealthResponse struct {
	Status        string  `json:"status"`
	Version       string  `json:"version"`
	UptimeSeconds float64 `json:"uptime_seconds"`
	ActiveKeys    int64   `json:"active_keys"`
	MemoryBytes   int64   `json:"memory_bytes"`
}

// StatsResponse represents the detailed /stats JSON response.
type StatsResponse struct {
	Version          string           `json:"version"`
	UptimeSeconds    float64          `json:"uptime_seconds"`
	ConnectedClients int64            `json:"connected_clients"`
	TotalCommands    int64            `json:"total_commands"`
	Store            core.StoreStats  `json:"store"`
	CommandBreakdown map[string]int64 `json:"command_breakdown"`
}

// NewHTTPServer initializes a new HTTP telemetry server on the specified address.
func NewHTTPServer(addr string, metrics *Metrics, store *core.Store) *HTTPServer {
	mux := http.NewServeMux()
	hs := &HTTPServer{
		metrics: metrics,
		store:   store,
	}

	mux.HandleFunc("/metrics", hs.handleMetrics)
	mux.HandleFunc("/healthz", hs.handleHealthz)
	mux.HandleFunc("/livez", hs.handleLivez)
	mux.HandleFunc("/readyz", hs.handleReadyz)
	mux.HandleFunc("/stats", hs.handleStats)

	hs.server = &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	return hs
}

// Listen initializes the underlying TCP listener if not already active.
func (hs *HTTPServer) Listen() (net.Listener, error) {
	hs.mu.Lock()
	defer hs.mu.Unlock()
	if hs.listener != nil {
		return hs.listener, nil
	}
	listener, err := net.Listen("tcp", hs.server.Addr)
	if err != nil {
		return nil, fmt.Errorf("telemetry: failed to listen on %s: %w", hs.server.Addr, err)
	}
	hs.listener = listener
	return listener, nil
}

// Start binds to the HTTP address and starts serving requests.
func (hs *HTTPServer) Start() error {
	listener, err := hs.Listen()
	if err != nil {
		return err
	}
	return hs.server.Serve(listener)
}

// Addr returns the bound network address.
func (hs *HTTPServer) Addr() string {
	hs.mu.RLock()
	defer hs.mu.RUnlock()
	if hs.listener != nil {
		return hs.listener.Addr().String()
	}
	return hs.server.Addr
}

// Shutdown gracefully terminates the HTTP server.
func (hs *HTTPServer) Shutdown(ctx context.Context) error {
	hs.isClosed.Store(true)
	if hs.server != nil {
		return hs.server.Shutdown(ctx)
	}
	return nil
}

func (hs *HTTPServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_ = hs.metrics.WritePrometheus(w, hs.store)
}

func (hs *HTTPServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if hs.isClosed.Load() {
		http.Error(w, `{"status":"shutting_down"}`, http.StatusServiceUnavailable)
		return
	}
	var st core.StoreStats
	if hs.store != nil {
		st = hs.store.Stats()
	}
	resp := HealthResponse{
		Status:        "healthy",
		Version:       "1.0.2",
		UptimeSeconds: hs.metrics.Uptime().Seconds(),
		ActiveKeys:    st.Keys,
		MemoryBytes:   st.Bytes,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (hs *HTTPServer) handleLivez(w http.ResponseWriter, r *http.Request) {
	if hs.isClosed.Load() {
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK\n"))
}

func (hs *HTTPServer) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if hs.isClosed.Load() || hs.store == nil {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK\n"))
}

func (hs *HTTPServer) handleStats(w http.ResponseWriter, r *http.Request) {
	var st core.StoreStats
	if hs.store != nil {
		st = hs.store.Stats()
	}
	resp := StatsResponse{
		Version:          "1.0.2",
		UptimeSeconds:    hs.metrics.Uptime().Seconds(),
		ConnectedClients: hs.metrics.ActiveConnections(),
		TotalCommands:    hs.metrics.TotalCommands(),
		Store:            st,
		CommandBreakdown: hs.metrics.CommandBreakdown(),
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}
