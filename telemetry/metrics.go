package telemetry

import (
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/core"
)

// LatencyBuckets in seconds for Prometheus histogram metrics.
var LatencyBuckets = []float64{
	0.00005, // 50µs
	0.0001,  // 100µs
	0.00025, // 250µs
	0.0005,  // 500µs
	0.001,   // 1ms
	0.0025,  // 2.5ms
	0.005,   // 5ms
	0.01,    // 10ms
	0.025,   // 25ms
	0.05,    // 50ms
	0.1,     // 100ms
}

// Metrics tracks lock-free real-time observability data for Aero-KV.
type Metrics struct {
	startTime     time.Time
	commandCounts sync.Map // map[string]*atomic.Int64
	totalCommands atomic.Int64
	totalConns    atomic.Int64
	activeConns   atomic.Int64
	bucketCounts  []atomic.Int64
	latencySumNs  atomic.Uint64 // nanoseconds sum
	latencyCount  atomic.Int64
}

// NewMetrics initializes a new Metrics registry.
func NewMetrics() *Metrics {
	m := &Metrics{
		startTime:    time.Now(),
		bucketCounts: make([]atomic.Int64, len(LatencyBuckets)),
	}
	return m
}

// RecordCommand updates the command counter and latency histogram.
func (m *Metrics) RecordCommand(cmdName string, duration time.Duration) {
	if m == nil {
		return
	}
	m.totalCommands.Add(1)

	upper := strings.ToUpper(cmdName)
	if upper == "" {
		upper = "UNKNOWN"
	}

	val, ok := m.commandCounts.Load(upper)
	if !ok {
		newCounter := new(atomic.Int64)
		actual, _ := m.commandCounts.LoadOrStore(upper, newCounter)
		val = actual
	}
	val.(*atomic.Int64).Add(1)

	// Record latency histogram
	durSec := duration.Seconds()
	for i, bucket := range LatencyBuckets {
		if durSec <= bucket {
			m.bucketCounts[i].Add(1)
		}
	}
	m.latencyCount.Add(1)
	m.latencySumNs.Add(uint64(duration.Nanoseconds()))
}

// IncActiveConnections increments the active connection count.
func (m *Metrics) IncActiveConnections() {
	if m != nil {
		m.activeConns.Add(1)
		m.totalConns.Add(1)
	}
}

// DecActiveConnections decrements the active connection count.
func (m *Metrics) DecActiveConnections() {
	if m != nil {
		m.activeConns.Add(-1)
	}
}

// ActiveConnections returns the current active connection count.
func (m *Metrics) ActiveConnections() int64 {
	if m == nil {
		return 0
	}
	return m.activeConns.Load()
}

// TotalConnections returns the total connections accepted since start.
func (m *Metrics) TotalConnections() int64 {
	if m == nil {
		return 0
	}
	return m.totalConns.Load()
}

// TotalCommands returns the total commands processed.
func (m *Metrics) TotalCommands() int64 {
	if m == nil {
		return 0
	}
	return m.totalCommands.Load()
}

// Uptime returns the uptime duration.
func (m *Metrics) Uptime() time.Duration {
	if m == nil {
		return 0
	}
	return time.Since(m.startTime)
}

// CommandBreakdown returns a map of command names to execution counts.
func (m *Metrics) CommandBreakdown() map[string]int64 {
	result := make(map[string]int64)
	if m == nil {
		return result
	}
	m.commandCounts.Range(func(key, value any) bool {
		if name, ok := key.(string); ok {
			if counter, ok := value.(*atomic.Int64); ok {
				result[name] = counter.Load()
			}
		}
		return true
	})
	return result
}

// WritePrometheus formats all engine, network, and runtime metrics in standard Prometheus text format.
func (m *Metrics) WritePrometheus(w io.Writer, store *core.Store) error {
	var st core.StoreStats
	if store != nil {
		st = store.Stats()
	}

	uptimeSec := m.Uptime().Seconds()
	totalHits := st.Hits
	totalMisses := st.Misses
	var hitRatio float64
	if totalHits+totalMisses > 0 {
		hitRatio = float64(totalHits) / float64(totalHits+totalMisses)
	}

	// 1. Engine & Keyspace Metrics
	fmt.Fprintf(w, "# HELP aerokv_uptime_seconds Total time the Aero-KV engine has been running.\n")
	fmt.Fprintf(w, "# TYPE aerokv_uptime_seconds gauge\n")
	fmt.Fprintf(w, "aerokv_uptime_seconds %.2f\n\n", uptimeSec)

	fmt.Fprintf(w, "# HELP aerokv_keys_total Total number of active keys in memory.\n")
	fmt.Fprintf(w, "# TYPE aerokv_keys_total gauge\n")
	fmt.Fprintf(w, "aerokv_keys_total %d\n\n", st.Keys)

	fmt.Fprintf(w, "# HELP aerokv_memory_bytes Total tracked memory usage in bytes.\n")
	fmt.Fprintf(w, "# TYPE aerokv_memory_bytes gauge\n")
	fmt.Fprintf(w, "aerokv_memory_bytes %d\n\n", st.Bytes)

	fmt.Fprintf(w, "# HELP aerokv_shards_total Number of partitioned memory shards.\n")
	fmt.Fprintf(w, "# TYPE aerokv_shards_total gauge\n")
	fmt.Fprintf(w, "aerokv_shards_total %d\n\n", st.Shards)

	fmt.Fprintf(w, "# HELP aerokv_hits_total Number of successful key lookups.\n")
	fmt.Fprintf(w, "# TYPE aerokv_hits_total counter\n")
	fmt.Fprintf(w, "aerokv_hits_total %d\n\n", totalHits)

	fmt.Fprintf(w, "# HELP aerokv_misses_total Number of key lookups that yielded not found or expired.\n")
	fmt.Fprintf(w, "# TYPE aerokv_misses_total counter\n")
	fmt.Fprintf(w, "aerokv_misses_total %d\n\n", totalMisses)

	fmt.Fprintf(w, "# HELP aerokv_hit_ratio Ratio of cache hits to total lookups (0.0 to 1.0).\n")
	fmt.Fprintf(w, "# TYPE aerokv_hit_ratio gauge\n")
	fmt.Fprintf(w, "aerokv_hit_ratio %.4f\n\n", hitRatio)

	fmt.Fprintf(w, "# HELP aerokv_writes_total Number of write/mutation operations performed.\n")
	fmt.Fprintf(w, "# TYPE aerokv_writes_total counter\n")
	fmt.Fprintf(w, "aerokv_writes_total %d\n\n", st.Writes)

	fmt.Fprintf(w, "# HELP aerokv_deletes_total Number of key delete operations performed.\n")
	fmt.Fprintf(w, "# TYPE aerokv_deletes_total counter\n")
	fmt.Fprintf(w, "aerokv_deletes_total %d\n\n", st.Deletes)

	fmt.Fprintf(w, "# HELP aerokv_evictions_total Number of keys evicted due to LRU capacity/memory limits.\n")
	fmt.Fprintf(w, "# TYPE aerokv_evictions_total counter\n")
	fmt.Fprintf(w, "aerokv_evictions_total %d\n\n", st.Evictions)

	fmt.Fprintf(w, "# HELP aerokv_expired_cleaned_total Number of expired keys purged by TTL sweepers.\n")
	fmt.Fprintf(w, "# TYPE aerokv_expired_cleaned_total counter\n")
	fmt.Fprintf(w, "aerokv_expired_cleaned_total %d\n\n", st.ExpiredCleaned)

	// 2. Network & Connections Metrics
	fmt.Fprintf(w, "# HELP aerokv_connected_clients Current number of active client TCP connections.\n")
	fmt.Fprintf(w, "# TYPE aerokv_connected_clients gauge\n")
	fmt.Fprintf(w, "aerokv_connected_clients %d\n\n", m.ActiveConnections())

	fmt.Fprintf(w, "# HELP aerokv_connections_accepted_total Total number of connections accepted.\n")
	fmt.Fprintf(w, "# TYPE aerokv_connections_accepted_total counter\n")
	fmt.Fprintf(w, "aerokv_connections_accepted_total %d\n\n", m.TotalConnections())

	fmt.Fprintf(w, "# HELP aerokv_commands_processed_total Total number of commands processed.\n")
	fmt.Fprintf(w, "# TYPE aerokv_commands_processed_total counter\n")
	fmt.Fprintf(w, "aerokv_commands_processed_total %d\n\n", m.TotalCommands())

	// 3. Command Breakdown Counters
	fmt.Fprintf(w, "# HELP aerokv_commands_total Number of executions by command type.\n")
	fmt.Fprintf(w, "# TYPE aerokv_commands_total counter\n")
	breakdown := m.CommandBreakdown()
	for cmd, count := range breakdown {
		fmt.Fprintf(w, "aerokv_commands_total{cmd=\"%s\"} %d\n", cmd, count)
	}
	fmt.Fprintf(w, "\n")

	// 4. Latency Histogram
	fmt.Fprintf(w, "# HELP aerokv_command_duration_seconds Command execution duration histogram in seconds.\n")
	fmt.Fprintf(w, "# TYPE aerokv_command_duration_seconds histogram\n")
	var cumulative int64
	for i, bucket := range LatencyBuckets {
		cumulative += m.bucketCounts[i].Load()
		fmt.Fprintf(w, "aerokv_command_duration_seconds_bucket{le=\"%g\"} %d\n", bucket, cumulative)
	}
	totalCount := m.latencyCount.Load()
	fmt.Fprintf(w, "aerokv_command_duration_seconds_bucket{le=\"+Inf\"} %d\n", totalCount)
	sumSec := float64(m.latencySumNs.Load()) / 1e9
	fmt.Fprintf(w, "aerokv_command_duration_seconds_sum %.6f\n", sumSec)
	fmt.Fprintf(w, "aerokv_command_duration_seconds_count %d\n\n", totalCount)

	// 5. Go Runtime & Memory Stats
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	fmt.Fprintf(w, "# HELP go_goroutines Number of active goroutines.\n")
	fmt.Fprintf(w, "# TYPE go_goroutines gauge\n")
	fmt.Fprintf(w, "go_goroutines %d\n\n", runtime.NumGoroutine())

	fmt.Fprintf(w, "# HELP go_memstats_alloc_bytes Bytes allocated and still in use.\n")
	fmt.Fprintf(w, "# TYPE go_memstats_alloc_bytes gauge\n")
	fmt.Fprintf(w, "go_memstats_alloc_bytes %d\n\n", mem.Alloc)

	fmt.Fprintf(w, "# HELP go_memstats_sys_bytes Total bytes obtained from the OS.\n")
	fmt.Fprintf(w, "# TYPE go_memstats_sys_bytes gauge\n")
	fmt.Fprintf(w, "go_memstats_sys_bytes %d\n\n", mem.Sys)

	fmt.Fprintf(w, "# HELP go_memstats_heap_alloc_bytes Heap bytes allocated and still in use.\n")
	fmt.Fprintf(w, "# TYPE go_memstats_heap_alloc_bytes gauge\n")
	fmt.Fprintf(w, "go_memstats_heap_alloc_bytes %d\n\n", mem.HeapAlloc)

	fmt.Fprintf(w, "# HELP go_memstats_heap_inuse_bytes Heap bytes in in-use spans.\n")
	fmt.Fprintf(w, "# TYPE go_memstats_heap_inuse_bytes gauge\n")
	fmt.Fprintf(w, "go_memstats_heap_inuse_bytes %d\n\n", mem.HeapInuse)

	fmt.Fprintf(w, "# HELP go_gc_duration_seconds_count Total number of completed GC cycles.\n")
	fmt.Fprintf(w, "# TYPE go_gc_duration_seconds_count counter\n")
	fmt.Fprintf(w, "go_gc_duration_seconds_count %d\n", mem.NumGC)

	return nil
}
