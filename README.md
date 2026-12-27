# Aero-KV

[![Aero-KV Core Build](https://github.com/GiTaDi-CrEaTe/aero-kv/actions/workflows/go.yml/badge.svg)](https://github.com/GiTaDi-CrEaTe/aero-kv/actions/workflows/go.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

**Aero-KV** is a sharded, in-memory key-value database engine built from scratch in Go. It provides partitioned locking, binary-safe durability via Write-Ahead Logging (WAL), bounded-memory LRU eviction, and compatibility with the **Redis Serialization Protocol (RESP2/RESP3)**.

---

## Key Features

* **Sharded Storage Engine:** Partitioned map shards with per-shard locking reduce contention under concurrent workloads.
* **Bounded-Memory LRU Eviction:** O(1) Least Recently Used (LRU) eviction policy with configurable **key count limits** and **memory byte thresholds**.
* **Binary-Safe Write-Ahead Log (WAL):** Framed binary persistence format with **CRC32 IEEE checksums**, supporting arbitrary binary payloads without delimiter escaping.
* **Snapshot Compaction:** Background snapshot compaction collapses historical mutation logs into compact recovery points.
* **Active & Passive TTL Expiration:** Passive checks on retrieval paired with a background sweeper goroutine.
* **Dual-Protocol Networking:** Supports both **Redis RESP2/RESP3** and inline text commands (`redis-cli`, `redis-benchmark`, or standard Redis client SDKs).
* **Dual-Mode Deployment:** Embed directly in Go (`aerokv.Open`) or run as a standalone TCP daemon.

---

## Benchmark Results

Benchmarked on Linux (Intel Core i3-6100 @ 3.70GHz, 4 vCPUs):

| Operation | Throughput | Latency | Race Safety |
| :--- | :--- | :--- | :--- |
| **Concurrent Reads (GET)** | **1,137,000+ ops/sec** | **879 ns/op** | Verified (`-race`) |
| **Concurrent Writes (SET)** | **762,000+ ops/sec** | **1,311 ns/op** | Verified (`-race`) |

---

## Quick Start: Embedded Mode

### Installation
```bash
go get github.com/GiTaDi-CrEaTe/aero-kv
```

### Basic Usage
```go
package main

import (
	"fmt"
	"time"

	aerokv "github.com/GiTaDi-CrEaTe/aero-kv"
)

func main() {
	// Initialize an in-memory database with a capacity of 50,000 keys
	db := aerokv.Open(50000)
	defer db.Close()

	// Thread-safe writes
	db.Set("session:123", "user_authenticated")

	// Read back a key
	if val, found := db.Get("session:123"); found {
		fmt.Printf("Session value: %s\n", val)
	}

	// Writes with TTL expiration
	db.SetWithTTL("otp:9988", []byte("secret"), 5*time.Minute)
}
```

### Advanced Embedded Configuration
```go
package main

import (
	"log"
	"time"

	aerokv "github.com/GiTaDi-CrEaTe/aero-kv"
	"github.com/GiTaDi-CrEaTe/aero-kv/wal"
)

func main() {
	db, err := aerokv.OpenWithOptions(
		aerokv.WithCapacity(500000),                  // Max 500,000 keys
		aerokv.WithMaxBytes(256*1024*1024),           // Max 256 MB RAM limit
		aerokv.WithShards(64),                        // 64 striped partitions
		aerokv.WithWAL("data.wal", wal.SyncPeriodic), // Disk durability with periodic sync
		aerokv.WithSweeperInterval(250*time.Millisecond),
	)
	if err != nil {
		log.Fatalf("Failed to open Aero-KV: %v", err)
	}
	defer db.Close()

	db.Set("user:100", "Aditya")
}
```

---

## Standalone Server Daemon

Run Aero-KV as a standalone network service:

```bash
# Build the server binary
go build -o aero-server ./cmd/server

# Start the server on port 9000 with WAL durability enabled
./aero-server -port=9000 -capacity=100000 -shards=32 -wal=aero.wal -sync=periodic
```

### CLI Flags

| Flag | Default | Description |
| :--- | :--- | :--- |
| `-port` | `9000` | TCP server listening port |
| `-http-port` | `9100` | HTTP telemetry & Prometheus metrics port (`0` to disable) |
| `-capacity` | `100000` | Maximum cached keys (0 for unlimited) |
| `-max-memory-mb` | `0` | Memory cap in Megabytes (0 for unlimited) |
| `-shards` | `32` | Number of concurrent storage partitions |
| `-wal` | `aero.wal` | Write-Ahead Log filepath (empty to disable) |
| `-sync` | `periodic` | WAL sync mode (`always`, `periodic`, `none`) |
| `-sweeper-ms` | `500` | TTL cleaner background interval in milliseconds |

---

## Observability & Health Endpoints

Built-in HTTP telemetry server (default port `:9100`) exposing Prometheus metrics and health/readiness endpoints:

* **Prometheus Metrics (`GET /metrics`)**: Exports active keys, memory usage, hit ratios, command counters, latency histograms (`aerokv_command_duration_seconds_bucket`), and Go runtime stats.
* **Health Probes (`GET /healthz`, `/livez`, `/readyz`)**: JSON uptime/memory status, liveness check, and storage/WAL readiness verification.
* **Diagnostic Stats (`GET /stats`)**: JSON diagnostics with per-command breakdown.

---

## Redis Client Compatibility

Connect to Aero-KV using standard Redis tools and clients:

```bash
# Connect via redis-cli
redis-cli -p 9000

127.0.0.1:9000> PING
PONG
127.0.0.1:9000> SET greeting "Hello, Aero-KV!" EX 60
OK
127.0.0.1:9000> GET greeting
"Hello, Aero-KV!"
127.0.0.1:9000> TTL greeting
(integer) 59
127.0.0.1:9000> INFO
# Server
version:1.0.2
uptime_in_seconds:42
connected_clients:1
total_commands_processed:15

# Keyspace
db0:keys=1,bytes=74,hits=1,misses=0,writes=1,deletes=0,evictions=0,expired_cleaned=0
```

### Supported Commands

| Command | Syntax | Description |
| :--- | :--- | :--- |
| `PING` | `PING [msg]` | Test connection liveness |
| `SET` | `SET key value [EX sec \| PX ms]` | Set key with optional TTL |
| `GET` | `GET key` | Retrieve value by key |
| `DEL` | `DEL key [key2...]` | Delete one or more keys |
| `EXISTS` | `EXISTS key [key2...]` | Check existence of keys |
| `EXPIRE` | `EXPIRE key seconds` | Set or update expiration timeout in seconds |
| `PEXPIRE` | `PEXPIRE key milliseconds` | Set or update expiration timeout in milliseconds |
| `TTL` | `TTL key` | Query remaining time-to-live in seconds |
| `PTTL` | `PTTL key` | Query remaining time-to-live in milliseconds |
| `PERSIST` | `PERSIST key` | Remove expiration timeout from key |
| `INCR` | `INCR key` | Atomically increment integer value by 1 |
| `DECR` | `DECR key` | Atomically decrement integer value by 1 |
| `INCRBY` | `INCRBY key delta` | Atomically increment integer value by delta |
| `DECRBY` | `DECRBY key delta` | Atomically decrement integer value by delta |
| `APPEND` | `APPEND key value` | Append string/binary value to key |
| `GETSET` | `GETSET key value` | Atomically set key to value and return previous value |
| `MGET` | `MGET key [key2...]` | Retrieve multiple keys in a single batch |
| `MSET` | `MSET key value [key2 val2...]` | Set multiple keys in a single batch |
| `MSETNX` | `MSETNX key value [key2 val2...]` | Atomically set multiple keys only if NONE exist |
| `KEYS` | `KEYS pattern` | List matching keys (supports glob e.g. `user:*`) |
| `FLUSHDB` | `FLUSHDB` | Delete all keys across all shards |
| `INFO` | `INFO` / `STATS` | Export server & memory performance metrics |
| `COMPACT`| `COMPACT` / `BGREWRITEWAL` | Trigger background WAL snapshot compaction |
| `QUIT` | `QUIT` | Gracefully close connection |

---

## Architecture

```text
aero-kv/
├── aero.go            ── Unified public embedded database API
├── options.go         ── Functional configuration options
├── aero_test.go       ── Root package unit & persistence tests
├── cmd/
│   └── server/
│       └── main.go    ── CLI daemon entrypoint with signal traps
├── core/
│   ├── entry.go       ── Binary-safe entry struct & metadata
│   ├── lru.go         ── O(1) LRU eviction engine with byte & count accounting
│   ├── shard.go       ── Independent lock partition with isolated LRU
│   ├── store.go       ── Sharded storage engine with active TTL sweeper
│   ├── lru_test.go    ── LRU unit tests
│   └── store_test.go  ── Concurrency race tests & throughput benchmarks
├── telemetry/
│   ├── metrics.go     ── Lock-free Prometheus metrics & latency histogram collector
│   ├── http.go        ── HTTP server hosting /metrics, /healthz, /livez, /readyz, /stats
│   └── telemetry_test.go── Prometheus format validation & endpoint unit tests
├── wal/
│   ├── format.go      ── Binary framed protocol with CRC32 IEEE checksums
│   ├── log.go         ── WAL manager, sync policies, and snapshot compactor
│   └── log_test.go    ── Durability, recovery & bit-rot integrity tests
└── server/
    ├── protocol.go    ── Streaming RESP2/3 and quoted inline text parser
    ├── tcp.go         ── Non-blocking TCP daemon & connection manager
    └── tcp_test.go    ── Network protocol & concurrent client tests
```

---

## Testing & Verification of the FULL SUITE

Run the full test suite with Go's race detector and coverage analysis:

```bash
# Run all tests with race detector
go test ./... -v -race -cover

# Run high-concurrency benchmarks
go test ./core -bench=. -benchmem
```

---

## License

Distributed under the MIT License. See `LICENSE` for details.
