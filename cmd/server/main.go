package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/core"
	"github.com/GiTaDi-CrEaTe/aero-kv/server"
	"github.com/GiTaDi-CrEaTe/aero-kv/telemetry"
	"github.com/GiTaDi-CrEaTe/aero-kv/wal"
)

func main() {
	port := flag.String("port", "9000", "TCP server listening port")
	httpPort := flag.String("http-port", "9100", "HTTP telemetry & Prometheus metrics port (0 or empty to disable)")
	capacity := flag.Int("capacity", 100000, "Maximum number of cached keys (0 for unlimited)")
	maxMemoryMB := flag.Int64("max-memory-mb", 0, "Maximum memory limit in megabytes (0 for unlimited)")
	shards := flag.Int("shards", 32, "Number of concurrent storage shards")
	walPath := flag.String("wal", "aero.wal", "Path to Write-Ahead Log file (empty to disable WAL)")
	syncMode := flag.String("sync", "periodic", "WAL durability mode: 'always', 'periodic', 'none'")
	sweeperMs := flag.Int("sweeper-ms", 500, "Active TTL sweeper interval in milliseconds")
	flag.Parse()

	fmt.Println("================================================================")
	fmt.Println(" ⚡ Aero-KV v1.0.2 - Hyperscale In-Memory Key-Value Store")
	fmt.Println("================================================================")

	var maxBytes int64
	if *maxMemoryMB > 0 {
		maxBytes = *maxMemoryMB * 1024 * 1024
	}

	sweeperInterval := time.Duration(*sweeperMs) * time.Millisecond

	// 1. Initialize Sharded Memory Engine
	store := core.NewStoreWithOptions(*capacity, maxBytes, *shards, sweeperInterval)
	defer store.Close()

	// 2. Initialize WAL if configured
	var walLogger *wal.WAL
	if *walPath != "" {
		policy := wal.SyncPeriodic
		switch strings.ToLower(*syncMode) {
		case "always":
			policy = wal.SyncAlways
		case "none":
			policy = wal.SyncNone
		case "periodic":
			policy = wal.SyncPeriodic
		default:
			fmt.Printf("⚠️  Unknown sync mode '%s', falling back to 'periodic'\n", *syncMode)
		}

		fmt.Printf("📦 Restoring state from Write-Ahead Log: %s ...\n", *walPath)
		startRestore := time.Now()
		replayed, err := wal.Restore(*walPath, store)
		if err != nil {
			fmt.Printf("⚠️  Warning during WAL replay: %v\n", err)
		}
		fmt.Printf("✅ WAL Restore Complete: Rebuilt %d historical mutations in %v\n", replayed, time.Since(startRestore))

		var walErr error
		walLogger, walErr = wal.Open(*walPath, policy, 50*time.Millisecond)
		if walErr != nil {
			fmt.Printf("❌ CRITICAL: Failed to open WAL: %v\n", walErr)
			os.Exit(1)
		}
		defer walLogger.Close()
	}

	// 3. Configure and Start TCP Daemon
	srvConfig := server.DefaultConfig(*port)
	srv := server.NewServer(srvConfig, store, walLogger)

	// 4. Start HTTP Telemetry Server if enabled
	var httpSrv *telemetry.HTTPServer
	if *httpPort != "" && *httpPort != "0" {
		httpAddr := ":" + *httpPort
		httpSrv = telemetry.NewHTTPServer(httpAddr, srv.Metrics(), store)
		go func() {
			fmt.Printf("📊 Prometheus metrics & health probes active on http://localhost:%s/metrics\n", *httpPort)
			if err := httpSrv.Start(); err != nil && !errors.Is(err, net.ErrClosed) {
				fmt.Printf("⚠️  HTTP telemetry server exited: %v\n", err)
			}
		}()
	}

	// 5. Trap OS Interrupt Signals for Graceful Shutdown
	shutdownSig := make(chan os.Signal, 1)
	signal.Notify(shutdownSig, os.Interrupt, syscall.SIGTERM)

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, net.ErrClosed) {
			fmt.Printf("❌ Server error: %v\n", err)
		}
	}()

	sig := <-shutdownSig
	fmt.Printf("\n🛑 Received signal %v. Initiating graceful shutdown...\n", sig)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if httpSrv != nil {
		_ = httpSrv.Shutdown(shutdownCtx)
	}

	if err := srv.Shutdown(shutdownCtx); err != nil {
		fmt.Printf("⚠️  Shutdown timeout / error: %v\n", err)
	}

	if walLogger != nil {
		fmt.Println("💾 Syncing WAL to physical disk...")
		_ = walLogger.Sync()
	}

	fmt.Println("👋 Aero-KV shutdown completed cleanly.")
}