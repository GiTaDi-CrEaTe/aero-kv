package server

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/core"
	"github.com/GiTaDi-CrEaTe/aero-kv/telemetry"
	"github.com/GiTaDi-CrEaTe/aero-kv/wal"
)

func setupTestServer(t *testing.T) (*Server, string, func()) {
	tmpDir := t.TempDir()
	walPath := filepath.Join(tmpDir, "test.wal")

	store := core.NewStoreWithOptions(1000, 0, 8, 50*time.Millisecond)
	walLogger, err := wal.Open(walPath, wal.SyncAlways, 0)
	if err != nil {
		t.Fatalf("WAL open failed: %v", err)
	}

	cfg := Config{
		Address:        "127.0.0.1:0", // OS assigns free port
		ReadTimeout:    5 * time.Second,
		WriteTimeout:   5 * time.Second,
		IdleTimeout:    10 * time.Second,
		MaxConnections: 1000,
	}

	srv := NewServer(cfg, store, walLogger)

	listener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	srv.listener = listener
	addr := listener.Addr().String()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			srv.connCount.Add(1)
			srv.activeConns.Store(conn, struct{}{})
			srv.wg.Add(1)
			go srv.handleConnection(conn)
		}
	}()

	cleanup := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = walLogger.Close()
		_ = store.Close()
	}

	return srv, addr, cleanup
}

func TestServer_RESPCommands(t *testing.T) {
	_, addr, cleanup := setupTestServer(t)
	defer cleanup()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	reader := bufio.NewReader(conn)

	// 1. PING
	_, _ = conn.Write([]byte("*1\r\n$4\r\nPING\r\n"))
	resp, _ := reader.ReadString('\n')
	if strings.TrimSpace(resp) != "+PONG" {
		t.Fatalf("Expected +PONG, got %q", resp)
	}

	// 2. SET key value
	_, _ = conn.Write([]byte("*3\r\n$3\r\nSET\r\n$4\r\nuser\r\n$5\r\nAlice\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != "+OK" {
		t.Fatalf("Expected +OK for SET, got %q", resp)
	}

	// 3. GET key
	_, _ = conn.Write([]byte("*2\r\n$3\r\nGET\r\n$4\r\nuser\r\n"))
	lenLine, _ := reader.ReadString('\n')
	if strings.TrimSpace(lenLine) != "$5" {
		t.Fatalf("Expected $5 for GET, got %q", lenLine)
	}
	valLine, _ := reader.ReadString('\n')
	if strings.TrimSpace(valLine) != "Alice" {
		t.Fatalf("Expected Alice, got %q", valLine)
	}

	// 4. EXISTS key
	_, _ = conn.Write([]byte("*2\r\n$6\r\nEXISTS\r\n$4\r\nuser\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":1" {
		t.Fatalf("Expected :1, got %q", resp)
	}

	// 5. DEL key
	_, _ = conn.Write([]byte("*2\r\n$3\r\nDEL\r\n$4\r\nuser\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":1" {
		t.Fatalf("Expected :1 for DEL, got %q", resp)
	}

	// 6. GET key after deletion
	_, _ = conn.Write([]byte("*2\r\n$3\r\nGET\r\n$4\r\nuser\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != "$-1" {
		t.Fatalf("Expected $-1 (nil), got %q", resp)
	}
}

func TestServer_InlineTextCommandsWithSpaces(t *testing.T) {
	_, addr, cleanup := setupTestServer(t)
	defer cleanup()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	reader := bufio.NewReader(conn)

	// SET with spaces and quotes (Fixes the critical whitespace bug)
	_, _ = conn.Write([]byte("SET greeting \"Hello, Aero-KV World!\"\r\n"))
	resp, _ := reader.ReadString('\n')
	if strings.TrimSpace(resp) != "+OK" {
		t.Fatalf("Expected +OK, got %q", resp)
	}

	// GET greeting
	_, _ = conn.Write([]byte("GET greeting\r\n"))
	lenLine, _ := reader.ReadString('\n')
	valLine, _ := reader.ReadString('\n')
	if strings.TrimSpace(lenLine) != "$21" || strings.TrimSpace(valLine) != "Hello, Aero-KV World!" {
		t.Fatalf("Failed to retrieve spaced value. Len: %s, Val: %s", lenLine, valLine)
	}
}

func TestServer_LargePayload(t *testing.T) {
	_, addr, cleanup := setupTestServer(t)
	defer cleanup()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	reader := bufio.NewReader(conn)

	// 1 MB Payload (Proves fix for 64KB scanner crash)
	largeData := bytes.Repeat([]byte("A"), 1024*1024)

	cmdHeader := fmt.Sprintf("*3\r\n$3\r\nSET\r\n$5\r\nlarge\r\n$%d\r\n", len(largeData))
	_, _ = conn.Write([]byte(cmdHeader))
	_, _ = conn.Write(largeData)
	_, _ = conn.Write([]byte("\r\n"))

	resp, _ := reader.ReadString('\n')
	if strings.TrimSpace(resp) != "+OK" {
		t.Fatalf("Expected +OK for large payload, got %q", resp)
	}

	// Retrieve
	_, _ = conn.Write([]byte("*2\r\n$3\r\nGET\r\n$5\r\nlarge\r\n"))
	lenLine, _ := reader.ReadString('\n')
	expectedLen := fmt.Sprintf("$%d", len(largeData))
	if strings.TrimSpace(lenLine) != expectedLen {
		t.Fatalf("Expected %s, got %s", expectedLen, lenLine)
	}

	retrievedData := make([]byte, len(largeData))
	if _, err := io.ReadFull(reader, retrievedData); err != nil {
		t.Fatalf("Failed to read full large payload: %v", err)
	}
	if !bytes.Equal(retrievedData, largeData) {
		t.Fatalf("Large payload data corrupted")
	}
}

func TestServer_ConcurrentConnections(t *testing.T) {
	_, addr, cleanup := setupTestServer(t)
	defer cleanup()

	concurrency := 20
	opsPerClient := 50
	var wg sync.WaitGroup

	for c := 0; c < concurrency; c++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				t.Errorf("Dial failed: %v", err)
				return
			}
			defer conn.Close()

			reader := bufio.NewReader(conn)

			for i := 0; i < opsPerClient; i++ {
				key := fmt.Sprintf("conn_%d_k_%d", clientID, i)
				val := fmt.Sprintf("v_%d", i)

				// SET
				cmd := fmt.Sprintf("*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(key), key, len(val), val)
				_, _ = conn.Write([]byte(cmd))
				resp, _ := reader.ReadString('\n')
				if strings.TrimSpace(resp) != "+OK" {
					t.Errorf("SET failed: %q", resp)
					return
				}

				// GET
				cmd = fmt.Sprintf("*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n", len(key), key)
				_, _ = conn.Write([]byte(cmd))
				_, _ = reader.ReadString('\n') // $len
				valResp, _ := reader.ReadString('\n')
				if strings.TrimSpace(valResp) != val {
					t.Errorf("Value mismatch for %s: got %q, expected %q", key, valResp, val)
					return
				}
			}
		}(c)
	}

	wg.Wait()
}

func TestServer_MultiKeyAndAtomicCommands(t *testing.T) {
	_, addr, cleanup := setupTestServer(t)
	defer cleanup()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	reader := bufio.NewReader(conn)

	// 1. MSET
	_, _ = conn.Write([]byte("*5\r\n$4\r\nMSET\r\n$2\r\nk1\r\n$2\r\nv1\r\n$2\r\nk2\r\n$2\r\nv2\r\n"))
	resp, _ := reader.ReadString('\n')
	if strings.TrimSpace(resp) != "+OK" {
		t.Fatalf("Expected +OK for MSET, got %q", resp)
	}

	// 2. MGET
	_, _ = conn.Write([]byte("*4\r\n$4\r\nMGET\r\n$2\r\nk1\r\n$7\r\nmissing\r\n$2\r\nk2\r\n"))
	arrHeader, _ := reader.ReadString('\n')
	if strings.TrimSpace(arrHeader) != "*3" {
		t.Fatalf("Expected *3 for MGET, got %q", arrHeader)
	}
	// k1
	l1, _ := reader.ReadString('\n')
	v1, _ := reader.ReadString('\n')
	if strings.TrimSpace(l1) != "$2" || strings.TrimSpace(v1) != "v1" {
		t.Fatalf("Expected v1, got len=%s, val=%s", l1, v1)
	}
	// missing
	l2, _ := reader.ReadString('\n')
	if strings.TrimSpace(l2) != "$-1" {
		t.Fatalf("Expected $-1 for missing key, got %s", l2)
	}
	// k2
	l3, _ := reader.ReadString('\n')
	v3, _ := reader.ReadString('\n')
	if strings.TrimSpace(l3) != "$2" || strings.TrimSpace(v3) != "v2" {
		t.Fatalf("Expected v2, got len=%s, val=%s", l3, v3)
	}

	// 3. MSETNX
	_, _ = conn.Write([]byte("*5\r\n$6\r\nMSETNX\r\n$2\r\nk1\r\n$3\r\nnew\r\n$2\r\nk3\r\n$2\r\nv3\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":0" {
		t.Fatalf("Expected :0 for failed MSETNX, got %q", resp)
	}

	// 4. INCR & INCRBY
	_, _ = conn.Write([]byte("*2\r\n$4\r\nINCR\r\n$3\r\nseq\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":1" {
		t.Fatalf("Expected :1 for INCR, got %q", resp)
	}
	_, _ = conn.Write([]byte("*3\r\n$6\r\nINCRBY\r\n$3\r\nseq\r\n$2\r\n10\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":11" {
		t.Fatalf("Expected :11 for INCRBY, got %q", resp)
	}

	// 5. DECR & DECRBY
	_, _ = conn.Write([]byte("*2\r\n$4\r\nDECR\r\n$3\r\nseq\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":10" {
		t.Fatalf("Expected :10 for DECR, got %q", resp)
	}
	_, _ = conn.Write([]byte("*3\r\n$6\r\nDECRBY\r\n$3\r\nseq\r\n$1\r\n4\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":6" {
		t.Fatalf("Expected :6 for DECRBY, got %q", resp)
	}

	// 6. APPEND
	_, _ = conn.Write([]byte("*3\r\n$6\r\nAPPEND\r\n$3\r\napp\r\n$3\r\nFoo\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":3" {
		t.Fatalf("Expected :3 for APPEND, got %q", resp)
	}
	_, _ = conn.Write([]byte("*3\r\n$6\r\nAPPEND\r\n$3\r\napp\r\n$3\r\nBar\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":6" {
		t.Fatalf("Expected :6 for APPEND, got %q", resp)
	}

	// 7. GETSET
	_, _ = conn.Write([]byte("*3\r\n$6\r\nGETSET\r\n$3\r\napp\r\n$3\r\nBaz\r\n"))
	l, _ := reader.ReadString('\n')
	v, _ := reader.ReadString('\n')
	if strings.TrimSpace(l) != "$6" || strings.TrimSpace(v) != "FooBar" {
		t.Fatalf("Expected old value 'FooBar', got len=%s val=%s", l, v)
	}

	// 8. PEXPIRE, PTTL & PERSIST
	_, _ = conn.Write([]byte("*3\r\n$7\r\nPEXPIRE\r\n$3\r\napp\r\n$5\r\n60000\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":1" {
		t.Fatalf("Expected :1 for PEXPIRE, got %q", resp)
	}

	_, _ = conn.Write([]byte("*2\r\n$4\r\nPTTL\r\n$3\r\napp\r\n"))
	resp, _ = reader.ReadString('\n')
	if !strings.HasPrefix(resp, ":") || strings.TrimSpace(resp) == ":-2" || strings.TrimSpace(resp) == ":-1" {
		t.Fatalf("Expected valid positive PTTL, got %q", resp)
	}

	_, _ = conn.Write([]byte("*2\r\n$7\r\nPERSIST\r\n$3\r\napp\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":1" {
		t.Fatalf("Expected :1 for PERSIST, got %q", resp)
	}

	_, _ = conn.Write([]byte("*2\r\n$4\r\nPTTL\r\n$3\r\napp\r\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != ":-1" {
		t.Fatalf("Expected :-1 for persistent key PTTL, got %q", resp)
	}
}

func TestServer_HTTPTelemetryAndHealth(t *testing.T) {
	srv, addr, cleanup := setupTestServer(t)
	defer cleanup()

	// Spin up HTTP telemetry server alongside TCP server
	httpSrv := telemetry.NewHTTPServer("127.0.0.1:0", srv.Metrics(), srv.store)
	go func() {
		_ = httpSrv.Start()
	}()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(ctx)
	}()

	time.Sleep(50 * time.Millisecond)
	httpAddr := httpSrv.Addr()

	// Perform TCP commands
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	reader := bufio.NewReader(conn)
	_, _ = conn.Write([]byte("SET foo bar\r\n"))
	_, _ = reader.ReadString('\n')
	_, _ = conn.Write([]byte("GET foo\r\n"))
	_, _ = reader.ReadString('\n')
	_, _ = reader.ReadString('\n')

	// Query HTTP /metrics
	resp, err := http.Get("http://" + httpAddr + "/metrics")
	if err != nil {
		t.Fatalf("HTTP GET /metrics failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Expected 200 for /metrics, got %d", resp.StatusCode)
	}
	metricsOutput := string(body)
	if !strings.Contains(metricsOutput, "aerokv_commands_total{cmd=\"SET\"} 1") {
		t.Fatalf("/metrics output missing SET command counter. Output:\n%s", metricsOutput)
	}
	if !strings.Contains(metricsOutput, "aerokv_commands_total{cmd=\"GET\"} 1") {
		t.Fatalf("/metrics output missing GET command counter. Output:\n%s", metricsOutput)
	}
	if !strings.Contains(metricsOutput, "aerokv_hits_total 1") {
		t.Fatalf("/metrics output missing hits counter. Output:\n%s", metricsOutput)
	}
}
