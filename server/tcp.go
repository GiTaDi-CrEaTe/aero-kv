package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GiTaDi-CrEaTe/aero-kv/core"
	"github.com/GiTaDi-CrEaTe/aero-kv/telemetry"
	"github.com/GiTaDi-CrEaTe/aero-kv/wal"
)

// Config holds network and connection tuning parameters.
type Config struct {
	Address        string
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	IdleTimeout    time.Duration
	MaxConnections int64
}

// DefaultConfig provides production-ready defaults.
func DefaultConfig(port string) Config {
	return Config{
		Address:        ":" + port,
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   10 * time.Second,
		IdleTimeout:    300 * time.Second,
		MaxConnections: 10000,
	}
}

// Server is a production-grade TCP daemon managing network connections and protocol parsing.
type Server struct {
	cfg           Config
	store         *core.Store
	wal           *wal.WAL
	metrics       *telemetry.Metrics
	listener      net.Listener
	startTime     time.Time
	activeConns   sync.Map
	connCount     atomic.Int64
	totalCommands atomic.Int64
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	mu            sync.Mutex
	isClosed      bool
}

// NewServer initializes a new Server instance.
func NewServer(cfg Config, store *core.Store, walLogger *wal.WAL) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		cfg:       cfg,
		store:     store,
		wal:       walLogger,
		metrics:   telemetry.NewMetrics(),
		startTime: time.Now(),
		ctx:       ctx,
		cancel:    cancel,
	}
}

// Metrics returns the telemetry metrics registry.
func (s *Server) Metrics() *telemetry.Metrics {
	return s.metrics
}

// Start boots up the TCP server (Backwards-compatible API for legacy callers).
func Start(port string, store *core.Store, logger *wal.Logger) {
	cfg := DefaultConfig(port)
	srv := NewServer(cfg, store, logger)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, net.ErrClosed) {
		fmt.Printf("CRITICAL: Server exited with error: %v\n", err)
	}
}

// ListenAndServe binds to the TCP port and processes connections.
func (s *Server) ListenAndServe() error {
	listener, err := net.Listen("tcp", s.cfg.Address)
	if err != nil {
		return fmt.Errorf("server: failed to bind to %s: %w", s.cfg.Address, err)
	}

	s.mu.Lock()
	s.listener = listener
	s.mu.Unlock()

	fmt.Printf("🚀 Aero-KV is airborne. Listening on %s (RESP2/3 & Inline Protocol)\n", s.cfg.Address)

	for {
		conn, err := listener.Accept()
		if err != nil {
			select {
			case <-s.ctx.Done():
				return net.ErrClosed
			default:
				if errors.Is(err, net.ErrClosed) {
					return err
				}
				continue
			}
		}

		if s.cfg.MaxConnections > 0 && s.connCount.Load() >= s.cfg.MaxConnections {
			_ = conn.Close()
			continue
		}

		s.connCount.Add(1)
		s.activeConns.Store(conn, struct{}{})

		s.wg.Add(1)
		go s.handleConnection(conn)
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	s.metrics.IncActiveConnections()
	defer func() {
		_ = conn.Close()
		s.activeConns.Delete(conn)
		s.connCount.Add(-1)
		s.metrics.DecActiveConnections()
		s.wg.Done()
	}()

	reader := bufio.NewReaderSize(conn, 64*1024)
	writer := bufio.NewWriterSize(conn, 64*1024)

	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}

		if s.cfg.IdleTimeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(s.cfg.IdleTimeout))
		}

		cmd, err := ReadCommand(reader)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				return
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				return
			}
			_ = WriteError(writer, "ERR "+err.Error())
			_ = writer.Flush()
			return
		}

		s.totalCommands.Add(1)

		if s.cfg.WriteTimeout > 0 {
			_ = conn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
		}

		start := time.Now()
		shouldClose := s.dispatchCommand(cmd, writer)
		s.metrics.RecordCommand(cmd.Name(), time.Since(start))

		if err := writer.Flush(); err != nil {
			return
		}

		if shouldClose {
			return
		}
	}
}

func (s *Server) dispatchCommand(cmd *Command, w *bufio.Writer) (shouldClose bool) {
	name := cmd.Name()
	args := cmd.Args

	switch name {
	case "PING":
		msg := "PONG"
		if len(args) > 1 {
			msg = string(args[1])
		}
		if cmd.IsRESP && len(args) > 1 {
			_ = WriteBulkString(w, msg)
		} else {
			_ = WriteSimpleString(w, msg)
		}

	case "SET":
		if len(args) < 3 {
			_ = WriteError(w, "wrong number of arguments for 'set' command")
			return false
		}
		key := string(args[1])
		value := args[2]

		var ttl time.Duration
		if len(args) >= 5 {
			opt := strings.ToUpper(string(args[3]))
			val, err := strconv.ParseInt(string(args[4]), 10, 64)
			if err != nil || val <= 0 {
				_ = WriteError(w, "invalid expire time in 'set' command")
				return false
			}
			if opt == "EX" {
				ttl = time.Duration(val) * time.Second
			} else if opt == "PX" {
				ttl = time.Duration(val) * time.Millisecond
			}
		} else if len(args) == 4 {
			// Legacy text format: SET key val seconds
			val, err := strconv.ParseInt(string(args[3]), 10, 64)
			if err == nil && val > 0 {
				ttl = time.Duration(val) * time.Second
			}
		}

		// 1. Durability First: Record to Write-Ahead Log
		if s.wal != nil {
			if err := s.wal.AppendSet(key, value, ttl); err != nil {
				_ = WriteError(w, "WAL append error: "+err.Error())
				return false
			}
		}

		// 2. Commit to In-Memory Engine
		s.store.Set(key, value, ttl)
		_ = WriteSimpleString(w, "OK")

	case "GET":
		if len(args) < 2 {
			_ = WriteError(w, "wrong number of arguments for 'get' command")
			return false
		}
		key := string(args[1])
		val, exists := s.store.Get(key)
		if !exists {
			_ = WriteBulkBytes(w, nil)
		} else {
			_ = WriteBulkBytes(w, val)
		}

	case "DEL":
		if len(args) < 2 {
			_ = WriteError(w, "wrong number of arguments for 'del' command")
			return false
		}
		var deleted int64
		for i := 1; i < len(args); i++ {
			k := string(args[i])
			if s.wal != nil {
				_ = s.wal.AppendDel(k)
			}
			if s.store.Delete(k) {
				deleted++
			}
		}
		_ = WriteInteger(w, deleted)

	case "EXISTS":
		if len(args) < 2 {
			_ = WriteError(w, "wrong number of arguments for 'exists' command")
			return false
		}
		var count int64
		for i := 1; i < len(args); i++ {
			if s.store.Exists(string(args[i])) {
				count++
			}
		}
		_ = WriteInteger(w, count)

	case "EXPIRE":
		if len(args) < 3 {
			_ = WriteError(w, "wrong number of arguments for 'expire' command")
			return false
		}
		key := string(args[1])
		sec, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil {
			_ = WriteError(w, "value is not an integer or out of range")
			return false
		}
		ok := s.store.Expire(key, time.Duration(sec)*time.Second)
		if ok {
			_ = WriteInteger(w, 1)
		} else {
			_ = WriteInteger(w, 0)
		}

	case "MGET":
		if len(args) < 2 {
			_ = WriteError(w, "wrong number of arguments for 'mget' command")
			return false
		}
		keys := make([]string, len(args)-1)
		for i := 1; i < len(args); i++ {
			keys[i-1] = string(args[i])
		}
		vals := s.store.MGet(keys...)
		_ = WriteArray(w, vals)

	case "MSET":
		if len(args) < 3 || (len(args)-1)%2 != 0 {
			_ = WriteError(w, "wrong number of arguments for 'mset' command")
			return false
		}
		pairs := make([]core.KVPair, 0, (len(args)-1)/2)
		for i := 1; i < len(args); i += 2 {
			k := string(args[i])
			v := args[i+1]
			pairs = append(pairs, core.KVPair{Key: k, Value: v})
			if s.wal != nil {
				_ = s.wal.AppendSet(k, v, 0)
			}
		}
		s.store.MSet(pairs)
		_ = WriteSimpleString(w, "OK")

	case "MSETNX":
		if len(args) < 3 || (len(args)-1)%2 != 0 {
			_ = WriteError(w, "wrong number of arguments for 'msetnx' command")
			return false
		}
		pairs := make([]core.KVPair, 0, (len(args)-1)/2)
		for i := 1; i < len(args); i += 2 {
			pairs = append(pairs, core.KVPair{Key: string(args[i]), Value: args[i+1]})
		}
		if s.store.MSetNX(pairs) {
			if s.wal != nil {
				for _, p := range pairs {
					_ = s.wal.AppendSet(p.Key, p.Value, 0)
				}
			}
			_ = WriteInteger(w, 1)
		} else {
			_ = WriteInteger(w, 0)
		}

	case "INCR":
		if len(args) != 2 {
			_ = WriteError(w, "wrong number of arguments for 'incr' command")
			return false
		}
		key := string(args[1])
		val, err := s.store.Incr(key)
		if err != nil {
			_ = WriteError(w, "value is not an integer or out of range")
			return false
		}
		if s.wal != nil {
			ttl, _ := s.store.TTL(key)
			if ttl < 0 {
				ttl = 0
			}
			_ = s.wal.AppendSet(key, []byte(strconv.FormatInt(val, 10)), ttl)
		}
		_ = WriteInteger(w, val)

	case "DECR":
		if len(args) != 2 {
			_ = WriteError(w, "wrong number of arguments for 'decr' command")
			return false
		}
		key := string(args[1])
		val, err := s.store.Decr(key)
		if err != nil {
			_ = WriteError(w, "value is not an integer or out of range")
			return false
		}
		if s.wal != nil {
			ttl, _ := s.store.TTL(key)
			if ttl < 0 {
				ttl = 0
			}
			_ = s.wal.AppendSet(key, []byte(strconv.FormatInt(val, 10)), ttl)
		}
		_ = WriteInteger(w, val)

	case "INCRBY":
		if len(args) != 3 {
			_ = WriteError(w, "wrong number of arguments for 'incrby' command")
			return false
		}
		key := string(args[1])
		delta, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil {
			_ = WriteError(w, "value is not an integer or out of range")
			return false
		}
		val, err := s.store.IncrBy(key, delta)
		if err != nil {
			_ = WriteError(w, "value is not an integer or out of range")
			return false
		}
		if s.wal != nil {
			ttl, _ := s.store.TTL(key)
			if ttl < 0 {
				ttl = 0
			}
			_ = s.wal.AppendSet(key, []byte(strconv.FormatInt(val, 10)), ttl)
		}
		_ = WriteInteger(w, val)

	case "DECRBY":
		if len(args) != 3 {
			_ = WriteError(w, "wrong number of arguments for 'decrby' command")
			return false
		}
		key := string(args[1])
		delta, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil {
			_ = WriteError(w, "value is not an integer or out of range")
			return false
		}
		val, err := s.store.DecrBy(key, delta)
		if err != nil {
			_ = WriteError(w, "value is not an integer or out of range")
			return false
		}
		if s.wal != nil {
			ttl, _ := s.store.TTL(key)
			if ttl < 0 {
				ttl = 0
			}
			_ = s.wal.AppendSet(key, []byte(strconv.FormatInt(val, 10)), ttl)
		}
		_ = WriteInteger(w, val)

	case "APPEND":
		if len(args) != 3 {
			_ = WriteError(w, "wrong number of arguments for 'append' command")
			return false
		}
		key := string(args[1])
		value := args[2]
		newLen := s.store.Append(key, value)
		if s.wal != nil {
			if fullVal, ok := s.store.Get(key); ok {
				ttl, _ := s.store.TTL(key)
				if ttl < 0 {
					ttl = 0
				}
				_ = s.wal.AppendSet(key, fullVal, ttl)
			}
		}
		_ = WriteInteger(w, int64(newLen))

	case "GETSET":
		if len(args) != 3 {
			_ = WriteError(w, "wrong number of arguments for 'getset' command")
			return false
		}
		key := string(args[1])
		val := args[2]
		oldVal, found := s.store.GetSet(key, val)
		if s.wal != nil {
			_ = s.wal.AppendSet(key, val, 0)
		}
		if !found {
			_ = WriteBulkBytes(w, nil)
		} else {
			_ = WriteBulkBytes(w, oldVal)
		}

	case "PERSIST":
		if len(args) != 2 {
			_ = WriteError(w, "wrong number of arguments for 'persist' command")
			return false
		}
		key := string(args[1])
		ok := s.store.Persist(key)
		if ok {
			if s.wal != nil {
				if val, exists := s.store.Get(key); exists {
					_ = s.wal.AppendSet(key, val, 0)
				}
			}
			_ = WriteInteger(w, 1)
		} else {
			_ = WriteInteger(w, 0)
		}

	case "PEXPIRE":
		if len(args) < 3 {
			_ = WriteError(w, "wrong number of arguments for 'pexpire' command")
			return false
		}
		key := string(args[1])
		ms, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil {
			_ = WriteError(w, "value is not an integer or out of range")
			return false
		}
		ok := s.store.Expire(key, time.Duration(ms)*time.Millisecond)
		if ok {
			_ = WriteInteger(w, 1)
		} else {
			_ = WriteInteger(w, 0)
		}

	case "PTTL":
		if len(args) < 2 {
			_ = WriteError(w, "wrong number of arguments for 'pttl' command")
			return false
		}
		key := string(args[1])
		ttl, exists := s.store.TTL(key)
		if !exists {
			_ = WriteInteger(w, -2) // Key doesn't exist
		} else if ttl == -1 {
			_ = WriteInteger(w, -1) // Key exists with no TTL
		} else {
			_ = WriteInteger(w, ttl.Milliseconds())
		}

	case "TTL":
		if len(args) < 2 {
			_ = WriteError(w, "wrong number of arguments for 'ttl' command")
			return false
		}
		key := string(args[1])
		ttl, exists := s.store.TTL(key)
		if !exists {
			_ = WriteInteger(w, -2) // Key doesn't exist
		} else if ttl == -1 {
			_ = WriteInteger(w, -1) // Key exists with no TTL
		} else {
			_ = WriteInteger(w, int64(ttl.Seconds()))
		}

	case "KEYS":
		pattern := "*"
		if len(args) > 1 {
			pattern = string(args[1])
		}
		keys := s.store.Keys(pattern)
		byteKeys := make([][]byte, len(keys))
		for i, k := range keys {
			byteKeys[i] = []byte(k)
		}
		_ = WriteArray(w, byteKeys)

	case "FLUSHDB", "FLUSHALL":
		if s.wal != nil {
			_ = s.wal.AppendFlush()
		}
		s.store.Flush()
		_ = WriteSimpleString(w, "OK")

	case "INFO", "STATS":
		st := s.store.Stats()
		uptime := int64(time.Since(s.startTime).Seconds())
		info := fmt.Sprintf("# Server\r\nversion:1.0.2\r\nuptime_in_seconds:%d\r\nconnected_clients:%d\r\ntotal_commands_processed:%d\r\n\r\n# Keyspace\r\ndb0:keys=%d,bytes=%d,hits=%d,misses=%d,writes=%d,deletes=%d,evictions=%d,expired_cleaned=%d\r\n",
			uptime,
			s.connCount.Load(),
			s.totalCommands.Load(),
			st.Keys,
			st.Bytes,
			st.Hits,
			st.Misses,
			st.Writes,
			st.Deletes,
			st.Evictions,
			st.ExpiredCleaned,
		)
		_ = WriteBulkString(w, info)

	case "COMPACT", "BGREWRITEWAL":
		if s.wal == nil {
			_ = WriteError(w, "WAL is disabled")
			return false
		}
		go func() {
			_ = s.wal.Compact(s.store)
		}()
		_ = WriteSimpleString(w, "Background WAL compaction started")

	case "COMMAND":
		// Return empty array for redis-cli compatibility handshake
		_ = WriteArray(w, nil)

	case "QUIT":
		_ = WriteSimpleString(w, "OK")
		return true

	default:
		_ = WriteError(w, fmt.Sprintf("unknown command '%s'", name))
	}

	return false
}

// Shutdown gracefully stops accepting connections and drains existing clients.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.isClosed {
		s.mu.Unlock()
		return nil
	}
	s.isClosed = true
	if s.listener != nil {
		_ = s.listener.Close()
	}
	s.cancel()
	s.mu.Unlock()

	// Close all active connections to unblock pending reads
	s.activeConns.Range(func(key, value any) bool {
		if conn, ok := key.(net.Conn); ok {
			_ = conn.Close()
		}
		return true
	})

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}