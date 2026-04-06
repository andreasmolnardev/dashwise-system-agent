package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/henrygd/beszel"
	"github.com/henrygd/beszel/agent/health"
	"github.com/henrygd/beszel/agent/system"
	"github.com/henrygd/beszel/agent/utils"
	_ "modernc.org/sqlite"
)

// HTTPServerOptions configures the agent HTTP API.
type HTTPServerOptions struct {
	Listen             string
	Token              string
	DatabasePath       string
	CollectionInterval time.Duration
}

// MonitoringEntry is the persisted representation of one collected snapshot.
type MonitoringEntry struct {
	Timestamp time.Time            `json:"timestamp"`
	Data      *system.CombinedData `json:"data"`
}

type monitoringStore struct {
	db *sql.DB
}

func (a *Agent) StartHTTP(opts HTTPServerOptions) error {
	resolved, err := a.resolveHTTPServerOptions(opts)
	if err != nil {
		return err
	}

	store, err := openMonitoringStore(resolved.DatabasePath)
	if err != nil {
		return err
	}
	defer store.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a.runMonitoringCollector(ctx, store, resolved.CollectionInterval)

	mux := http.NewServeMux()
	mux.Handle("/api/v1/monitoring", bearerTokenMiddleware(resolved.Token, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeHTTPError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}

		if ts := r.URL.Query().Get("timestamp"); ts != "" {
			requestedAt, err := parseMonitoringTimestamp(ts)
			if err != nil {
				writeHTTPError(w, http.StatusBadRequest, err.Error())
				return
			}
			entry, err := store.GetEntry(r.Context(), requestedAt)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeHTTPError(w, http.StatusNotFound, "timestamp not found")
					return
				}
				writeHTTPError(w, http.StatusInternalServerError, err.Error())
				return
			}
			writeJSON(w, http.StatusOK, entry)
			return
		}

		entries, err := store.ListEntries(r.Context())
		if err != nil {
			writeHTTPError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, entries)
	})))
	mux.Handle("/", bearerTokenMiddleware(resolved.Token, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeHTTPError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"name":    "beszel-agent",
			"version": beszel.Version,
			"status":  "running",
		})
	})))

	server := &http.Server{
		Addr:              resolved.Listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	listener, err := net.Listen("tcp", resolved.Listen)
	if err != nil {
		return err
	}
	defer listener.Close()

	slog.Info("Starting HTTP server", "addr", resolved.Listen, "db", resolved.DatabasePath, "interval", resolved.CollectionInterval)

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.Serve(listener)
	}()

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	select {
	case err := <-serverErr:
		cancel()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-sigCtx.Done():
		slog.Info("Shutting down", "cause", context.Cause(sigCtx))
		cancel()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		if err := <-serverErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return health.CleanUp()
	}
}

func (a *Agent) resolveHTTPServerOptions(opts HTTPServerOptions) (HTTPServerOptions, error) {
	if opts.Listen == "" {
		opts.Listen = GetAddress("")
	}
	if strings.HasPrefix(opts.Listen, "/") {
		return HTTPServerOptions{}, fmt.Errorf("unix sockets are not supported for HTTP mode: %s", opts.Listen)
	}
	if opts.Token == "" {
		opts.Token, _ = utils.GetEnv("TOKEN")
	}
	if opts.Token == "" {
		return HTTPServerOptions{}, errors.New("bearer token is required")
	}
	if opts.DatabasePath == "" {
		if dbPath, ok := utils.GetEnv("DB_PATH"); ok && dbPath != "" {
			opts.DatabasePath = dbPath
		} else if a.dataDir != "" {
			opts.DatabasePath = filepath.Join(a.dataDir, "monitoring.sqlite")
		} else {
			opts.DatabasePath = "monitoring.sqlite"
		}
	}
	if opts.CollectionInterval <= 0 {
		if intervalText, ok := utils.GetEnv("COLLECTION_INTERVAL"); ok && intervalText != "" {
			if duration, err := time.ParseDuration(intervalText); err == nil && duration > 0 {
				opts.CollectionInterval = duration
			}
		}
		if opts.CollectionInterval <= 0 {
			opts.CollectionInterval = time.Minute
		}
	}
	return opts, nil
}

func (a *Agent) runMonitoringCollector(ctx context.Context, store *monitoringStore, interval time.Duration) {
	if err := a.collectAndStore(ctx, store); err != nil {
		slog.Warn("Initial monitoring collection failed", "err", err)
	}

	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := a.collectAndStore(ctx, store); err != nil {
					slog.Warn("Monitoring collection failed", "err", err)
				}
			}
		}
	}()
}

func (a *Agent) collectAndStore(ctx context.Context, store *monitoringStore) error {
	stats := a.gatherStats(DataRequestOptions{CacheTimeMs: 0, IncludeDetails: true})
	entry := MonitoringEntry{
		Timestamp: time.Now().UTC().Truncate(time.Second),
		Data:      stats,
	}
	if err := store.SaveEntry(ctx, entry); err != nil {
		return err
	}
	if err := health.Update(); err != nil {
		slog.Debug("Health update failed", "err", err)
	}
	return nil
}

func openMonitoringStore(path string) (*monitoringStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetConnMaxLifetime(0)

	store := &monitoringStore{db: db}
	if err := store.init(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

func (s *monitoringStore) init(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS monitoring_entries (
	collected_at INTEGER PRIMARY KEY,
	payload TEXT NOT NULL
);
`)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `PRAGMA journal_mode=WAL;`)
	return err
}

func (s *monitoringStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *monitoringStore) SaveEntry(ctx context.Context, entry MonitoringEntry) error {
	payload, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT OR REPLACE INTO monitoring_entries (collected_at, payload) VALUES (?, ?)`, entry.Timestamp.Unix(), string(payload))
	return err
}

func (s *monitoringStore) GetEntry(ctx context.Context, timestamp time.Time) (*MonitoringEntry, error) {
	row := s.db.QueryRowContext(ctx, `SELECT payload FROM monitoring_entries WHERE collected_at = ?`, timestamp.UTC().Truncate(time.Second).Unix())
	var payload string
	if err := row.Scan(&payload); err != nil {
		return nil, err
	}
	var entry MonitoringEntry
	if err := json.Unmarshal([]byte(payload), &entry); err != nil {
		return nil, err
	}
	return &entry, nil
}

func (s *monitoringStore) ListEntries(ctx context.Context) ([]MonitoringEntry, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT payload FROM monitoring_entries ORDER BY collected_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	entries := make([]MonitoringEntry, 0)
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		var entry MonitoringEntry
		if err := json.Unmarshal([]byte(payload), &entry); err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}

func bearerTokenMiddleware(token string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHeader := r.Header.Get("Authorization")
		if authHeader == "" || !strings.HasPrefix(authHeader, "Bearer ") || strings.TrimPrefix(authHeader, "Bearer ") != token {
			writeHTTPError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func parseMonitoringTimestamp(value string) (time.Time, error) {
	if unixSeconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		return time.Unix(unixSeconds, 0).UTC().Truncate(time.Second), nil
	}

	layouts := []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05"}
	for _, layout := range layouts {
		if parsed, err := time.Parse(layout, value); err == nil {
			return parsed.UTC().Truncate(time.Second), nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid timestamp %q", value)
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeHTTPError(w http.ResponseWriter, statusCode int, message string) {
	writeJSON(w, statusCode, map[string]string{"error": message})
}
