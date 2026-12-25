package chhttp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lynxbase/lynxdb/pkg/api/transport"
)

// ListenerConfig configures a dedicated ClickHouse HTTP protocol listener.
type ListenerConfig struct {
	Addr              string
	TLSConfig         *tls.Config
	MaxQueryLength    int
	IdleTimeout       time.Duration
	ReadHeaderTimeout time.Duration
	Logger            *slog.Logger
}

// Listener serves the ClickHouse HTTP protocol on its own TCP port and
// implements transport.Listener for lifecycle management by the server.
type Listener struct {
	cfg        ListenerConfig
	listenAddr atomic.Value

	mu     sync.Mutex
	srv    *http.Server
	served chan error
}

// NewListener creates a dedicated ClickHouse HTTP listener bound to cfg.Addr
// when Start is called.
func NewListener(cfg ListenerConfig) *Listener {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = 120 * time.Second
	}
	if cfg.ReadHeaderTimeout <= 0 {
		cfg.ReadHeaderTimeout = 10 * time.Second
	}
	return &Listener{cfg: cfg}
}

// Name returns the listener identifier used in logs and metrics.
func (l *Listener) Name() string { return "chhttp" }

// Addr returns the bound TCP address after Start succeeds, or the configured
// address beforehand.
func (l *Listener) Addr() string {
	if v := l.listenAddr.Load(); v != nil {
		return v.(string)
	}
	return l.cfg.Addr
}

// Start binds the TCP listener and begins serving ClickHouse HTTP requests.
func (l *Listener) Start(ctx context.Context, exec transport.QueryExecutor, auth transport.SessionAuthenticator) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", l.cfg.Addr)
	if err != nil {
		return fmt.Errorf("chhttp: listen %s: %w", l.cfg.Addr, err)
	}
	if l.cfg.TLSConfig != nil {
		ln = tls.NewListener(ln, l.cfg.TLSConfig)
	}
	l.listenAddr.Store(ln.Addr().String())

	handler := NewHandler(Config{
		Executor:       exec,
		Authenticator:  auth,
		MaxQueryLength: l.cfg.MaxQueryLength,
		Logger:         l.cfg.Logger,
	})
	srv := &http.Server{
		Addr:              l.cfg.Addr,
		Handler:           handler,
		IdleTimeout:       l.cfg.IdleTimeout,
		ReadHeaderTimeout: l.cfg.ReadHeaderTimeout,
	}
	served := make(chan error, 1)

	l.mu.Lock()
	l.srv = srv
	l.served = served
	l.mu.Unlock()

	go func() {
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		served <- err
	}()
	l.cfg.Logger.Info("ClickHouse HTTP listener started", "addr", l.Addr())
	return nil
}

// Shutdown gracefully drains in-flight ClickHouse HTTP requests.
func (l *Listener) Shutdown(ctx context.Context) error {
	l.mu.Lock()
	srv := l.srv
	served := l.served
	l.mu.Unlock()
	if srv == nil {
		return nil
	}
	err := srv.Shutdown(ctx)
	if err != nil {
		_ = srv.Close()
	}
	if served != nil {
		if serveErr := <-served; serveErr != nil && err == nil {
			err = serveErr
		}
	}
	return err
}

var _ transport.Listener = (*Listener)(nil)
