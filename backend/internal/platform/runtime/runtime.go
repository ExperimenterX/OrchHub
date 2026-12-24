// Package runtime is the process lifecycle every OrchHub service shares: JSON logging, an admin HTTP
// server with /healthz (liveness) and /readyz (readiness), supervised background components, signal
// handling and graceful shutdown. A service is its own OS process; this package never hosts more than one.
package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"orchhub/internal/platform/metrics"
)

type check struct {
	name string
	fn   func(context.Context) error
}

type App struct {
	Name string
	Log  *slog.Logger

	healthAddr string
	mu         sync.Mutex
	checks     []check
	closers    []func()
	comps      []comp
}

type comp struct {
	name string
	fn   func(context.Context) error
}

// Ready registers a readiness check (e.g. database ping, broker reachable, gRPC peer serving).
func (a *App) Ready(name string, fn func(context.Context) error) {
	a.mu.Lock()
	a.checks = append(a.checks, check{name, fn})
	a.mu.Unlock()
}

// Go registers a long-running component. When any component returns an error the whole process shuts down
// (so the orchestrator restarts it); returning nil means the component finished normally.
func (a *App) Go(name string, fn func(context.Context) error) {
	a.comps = append(a.comps, comp{name, fn})
}

// Cleanup registers a function run during shutdown, after components stopped (LIFO).
func (a *App) Cleanup(fn func()) { a.closers = append(a.closers, fn) }

// Run starts a service. setup wires dependencies and registers components; it must not block.
// `<binary> healthcheck` runs a one-shot probe of the local /readyz (used by Docker HEALTHCHECK, since the
// distroless image has no curl).
func Run(name, healthAddr string, setup func(ctx context.Context, a *App) error) {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(probe(healthAddr))
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", name)
	slog.SetDefault(log)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	a := &App{Name: name, Log: log, healthAddr: healthAddr}
	if err := setup(ctx, a); err != nil {
		log.Error("startup failed", "err", err.Error())
		os.Exit(1)
	}

	hs := &http.Server{Addr: healthAddr, Handler: a.adminMux(), ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, len(a.comps)+1)
	go func() {
		if err := hs.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errc <- fmt.Errorf("health server: %w", err)
		}
	}()
	var wg sync.WaitGroup
	cctx, cancel := context.WithCancel(ctx)
	for _, c := range a.comps {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.fn(cctx); err != nil {
				errc <- fmt.Errorf("%s: %w", c.name, err)
			}
		}()
	}
	log.Info("service started", "health", healthAddr)
	code := 0
	select {
	case <-ctx.Done():
		log.Info("shutdown signal received")
	case err := <-errc:
		log.Error("component failed; shutting down", "err", err.Error())
		code = 1
	}
	cancel()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		log.Warn("components did not stop in time")
	}
	sc, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()
	hs.Shutdown(sc)
	for i := len(a.closers) - 1; i >= 0; i-- {
		a.closers[i]()
	}
	os.Exit(code)
}

func (a *App) adminMux() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]string{"service": a.Name, "status": "alive"})
	})
	// Prometheus text metrics (consumer lag, retries, DLQ, outbox backlog, ...). Served on the private health port only.
	mux.Handle("GET /metrics", metrics.Default.Handler())
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		a.mu.Lock()
		cs := append([]check(nil), a.checks...)
		a.mu.Unlock()
		res, ok := map[string]string{}, true
		for _, c := range cs {
			if err := c.fn(ctx); err != nil {
				res[c.name], ok = err.Error(), false
			} else {
				res[c.name] = "ok"
			}
		}
		code, st := 200, "ready"
		if !ok {
			code, st = 503, "not ready"
		}
		writeJSON(w, code, map[string]any{"service": a.Name, "status": st, "checks": res})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func probe(addr string) int {
	if len(addr) > 0 && addr[0] == ':' {
		addr = "127.0.0.1" + addr
	}
	c := http.Client{Timeout: 3 * time.Second}
	r, err := c.Get("http://" + addr + "/readyz")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return 1
	}
	return 0
}
