// Package httpapi wires the gateway's public HTTP routes: /graphql, /ws, /auth/*, /healthz.
package httpapi

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	graphql "github.com/graph-gophers/graphql-go"
	"github.com/graph-gophers/graphql-go/relay"

	"orchhub/internal/services/gateway/auth"
	"orchhub/internal/services/gateway/ws"
)

type Deps struct {
	FrontendOrigin string
	Schema         *graphql.Schema
	Auth           *auth.Service
	WS             *ws.Handler
}

func New(d Deps) http.Handler {
	mux := http.NewServeMux()
	authMux := http.NewServeMux()
	d.Auth.Routes(authMux)
	// state-changing auth routes get the same CSRF origin check as /graphql
	mux.Handle("/auth/", sameOriginUnsafe(d.FrontendOrigin, authMux))
	mux.Handle("GET /ws", d.WS)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "service": "gateway"})
	})
	gql := &relay.Handler{Schema: d.Schema}
	mux.Handle("POST /graphql", limitBody(sameOrigin(d.FrontendOrigin, gql)))
	return logging(cors(d.FrontendOrigin, d.Auth.Middleware(mux)))
}

func limitBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 256<<10)
		next.ServeHTTP(w, r)
	})
}

// sameOrigin rejects browser requests from foreign origins (CSRF defence for cookie auth).
func sameOrigin(allowed string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if o := r.Header.Get("Origin"); o != "" && o != allowed {
			if u, err := url.Parse(o); err != nil || !strings.EqualFold(u.Host, r.Host) {
				http.Error(w, "forbidden origin", http.StatusForbidden)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// sameOriginUnsafe applies sameOrigin only to non-GET requests (GET /auth/* are top-level OAuth redirects).
func sameOriginUnsafe(allowed string, next http.Handler) http.Handler {
	checked := sameOrigin(allowed, next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions {
			next.ServeHTTP(w, r)
			return
		}
		checked.ServeHTTP(w, r)
	})
}

func cors(origin string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Origin") == origin {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Credentials", "true")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
			w.Header().Set("Vary", "Origin")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func logging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t := time.Now()
		next.ServeHTTP(w, r)
		// path only: never log query strings (OAuth codes) or bodies
		slog.Info("http", "method", r.Method, "path", r.URL.Path, "ms", time.Since(t).Milliseconds())
	})
}
