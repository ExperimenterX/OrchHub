package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"orchhub/internal/platform/pgtest"
	"orchhub/internal/services/gateway"
	"orchhub/internal/services/gateway/auth"
	"orchhub/internal/services/gateway/graph"
	"orchhub/internal/services/gateway/httpapi"
	"orchhub/internal/services/gateway/ws"
)

func newServer(t *testing.T) *httptest.Server {
	pool := pgtest.Pool(t, gateway.Migrations, "migrations")
	as := &auth.Service{Cfg: auth.Config{DevAuth: true, PublicURL: "http://gw", FrontendOrigin: "http://app", SessionTTL: time.Hour, SessionIdle: time.Hour}, Pool: pool}
	schema, err := graph.NewSchema(&graph.Root{Users: as}, 8)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(httpapi.New(httpapi.Deps{FrontendOrigin: "http://app", Schema: schema, Auth: as, WS: &ws.Handler{Auth: as, Origin: "http://app"}}))
	t.Cleanup(srv.Close)
	return srv
}

func post(t *testing.T, url, origin, body string) *http.Response {
	req, _ := http.NewRequest("POST", url, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestCSRFOriginCheckCoversGraphQLAndStateChangingAuthRoutes(t *testing.T) {
	srv := newServer(t)
	for _, p := range []string{"/graphql", "/auth/logout", "/auth/dev-login"} {
		if r := post(t, srv.URL+p, "http://evil.example", `{"email":"a@b.c","query":"{ me { id } }"}`); r.StatusCode != 403 {
			t.Errorf("%s from a foreign origin must be 403, got %d", p, r.StatusCode)
		}
	}
	if r := post(t, srv.URL+"/auth/dev-login", "http://app", `{"email":"a@b.c"}`); r.StatusCode != 200 {
		t.Fatalf("same-origin login: %d", r.StatusCode)
	}
	// GET OAuth redirects/config are top-level navigations and are not origin-gated
	resp, _ := http.Get(srv.URL + "/auth/google/start")
	if resp.StatusCode != 501 { // placeholders in this test config
		t.Fatalf("start: %d", resp.StatusCode)
	}
}

func TestGraphQLOverHTTPRequiresASession(t *testing.T) {
	srv := newServer(t)
	r := post(t, srv.URL+"/graphql", "http://app", `{"query":"{ me { id } }"}`)
	var b strings.Builder
	buf := make([]byte, 4096)
	n, _ := r.Body.Read(buf)
	b.Write(buf[:n])
	if !strings.Contains(b.String(), "UNAUTHENTICATED") || strings.Contains(b.String(), `"data":{"me"`) {
		t.Fatalf("anonymous me must fail with UNAUTHENTICATED: %s", b.String())
	}
	if r, _ := http.Get(srv.URL + "/ws"); r.StatusCode != 401 {
		t.Fatalf("anonymous websocket: %d", r.StatusCode)
	}
}
