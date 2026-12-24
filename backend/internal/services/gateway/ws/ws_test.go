package ws_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc"

	emailv1 "orchhub/internal/gen/emailv1"
	"orchhub/internal/platform/pgtest"
	"orchhub/internal/services/gateway"
	"orchhub/internal/services/gateway/auth"
	"orchhub/internal/services/gateway/notify"
	"orchhub/internal/services/gateway/ws"
)

type fakeEmail struct {
	emailv1.EmailIntegrationServiceClient
}

func (fakeEmail) GetProviderConfig(context.Context, *emailv1.GetProviderConfigRequest, ...grpc.CallOption) (*emailv1.ProviderConfig, error) {
	return &emailv1.ProviderConfig{Provider: "fake", DevAccountsEnabled: true}, nil
}

func TestAuthReplayAndUserScoping(t *testing.T) {
	pool := pgtest.Pool(t, gateway.Migrations, "migrations")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u1, u2 := uuid.New(), uuid.New()
	pool.Exec(ctx, `INSERT INTO users(id,email) VALUES($1,'a@example.com'),($2,'b@example.com')`, u1, u2)
	hub := notify.NewHub(pool)
	go hub.Run(ctx)
	as := &auth.Service{Cfg: auth.Config{DevAuth: true, PublicURL: "http://x", FrontendOrigin: "http://app", SessionTTL: 24 * time.Hour, SessionIdle: 12 * time.Hour}, Pool: pool, Email: fakeEmail{}}
	mux := http.NewServeMux()
	as.Routes(mux)
	mux.Handle("/ws", &ws.Handler{Auth: as, Hub: hub, Origin: "http://app"})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"

	// unauthenticated upgrade is refused
	if _, resp, err := websocket.DefaultDialer.Dial(wsURL, nil); err == nil || resp == nil || resp.StatusCode != 401 {
		t.Fatal("unauthenticated websocket must be rejected")
	}
	resp, err := http.Post(srv.URL+"/auth/dev-login", "application/json", strings.NewReader(`{"email":"a@example.com"}`))
	if err != nil || resp.StatusCode != 200 {
		t.Fatal(err, resp.StatusCode)
	}
	hdr := http.Header{"Cookie": {strings.Split(resp.Header.Get("Set-Cookie"), ";")[0]}, "Origin": {"http://app"}}
	bad := http.Header{"Cookie": hdr["Cookie"], "Origin": {"http://evil"}}
	if _, _, err := websocket.DefaultDialer.Dial(wsURL, bad); err == nil {
		t.Fatal("foreign origin must be rejected")
	}

	read := func(c *websocket.Conn) map[string]any {
		var m map[string]any
		c.SetReadDeadline(time.Now().Add(3 * time.Second))
		if err := c.ReadJSON(&m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	c, _, err := websocket.DefaultDialer.Dial(wsURL, hdr) // dev-login user == u1
	if err != nil {
		t.Fatal(err)
	}
	if read(c)["type"] != "hello" {
		t.Fatal("hello expected")
	}
	hub.Publish(ctx, u2, "application.updated", map[string]string{"x": "y"}) // other user's event must never arrive
	hub.Publish(ctx, u1, "application.created", map[string]string{"x": "y"})
	m := read(c)
	if m["topic"] != "application.created" {
		t.Fatalf("got %v (user scoping)", m)
	}
	lastID := int64(m["id"].(float64))
	c.Close() // connection loss

	// events while disconnected are replayed on reconnect, no duplicates
	hub.Publish(ctx, u1, "sync.progress", map[string]string{})
	hub.Publish(ctx, u1, "sync.completed", map[string]string{})
	time.Sleep(500 * time.Millisecond)
	c2, _, err := websocket.DefaultDialer.Dial(wsURL+"?since="+strconv.FormatInt(lastID, 10), hdr)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	read(c2) // hello
	a, b := read(c2), read(c2)
	if a["topic"] != "sync.progress" || b["topic"] != "sync.completed" {
		t.Fatalf("replay wrong: %v %v", a, b)
	}
	// live events continue after replay
	hub.Publish(ctx, u1, "task.updated", map[string]string{})
	if m := read(c2); m["topic"] != "task.updated" {
		t.Fatalf("live after replay: %v", m)
	}
}

func TestWSNeverLeaksAcrossUsersWithTwoSessions(t *testing.T) {
	pool := pgtest.Pool(t, gateway.Migrations, "migrations")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub := notify.NewHub(pool)
	go hub.Run(ctx)
	as := &auth.Service{Cfg: auth.Config{DevAuth: true, PublicURL: "http://x", FrontendOrigin: "http://app", SessionTTL: time.Hour, SessionIdle: time.Hour}, Pool: pool, Email: fakeEmail{}}
	mux := http.NewServeMux()
	as.Routes(mux)
	mux.Handle("/ws", &ws.Handler{Auth: as, Hub: hub, Origin: "http://app"})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	login := func(email string) (uuid.UUID, http.Header) {
		resp, err := http.Post(srv.URL+"/auth/dev-login", "application/json", strings.NewReader(`{"email":"`+email+`"}`))
		if err != nil || resp.StatusCode != 200 {
			t.Fatal(err)
		}
		var out struct{ UserId string }
		json.NewDecoder(resp.Body).Decode(&out)
		id, _ := uuid.Parse(out.UserId)
		return id, http.Header{"Cookie": {strings.Split(resp.Header.Get("Set-Cookie"), ";")[0]}, "Origin": {"http://app"}}
	}
	ua, ha := login("a@example.com")
	ub, hb := login("b@example.com")
	ca, _, err := websocket.DefaultDialer.Dial(wsURL, ha)
	if err != nil {
		t.Fatal(err)
	}
	defer ca.Close()
	cb, _, err := websocket.DefaultDialer.Dial(wsURL, hb)
	if err != nil {
		t.Fatal(err)
	}
	defer cb.Close()
	var m map[string]any
	ca.ReadJSON(&m)
	cb.ReadJSON(&m)
	hub.Publish(ctx, ua, "application.created", map[string]string{"application_id": "only-for-a"})
	hub.Publish(ctx, ub, "review.created", map[string]string{"review_item_id": "only-for-b"})
	ca.SetReadDeadline(time.Now().Add(3 * time.Second))
	cb.SetReadDeadline(time.Now().Add(3 * time.Second))
	var ma, mb map[string]any
	if err := ca.ReadJSON(&ma); err != nil || ma["topic"] != "application.created" {
		t.Fatalf("A got %v %v", ma, err)
	}
	if err := cb.ReadJSON(&mb); err != nil || mb["topic"] != "review.created" {
		t.Fatalf("B got %v %v", mb, err)
	}
	// nothing further may arrive for either user
	ca.SetReadDeadline(time.Now().Add(700 * time.Millisecond))
	if err := ca.ReadJSON(&ma); err == nil {
		t.Fatalf("A received an extra event: %v", ma)
	}
}

func TestSessionRejectedAfterUserDeletion(t *testing.T) {
	pool := pgtest.Pool(t, gateway.Migrations, "migrations")
	ctx := context.Background()
	as := &auth.Service{Cfg: auth.Config{DevAuth: true, PublicURL: "http://x", FrontendOrigin: "http://app", SessionTTL: 24 * time.Hour, SessionIdle: 12 * time.Hour}, Pool: pool, Email: fakeEmail{}}
	mux := http.NewServeMux()
	as.Routes(mux)
	srv := httptest.NewServer(as.Middleware(mux))
	defer srv.Close()
	resp, _ := http.Post(srv.URL+"/auth/dev-login", "application/json", strings.NewReader(`{"email":"gone@example.com"}`))
	req, _ := http.NewRequest("GET", srv.URL+"/auth/config", nil)
	req.Header.Set("Cookie", strings.Split(resp.Header.Get("Set-Cookie"), ";")[0])
	r2 := httptest.NewRequest("GET", "/x", nil)
	r2.Header = req.Header
	id, err := as.Authenticate(r2)
	if err != nil {
		t.Fatal(err)
	}
	// EraseUser: removes the user, and queues UserDataDeletionRequested in the same transaction
	if err := as.EraseUser(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := as.Authenticate(r2); err == nil {
		t.Fatal("deleted user's session must be invalid")
	}
	var topic string
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*), COALESCE(max(topic),'') FROM outbox WHERE key=$1`, id.String()).Scan(&n, &topic); err != nil || n != 1 || topic != "orchhub.gateway.v1" {
		t.Fatalf("deletion event not queued: %d %q %v", n, topic, err)
	}
}
