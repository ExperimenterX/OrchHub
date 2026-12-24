package gmail

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func testTime() time.Time { return time.Now().AddDate(0, -1, 0) }

func b64(s string) string { return base64.URLEncoding.EncodeToString([]byte(s)) }

// Exercises the real Google REST client against a local stub (no Google account needed).
func TestGoogleClientAgainstStub(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/messages", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" { // stub http client has no token; just make sure query is passed
			t.Log("auth header present")
		}
		if !strings.Contains(r.URL.Query().Get("q"), "after:") {
			t.Error("date range must be in the query")
		}
		if r.URL.Query().Get("pageToken") == "" {
			w.Write([]byte(`{"messages":[{"id":"a","threadId":"ta"}],"nextPageToken":"p2"}`))
			return
		}
		w.Write([]byte(`{"messages":[{"id":"b","threadId":"tb"}]}`))
	})
	mux.HandleFunc("/messages/a", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"id":"a","threadId":"ta","internalDate":"1760000000000","snippet":"hi &amp; bye","payload":{"mimeType":"multipart/alternative",
		 "headers":[{"name":"From","value":"X <x@y.com>"},{"name":"Subject","value":"Interview"}],
		 "parts":[{"mimeType":"text/html","body":{"data":"` + b64("<p>HTML only</p>") + `"}},{"mimeType":"text/plain","body":{"data":"` + b64("plain body") + `"}}]}}`))
	})
	mux.HandleFunc("/messages/limited", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(429)
	})
	mux.HandleFunc("/messages/revoked", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(401) })
	mux.HandleFunc("/history", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("startHistoryId") == "1" {
			w.WriteHeader(404) // Gmail: too old
			return
		}
		w.Write([]byte(`{"history":[{"messagesAdded":[{"message":{"id":"n1","threadId":"tn"}}]}],"historyId":"99"}`))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	g := &Google{HTTP: srv.Client(), Base: srv.URL}
	ctx := context.Background()

	p1, err := g.Search(ctx, JobQuery(testTime()), "", 50)
	if err != nil || len(p1.Refs) != 1 || p1.NextToken != "p2" {
		t.Fatalf("%+v %v", p1, err)
	}
	p2, _ := g.Search(ctx, JobQuery(testTime()), "p2", 50)
	if p2.NextToken != "" || p2.Refs[0].ID != "b" {
		t.Fatal("pagination")
	}
	m, err := g.GetMessage(ctx, "a")
	if err != nil || m.Body != "plain body" || m.Subject != "Interview" || m.Snippet != "hi & bye" || m.InternalDate.Year() < 2025 {
		t.Fatalf("%+v %v", m, err)
	}
	var rl *RateLimitError
	if _, err := g.GetMessage(ctx, "limited"); !errors.As(err, &rl) || rl.RetryAfter.Seconds() != 7 {
		t.Fatalf("rate limit: %v", err)
	}
	if _, err := g.GetMessage(ctx, "revoked"); !errors.Is(err, ErrAuth) {
		t.Fatalf("auth: %v", err)
	}
	if _, err := g.History(ctx, "1", ""); !errors.Is(err, ErrHistoryExpired) {
		t.Fatalf("expired cursor: %v", err)
	}
	h, err := g.History(ctx, "5", "")
	if err != nil || h.NewHistoryID != "99" || h.Added[0].ID != "n1" {
		t.Fatalf("%+v %v", h, err)
	}
}

func TestStripHTML(t *testing.T) {
	if got := stripHTML("<style>x{}</style><p>Hello&nbsp;<b>there</b></p>"); !strings.Contains(got, "Hello") || strings.Contains(got, "<") || strings.Contains(got, "x{}") {
		t.Fatal(got)
	}
}
