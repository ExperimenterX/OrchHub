// Package ws serves the authenticated WebSocket. It is a notification channel only: events carry ids,
// the client refetches through GraphQL. Missed events are replayed from the notifications log on reconnect.
package ws

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/gorilla/websocket"

	"orchhub/internal/services/gateway/auth"
	"orchhub/internal/services/gateway/notify"
)

type Handler struct {
	Auth   *auth.Service
	Hub    *notify.Hub
	Origin string
}

type msg struct {
	Type    string          `json:"type"`
	ID      int64           `json:"id,omitempty"`
	Topic   string          `json:"topic,omitempty"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	uid, err := h.Auth.Authenticate(r) // session cookie checked before upgrading
	if err != nil {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	up := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { o := r.Header.Get("Origin"); return o == "" || o == h.Origin },
	}
	c, err := up.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer c.Close()
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	// subscribe BEFORE replay so nothing falls between the two; duplicates are filtered by id
	ch, unsub := h.Hub.Subscribe(uid)
	defer unsub()

	var last int64
	if s := r.URL.Query().Get("since"); s != "" {
		last, _ = strconv.ParseInt(s, 10, 64)
	} else {
		last = h.Hub.MaxID(ctx, uid)
	}
	send := func(m msg) error {
		c.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return c.WriteJSON(m)
	}
	if err := send(msg{Type: "hello", ID: last}); err != nil {
		return
	}
	if r.URL.Query().Get("since") != "" {
		evs, truncated, err := h.Hub.Since(ctx, uid, last)
		if err != nil {
			return
		}
		for _, e := range evs {
			if send(msg{Type: "event", ID: e.ID, Topic: e.Topic, Payload: e.Payload}) != nil {
				return
			}
			last = e.ID
		}
		if truncated {
			send(msg{Type: "resync"}) // too many missed: client refetches everything
		}
	}

	// reader goroutine: detects close, handles pongs
	done := make(chan struct{})
	c.SetReadLimit(1024)
	c.SetReadDeadline(time.Now().Add(70 * time.Second))
	c.SetPongHandler(func(string) error { c.SetReadDeadline(time.Now().Add(70 * time.Second)); return nil })
	go func() {
		defer close(done)
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
			c.SetReadDeadline(time.Now().Add(70 * time.Second))
		}
	}()
	ping := time.NewTicker(25 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case <-ping.C:
			c.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if c.WriteMessage(websocket.PingMessage, nil) != nil {
				return
			}
		case e := <-ch:
			if e.ID <= last {
				continue // duplicate (already replayed)
			}
			last = e.ID
			if send(msg{Type: "event", ID: e.ID, Topic: e.Topic, Payload: e.Payload}) != nil {
				return
			}
		}
	}
}
