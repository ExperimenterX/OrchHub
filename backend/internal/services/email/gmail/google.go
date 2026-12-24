package gmail

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"golang.org/x/oauth2"
)

const gmailBase = "https://gmail.googleapis.com/gmail/v1/users/me"
const maxBody = 6000

// Google talks to the Gmail REST API using an OAuth http client (auto token refresh).
type Google struct {
	HTTP *http.Client
	Base string // overridable for tests
}

func NewGoogle(ts oauth2.TokenSource) *Google {
	return &Google{HTTP: oauth2.NewClient(context.Background(), ts), Base: gmailBase}
}

func (g *Google) get(ctx context.Context, path string, q url.Values, out any) error {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, g.Base+path+"?"+q.Encode(), nil)
		resp, err := g.HTTP.Do(req)
		if err != nil {
			if errors.Is(err, ErrAuth) { // no usable credentials (e.g. authorised without a refresh token)
				return ErrAuth
			}
			// oauth2 returns *oauth2.RetrieveError on refresh failure (invalid_grant => revoked/expired)
			if re, ok := unwrapRetrieve(err); ok && (re.ErrorCode == "invalid_grant" || re.Response.StatusCode == 400 || re.Response.StatusCode == 401) {
				return ErrAuth
			}
			lastErr = &ProviderError{Msg: err.Error()}
			time.Sleep(time.Duration(attempt+1) * 300 * time.Millisecond)
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 20<<20))
		resp.Body.Close()
		switch {
		case resp.StatusCode == 200:
			return json.Unmarshal(body, out)
		case resp.StatusCode == 401:
			return ErrAuth
		case resp.StatusCode == 404:
			return ErrNotFound
		case resp.StatusCode == 429 || (resp.StatusCode == 403 && strings.Contains(string(body), "ateLimit")):
			ra := 30 * time.Second
			if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil {
				ra = time.Duration(s) * time.Second
			}
			return &RateLimitError{RetryAfter: ra}
		case resp.StatusCode == 403:
			return ErrAuth // insufficient scope / access revoked
		case resp.StatusCode >= 500:
			lastErr = &ProviderError{Status: resp.StatusCode, Msg: "server error"}
			time.Sleep(time.Duration(attempt+1) * 500 * time.Millisecond)
		default:
			return &ProviderError{Status: resp.StatusCode, Msg: "unexpected status"}
		}
	}
	return lastErr
}

func unwrapRetrieve(err error) (*oauth2.RetrieveError, bool) {
	for err != nil {
		if re, ok := err.(*oauth2.RetrieveError); ok {
			return re, true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return nil, false
		}
		err = u.Unwrap()
	}
	return nil, false
}

func (g *Google) Profile(ctx context.Context) (string, string, error) {
	var p struct {
		Email     string `json:"emailAddress"`
		HistoryID string `json:"historyId"`
	}
	if err := g.get(ctx, "/profile", url.Values{}, &p); err != nil {
		return "", "", err
	}
	return p.Email, p.HistoryID, nil
}

func (g *Google) Search(ctx context.Context, query, pageToken string, pageSize int) (*SearchPage, error) {
	q := url.Values{"q": {query}, "maxResults": {strconv.Itoa(pageSize)}}
	if pageToken != "" {
		q.Set("pageToken", pageToken)
	}
	var r struct {
		Messages []struct{ ID, ThreadID string } `json:"messages"`
		Next     string                          `json:"nextPageToken"`
	}
	if err := g.get(ctx, "/messages", q, &r); err != nil {
		return nil, err
	}
	p := &SearchPage{NextToken: r.Next}
	for _, m := range r.Messages {
		p.Refs = append(p.Refs, MessageRef{ID: m.ID, ThreadID: m.ThreadID})
	}
	return p, nil
}

type gPart struct {
	MimeType string                         `json:"mimeType"`
	Headers  []struct{ Name, Value string } `json:"headers"`
	Body     struct{ Data string }          `json:"body"`
	Parts    []gPart                        `json:"parts"`
}
type gMsg struct {
	ID           string   `json:"id"`
	ThreadID     string   `json:"threadId"`
	InternalDate string   `json:"internalDate"`
	Snippet      string   `json:"snippet"`
	Labels       []string `json:"labelIds"`
	Payload      gPart    `json:"payload"`
}

func (m gMsg) convert() Message {
	out := Message{ID: m.ID, ThreadID: m.ThreadID, Snippet: html.UnescapeString(m.Snippet), Labels: m.Labels}
	if ms, err := strconv.ParseInt(m.InternalDate, 10, 64); err == nil {
		out.InternalDate = time.UnixMilli(ms).UTC()
	}
	for _, h := range m.Payload.Headers {
		switch strings.ToLower(h.Name) {
		case "from":
			out.From = h.Value
		case "to":
			out.To = h.Value
		case "subject":
			out.Subject = h.Value
		}
	}
	plain, htmlT := collect(m.Payload)
	if plain == "" {
		plain = stripHTML(htmlT)
	}
	if len(plain) > maxBody {
		plain = plain[:maxBody]
	}
	out.Body = plain
	return out
}

func collect(p gPart) (plain, htm string) {
	if p.Body.Data != "" {
		if b, err := base64.URLEncoding.DecodeString(p.Body.Data); err == nil {
			switch {
			case strings.HasPrefix(p.MimeType, "text/plain"):
				plain = string(b)
			case strings.HasPrefix(p.MimeType, "text/html"):
				htm = string(b)
			}
		}
	}
	for _, c := range p.Parts {
		a, b := collect(c)
		if plain == "" {
			plain = a
		}
		if htm == "" {
			htm = b
		}
	}
	return
}

var tagRe = regexp.MustCompile(`(?s)<(script|style).*?</(script|style)>|<[^>]+>`)
var wsRe = regexp.MustCompile(`\s+`)

func stripHTML(s string) string {
	return strings.TrimSpace(wsRe.ReplaceAllString(html.UnescapeString(tagRe.ReplaceAllString(s, " ")), " "))
}

func (g *Google) GetMessage(ctx context.Context, id string) (*Message, error) {
	var m gMsg
	if err := g.get(ctx, "/messages/"+url.PathEscape(id), url.Values{"format": {"full"}}, &m); err != nil {
		return nil, err
	}
	c := m.convert()
	return &c, nil
}

func (g *Google) GetThread(ctx context.Context, id string) ([]Message, error) {
	var t struct {
		Messages []gMsg `json:"messages"`
	}
	if err := g.get(ctx, "/threads/"+url.PathEscape(id), url.Values{"format": {"full"}}, &t); err != nil {
		return nil, err
	}
	out := make([]Message, 0, len(t.Messages))
	for _, m := range t.Messages {
		out = append(out, m.convert())
	}
	return out, nil
}

func (g *Google) History(ctx context.Context, start, pageToken string) (*HistoryPage, error) {
	q := url.Values{"startHistoryId": {start}, "historyTypes": {"messageAdded"}}
	if pageToken != "" {
		q.Set("pageToken", pageToken)
	}
	var r struct {
		History []struct {
			MessagesAdded []struct {
				Message struct{ ID, ThreadID string } `json:"message"`
			} `json:"messagesAdded"`
		} `json:"history"`
		HistoryID string `json:"historyId"`
		Next      string `json:"nextPageToken"`
	}
	if err := g.get(ctx, "/history", q, &r); err != nil {
		if err == ErrNotFound {
			return nil, ErrHistoryExpired // Gmail returns 404 for too-old startHistoryId
		}
		return nil, fmt.Errorf("history: %w", err)
	}
	p := &HistoryPage{NewHistoryID: r.HistoryID, NextToken: r.Next}
	for _, h := range r.History {
		for _, a := range h.MessagesAdded {
			p.Added = append(p.Added, MessageRef{ID: a.Message.ID, ThreadID: a.Message.ThreadID})
		}
	}
	return p, nil
}
