package gmail

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Fake is an in-memory mailbox with Gmail-like pagination and history semantics.
// Used for automated tests and for running OrchHub without Google credentials.
type Fake struct {
	mu          sync.Mutex
	Email       string
	msgs        []Message // ordered by insertion; index+1 == history id at insertion
	historyBase int       // history ids <= historyBase are "expired"
	FailAuth    bool
	RateLimitN  int // next N calls return a RateLimitError
	CallCount   int
}

func NewFake(email string) *Fake { return &Fake{Email: email} }

func (f *Fake) Add(m Message) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgs = append(f.msgs, m)
}

// ExpireHistory simulates Gmail dropping old history records.
func (f *Fake) ExpireHistory() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.historyBase = len(f.msgs)
}

func (f *Fake) pre() error {
	f.CallCount++
	if f.FailAuth {
		return ErrAuth
	}
	if f.RateLimitN > 0 {
		f.RateLimitN--
		return &RateLimitError{RetryAfter: time.Millisecond}
	}
	return nil
}

func (f *Fake) Profile(ctx context.Context) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.pre(); err != nil {
		return "", "", err
	}
	return f.Email, strconv.Itoa(len(f.msgs)), nil
}

func (f *Fake) Search(ctx context.Context, query, pageToken string, pageSize int) (*SearchPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.pre(); err != nil {
		return nil, err
	}
	// honour "after:<unix>" like Gmail does; the keyword part is ignored by the fake
	var after time.Time
	for _, tok := range strings.Fields(query) {
		if strings.HasPrefix(tok, "after:") {
			if n, err := strconv.ParseInt(strings.TrimPrefix(tok, "after:"), 10, 64); err == nil {
				after = time.Unix(n, 0)
			}
		}
	}
	idx := []int{}
	for i, m := range f.msgs {
		if m.InternalDate.After(after) {
			idx = append(idx, i)
		}
	}
	// newest first, like Gmail
	sort.SliceStable(idx, func(a, b int) bool { return f.msgs[idx[a]].InternalDate.After(f.msgs[idx[b]].InternalDate) })
	start := 0
	if pageToken != "" {
		start, _ = strconv.Atoi(pageToken)
	}
	end := start + pageSize
	p := &SearchPage{}
	if end < len(idx) {
		p.NextToken = strconv.Itoa(end)
	} else {
		end = len(idx)
	}
	for _, i := range idx[min(start, len(idx)):end] {
		p.Refs = append(p.Refs, MessageRef{ID: f.msgs[i].ID, ThreadID: f.msgs[i].ThreadID})
	}
	return p, nil
}

func (f *Fake) GetMessage(ctx context.Context, id string) (*Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.pre(); err != nil {
		return nil, err
	}
	for _, m := range f.msgs {
		if m.ID == id {
			c := m
			return &c, nil
		}
	}
	return nil, ErrNotFound
}

func (f *Fake) GetThread(ctx context.Context, id string) ([]Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.pre(); err != nil {
		return nil, err
	}
	var out []Message
	for _, m := range f.msgs {
		if m.ThreadID == id {
			out = append(out, m)
		}
	}
	if len(out) == 0 {
		return nil, ErrNotFound
	}
	return out, nil
}

func (f *Fake) History(ctx context.Context, start, pageToken string) (*HistoryPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.pre(); err != nil {
		return nil, err
	}
	s, err := strconv.Atoi(start)
	if err != nil {
		return nil, fmt.Errorf("bad history id")
	}
	if s < f.historyBase {
		return nil, ErrHistoryExpired
	}
	p := &HistoryPage{NewHistoryID: strconv.Itoa(len(f.msgs))}
	for i := s; i < len(f.msgs); i++ {
		p.Added = append(p.Added, MessageRef{ID: f.msgs[i].ID, ThreadID: f.msgs[i].ThreadID})
	}
	return p, nil
}
