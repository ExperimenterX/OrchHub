package extract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"
	"net/url"
	"strings"
	"unicode"
)

// ErrInvalid marks LLM output that failed schema validation.
var ErrInvalid = errors.New("invalid extraction")

// ParseAndValidate decodes raw model output strictly (unknown fields rejected), validates it against
// the schema, and grounds it in the source email. Never returns unvalidated data.
func ParseAndValidate(raw string, src Message) (*Extraction, error) {
	js := firstJSONObject(raw)
	if js == "" {
		return nil, fmt.Errorf("%w: no JSON object in model output", ErrInvalid)
	}
	dec := json.NewDecoder(bytes.NewReader([]byte(js)))
	dec.DisallowUnknownFields()
	var x Extraction
	if err := dec.Decode(&x); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := Validate(&x); err != nil {
		return nil, err
	}
	// The source id is authoritative from our side, never from the model.
	x.SourceMessageID = src.ID
	ground(&x, src)
	return &x, nil
}

func Validate(x *Extraction) error {
	bad := func(f string, a ...any) error { return fmt.Errorf("%w: "+f, append([]any{ErrInvalid}, a...)...) }
	if !EventTypes[x.EventType] {
		return bad("event_type %q not allowed", x.EventType)
	}
	if x.ApplicationStatus != nil && !Statuses[*x.ApplicationStatus] {
		return bad("application_status %q not allowed", *x.ApplicationStatus)
	}
	if x.Confidence < 0 || x.Confidence > 1 || x.Confidence != x.Confidence {
		return bad("confidence out of range")
	}
	if x.InterviewRound != nil && (*x.InterviewRound < 1 || *x.InterviewRound > 20) {
		x.InterviewRound = nil
	}
	if x.InterviewType != nil {
		t := strings.ToLower(strings.TrimSpace(*x.InterviewType))
		if !InterviewTypes[t] {
			x.InterviewType = nil
		} else {
			x.InterviewType = &t
		}
	}
	if !x.IsJobRelated || x.EventType == EvNotJobRelated {
		x.IsJobRelated = false
		x.EventType = EvNotJobRelated
		return nil
	}
	clean := func(p **string, max int) {
		if *p == nil {
			return
		}
		s := sanitize(**p, max)
		if s == "" {
			*p = nil
			return
		}
		*p = &s
	}
	for _, f := range []struct {
		p   **string
		max int
	}{{&x.CompanyName, 200}, {&x.RoleTitle, 200}, {&x.RecruiterName, 120}, {&x.Location, 200},
		{&x.EmploymentType, 60}, {&x.NextAction, 300}, {&x.ExternalRef, 100}} {
		clean(f.p, f.max)
	}
	if x.RecruiterEmail != nil {
		a, err := mail.ParseAddress(strings.TrimSpace(*x.RecruiterEmail))
		if err != nil {
			x.RecruiterEmail = nil
		} else {
			e := strings.ToLower(a.Address)
			x.RecruiterEmail = &e
		}
	}
	if x.JobURL != nil {
		u, err := url.Parse(strings.TrimSpace(*x.JobURL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || len(*x.JobURL) > 2000 {
			x.JobURL = nil // drops javascript:, data:, etc.
		} else {
			s := u.String()
			x.JobURL = &s
		}
	}
	return nil
}

// sanitize strips control chars / markup-ish characters and caps length (display-only text).
func sanitize(s string, max int) string {
	var b strings.Builder
	for _, r := range s {
		if unicode.IsControl(r) && r != ' ' {
			b.WriteRune(' ')
			continue
		}
		if r == '<' || r == '>' {
			continue
		}
		b.WriteRune(r)
	}
	out := strings.Join(strings.Fields(b.String()), " ")
	if len([]rune(out)) > max {
		out = string([]rune(out)[:max])
	}
	return out
}

// ground nulls fields that do not appear in the email (anti-fabrication) and lowers confidence.
func ground(x *Extraction, m Message) {
	hay := strings.ToLower(m.From + " " + m.Subject + " " + m.Body + " " + m.Snippet)
	flag := false
	if x.CompanyName != nil && !containsLoose(hay, *x.CompanyName) {
		x.CompanyName = nil
		flag = true
	}
	if x.RoleTitle != nil && !containsLoose(hay, *x.RoleTitle) {
		x.RoleTitle = nil
		flag = true
	}
	if x.RecruiterEmail != nil && !strings.Contains(hay, *x.RecruiterEmail) {
		x.RecruiterEmail = nil
		flag = true
	}
	if x.JobURL != nil && !strings.Contains(hay, strings.ToLower(strings.TrimRight(*x.JobURL, "/"))) {
		x.JobURL = nil
		flag = true
	}
	if x.RecruiterName != nil && !containsLoose(hay, *x.RecruiterName) {
		x.RecruiterName = nil
		flag = true
	}
	if flag && x.Confidence > 0.6 {
		x.Confidence = 0.6
	}
}

// Grounded reports whether needle appears in the (already lower-cased) email text haystack, tolerating
// punctuation/whitespace differences. Used to reject fabricated values.
func Grounded(hay, needle string) bool { return containsLoose(hay, needle) }

func containsLoose(hay, needle string) bool {
	n := strings.ToLower(strings.Join(strings.Fields(needle), " "))
	h := strings.Join(strings.Fields(hay), " ")
	if strings.Contains(h, n) {
		return true
	}
	// tolerate punctuation differences ("Acme, Inc." vs "Acme Inc")
	strip := func(s string) string {
		return strings.Map(func(r rune) rune {
			if unicode.IsLetter(r) || unicode.IsDigit(r) || r == ' ' {
				return r
			}
			return -1
		}, s)
	}
	return strings.Contains(strip(h), strip(n))
}

// firstJSONObject finds the first balanced {...} (models sometimes wrap output in prose/fences).
func firstJSONObject(s string) string {
	start := strings.IndexByte(s, '{')
	if start < 0 {
		return ""
	}
	depth, inStr, esc := 0, false, false
	for i := start; i < len(s); i++ {
		c := s[i]
		if inStr {
			switch {
			case esc:
				esc = false
			case c == '\\':
				esc = true
			case c == '"':
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return s[start : i+1]
			}
		}
	}
	return ""
}
