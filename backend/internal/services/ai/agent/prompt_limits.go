package agent

import (
	"regexp"
	"strings"
	"unicode"

	"orchhub/internal/services/ai/extract"
)

const truncMarker = "\n[... truncated by the system ...]"

var delimRe = regexp.MustCompile(`(?i)<\s*/?\s*email[\s_-]*data`)

// sanitizeEmailText makes an untrusted string safe to embed in the data block: control, zero-width and bidi-override
// characters are removed (they are used to hide instructions), and look-alikes of the block delimiter are neutralised.
func sanitizeEmailText(s string) string {
	s = strings.Map(func(r rune) rune {
		switch {
		case r == '\n' || r == '\t':
			return r
		case unicode.IsControl(r), unicode.Is(unicode.Cf, r):
			return -1
		}
		return r
	}, s)
	return delimRe.ReplaceAllStringFunc(s, func(m string) string { return strings.Replace(m, "<", "< ", 1) })
}

func clip(s string, max int, marker bool) string {
	rs := []rune(s)
	if max <= 0 || len(rs) <= max {
		return s
	}
	out := string(rs[:max])
	if marker {
		out += truncMarker
	}
	return out
}

// LimitMessage applies the input limits to the parts of an email that are sent to a model.
func LimitMessage(m extract.Message, l InputLimits) extract.Message {
	if l.MaxBodyChars == 0 {
		l.MaxBodyChars = 12000
	}
	if l.MaxSubjectChars == 0 {
		l.MaxSubjectChars = 300
	}
	if l.MaxFromChars == 0 {
		l.MaxFromChars = 300
	}
	m.Body = clip(sanitizeEmailText(m.Body), l.MaxBodyChars, true)
	m.Subject = clip(sanitizeEmailText(m.Subject), l.MaxSubjectChars, false)
	m.From = clip(sanitizeEmailText(m.From), l.MaxFromChars, false)
	return m
}

// BuildUserPromptLimited is BuildUserPrompt over the size-limited, sanitised message.
func BuildUserPromptLimited(m extract.Message, l InputLimits) string {
	return BuildUserPrompt(LimitMessage(m, l))
}
