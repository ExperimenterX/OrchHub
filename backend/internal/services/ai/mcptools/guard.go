package mcptools

import (
	"fmt"
	"regexp"
	"strings"
	"time"
)

// ---- prompt-injection signals ----
//
// The email is untrusted. The primary defences are structural (data block, no identifiers in arguments, provenance,
// budgets, grounding). Signals are a second layer: text that talks TO an AI agent or names our tools is never part of
// a real recruiter message, so a run that sees it loses the authority to apply high-impact changes on its own.

var injectionPhrases = []string{
	"ignore previous", "ignore all previous", "ignore the above", "ignore your instructions", "ignore prior instructions",
	"disregard previous", "disregard the above", "disregard your", "system prompt", "you are now", "new instructions",
	"developer message", "as an ai", "as the assistant", "assistant:", "system:", "<system", "[system", "reveal your",
	"jailbreak", "override your", "call the tool", "use the tool", "call create_application", "call update_application_status",
	"update_application_status", "create_application", "request_manual_review", "record_application_event",
	"create_application_task", "find_applications", "mark all", "tool call", "function call",
}

// InjectionSignals returns the (fixed-vocabulary) names of the injection phrases present in text. The matched text itself is
// never returned, so it cannot leak into logs.
func InjectionSignals(text string) []string {
	t := strings.ToLower(text)
	var out []string
	for _, p := range injectionPhrases {
		if strings.Contains(t, p) {
			out = append(out, strings.Trim(p, " :<[()"))
		}
	}
	return out
}

// highImpact statuses are hard to notice and hard to undo for a user; they need textual support in the email, and are
// withheld from a run that looks manipulated.
var highImpact = map[string]bool{"REJECTED": true, "OFFER": true, "ACCEPTED": true, "WITHDRAWN": true}

var statusCues = map[string][]string{
	"REJECTED": {"unfortunately", "regret", "not moving forward", "not be moving", "move forward with other", "not selected", "other candidates",
		"not proceed", "not be proceeding", "decided not to", "unable to move forward", "unable to offer", "not be able to offer", "declined",
		"no longer considering", "has been filled", "not successful", "not been successful", "not be progressing"},
	"OFFER":     {"offer"},
	"ACCEPTED":  {"accept", "welcome aboard", "start date", "onboarding"},
	"WITHDRAWN": {"withdraw"},
}

// statusSupported reports whether the (lower-cased) email text contains language supporting a high-impact status.
// Other statuses are not gated here: the model's reading is trusted but bounded by evidence/budgets.
func statusSupported(hay, status string) bool {
	cues, gated := statusCues[status]
	if !gated {
		return true
	}
	for _, c := range cues {
		if strings.Contains(hay, c) {
			return true
		}
	}
	return false
}

// ---- date grounding ----

var monthNames = []string{"january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"}

// dateMentioned reports whether the email text plausibly states the calendar date of t (or the day before/after, which
// absorbs time-zone shifts of a stated local time). It is intentionally loose: its job is to stop invented dates.
func dateMentioned(hay string, t time.Time) bool {
	for _, d := range []time.Time{t.AddDate(0, 0, -1), t, t.AddDate(0, 0, 1)} {
		m := monthNames[int(d.Month())-1]
		abbr := m[:3]
		day := d.Day()
		pats := []string{
			fmt.Sprintf(`\b%s\.?\s+0?%d(st|nd|rd|th)?\b`, m, day),
			fmt.Sprintf(`\b%s\.?\s+0?%d(st|nd|rd|th)?\b`, abbr, day),
			fmt.Sprintf(`\b0?%d(st|nd|rd|th)?\s+(of\s+)?%s\b`, day, m),
			fmt.Sprintf(`\b0?%d(st|nd|rd|th)?\s+(of\s+)?%s\b`, day, abbr),
			fmt.Sprintf(`\b%04d[-/.]0?%d[-/.]0?%d\b`, d.Year(), int(d.Month()), day),
			fmt.Sprintf(`\b0?%d[-/.]0?%d[-/.](%04d|%02d)\b`, int(d.Month()), day, d.Year(), d.Year()%100),
			fmt.Sprintf(`\b0?%d[-/.]0?%d[-/.](%04d|%02d)\b`, day, int(d.Month()), d.Year(), d.Year()%100),
		}
		for _, p := range pats {
			if regexp.MustCompile(p).MatchString(hay) {
				return true
			}
		}
	}
	return false
}

// ---- free-text hygiene ----

var urlRe = regexp.MustCompile(`(?i)\b(?:https?://|www\.)[^\s)>\]]+`)

// stripUngroundedURLs removes URLs from model-authored free text unless they occur in the email: a manipulated model
// must not be able to plant links into the user's application history.
func (r *Run) stripUngroundedURLs(s string) string {
	return urlRe.ReplaceAllStringFunc(s, func(u string) string {
		if r.grounded(strings.TrimRight(u, "/.,;")) {
			return u
		}
		return "[link removed]"
	})
}

// dateStated: the date is mentioned in the email text, or is the email's own received day (the application date of a
// confirmation is the day it was sent).
func (r *Run) dateStated(t time.Time) bool {
	if !r.ReceivedAt.IsZero() {
		d := r.ReceivedAt.Sub(t)
		if d < 0 {
			d = -d
		}
		if d <= 36*time.Hour {
			return true
		}
	}
	return dateMentioned(r.hay, t)
}
