// Package application is the Application Service: job-application records, matching/deduplication,
// status lifecycle, activities, tasks, manual corrections, read queries, gRPC API and event handlers.
package application

import (
	"sort"
	"strings"
	"unicode"
)

var companySuffixes = map[string]bool{
	"inc": true, "llc": true, "ltd": true, "corp": true, "corporation": true, "co": true,
	"gmbh": true, "plc": true, "limited": true, "company": true, "the": true, "incorporated": true,
}

// NormCompany lowercases, strips punctuation and legal suffixes: "Acme, Inc." == "acme".
func NormCompany(s string) string {
	toks := tokens(s)
	out := toks[:0]
	for _, t := range toks {
		if !companySuffixes[t] {
			out = append(out, t)
		}
	}
	return strings.Join(out, " ")
}

func tokens(s string) []string {
	f := strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '+' && r != '#' })
	return f
}

var roleStop = map[string]bool{"a": true, "an": true, "the": true, "of": true, "and": true, "for": true, "-": true}

// NormRole canonicalises a role title to a sorted token string.
func NormRole(s string) string {
	toks := tokens(s)
	set := map[string]bool{}
	for _, t := range toks {
		if !roleStop[t] {
			set[t] = true
		}
	}
	out := make([]string, 0, len(set))
	for t := range set {
		out = append(out, t)
	}
	sort.Strings(out)
	return strings.Join(out, " ")
}

// RolesMatch reports whether two normalised roles are the same position (token Jaccard >= 0.75).
func RolesMatch(a, b string) bool {
	if a == b {
		return true
	}
	if a == "" || b == "" {
		return false
	}
	sa, sb := strings.Fields(a), strings.Fields(b)
	set := map[string]bool{}
	for _, t := range sa {
		set[t] = true
	}
	inter := 0
	union := len(set)
	for _, t := range sb {
		if set[t] {
			inter++
		} else {
			union++
		}
	}
	return float64(inter)/float64(union) >= 0.75
}
