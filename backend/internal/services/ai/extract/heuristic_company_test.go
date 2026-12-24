package extract

import "testing"

func TestCompanyNameStopsAtSentenceEnd(t *testing.T) {
	for in, want := range map[string]string{
		"Pied Piper. We received": "Pied Piper",
		"Acme Inc. Our team":      "Acme Inc",
		"Hooli":                   "Hooli",
		"Globex Corporation":      "Globex Corporation",
		"Umbrella! Welcome":       "Umbrella",
		"Initech Systems.":        "Initech Systems",
	} {
		if got := companyName(in); got != want {
			t.Errorf("companyName(%q) = %q, want %q", in, got, want)
		}
	}
}
