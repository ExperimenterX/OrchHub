package extract

import (
	"context"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Heuristic is a deterministic rule-based extractor used when LLM_PROVIDER=fake (local dev, CI).
// It never sends data anywhere. It is intentionally conservative: unknown stays null.
type Heuristic struct{}

func (Heuristic) Model() string { return "heuristic-v1" }
func (Heuristic) Ready() error  { return nil }

var (
	companyRe  = regexp.MustCompile(`\b(?:at|with|At|With)[ ]+([A-Z][\w&.\-]*(?:[ ]+[A-Z][\w&.\-]*){0,3})`)
	roleRe     = regexp.MustCompile(`\b(?:[Ff]or the|[Ff]or|[Aa]bout an?|[Aa]s an?|[Tt]o)\s+((?:[A-Z][\w+/#.\-]*\s+){0,5}?(?:Engineer|Developer|Manager|Designer|Analyst|Scientist|Intern|Architect|Lead))\b`)
	emailRe    = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)
	urlRe      = regexp.MustCompile(`https?://[^\s<>"')]+`)
	isoRe      = regexp.MustCompile(`\b(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}:\d{2})(?::\d{2})?Z?)?`)
	refRe      = regexp.MustCompile(`(?i)(?:ref(?:erence)?(?: number| no\.?)?|req(?:uisition)?(?: id)?|application id|job id|job #)[:#\s]+([A-Z0-9\-]{4,})`)
	roundRe    = regexp.MustCompile(`(?i)\b(?:round[ ]*(?:#|no\.?)?[ ]*(\d{1,2})|(\d{1,2})(?:st|nd|rd|th)[ ]+(?:round|interview)|(first|second|third|fourth|fifth)[ ]+(?:round|interview|stage))\b`)
	deadlineRe = regexp.MustCompile(`(?i)(?:by|before|deadline[: ]+|due[: ]+)\s*(\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2})?)`)
)

func (Heuristic) Extract(ctx context.Context, m Message) (*Extraction, error) {
	text := m.Subject + "\n" + m.Body
	low := strings.ToLower(text)
	has := func(ws ...string) bool {
		for _, w := range ws {
			if strings.Contains(low, w) {
				return true
			}
		}
		return false
	}
	x := &Extraction{SourceMessageID: m.ID, Confidence: 0.8, IsJobRelated: true}
	st := func(s string) { x.ApplicationStatus = &s }
	switch {
	case has("job alert", "jobs you may like", "recommended jobs", "% off", "unsubscribe from these job"):
		x.IsJobRelated, x.EventType = false, EvNotJobRelated
		return x, nil
	case has("unfortunately", "not moving forward", "will not be moving", "decided to move forward with other", "regret to inform"):
		x.EventType = EvRejection
		st("rejected")
		x.UserApplied = true
	case has("pleased to offer", "offer letter", "we are excited to offer", "job offer"):
		x.EventType = EvOffer
		st("offer")
		x.UserApplied = true
	case has("reschedul") && has("interview"):
		x.EventType = EvInterviewRescheduled
		st("interview")
		x.UserApplied = true
	case has("interview confirmed", "confirming your interview", "interview is confirmed"):
		x.EventType = EvInterviewConfirmation
		st("interview")
		x.UserApplied = true
	case has("invite you to interview", "schedule an interview", "interview invitation", "invitation to interview") ||
		(has("interview") && has("invite", "final round", "final interview", "next round", "like to meet")):
		x.EventType = EvInterviewInvitation
		st("interview")
		x.UserApplied = true
	case has("assessment", "coding challenge", "take-home"):
		x.EventType = EvAssessmentInvitation
		st("assessment")
		x.UserApplied = true
	case has("screening call", "phone screen", "intro call"):
		x.EventType = EvScreeningInvitation
		st("screening")
		x.UserApplied = true
	case has("position has been cancelled", "position has been closed", "role has been filled", "position is no longer available"):
		x.EventType = EvPositionCancelled
		st("position_closed")
		x.UserApplied = true
	case has("withdraw"):
		x.EventType = EvWithdrawal
		st("withdrawn")
		x.UserApplied = true
	case has("thank you for applying", "we received your application", "application received", "thanks for applying"):
		x.EventType = EvApplicationConfirmation
		st("applied")
		x.UserApplied = true
	case has("came across your profile", "opportunity for you", "i'm a recruiter", "i am a recruiter", "reaching out about"):
		x.EventType = EvRecruiterOutreach
		st("recruiter_outreach")
	default:
		x.EventType = EvGeneralUpdate
		st("unknown")
		x.Confidence = 0.4
	}
	if mm := companyRe.FindStringSubmatch(text); mm != nil {
		c := companyName(mm[1])
		x.CompanyName = &c
	}
	// Prefer the sender display name as company when it looks like "<Company> Recruiting/Careers/Talent".
	if n := senderCompany(m.From); n != "" {
		x.CompanyName = &n
	}
	if mm := roleRe.FindStringSubmatch(text); mm != nil {
		r := strings.TrimSpace(mm[1])
		x.RoleTitle = &r
	}
	if mm := refRe.FindStringSubmatch(text); mm != nil {
		x.ExternalRef = &mm[1]
	}
	if mm := urlRe.FindString(text); mm != "" {
		x.JobURL = &mm
	}
	if mm := deadlineRe.FindStringSubmatch(text); mm != nil {
		x.Deadline = parseTime(mm[1])
		a := "Respond before the deadline"
		x.NextAction = &a
	}
	if x.EventType == EvInterviewInvitation || x.EventType == EvInterviewConfirmation || x.EventType == EvInterviewRescheduled {
		if has("final round", "final interview", "final-round", "final stage") {
			st("final_interview")
		}
		x.InterviewRound = interviewRound(text)
		x.InterviewType = interviewType(low)
		if mm := isoRe.FindStringSubmatch(text); mm != nil {
			x.EventDate = parseTime(strings.TrimSpace(mm[1] + " " + mm[2]))
		}
	}
	if x.EventType == EvAssessmentInvitation && x.NextAction == nil {
		a := "Complete the assessment"
		x.NextAction = &a
	}
	if x.EventType == EvAssessmentInvitation {
		x.ActionRequired = true
	}
	if x.EventType == EvInterviewInvitation {
		a := "Reply to schedule the interview"
		x.NextAction, x.ActionRequired = &a, true
	}
	if x.Deadline != nil {
		x.ActionRequired = true
	}
	if from := emailRe.FindString(m.From); from != "" && x.EventType == EvRecruiterOutreach {
		x.RecruiterEmail = &from
		if i := strings.Index(m.From, "<"); i > 0 {
			n := strings.TrimSpace(m.From[:i])
			x.RecruiterName = &n
		}
	}
	return x, nil
}

func senderCompany(from string) string {
	i := strings.Index(from, "<")
	if i <= 0 {
		return ""
	}
	name := strings.Trim(strings.TrimSpace(from[:i]), `"`)
	for _, suf := range []string{" Recruiting", " Careers", " Talent Acquisition", " Talent", " Hiring Team", " Jobs", " Recruitment", " Team"} {
		if strings.HasSuffix(name, suf) {
			return strings.TrimSuffix(name, suf)
		}
	}
	return ""
}

func parseTime(s string) *time.Time {
	for _, l := range []string{"2006-01-02 15:04", "2006-01-02T15:04", "2006-01-02"} {
		if t, err := time.ParseInLocation(l, strings.TrimSpace(s), time.UTC); err == nil {
			if l == "2006-01-02" {
				t = t.Add(23*time.Hour + 59*time.Minute)
			}
			return &t
		}
	}
	return nil
}

var ordinals = map[string]int{"first": 1, "second": 2, "third": 3, "fourth": 4, "fifth": 5}

// interviewRound extracts a stated 1-based round number ("round 2", "second round", "3rd interview").
func interviewRound(text string) *int {
	mm := roundRe.FindStringSubmatch(text)
	if mm == nil {
		return nil
	}
	var n int
	switch {
	case mm[1] != "":
		n, _ = strconv.Atoi(mm[1])
	case mm[2] != "":
		n, _ = strconv.Atoi(mm[2])
	default:
		n = ordinals[strings.ToLower(mm[3])]
	}
	if n < 1 || n > 20 {
		return nil
	}
	return &n
}

// interviewType classifies the interview kind from lower-cased text; nil when not stated.
func interviewType(low string) *string {
	pick := func(t string) *string { return &t }
	switch {
	case strings.Contains(low, "technical") || strings.Contains(low, "coding interview") || strings.Contains(low, "system design"):
		return pick("technical")
	case strings.Contains(low, "behavioural") || strings.Contains(low, "behavioral"):
		return pick("behavioural")
	case strings.Contains(low, "on-site") || strings.Contains(low, "onsite"):
		return pick("onsite")
	case strings.Contains(low, "panel"):
		return pick("panel")
	case strings.Contains(low, "phone"):
		return pick("phone")
	case strings.Contains(low, "hr interview") || strings.Contains(low, "human resources"):
		return pick("hr")
	}
	return nil
}

// companyName cuts a captured name at the end of the sentence: "Pied Piper. We ..." -> "Pied Piper",
// "Acme Inc. Our team" -> "Acme Inc". A token ending in . ! or ? ends the name.
func companyName(s string) string {
	var out []string
	for _, tok := range strings.Fields(s) {
		end := strings.HasSuffix(tok, ".") || strings.HasSuffix(tok, "!") || strings.HasSuffix(tok, "?")
		out = append(out, strings.TrimRight(tok, ".!?"))
		if end {
			break
		}
	}
	return strings.TrimSpace(strings.Join(out, " "))
}
