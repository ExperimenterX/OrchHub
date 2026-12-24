package gmail

import (
	"go/scanner"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The mailbox is read-only: the Gmail REST client may only issue GET requests, may only call read endpoints, and the
// OAuth configuration may only request gmail.readonly (plus the identity scopes used to learn the address).
func TestGmailAccessIsStrictlyReadOnly(t *testing.T) {
	oc := OAuthConfig("id", "secret", "http://x/cb", "", "")
	want := map[string]bool{"openid": true, "email": true, "https://www.googleapis.com/auth/gmail.readonly": true}
	if len(oc.Scopes) != len(want) {
		t.Fatalf("scopes = %v", oc.Scopes)
	}
	for _, sc := range oc.Scopes {
		if !want[sc] {
			t.Fatalf("unexpected scope %q", sc)
		}
	}

	files, _ := filepath.Glob("*.go")
	badMethods := regexp.MustCompile(`http\.Method(Post|Put|Patch|Delete)|"(POST|PUT|PATCH|DELETE)"`)
	// Gmail endpoints that change a mailbox (modify labels / mark read, trash, send, delete, import, insert, watch...).
	badPaths := regexp.MustCompile(`/(modify|batchModify|batchDelete|trash|untrash|send|import|insert|watch|stop)\b|gmail\.(modify|compose|send|insert|labels|settings)|mail\.google\.com`)
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, _ := os.ReadFile(f)
		src := codeOnly(b) // comments may legitimately say "never gmail.modify"
		if m := badMethods.FindString(src); m != "" {
			t.Errorf("%s uses a mutating HTTP method (%s)", f, m)
		}
		if m := badPaths.FindString(src); m != "" {
			t.Errorf("%s references a mailbox-changing endpoint or scope (%s)", f, m)
		}
	}
	// the REST client builds requests only through get()
	b, _ := os.ReadFile("google.go")
	if n := strings.Count(string(b), "http.NewRequest"); n != 1 || !strings.Contains(string(b), "http.MethodGet") {
		t.Fatalf("google.go must build exactly one request, a GET (found %d)", n)
	}
	// every MCP tool of the Gmail server is a read ("gmail_get_*", "gmail_search_*", "gmail_list_*")
	m, _ := os.ReadFile("mcp.go")
	for _, name := range regexp.MustCompile(`tool\("(gmail_[a-z_]+)"`).FindAllStringSubmatch(string(m), -1) {
		if !regexp.MustCompile(`^gmail_(get|search|list)_`).MatchString(name[1]) {
			t.Errorf("non-read Gmail tool %s", name[1])
		}
	}
}

// codeOnly returns the identifiers and literals of Go source with comments removed.
func codeOnly(src []byte) string {
	var sc scanner.Scanner
	fset := token.NewFileSet()
	sc.Init(fset.AddFile("", fset.Base(), len(src)), src, nil, 0) // mode 0: comments are skipped
	var sb strings.Builder
	for {
		_, tok, lit := sc.Scan()
		if tok == token.EOF {
			break
		}
		if lit != "" {
			sb.WriteString(lit)
		} else {
			sb.WriteString(tok.String())
		}
	}
	return sb.String()
}
