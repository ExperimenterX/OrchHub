package crypto

import (
	"bytes"
	"encoding/base64"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	b, err := New(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	enc, _ := b.Seal([]byte("refresh-token"))
	if bytes.Contains(enc, []byte("refresh-token")) {
		t.Fatal("not encrypted")
	}
	dec, err := b.Open(enc)
	if err != nil || string(dec) != "refresh-token" {
		t.Fatal(err)
	}
	enc[len(enc)-1] ^= 1
	if _, err := b.Open(enc); err == nil {
		t.Fatal("tampering must be detected")
	}
	if _, err := New("short"); err == nil {
		t.Fatal("bad key must fail")
	}
}

func TestKeyRotationWithPreviousKey(t *testing.T) {
	k1 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{1}, 32))
	k2 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{2}, 32))
	old, err := NewVersioned(k1, 1, "", 0)
	if err != nil || old.Version() != 1 {
		t.Fatal(err)
	}
	sealed, _ := old.Seal([]byte("rt"))

	rotated, err := NewVersioned(k2, 2, k1, 1)
	if err != nil || rotated.Version() != 2 {
		t.Fatal(err)
	}
	if got, err := rotated.OpenV(sealed, 1); err != nil || string(got) != "rt" {
		t.Fatalf("old data must open with the previous key: %v", err)
	}
	if got, err := rotated.Open(sealed); err != nil || string(got) != "rt" { // stale version label still works
		t.Fatalf("fallback: %v", err)
	}
	// previous key is decrypt-only: new data is sealed with the current key and the old box cannot open it
	fresh, _ := rotated.Seal([]byte("new"))
	if _, err := old.Open(fresh); err == nil {
		t.Fatal("new data must not open with the old key")
	}
	// without the previous key old data is unreadable (fails closed)
	only2, _ := NewVersioned(k2, 2, "", 0)
	if _, err := only2.OpenV(sealed, 1); err == nil {
		t.Fatal("must fail closed without the previous key")
	}
	if _, err := NewVersioned(k2, 2, k1, 2); err == nil {
		t.Fatal("previous and current must differ in version")
	}
	if _, err := NewVersioned(k2, 2, "short", 1); err == nil {
		t.Fatal("bad previous key must fail")
	}
}
