// Package crypto provides AES-256-GCM encryption for OAuth tokens at rest.
package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
)

// Box seals with the current key and opens with the current key, falling back to an optional previous key
// (decrypt-only) so the encryption key can be rotated: rows record the key_version they were sealed with, and
// Rewrap re-seals them under the current key.
type Box struct {
	aead    cipher.AEAD
	version int
	prev    cipher.AEAD
	prevVer int
}

// New builds a Box from a base64-encoded 32-byte key.
func New(b64key string) (*Box, error) {
	key, err := base64.StdEncoding.DecodeString(b64key)
	if err != nil || len(key) != 32 {
		return nil, errors.New("TOKEN_ENC_KEY must be base64 of exactly 32 bytes")
	}
	blk, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	g, err := cipher.NewGCM(blk)
	if err != nil {
		return nil, err
	}
	return &Box{aead: g}, nil
}

func newAEAD(b64key string) (cipher.AEAD, error) {
	key, err := base64.StdEncoding.DecodeString(b64key)
	if err != nil || len(key) != 32 {
		return nil, errors.New("token encryption key must be base64 of exactly 32 bytes")
	}
	blk, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(blk)
}

// NewVersioned builds a Box with the current key (version curVersion, >= 1) and an optional previous key
// (decrypt-only, version prevVersion; "" = none).
func NewVersioned(current string, curVersion int, previous string, prevVersion int) (*Box, error) {
	if curVersion < 1 {
		return nil, errors.New("TOKEN_ENC_KEY_VERSION must be >= 1")
	}
	cur, err := newAEAD(current)
	if err != nil {
		return nil, errors.New("TOKEN_ENC_KEY must be base64 of exactly 32 bytes")
	}
	b := &Box{aead: cur, version: curVersion}
	if previous != "" {
		if prevVersion == curVersion {
			return nil, errors.New("TOKEN_ENC_KEY_PREVIOUS needs a different key version than TOKEN_ENC_KEY")
		}
		p, err := newAEAD(previous)
		if err != nil {
			return nil, errors.New("TOKEN_ENC_KEY_PREVIOUS must be base64 of exactly 32 bytes")
		}
		b.prev, b.prevVer = p, prevVersion
	}
	return b, nil
}

// Version is the key version Seal uses (persist it next to the ciphertext).
func (b *Box) Version() int {
	if b.version == 0 {
		return 1
	}
	return b.version
}

// OpenV opens ciphertext sealed under key version ver (trying the other key if the recorded version is stale).
func (b *Box) OpenV(sealed []byte, ver int) ([]byte, error) {
	order := []cipher.AEAD{b.aead, b.prev}
	if b.prev != nil && ver == b.prevVer {
		order = []cipher.AEAD{b.prev, b.aead}
	}
	var err error = errors.New("no key")
	for _, a := range order {
		if a == nil {
			continue
		}
		var out []byte
		if out, err = open(a, sealed); err == nil {
			return out, nil
		}
	}
	return nil, err
}

func (b *Box) Seal(plain []byte) ([]byte, error) {
	n := make([]byte, b.aead.NonceSize())
	if _, err := rand.Read(n); err != nil {
		return nil, err
	}
	return b.aead.Seal(n, n, plain, nil), nil
}

func open(a cipher.AEAD, sealed []byte) ([]byte, error) {
	ns := a.NonceSize()
	if len(sealed) < ns {
		return nil, errors.New("ciphertext too short")
	}
	return a.Open(nil, sealed[:ns], sealed[ns:], nil)
}

// Open opens ciphertext with the current key, then the previous key.
func (b *Box) Open(sealed []byte) ([]byte, error) { return b.OpenV(sealed, b.Version()) }
