package memory

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"fmt"

	"github.com/code-payments/flipcash2-server/bank/plaid"
)

type tokenCipher struct {
	aead cipher.AEAD
}

// NewTokenCipher returns a plaid.TokenCipher for tests. Its key is drawn at
// random and held in memory only, so nothing it encrypts outlives it. It binds
// the owner into the encryption as AWS KMS does, so a test that mixes up two
// owners fails here too.
func NewTokenCipher() plaid.TokenCipher {
	key := make([]byte, 32)
	_, _ = rand.Read(key) // never fails
	block, err := aes.NewCipher(key)
	if err != nil {
		panic(err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		panic(err)
	}
	return &tokenCipher{aead: aead}
}

func (c *tokenCipher) Encrypt(_ context.Context, owner plaid.TokenOwner, accessToken string) (plaid.EncryptedToken, error) {
	bound, err := ownerData(owner)
	if err != nil {
		return nil, err
	}
	if accessToken == "" {
		return nil, fmt.Errorf("%w: no access token", plaid.ErrInvalidRecord)
	}
	return c.aead.Seal(nil, nil, []byte(accessToken), bound), nil
}

func (c *tokenCipher) Decrypt(_ context.Context, owner plaid.TokenOwner, token plaid.EncryptedToken) (string, error) {
	bound, err := ownerData(owner)
	if err != nil {
		return "", err
	}
	out, err := c.aead.Open(nil, nil, token, bound)
	if err != nil {
		return "", fmt.Errorf("%w: %w", plaid.ErrTokenUnreadable, err)
	}
	return string(out), nil
}

// ownerData is the owner's context as bytes; encoding/json writes a map's keys
// in order, so it is the same every time.
func ownerData(owner plaid.TokenOwner) ([]byte, error) {
	values, err := owner.Context()
	if err != nil {
		return nil, err
	}
	return json.Marshal(values)
}
