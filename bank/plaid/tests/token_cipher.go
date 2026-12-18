package tests

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/model"
)

// RunTokenCipherTests is the shared suite every plaid.TokenCipher passes.
func RunTokenCipherTests(t *testing.T, c plaid.TokenCipher) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, c plaid.TokenCipher)
	}{
		{"RoundTrip", testTokenCipher_RoundTrip},
		{"WrongOwner", testTokenCipher_WrongOwner},
		{"Corrupt", testTokenCipher_Corrupt},
		{"RefusesBadInput", testTokenCipher_RefusesBadInput},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, c) })
	}
}

const testAccessToken = "access-sandbox-8ab976e6-64bc-4b38-98f7-731e7a349970"

func newOwner() plaid.TokenOwner {
	return plaid.TokenOwner{UserID: model.MustGenerateUserID(), ItemID: "M5eVJqLnv3tbzdngLDp9FL5OlDNxlNhlE55op"}
}

func testTokenCipher_RoundTrip(t *testing.T, c plaid.TokenCipher) {
	ctx := context.Background()
	owner := newOwner()

	first, err := c.Encrypt(ctx, owner, testAccessToken)
	require.NoError(t, err)
	assert.NotContains(t, string(first), testAccessToken)
	second, err := c.Encrypt(ctx, owner, testAccessToken)
	require.NoError(t, err)
	assert.NotEqual(t, first, second, "the same token encrypts differently each time")

	for _, token := range []plaid.EncryptedToken{first, second} {
		got, err := c.Decrypt(ctx, owner, token)
		require.NoError(t, err)
		assert.Equal(t, testAccessToken, got)
	}
}

func testTokenCipher_WrongOwner(t *testing.T, c plaid.TokenCipher) {
	ctx := context.Background()
	owner := newOwner()
	token, err := c.Encrypt(ctx, owner, testAccessToken)
	require.NoError(t, err)

	for name, other := range map[string]plaid.TokenOwner{
		"another user":       {UserID: model.MustGenerateUserID(), ItemID: owner.ItemID},
		"another connection": {UserID: owner.UserID, ItemID: owner.ItemID + "x"},
	} {
		got, err := c.Decrypt(ctx, other, token)
		assert.ErrorIs(t, err, plaid.ErrTokenUnreadable, name)
		assert.Empty(t, got, name)
	}
}

func testTokenCipher_Corrupt(t *testing.T, c plaid.TokenCipher) {
	ctx := context.Background()
	owner := newOwner()
	token, err := c.Encrypt(ctx, owner, testAccessToken)
	require.NoError(t, err)

	flipped := append(plaid.EncryptedToken(nil), token...)
	flipped[len(flipped)-1] ^= 1
	for name, bad := range map[string]plaid.EncryptedToken{
		"changed":       flipped,
		"cut short":     token[:len(token)-1],
		"not encrypted": plaid.EncryptedToken(testAccessToken),
		"empty":         {},
		"nil":           nil,
	} {
		_, err := c.Decrypt(ctx, owner, bad)
		require.ErrorIs(t, err, plaid.ErrTokenUnreadable, name)
		assert.NotContains(t, err.Error(), testAccessToken, name)
	}
}

func testTokenCipher_RefusesBadInput(t *testing.T, c plaid.TokenCipher) {
	ctx := context.Background()
	owner := newOwner()
	token, err := c.Encrypt(ctx, owner, testAccessToken)
	require.NoError(t, err)

	_, err = c.Encrypt(ctx, owner, "")
	assert.ErrorIs(t, err, plaid.ErrInvalidRecord)
	for _, bad := range []plaid.TokenOwner{{}, {UserID: owner.UserID}, {ItemID: owner.ItemID}} {
		_, err = c.Encrypt(ctx, bad, testAccessToken)
		assert.ErrorIs(t, err, plaid.ErrInvalidRecord)
		_, err = c.Decrypt(ctx, bad, token)
		assert.ErrorIs(t, err, plaid.ErrInvalidRecord)
	}
}
