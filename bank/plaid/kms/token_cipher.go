// Package kms encrypts bank access tokens with AWS KMS.
package kms

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/aws/aws-sdk-go-v2/service/kms/types"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
)

type tokenCipher struct {
	client *kms.Client
	keyID  string
}

// NewTokenCipher returns a TokenCipher that has KMS encrypt and decrypt each
// token under the key keyID, so the key itself never leaves KMS. The token is
// sent to KMS as it is, with no data key between: it is far below the 4096
// bytes KMS takes, and is encrypted once.
//
// keyID is the ID or ARN of a symmetric encryption key used for nothing else,
// and the process needs kms:Encrypt and kms:Decrypt on it. It is not an alias:
// Decrypt asks for the same key again, and an alias pointed at another key
// would make every stored token unreadable. Rotating the key within KMS is
// safe. Losing it is not: no stored token can be read again, so no bank
// linked before can be read, paid out to, or even disconnected at Plaid.
//
// It is the caller who configures client.
func NewTokenCipher(client *kms.Client, keyID string) bankplaid.TokenCipher {
	return &tokenCipher{client: client, keyID: keyID}
}

func (c *tokenCipher) Encrypt(ctx context.Context, owner bankplaid.TokenOwner, accessToken string) (bankplaid.EncryptedToken, error) {
	encryptionContext, err := owner.Context()
	if err != nil {
		return nil, err
	}
	if accessToken == "" {
		return nil, fmt.Errorf("%w: no access token", bankplaid.ErrInvalidRecord)
	}
	out, err := c.client.Encrypt(ctx, &kms.EncryptInput{
		KeyId:             aws.String(c.keyID),
		Plaintext:         []byte(accessToken),
		EncryptionContext: encryptionContext,
	})
	if err != nil {
		return nil, fmt.Errorf("encrypting access token: %w", err)
	}
	return out.CiphertextBlob, nil
}

func (c *tokenCipher) Decrypt(ctx context.Context, owner bankplaid.TokenOwner, token bankplaid.EncryptedToken) (string, error) {
	encryptionContext, err := owner.Context()
	if err != nil {
		return "", err
	}
	if len(token) == 0 {
		return "", fmt.Errorf("%w: empty", bankplaid.ErrTokenUnreadable)
	}
	out, err := c.client.Decrypt(ctx, &kms.DecryptInput{
		KeyId:             aws.String(c.keyID),
		CiphertextBlob:    token,
		EncryptionContext: encryptionContext,
	})
	if err != nil {
		// IncorrectKeyException is not taken for an unreadable token: it is
		// what every token gets under a wrong keyID.
		var invalid *types.InvalidCiphertextException
		if errors.As(err, &invalid) {
			return "", fmt.Errorf("%w: %w", bankplaid.ErrTokenUnreadable, err)
		}
		return "", fmt.Errorf("decrypting access token: %w", err)
	}
	return string(out.Plaintext), nil
}
