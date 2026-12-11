package plaid

import (
	"context"
	"errors"
	"fmt"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/model"
)

// ErrTokenUnreadable is returned, wrapped, by TokenCipher.Decrypt for a token
// that is not one encrypted for the owner, or is corrupt. Any other error says
// nothing about the token: the cipher could not be reached, or is set up with
// the wrong key or without leave to use it.
//
// Neither is a reason to delete a connection or its link. A mistake in the
// setup fails for every token at once, and a token is the only way to
// disconnect what it reads.
var ErrTokenUnreadable = errors.New("access token cannot be decrypted")

// TokenOwner is what an access token is encrypted for: the connection it
// reads, and that connection's user. It is bound into the encryption, so a
// token copied onto another record is unreadable there, rather than one user
// reading another's bank.
//
// It is the connection and not the link, because a connection has its token
// before it has a link, and a link changes connections (see
// Store.CompleteLink). Neither part of it ever changes for a token.
type TokenOwner struct {
	UserID *commonpb.UserId
	ItemID string
}

// Owner returns the owner the connection's access token is encrypted for.
func (c *Connection) Owner() TokenOwner {
	return TokenOwner{UserID: c.UserID, ItemID: c.ItemID}
}

// Context returns the owner as the key-value pairs bound into the encryption:
// the user's ID as a UUID string, and the Item ID. They are IDs alone, since
// AWS KMS shows them in its logs.
//
// Every stored token was encrypted with them, so neither the names nor the
// forms can change: the tokens already stored would become unreadable.
func (o TokenOwner) Context() (map[string]string, error) {
	if err := validateUserID(o.UserID); err != nil {
		return nil, err
	}
	if o.ItemID == "" {
		return nil, fmt.Errorf("%w: no item id", ErrInvalidRecord)
	}
	return map[string]string{
		"user_id": model.UserIDString(o.UserID),
		"item_id": o.ItemID,
	}, nil
}

// TokenCipher encrypts access tokens for storage. An access token reads a
// user's bank connection for as long as it exists, so it is never stored, or
// logged, any other way.
//
// Decrypt only to call Plaid, and keep the token no longer than that call
// takes: it is not cached.
type TokenCipher interface {
	// Encrypt encrypts an access token for its owner. The same token
	// encrypts differently each time.
	Encrypt(ctx context.Context, owner TokenOwner, accessToken string) (EncryptedToken, error)

	// Decrypt returns the access token that was encrypted for owner, or
	// ErrTokenUnreadable.
	Decrypt(ctx context.Context, owner TokenOwner, token EncryptedToken) (string, error)
}
