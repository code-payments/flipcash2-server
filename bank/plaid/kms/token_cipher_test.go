package kms

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/bank/plaid/tests"
	"github.com/code-payments/flipcash2-server/model"
)

const testKeyID = "arn:aws:kms:us-east-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab"

// fakeKMS answers Encrypt and Decrypt in KMS's JSON protocol, over AES-GCM
// with the encryption context as additional data, as KMS itself does. It
// refuses what KMS refuses: another context, another key, a changed
// ciphertext.
type fakeKMS struct {
	aead cipher.AEAD

	mu       sync.Mutex
	requests []request
	failWith string
}

type request struct {
	Target            string            `json:"-"`
	KeyId             string            `json:"KeyId"`
	Plaintext         []byte            `json:"Plaintext"`
	CiphertextBlob    []byte            `json:"CiphertextBlob"`
	EncryptionContext map[string]string `json:"EncryptionContext"`
}

func newFakeKMS(t *testing.T) (*fakeKMS, *kms.Client) {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	aead, err := cipher.NewGCMWithRandomNonce(block)
	require.NoError(t, err)

	f := &fakeKMS{aead: aead}
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)
	return f, kms.New(kms.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String(server.URL),
		Credentials:      credentials.NewStaticCredentialsProvider("test", "test", ""),
		RetryMaxAttempts: 1,
	})
}

func (f *fakeKMS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	req := request{Target: r.Header.Get("X-Amz-Target")}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		fail(w, "ValidationException")
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, req)
	if f.failWith != "" {
		fail(w, f.failWith)
		return
	}

	bound, _ := json.Marshal(req.EncryptionContext)
	// The key is part of a KMS ciphertext, which is how it can tell that
	// another one is asked for.
	switch req.Target {
	case "TrentService.Encrypt":
		blob, _ := json.Marshal(map[string][]byte{req.KeyId: f.aead.Seal(nil, nil, req.Plaintext, bound)})
		respond(w, map[string]any{"CiphertextBlob": blob, "KeyId": req.KeyId})
	case "TrentService.Decrypt":
		var blob map[string][]byte
		if err := json.Unmarshal(req.CiphertextBlob, &blob); err != nil {
			fail(w, "InvalidCiphertextException")
			return
		}
		sealed, ok := blob[req.KeyId]
		if !ok {
			fail(w, "IncorrectKeyException")
			return
		}
		plaintext, err := f.aead.Open(nil, nil, sealed, bound)
		if err != nil {
			fail(w, "InvalidCiphertextException")
			return
		}
		respond(w, map[string]any{"Plaintext": plaintext, "KeyId": req.KeyId})
	default:
		fail(w, "UnsupportedOperationException")
	}
}

func respond(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	_ = json.NewEncoder(w).Encode(body)
}

func fail(w http.ResponseWriter, code string) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	w.WriteHeader(http.StatusBadRequest)
	_ = json.NewEncoder(w).Encode(map[string]string{"__type": code})
}

func TestBankPlaid_KMSTokenCipher(t *testing.T) {
	_, client := newFakeKMS(t)
	tests.RunTokenCipherTests(t, NewTokenCipher(client, testKeyID))
}

// TestTokenCipher_Requests pins what KMS is sent. The encryption context in
// particular can never change: tokens already stored would be unreadable.
func TestTokenCipher_Requests(t *testing.T) {
	fake, client := newFakeKMS(t)
	c := NewTokenCipher(client, testKeyID)
	ctx := context.Background()

	id := uuid.MustParse("0ba20545-0587-44a4-a43e-725937f5f15c")
	owner := bankplaid.TokenOwner{UserID: &commonpb.UserId{Value: id[:]}, ItemID: "item-1"}
	token, err := c.Encrypt(ctx, owner, "access-sandbox-1")
	require.NoError(t, err)
	_, err = c.Decrypt(ctx, owner, token)
	require.NoError(t, err)

	encryptionContext := map[string]string{"user_id": "0ba20545-0587-44a4-a43e-725937f5f15c", "item_id": "item-1"}
	assert.Equal(t, []request{
		{Target: "TrentService.Encrypt", KeyId: testKeyID, Plaintext: []byte("access-sandbox-1"), EncryptionContext: encryptionContext},
		{Target: "TrentService.Decrypt", KeyId: testKeyID, CiphertextBlob: token, EncryptionContext: encryptionContext},
	}, fake.requests)
}

// TestTokenCipher_OtherKey checks that a wrong key, which fails for every
// token, is not taken for a token that is at fault.
func TestTokenCipher_OtherKey(t *testing.T) {
	_, client := newFakeKMS(t)
	ctx := context.Background()
	owner := bankplaid.TokenOwner{UserID: model.MustGenerateUserID(), ItemID: "item-1"}
	token, err := NewTokenCipher(client, testKeyID).Encrypt(ctx, owner, "access-sandbox-1")
	require.NoError(t, err)

	_, err = NewTokenCipher(client, testKeyID+"-other").Decrypt(ctx, owner, token)
	require.Error(t, err)
	assert.NotErrorIs(t, err, bankplaid.ErrTokenUnreadable)
}

// TestTokenCipher_Failures checks that a failure of KMS is not taken for a
// token that can never be read, and that no error shows the token.
func TestTokenCipher_Failures(t *testing.T) {
	fake, client := newFakeKMS(t)
	c := NewTokenCipher(client, testKeyID)
	ctx := context.Background()
	owner := bankplaid.TokenOwner{UserID: model.MustGenerateUserID(), ItemID: "item-1"}
	token, err := c.Encrypt(ctx, owner, "access-sandbox-1")
	require.NoError(t, err)

	for _, code := range []string{"AccessDeniedException", "KMSInternalException", "DisabledException", "ThrottlingException"} {
		fake.failWith = code
		_, err := c.Encrypt(ctx, owner, "access-sandbox-1")
		require.Error(t, err, code)
		assert.NotContains(t, err.Error(), "access-sandbox-1", code)
		_, err = c.Decrypt(ctx, owner, token)
		require.Error(t, err, code)
		assert.NotErrorIs(t, err, bankplaid.ErrTokenUnreadable, code)
	}
}
