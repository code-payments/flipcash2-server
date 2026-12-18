package plaidtest

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/code-payments/flipcash2-server/plaid"
)

// webhookKey is a key the fake signs webhooks with, or did.
type webhookKey struct {
	id        string
	key       *ecdsa.PrivateKey
	createdAt time.Time
	expiredAt *time.Time
}

// RotateWebhookKey has the fake sign webhooks with another key from now on, and
// returns its key ID. The keys before it stay valid until ExpireWebhookKey.
func (s *Server) RotateWebhookKey() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counter++
	k := &webhookKey{
		id:        fmt.Sprintf("00000000-0000-4000-8000-%012d", s.counter),
		key:       must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader)),
		createdAt: s.now(),
	}
	s.webhookKeys = append(s.webhookKeys, k)
	return k.id
}

// ExpireWebhookKey has Plaid say that a key has expired. It goes on signing
// with it, if it is the last, as someone who got hold of it would.
func (s *Server) ExpireWebhookKey(keyID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := s.webhookKey(keyID)
	if k == nil {
		panic(fmt.Sprintf("plaidtest: unknown webhook key %q", keyID))
	}
	now := s.now()
	k.expiredAt = &now
}

func (s *Server) webhookKey(keyID string) *webhookKey {
	for _, k := range s.webhookKeys {
		if k.id == keyID {
			return k
		}
	}
	return nil
}

func (s *Server) webhookVerificationKeyGet(body []byte, requestID string) (any, *errorSpec) {
	var req struct {
		credentialFields
		KeyID string `json:"key_id"`
	}
	if spec := decodeStrict(body, &req); spec != nil {
		return nil, spec
	}
	if req.KeyID == "" {
		return nil, mustErrorSpec("MISSING_FIELDS")
	}
	k := s.webhookKey(req.KeyID)
	if k == nil {
		return nil, mustErrorSpec(plaid.CodeInvalidWebhookVerificationKeyID)
	}
	var expiredAt any
	if k.expiredAt != nil {
		expiredAt = k.expiredAt.Unix()
	}
	point := must(k.key.PublicKey.Bytes())
	return map[string]any{
		"key": map[string]any{
			"alg":        "ES256",
			"created_at": k.createdAt.Unix(),
			"crv":        "P-256",
			"expired_at": expiredAt,
			"kid":        k.id,
			"kty":        "EC",
			"use":        "sig",
			"x":          base64.RawURLEncoding.EncodeToString(point[1:33]),
			"y":          base64.RawURLEncoding.EncodeToString(point[33:]),
		},
		"request_id": requestID,
	}, nil
}

// webhookSigning is how a webhook is signed and sent, for a WebhookFault to
// change.
type webhookSigning struct {
	method  jwt.SigningMethod
	key     any
	header  map[string]any
	claims  jwt.MapClaims
	body    []byte
	token   *string // instead of one signed
	current *webhookKey
}

// WebhookFault makes a webhook one that Plaid would not have sent.
type WebhookFault func(w *webhookSigning)

// SignedAt signs the webhook at t.
func SignedAt(t time.Time) WebhookFault {
	return func(w *webhookSigning) { w.claims["iat"] = t.Unix() }
}

// SignedByAnother signs it with a key that is not Plaid's, under the ID of the
// one that is.
func SignedByAnother(w *webhookSigning) {
	w.key = must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
}

// SignedUnderKeyID signs it under another key ID. One nil leaves it out.
func SignedUnderKeyID(keyID any) WebhookFault {
	return func(w *webhookSigning) {
		w.header["kid"] = keyID
		if keyID == nil {
			delete(w.header, "kid")
		}
	}
}

// SignedWithNone leaves it unsigned, and says so.
func SignedWithNone(w *webhookSigning) {
	w.method, w.key = jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType
}

// SignedWithHS256 signs it with Plaid's public key as if it were a secret, which
// passes where the token is let choose how it is verified.
func SignedWithHS256(w *webhookSigning) {
	w.method, w.key = jwt.SigningMethodHS256, must(w.current.key.PublicKey.Bytes())
}

// SignedWithRS256 signs it with an RSA key.
func SignedWithRS256(w *webhookSigning) {
	w.method, w.key = jwt.SigningMethodRS256, must(rsa.GenerateKey(rand.Reader, 2048))
}

// SignedClaim has the signature say something else; nil leaves the claim out.
func SignedClaim(name string, value any) WebhookFault {
	return func(w *webhookSigning) {
		w.claims[name] = value
		if value == nil {
			delete(w.claims, name)
		}
	}
}

// SignedWithToken sends token as the signature, and no header when it is empty.
func SignedWithToken(token string) WebhookFault {
	return func(w *webhookSigning) { w.token = &token }
}

// Altered changes a byte of the body after it was signed, to one that still
// parses.
func Altered(w *webhookSigning) {
	w.body = bytes.Replace(w.body, []byte(`": "`), []byte(`":  "`), 1)
}

// NewWebhook returns the request of a webhook to url, signed by the fake's
// current key at its time now, and then spoiled by faults. body is what it
// says: ItemWebhook or AuthWebhook, or anything else that marshals.
func (s *Server) NewWebhook(url string, body any, faults ...WebhookFault) *http.Request {
	// Plaid sends the body indented.
	encoded := must(json.MarshalIndent(body, "", "  "))
	hash := sha256.Sum256(encoded)

	s.mu.Lock()
	current := s.webhookKeys[len(s.webhookKeys)-1]
	now := s.now()
	s.mu.Unlock()

	w := &webhookSigning{
		method:  jwt.SigningMethodES256,
		key:     current.key,
		header:  map[string]any{"kid": current.id, "typ": "JWT"},
		claims:  jwt.MapClaims{"iat": now.Unix(), "request_body_sha256": hex.EncodeToString(hash[:])},
		body:    encoded,
		current: current,
	}
	for _, fault := range faults {
		fault(w)
	}
	if w.token == nil {
		token := &jwt.Token{Method: w.method, Header: w.header, Claims: w.claims}
		token.Header["alg"] = w.method.Alg()
		signed := must(token.SignedString(w.key))
		w.token = &signed
	}

	req := must(http.NewRequest(http.MethodPost, url, bytes.NewReader(w.body)))
	req.Header.Set("Content-Type", "application/json")
	if *w.token != "" {
		req.Header.Set(plaid.WebhookVerificationHeader, *w.token)
	}
	return req
}

// ItemWebhook is the body of the webhook code of type ITEM about an Item, with
// what Plaid's docs have it say, but for what depends on the time and the
// accounts: a disconnect_time, a consent_expiration_time or an account_id is
// extra's to give. extra adds fields, or replaces them; one nil leaves the field
// out.
func ItemWebhook(itemID, code string, extra map[string]any) map[string]any {
	body := map[string]any{"user_id": "usr_plaidtest"}
	switch code {
	case plaid.WebhookCodeError:
		body["error"] = webhookError(plaid.CodeItemLoginRequired)
	case plaid.WebhookCodeUserPermissionRevoked:
		body["error"] = webhookError(plaid.CodeUserPermissionRevoked)
	case plaid.WebhookCodePendingDisconnect:
		body["reason"] = plaid.DisconnectReasonMigration
	}
	return webhookBody(plaid.WebhookTypeItem, code, itemID, body, extra)
}

// AuthWebhook is the body of the webhook saying that the numbers of accounts on
// an Item changed.
func AuthWebhook(itemID string, accountIDs ...string) map[string]any {
	updated := make(map[string][]string)
	for _, id := range accountIDs {
		updated[id] = []string{"account_number"}
	}
	return webhookBody(plaid.WebhookTypeAuth, plaid.WebhookCodeDefaultUpdate, itemID, map[string]any{
		"account_ids_with_new_auth":     []string{},
		"account_ids_with_updated_auth": updated,
		"error":                         nil,
	}, nil)
}

func webhookBody(webhookType, code, itemID string, body, extra map[string]any) map[string]any {
	body["webhook_type"], body["webhook_code"] = webhookType, code
	body["item_id"], body["environment"] = itemID, "sandbox"
	for name, value := range extra {
		body[name] = value
		if value == nil {
			delete(body, name)
		}
	}
	return body
}

func webhookError(code string) map[string]any {
	return map[string]any{
		"error_type":      plaid.ErrorTypeItemError,
		"error_code":      code,
		"error_message":   "plaidtest: " + code,
		"display_message": nil,
		"status":          http.StatusBadRequest,
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
