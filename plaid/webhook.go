package plaid

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
	"golang.org/x/time/rate"
)

// WebhookVerificationHeader is the header of a webhook that carries Plaid's
// signature of it, a JWT.
const WebhookVerificationHeader = "Plaid-Verification"

// Types and codes of the webhooks Flipcash does something about. Plaid sends
// others, and adds to them without notice.
const (
	WebhookTypeItem = "ITEM"
	WebhookTypeAuth = "AUTH"

	// The Item is in error, and the user may have to act.
	WebhookCodeError = "ERROR"
	// An Item that needed the user to sign in works again without an update
	// in Flipcash.
	WebhookCodeLoginRepaired = "LOGIN_REPAIRED"
	// The end of the user's consent at the bank has moved.
	WebhookCodeConsentUpdated = "CONSENT_UPDATED"
	// The user withdrew access to the Item, through Plaid or at some banks.
	WebhookCodeUserPermissionRevoked = "USER_PERMISSION_REVOKED"
	// The user withdrew access to one account, Webhook.AccountID, at the bank.
	WebhookCodeUserAccountRevoked = "USER_ACCOUNT_REVOKED"
	// Plaid will disconnect the Item at Webhook.DisconnectTime, for
	// Webhook.Reason. It is sent 7 days ahead.
	WebhookCodePendingDisconnect = "PENDING_DISCONNECT"
	// Of type AUTH: an account or routing number on the Item changed. Other
	// products have webhooks of the same code.
	WebhookCodeDefaultUpdate = "DEFAULT_UPDATE"
)

// Values of Webhook.Reason.
const (
	// DisconnectReasonMigration is a bank changing how it connects to Plaid.
	DisconnectReasonMigration = "INSTITUTION_MIGRATION"
	// DisconnectReasonConsent is the user's consent at the bank ending, which
	// the Item says too (Item.ConsentExpirationTime).
	DisconnectReasonConsent = "INSTITUTION_TOKEN_EXPIRATION"
)

// Webhook is what a webhook says, as far as Flipcash uses it.
type Webhook struct {
	Type string
	Code string
	// ItemID is the Item it is about; empty when it is about none.
	ItemID string
	// AccountID is the account a WebhookCodeUserAccountRevoked is about.
	AccountID string
	// Reason and DisconnectTime are a WebhookCodePendingDisconnect's.
	// DisconnectTime is nil when Plaid gave none that can be read.
	Reason         string
	DisconnectTime *time.Time
}

// ParseWebhook reads the body of a webhook, which the caller has verified. It
// is ErrMalformedResponse for one that is not a webhook. A field of another
// kind than Plaid documents counts as one not sent.
func ParseWebhook(body []byte) (*Webhook, error) {
	var fields struct {
		Type           string `json:"webhook_type"`
		Code           string `json:"webhook_code"`
		ItemID         string `json:"item_id"`
		AccountID      string `json:"account_id"`
		Reason         string `json:"reason"`
		DisconnectTime string `json:"disconnect_time"`
	}
	// The error is not wrapped: it can quote the body.
	var otherKind *json.UnmarshalTypeError
	if err := json.Unmarshal(body, &fields); err != nil && !errors.As(err, &otherKind) {
		return nil, fmt.Errorf("%w: webhook could not be decoded", ErrMalformedResponse)
	}
	if fields.Type == "" || fields.Code == "" {
		return nil, fmt.Errorf("%w: webhook without a type and a code", ErrMalformedResponse)
	}
	webhook := &Webhook{
		Type:      fields.Type,
		Code:      fields.Code,
		ItemID:    fields.ItemID,
		AccountID: fields.AccountID,
		Reason:    fields.Reason,
	}
	if at, err := time.Parse(time.RFC3339, fields.DisconnectTime); err == nil {
		webhook.DisconnectTime = &at
	}
	return webhook, nil
}

// WebhookVerificationKey is a public key Plaid signs webhooks with, as a JWK.
type WebhookVerificationKey struct {
	KeyID     string `json:"kid"`
	KeyType   string `json:"kty"`
	Algorithm string `json:"alg"`
	Use       string `json:"use"`
	Curve     string `json:"crv"`
	X         string `json:"x"`
	Y         string `json:"y"`
	// ExpiredAt is when Plaid stopped signing with the key, in Unix seconds;
	// nil for one in use.
	ExpiredAt *int64 `json:"expired_at"`
}

// PublicKey returns the key itself. It is ErrMalformedResponse for one that is
// not a P-256 signing key, or no point on that curve.
func (k *WebhookVerificationKey) PublicKey() (*ecdsa.PublicKey, error) {
	if k.KeyType != "EC" || k.Curve != "P-256" || k.Algorithm != jwt.SigningMethodES256.Alg() || k.Use != "sig" {
		return nil, fmt.Errorf("%w: webhook verification key is not an ES256 signing key", ErrMalformedResponse)
	}
	point := []byte{4} // an uncompressed point
	for _, coordinate := range []string{k.X, k.Y} {
		b, err := base64.RawURLEncoding.DecodeString(coordinate)
		if err != nil || len(b) != 32 {
			return nil, fmt.Errorf("%w: webhook verification key has a coordinate that is not 32 bytes", ErrMalformedResponse)
		}
		point = append(point, b...)
	}
	key, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), point)
	if err != nil {
		return nil, fmt.Errorf("%w: webhook verification key is not on its curve", ErrMalformedResponse)
	}
	return key, nil
}

type webhookVerificationKeyGetRequest struct {
	credentials
	KeyID string `json:"key_id"`
}

type webhookVerificationKeyGetResponse struct {
	Key       WebhookVerificationKey `json:"key"`
	RequestID string                 `json:"request_id"`
}

// GetWebhookVerificationKey reads one of the keys Plaid signs webhooks with, by
// the key ID its signature names. One Plaid does not have, in the Client's
// environment, is INVALID_WEBHOOK_VERIFICATION_KEY_ID. One it no longer signs
// with is returned, with ExpiredAt set.
func (c *Client) GetWebhookVerificationKey(ctx context.Context, keyID string) (*WebhookVerificationKey, error) {
	return trace(ctx, "GetWebhookVerificationKey", func() (*WebhookVerificationKey, error) {
		if err := requireNonEmpty("key id", keyID); err != nil {
			return nil, err
		}
		var res webhookVerificationKeyGetResponse
		req := webhookVerificationKeyGetRequest{credentials: c.credentials(), KeyID: keyID}
		if err := c.do(ctx, pathWebhookVerificationKeyGet, req, &res); err != nil {
			return nil, err
		}
		if res.Key.KeyID != keyID {
			return nil, fmt.Errorf("%w: %s returned another key (request id %s)", ErrMalformedResponse, pathWebhookVerificationKeyGet, res.RequestID)
		}
		return &res.Key, nil
	})
}

const (
	// maxWebhookAge is how old a webhook's signature may be, as Plaid's docs
	// have it, so one that was seen cannot be sent again later.
	// maxWebhookAhead is how far in the future it may be, for a clock that is
	// off: a webhook refused for its age is lost.
	maxWebhookAge   = 5 * time.Minute
	maxWebhookAhead = time.Minute

	// The longest signature and key ID looked at. Plaid's are some 300
	// characters and a UUID.
	maxWebhookTokenLength = 4096
	maxWebhookKeyIDLength = 64

	// maxWebhookKeys bounds how many keys are held, at far more than Plaid is
	// expected to have in use.
	maxWebhookKeys = 16
	// webhookKeyFreshFor is how long a key held is used before Plaid is asked
	// again whether it has expired, and webhookKeyRetryAfter how long until the
	// next try when Plaid did not answer.
	webhookKeyFreshFor   = time.Hour
	webhookKeyRetryAfter = time.Minute

	// webhookKeyTimeout bounds asking Plaid for a key. It leaves whoever waits
	// time to act on the webhook within the 10 seconds Plaid gives them.
	webhookKeyTimeout = 4 * time.Second

	// Plaid is asked about a key that is not held at most newWebhookKeyBurst
	// times at once, and once every newWebhookKeyEvery after that.
	newWebhookKeyBurst = 10
	newWebhookKeyEvery = 10 * time.Second
)

// ErrWebhookNotVerified is wrapped, with the reason, by every refusal of a
// webhook that is not one Plaid just sent: it is forged, was altered, is
// replayed, or is signed with a key Plaid does not have or no longer uses.
// Receiving it again changes nothing. Nothing in the error is the webhook's.
var ErrWebhookNotVerified = errors.New("plaid: webhook not verified")

func notVerified(reason string) error { return fmt.Errorf("%w: %s", ErrWebhookNotVerified, reason) }

// ErrWebhookKeysLimited is a webhook not decided on because Plaid was not asked
// for its key, since it was asked for too many others lately. It is worth
// receiving again soon.
var ErrWebhookKeysLimited = errors.New("plaid: too many unknown webhook keys asked about lately")

// WebhookVerifier checks that webhooks come from Plaid, with the keys it gets
// from it. It is safe for concurrent use. The keys it holds are its own, so one
// is kept for as long as webhooks are received.
//
// Anyone can send a webhook, naming any key, so a key that is not held is asked
// for only once everything else about the webhook is in order, and only so
// often. Someone who sends enough well-made forgeries can use that up. A key
// that is held goes on working then, and asking again about one held does not
// count; but one that is not, because Plaid has just begun to use it or the
// server has just started, may go unlearned for as long as they send. The
// webhooks signed with it are then ErrWebhookKeysLimited, and lost unless Plaid
// is had to send them again often enough for one to be in time.
type WebhookVerifier struct {
	log    *zap.Logger
	api    API
	now    func() time.Time
	parser *jwt.Parser

	// asking has webhooks that need the same key wait for one answer.
	asking  singleflight.Group
	newKeys *rate.Limiter

	mu   sync.Mutex
	held map[string]webhookKey
}

// webhookKey is a key Plaid gave, to be asked about again at askAgainAt.
type webhookKey struct {
	key        *ecdsa.PublicKey
	askAgainAt time.Time
}

// NewWebhookVerifier returns a verifier that asks api for Plaid's keys, and
// judges the age of a webhook by now.
func NewWebhookVerifier(log *zap.Logger, api API, now func() time.Time) *WebhookVerifier {
	return &WebhookVerifier{
		log:     log,
		api:     api,
		now:     now,
		parser:  jwt.NewParser(jwt.WithValidMethods([]string{jwt.SigningMethodES256.Alg()}), jwt.WithTimeFunc(now)),
		newKeys: rate.NewLimiter(rate.Every(newWebhookKeyEvery), newWebhookKeyBurst),
		held:    make(map[string]webhookKey),
	}
}

// webhookClaims is what a webhook's signature says.
type webhookClaims struct {
	jwt.RegisteredClaims
	// BodySHA256 is the hex SHA-256 of the body, to the byte.
	BodySHA256 string `json:"request_body_sha256"`
}

// Verify checks a webhook by its WebhookVerificationHeader, token, and its body
// exactly as it was received, and returns when Plaid signed it.
//
// ErrWebhookNotVerified says it is not from Plaid. Any other error says that
// could not be decided, since Plaid did not give the key or was not asked for
// it: the same webhook may be verified later. Both are safe to log.
func (v *WebhookVerifier) Verify(ctx context.Context, token string, body []byte) (time.Time, error) {
	switch {
	case token == "":
		return time.Time{}, notVerified("no signature")
	case len(token) > maxWebhookTokenLength:
		return time.Time{}, notVerified("signature too long")
	}

	// The parser asks for the key once it has read the token and found the
	// algorithm to be the one allowed, and before it checks the signature. Its
	// own errors can quote the token, so they are not passed on.
	var (
		claims   webhookClaims
		keyAsked bool
		keyErr   error
	)
	_, err := v.parser.ParseWithClaims(token, &claims, func(t *jwt.Token) (any, error) {
		keyAsked = true
		var key *ecdsa.PublicKey
		if keyErr = v.checkClaims(&claims, body); keyErr == nil {
			key, keyErr = v.keyOf(ctx, t)
		}
		return key, keyErr
	})
	switch {
	case err == nil:
		return claims.IssuedAt.Time, nil
	case keyErr != nil:
		return time.Time{}, keyErr
	case !keyAsked:
		return time.Time{}, notVerified("signature is not an ES256 token")
	}
	return time.Time{}, notVerified("signature does not hold")
}

// checkClaims checks what a signature says against the body and the clock.
func (v *WebhookVerifier) checkClaims(claims *webhookClaims, body []byte) error {
	if claims.IssuedAt == nil {
		return notVerified("signature has no time")
	}
	switch age := v.now().Sub(claims.IssuedAt.Time); {
	case age > maxWebhookAge:
		return notVerified("signature is too old")
	case age < -maxWebhookAhead:
		return notVerified("signature is from the future")
	}
	signed, err := hex.DecodeString(claims.BodySHA256)
	got := sha256.Sum256(body)
	if err != nil || subtle.ConstantTimeCompare(signed, got[:]) != 1 {
		return notVerified("signature is of another body")
	}
	return nil
}

// keyOf returns the key a token says it is signed with.
func (v *WebhookVerifier) keyOf(ctx context.Context, token *jwt.Token) (*ecdsa.PublicKey, error) {
	keyID, _ := token.Header["kid"].(string)
	if !isWebhookKeyID(keyID) {
		return nil, notVerified("signature names no key")
	}
	if key, fresh := v.heldKey(keyID); fresh {
		return key, nil
	}
	key, err, _ := v.asking.Do(keyID, func() (any, error) { return v.askForKey(ctx, keyID) })
	if err != nil {
		return nil, err
	}
	return key.(*ecdsa.PublicKey), nil
}

// isWebhookKeyID reports whether s can be a key ID of Plaid's. Plaid's are
// UUIDs, which its docs do not promise, so any short plain word is taken for
// one.
func isWebhookKeyID(s string) bool {
	if s == "" || len(s) > maxWebhookKeyIDLength {
		return false
	}
	for _, c := range []byte(s) {
		switch {
		case '0' <= c && c <= '9', 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

// heldKey returns the key held, nil for none, and whether it can be used
// without asking Plaid again.
func (v *WebhookVerifier) heldKey(keyID string) (*ecdsa.PublicKey, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	held := v.held[keyID]
	return held.key, held.key != nil && v.now().Before(held.askAgainAt)
}

// askForKey asks Plaid for a key, and holds it. A key already held goes on being
// used while Plaid does not answer.
func (v *WebhookVerifier) askForKey(ctx context.Context, keyID string) (*ecdsa.PublicKey, error) {
	held, fresh := v.heldKey(keyID)
	switch {
	case fresh:
		return held, nil // asked for since the caller looked
	case held == nil && !v.newKeys.AllowN(v.now(), 1):
		return nil, ErrWebhookKeysLimited
	}

	key, err := v.fetchKey(ctx, keyID)
	askAgainAt := v.now().Add(webhookKeyFreshFor)
	if err != nil && !errors.Is(err, ErrWebhookNotVerified) {
		// Plaid is asked only so often, so this cannot fill the log.
		v.log.Warn("Failed to get a webhook verification key from plaid", zap.Error(err))
		if held != nil {
			key, err, askAgainAt = held, nil, v.now().Add(webhookKeyRetryAfter)
		}
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	delete(v.held, keyID)
	if err != nil {
		return nil, err
	}
	if len(v.held) >= maxWebhookKeys {
		var first string
		for id, k := range v.held {
			if first == "" || k.askAgainAt.Before(v.held[first].askAgainAt) {
				first = id
			}
		}
		delete(v.held, first)
	}
	v.held[keyID] = webhookKey{key: key, askAgainAt: askAgainAt}
	return key, nil
}

// fetchKey asks Plaid for a key. It goes on when the caller leaves, since others
// may be waiting for the same answer: otherwise anyone could have webhooks of
// Plaid's fail by sending one that names the same key, and hanging up.
func (v *WebhookVerifier) fetchKey(ctx context.Context, keyID string) (*ecdsa.PublicKey, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), webhookKeyTimeout)
	defer cancel()

	jwk, err := v.api.GetWebhookVerificationKey(ctx, keyID)
	switch {
	case IsCode(err, CodeInvalidWebhookVerificationKeyID):
		return nil, notVerified("plaid has no such key")
	case err != nil:
		return nil, fmt.Errorf("getting webhook verification key: %w", err)
	case jwk.ExpiredAt != nil && !v.now().Before(time.Unix(*jwk.ExpiredAt, 0)):
		return nil, notVerified("signed with a key that has expired")
	}
	return jwk.PublicKey()
}
