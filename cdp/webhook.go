package cdp

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// WebhookSignatureHeader is the header of a webhook that carries Coinbase's
// signature of it.
const WebhookSignatureHeader = "X-Webhook-Signature"

// The headers of a webhook that name its event. The event's type says what
// happened. Its ID is the same on every delivery of one event.
const (
	webhookEventTypeHeader = "X-Event-Type"
	webhookEventIDHeader   = "X-Event-Id"
)

const (
	// maxWebhookAge is how old a webhook's signature may be, as Coinbase's
	// docs have it, so that one that was seen cannot be sent again later.
	// maxWebhookAhead is how far in the future it may be, for a clock that is
	// off.
	maxWebhookAge   = 5 * time.Minute
	maxWebhookAhead = time.Minute

	// maxWebhookSignatureLength is the longest signature looked at. Coinbase's
	// are some 200 characters.
	maxWebhookSignatureLength = 4096
)

// ErrWebhookNotVerified is wrapped, with the reason, by every refusal of a
// webhook that is not one Coinbase just sent: it is forged, was altered, is
// replayed, or is signed with a secret not given. Receiving it again changes
// nothing. Nothing in the error is the webhook's.
var ErrWebhookNotVerified = errors.New("cdp: webhook not verified")

func notVerified(reason string) error { return fmt.Errorf("%w: %s", ErrWebhookNotVerified, reason) }

// WebhookEvent is what the signed headers of a webhook say of it. The body is
// the event's, and the API's whose event it is.
type WebhookEvent struct {
	// ID is the same on every delivery of one event.
	ID   string
	Type string
	// SentAt is when Coinbase signed this delivery, in whole seconds.
	SentAt time.Time
}

// WebhookVerifier checks that webhooks come from Coinbase
// (https://docs.cdp.coinbase.com/webhooks/verify-signatures). It is safe for
// concurrent use.
//
// A webhook is a hint and no more. Coinbase delivers one at least once, and
// in any order, so a caller reads the current state of what it names.
//
// This follows Coinbase's guide, and has not been run against a webhook of
// Coinbase's own: that takes a server it can reach. It comes before any use.
type WebhookVerifier struct {
	secrets [][]byte
	now     func() time.Time
}

// NewWebhookVerifier returns a verifier for webhooks signed with any of
// secrets. Coinbase gives each webhook subscription a secret of its own, once,
// when it is created, so there are several when there are several
// subscriptions, or while one takes the place of another. They are never
// logged. An empty one is refused, since anyone could sign with it.
func NewWebhookVerifier(now func() time.Time, secrets ...string) (*WebhookVerifier, error) {
	if len(secrets) == 0 {
		return nil, fmt.Errorf("%w: no webhook secret", ErrInvalidArgument)
	}
	v := &WebhookVerifier{now: now}
	for _, secret := range secrets {
		if secret == "" {
			return nil, fmt.Errorf("%w: empty webhook secret", ErrInvalidArgument)
		}
		v.secrets = append(v.secrets, []byte(secret))
	}
	return v, nil
}

// Verify checks a webhook's signature and returns the event its headers name.
// body is the body exactly as it was received.
//
// Coinbase signs twice: v0 is of the time and the body alone, and v1 of those
// and of the headers it lists. This checks v1, because the type of the event
// is in a header, and a body that Coinbase did sign would otherwise pass for
// another event's. A webhook whose signature does not list the headers of the
// event is refused.
func (v *WebhookVerifier) Verify(header http.Header, body []byte) (*WebhookEvent, error) {
	signature := header.Get(WebhookSignatureHeader)
	switch {
	case signature == "":
		return nil, notVerified("no signature")
	case len(signature) > maxWebhookSignatureLength:
		return nil, notVerified("signature too long")
	}
	parts := make(map[string]string)
	for _, part := range strings.Split(signature, ",") {
		name, value, ok := strings.Cut(part, "=")
		if _, repeated := parts[name]; !ok || repeated {
			return nil, notVerified("malformed signature")
		}
		parts[name] = value
	}
	signed, err := hex.DecodeString(parts["v1"])
	if err != nil || len(signed) != sha256.Size {
		return nil, notVerified("malformed signature")
	}

	names := strings.Split(parts["h"], " ")
	values := make([]string, len(names))
	for i, name := range names {
		values[i] = header.Get(name)
	}
	prefix := parts["t"] + "." + parts["h"] + "." + strings.Join(values, ".") + "."
	if !slices.ContainsFunc(v.secrets, func(secret []byte) bool {
		mac := hmac.New(sha256.New, secret)
		mac.Write([]byte(prefix))
		mac.Write(body)
		return hmac.Equal(mac.Sum(nil), signed)
	}) {
		return nil, notVerified("wrong signature")
	}

	seconds, err := strconv.ParseInt(parts["t"], 10, 64)
	if err != nil {
		return nil, notVerified("malformed time")
	}
	event := &WebhookEvent{
		ID:     header.Get(webhookEventIDHeader),
		Type:   header.Get(webhookEventTypeHeader),
		SentAt: time.Unix(seconds, 0).UTC(),
	}
	switch age := v.now().Sub(event.SentAt); {
	case age > maxWebhookAge:
		return nil, notVerified("too old")
	case age < -maxWebhookAhead:
		return nil, notVerified("in the future")
	}
	for _, required := range []string{webhookEventIDHeader, webhookEventTypeHeader} {
		isRequired := func(name string) bool { return strings.EqualFold(name, required) }
		if !slices.ContainsFunc(names, isRequired) || header.Get(required) == "" {
			return nil, notVerified("event not signed")
		}
	}
	return event, nil
}
