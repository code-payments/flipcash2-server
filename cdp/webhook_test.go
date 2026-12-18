package cdp_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/flipcash2-server/cdp"
)

const (
	webhookSecret  = "b7f3c0de-1111-4222-8333-444455556666"
	webhookEventID = "7a1c4e9b-2f6d-4318-9b7a-3e5c8d1f4a62"
	webhookType    = "payments.transfers.completed"
	webhookBody    = `{"eventID":"7a1c4e9b-2f6d-4318-9b7a-3e5c8d1f4a62","eventType":"payments.transfers.completed","data":{}}`

	// The signature of a webhook with the body and the headers here, sent at
	// 1700000000. It was computed apart from this code, by Coinbase's guide.
	webhookSignature = "t=1700000000,v0=78bc3f867b37464b7246aa510d8ba1bb2416b375317278b7958486691ee932a3,h=content-type x-event-id x-event-type,v1=7ef462230f96a40cee180eec1842bdde2a2a41e85042a41d4fbba0c5a74f66f9"
)

var webhookSentAt = time.Unix(1700000000, 0).UTC()

func webhookHeader(signature string) http.Header {
	header := http.Header{}
	header.Set("Content-Type", "application/json")
	header.Set("X-Event-Id", webhookEventID)
	header.Set("X-Event-Type", webhookType)
	header.Set(cdp.WebhookSignatureHeader, signature)
	return header
}

func webhookVerifier(t *testing.T, now time.Time, secrets ...string) *cdp.WebhookVerifier {
	v, err := cdp.NewWebhookVerifier(func() time.Time { return now }, secrets...)
	require.NoError(t, err)
	return v
}

func TestWebhookVerifier_Genuine(t *testing.T) {
	want := &cdp.WebhookEvent{ID: webhookEventID, Type: webhookType, SentAt: webhookSentAt}
	for name, now := range map[string]time.Time{
		"just sent":          webhookSentAt,
		"as old as may be":   webhookSentAt.Add(5 * time.Minute),
		"as early as may be": webhookSentAt.Add(-time.Minute),
	} {
		t.Run(name, func(t *testing.T) {
			got, err := webhookVerifier(t, now, webhookSecret).Verify(webhookHeader(webhookSignature), []byte(webhookBody))
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}

	// Any of the secrets will do, and a header that is not signed may change.
	header := webhookHeader(webhookSignature)
	header.Set("User-Agent", "anything")
	got, err := webhookVerifier(t, webhookSentAt, "another", webhookSecret).Verify(header, []byte(webhookBody))
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestWebhookVerifier_Refusals(t *testing.T) {
	// sign signs as Coinbase would, for what only someone with the secret
	// could send.
	sign := func(at, names string, values ...string) string {
		mac := hmac.New(sha256.New, []byte(webhookSecret))
		mac.Write([]byte(strings.Join(append(append([]string{at, names}, values...), webhookBody), ".")))
		return "t=" + at + ",h=" + names + ",v1=" + hex.EncodeToString(mac.Sum(nil))
	}
	with := func(name, value string) http.Header {
		header := webhookHeader(webhookSignature)
		header.Set(name, value)
		return header
	}
	without := func(name string) http.Header {
		header := webhookHeader(webhookSignature)
		header.Del(name)
		return header
	}
	v0 := strings.TrimPrefix(strings.Split(webhookSignature, ",")[1], "v0=")

	for _, tc := range []struct {
		name   string
		header http.Header
		body   string
		secret string
		now    time.Time
		reason string
	}{
		{name: "unsigned", header: without(cdp.WebhookSignatureHeader), reason: "no signature"},
		{name: "huge signature", header: webhookHeader(webhookSignature + strings.Repeat(" ", 4096)), reason: "signature too long"},
		{name: "not a signature", header: webhookHeader("nonsense"), reason: "malformed signature"},
		{name: "a part given twice", header: webhookHeader(webhookSignature + ",t=1700000000"), reason: "malformed signature"},
		{name: "v0 alone", header: webhookHeader("t=1700000000,v0=" + v0), reason: "malformed signature"},
		{name: "v0 as v1", header: webhookHeader("t=1700000000,h=content-type x-event-id x-event-type,v1=" + v0), reason: "wrong signature"},
		{name: "short signature", header: webhookHeader("t=1700000000,h=x-event-type,v1=abcd"), reason: "malformed signature"},
		{name: "another secret", secret: "another", reason: "wrong signature"},
		{name: "another body", body: webhookBody + " ", reason: "wrong signature"},
		{name: "another time", header: webhookHeader(strings.Replace(webhookSignature, "t=1700000000", "t=1700000001", 1)), reason: "wrong signature"},
		{name: "another event type", header: with("X-Event-Type", "payments.transfers.failed"), reason: "wrong signature"},
		{name: "another event id", header: with("X-Event-Id", "8a1c4e9b-2f6d-4318-9b7a-3e5c8d1f4a62"), reason: "wrong signature"},
		{name: "fewer headers listed", header: webhookHeader(strings.Replace(webhookSignature, "content-type ", "", 1)), reason: "wrong signature"},
		{name: "replayed", now: webhookSentAt.Add(5*time.Minute + time.Second), reason: "too old"},
		{name: "from the future", now: webhookSentAt.Add(-time.Minute - time.Second), reason: "in the future"},
		{name: "time that is no number", header: webhookHeader(sign("soon", "x-event-id x-event-type", webhookEventID, webhookType)), reason: "malformed time"},
		{name: "type not signed", header: webhookHeader(sign("1700000000", "x-event-id", webhookEventID)), reason: "event not signed"},
		{name: "id not signed", header: webhookHeader(sign("1700000000", "x-event-type", webhookType)), reason: "event not signed"},
		{name: "no headers signed", header: webhookHeader(sign("1700000000", "", "")), reason: "event not signed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.header == nil {
				tc.header = webhookHeader(webhookSignature)
			}
			if tc.body == "" {
				tc.body = webhookBody
			}
			if tc.secret == "" {
				tc.secret = webhookSecret
			}
			if tc.now.IsZero() {
				tc.now = webhookSentAt
			}
			_, err := webhookVerifier(t, tc.now, tc.secret).Verify(tc.header, []byte(tc.body))
			require.ErrorIs(t, err, cdp.ErrWebhookNotVerified)
			assert.EqualError(t, err, "cdp: webhook not verified: "+tc.reason)
		})
	}

	// Signed, and of an event without a type.
	header := webhookHeader(sign("1700000000", "x-event-id x-event-type", webhookEventID, ""))
	header.Del("X-Event-Type")
	_, err := webhookVerifier(t, webhookSentAt, webhookSecret).Verify(header, []byte(webhookBody))
	assert.EqualError(t, err, "cdp: webhook not verified: event not signed")
}

func TestNewWebhookVerifier_Secrets(t *testing.T) {
	for _, secrets := range [][]string{nil, {""}, {webhookSecret, ""}} {
		_, err := cdp.NewWebhookVerifier(time.Now, secrets...)
		assert.ErrorIs(t, err, cdp.ErrInvalidArgument)
		assert.NotContains(t, err.Error(), webhookSecret)
	}
}
