package plaid_test

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/code-payments/flipcash2-server/plaid"
	"github.com/code-payments/flipcash2-server/plaid/plaidtest"
)

func TestParseWebhook(t *testing.T) {
	at := time.Date(2020, 1, 15, 13, 25, 17, 766e6, time.UTC)
	for name, tc := range map[string]struct {
		body string
		want plaid.Webhook
	}{
		"pending disconnect": {
			`{"webhook_type":"ITEM","webhook_code":"PENDING_DISCONNECT","item_id":"item-1","user_id":"u","reason":"INSTITUTION_MIGRATION","disconnect_time":"2020-01-15T13:25:17.766Z","environment":"production"}`,
			plaid.Webhook{Type: "ITEM", Code: "PENDING_DISCONNECT", ItemID: "item-1", Reason: "INSTITUTION_MIGRATION", DisconnectTime: &at},
		},
		"account revoked": {
			`{"webhook_type":"ITEM","webhook_code":"USER_ACCOUNT_REVOKED","item_id":"item-1","account_id":"acct-1"}`,
			plaid.Webhook{Type: "ITEM", Code: "USER_ACCOUNT_REVOKED", ItemID: "item-1", AccountID: "acct-1"},
		},
		"error": {
			`{"webhook_type":"ITEM","webhook_code":"ERROR","item_id":"item-1","error":{"error_code":"ITEM_LOGIN_REQUIRED"}}`,
			plaid.Webhook{Type: "ITEM", Code: "ERROR", ItemID: "item-1"},
		},
		"nulls":       {`{"webhook_type":"ITEM","webhook_code":"ERROR","item_id":null,"reason":null,"disconnect_time":null}`, plaid.Webhook{Type: "ITEM", Code: "ERROR"}},
		"no time":     {`{"webhook_type":"ITEM","webhook_code":"PENDING_DISCONNECT","item_id":"item-1","disconnect_time":"soon"}`, plaid.Webhook{Type: "ITEM", Code: "PENDING_DISCONNECT", ItemID: "item-1"}},
		"odd time":    {`{"webhook_type":"ITEM","webhook_code":"PENDING_DISCONNECT","disconnect_time":1579094717,"item_id":"item-1"}`, plaid.Webhook{Type: "ITEM", Code: "PENDING_DISCONNECT", ItemID: "item-1"}},
		"not an item": {`{"webhook_type":"TRANSFER","webhook_code":"TRANSFER_EVENTS_UPDATE"}`, plaid.Webhook{Type: "TRANSFER", Code: "TRANSFER_EVENTS_UPDATE"}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := plaid.ParseWebhook([]byte(tc.body))
			require.NoError(t, err)
			require.Equal(t, &tc.want, got)
		})
	}

	for _, body := range []string{``, `null`, `[]`, `"secret"`, `{"secret`, `{"webhook_type":"ITEM"}`, `{"webhook_code":"ERROR","item_id":"secret"}`} {
		_, err := plaid.ParseWebhook([]byte(body))
		require.ErrorIs(t, err, plaid.ErrMalformedResponse, body)
		require.NotContains(t, err.Error(), "secret")
	}
}

const testKeyResponse = `{"key":{"alg":"ES256","created_at":1560466150,"crv":"P-256","expired_at":%s,"kid":"key-1","kty":"EC","use":"sig",` +
	`"x":"hKXLGIjWvCBv-cP5euCTxl8g9GLG9zHo_3pO5NN1DwQ","y":"shhexqPB7YffGn6fR6h2UhTSuCtPmfzQJ6ENVIoO4Ys"},"request_id":"req-1"}`

func TestGetWebhookVerificationKey(t *testing.T) {
	r := newRecorder(t, http.StatusOK, fmt.Sprintf(testKeyResponse, "null"))
	c := r.client(t)
	ctx := context.Background()

	key, err := c.GetWebhookVerificationKey(ctx, "key-1")
	require.NoError(t, err)
	require.Equal(t, "/webhook_verification_key/get", r.last(t).path)
	require.Equal(t, jsonOf(t, map[string]any{"client_id": testClientID, "secret": testSecret, "key_id": "key-1"}), r.last(t).body)
	require.Equal(t, &plaid.WebhookVerificationKey{
		KeyID: "key-1", KeyType: "EC", Algorithm: "ES256", Use: "sig", Curve: "P-256",
		X: "hKXLGIjWvCBv-cP5euCTxl8g9GLG9zHo_3pO5NN1DwQ", Y: "shhexqPB7YffGn6fR6h2UhTSuCtPmfzQJ6ENVIoO4Ys",
	}, key)

	r.respond(http.StatusOK, fmt.Sprintf(testKeyResponse, "1560466160"))
	key, err = c.GetWebhookVerificationKey(ctx, "key-1")
	require.NoError(t, err)
	require.Equal(t, int64(1560466160), *key.ExpiredAt)

	// Another key than the one asked for is no answer.
	_, err = c.GetWebhookVerificationKey(ctx, "key-2")
	require.ErrorIs(t, err, plaid.ErrMalformedResponse)

	_, err = c.GetWebhookVerificationKey(ctx, "")
	require.ErrorIs(t, err, plaid.ErrInvalidArgument)
}

func TestWebhookVerificationKey_PublicKey(t *testing.T) {
	valid := verificationKey(t)
	key, err := valid.PublicKey()
	require.NoError(t, err)
	require.Equal(t, "P-256", key.Params().Name)

	for name, spoil := range map[string]func(k *plaid.WebhookVerificationKey){
		"rsa":            func(k *plaid.WebhookVerificationKey) { k.KeyType = "RSA" },
		"another curve":  func(k *plaid.WebhookVerificationKey) { k.Curve = "P-384" },
		"another alg":    func(k *plaid.WebhookVerificationKey) { k.Algorithm = "ES384" },
		"encryption key": func(k *plaid.WebhookVerificationKey) { k.Use = "enc" },
		"no x":           func(k *plaid.WebhookVerificationKey) { k.X = "" },
		"short y":        func(k *plaid.WebhookVerificationKey) { k.Y = "AAAA" },
		"not base64":     func(k *plaid.WebhookVerificationKey) { k.Y = strings.Repeat("*", 43) },
		"off the curve":  func(k *plaid.WebhookVerificationKey) { k.X, k.Y = k.Y, k.X },
		"infinity": func(k *plaid.WebhookVerificationKey) {
			k.X, k.Y = strings.Repeat("A", 43), strings.Repeat("A", 43)
		},
	} {
		spoiled := *valid
		spoil(&spoiled)
		_, err := spoiled.PublicKey()
		require.ErrorIs(t, err, plaid.ErrMalformedResponse, name)
	}
}

func verificationKey(t *testing.T) *plaid.WebhookVerificationKey {
	t.Helper()
	fake := plaidtest.NewServer()
	defer fake.Close()
	key, err := fake.NewClient(zap.NewNop()).GetWebhookVerificationKey(context.Background(), fake.RotateWebhookKey())
	require.NoError(t, err)
	return key
}

// verifierEnv is a verifier asking the fake for keys, by a clock the test
// moves.
type verifierEnv struct {
	*testing.T
	fake     *plaidtest.Server
	api      *countedAPI
	verifier *plaid.WebhookVerifier
	logs     *observer.ObservedLogs

	mu  sync.Mutex
	now time.Time
}

// countedAPI counts the keys asked for, and changes what Plaid answers.
type countedAPI struct {
	plaid.API
	mu     sync.Mutex
	asked  []string
	change func(key *plaid.WebhookVerificationKey, err error) (*plaid.WebhookVerificationKey, error)
}

func (a *countedAPI) GetWebhookVerificationKey(ctx context.Context, keyID string) (*plaid.WebhookVerificationKey, error) {
	key, err := a.API.GetWebhookVerificationKey(ctx, keyID)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.asked = append(a.asked, keyID)
	if a.change != nil {
		return a.change(key, err)
	}
	return key, err
}

// takeAsked returns how often a key was asked for since the last call.
func (a *countedAPI) takeAsked() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := len(a.asked)
	a.asked = nil
	return n
}

func newVerifierEnv(t *testing.T) *verifierEnv {
	e := &verifierEnv{T: t, now: time.Date(2026, 12, 11, 12, 0, 0, 5e8, time.UTC)}
	e.fake = plaidtest.NewServer(plaidtest.WithClock(e.clock))
	t.Cleanup(e.fake.Close)
	core, logs := observer.New(zapcore.DebugLevel)
	e.logs = logs
	e.api = &countedAPI{API: e.fake.NewClient(zap.NewNop())}
	e.verifier = plaid.NewWebhookVerifier(zap.New(core), e.api, e.clock)
	return e
}

func (e *verifierEnv) clock() time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.now
}

func (e *verifierEnv) advance(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.now = e.now.Add(d)
}

// verify verifies a webhook of the fake's, spoiled by faults.
func (e *verifierEnv) verify(faults ...plaidtest.WebhookFault) (time.Time, error) {
	e.Helper()
	req := e.fake.NewWebhook("http://localhost", plaidtest.ItemWebhook("item-1", plaid.WebhookCodeError, nil), faults...)
	body, err := io.ReadAll(req.Body)
	require.NoError(e, err)
	return e.verifier.Verify(e.Context(), req.Header.Get("Plaid-Verification"), body)
}

func (e *verifierEnv) requireVerifies(faults ...plaidtest.WebhookFault) {
	e.Helper()
	_, err := e.verify(faults...)
	require.NoError(e, err)
}

// requireForged requires that a webhook is refused for good, and Plaid was
// asked for asked keys.
func (e *verifierEnv) requireForged(asked int, reason string, faults ...plaidtest.WebhookFault) {
	e.Helper()
	e.api.takeAsked()
	_, err := e.verify(faults...)
	require.ErrorIs(e, err, plaid.ErrWebhookNotVerified)
	require.EqualError(e, err, "plaid: webhook not verified: "+reason)
	require.Equal(e, asked, e.api.takeAsked())
}

// requireUndecided requires that a webhook is neither verified nor refused.
func (e *verifierEnv) requireUndecided(faults ...plaidtest.WebhookFault) {
	e.Helper()
	_, err := e.verify(faults...)
	require.Error(e, err)
	require.NotErrorIs(e, err, plaid.ErrWebhookNotVerified)
}

func TestWebhookVerifier(t *testing.T) {
	e := newVerifierEnv(t)
	signedAt, err := e.verify()
	require.NoError(t, err)
	require.True(t, signedAt.Equal(e.now.Truncate(time.Second)), signedAt)

	// Every refusal that needs no key from Plaid asks it for none, so each is
	// made with a key ID never seen.
	unknown := plaidtest.SignedUnderKeyID("11111111-1111-4111-8111-111111111111")
	const notAToken = "signature is not an ES256 token"
	for _, tc := range []struct {
		name   string
		reason string
		fault  plaidtest.WebhookFault
	}{
		{"no header", "no signature", plaidtest.SignedWithToken("")},
		{"too long", "signature too long", plaidtest.SignedWithToken(strings.Repeat("a", 4097))},
		{"not a token", notAToken, plaidtest.SignedWithToken("secret")},
		{"empty parts", notAToken, plaidtest.SignedWithToken("..")},
		{"not base64", notAToken, plaidtest.SignedWithToken("*.*.*")},
		{"alg none", notAToken, plaidtest.SignedWithNone},
		{"alg HS256", notAToken, plaidtest.SignedWithHS256},
		{"alg RS256", notAToken, plaidtest.SignedWithRS256},
		{"body altered", "signature is of another body", plaidtest.Altered},
		{"another hash", "signature is of another body", plaidtest.SignedClaim("request_body_sha256", strings.Repeat("0", 64))},
		{"hash not hex", "signature is of another body", plaidtest.SignedClaim("request_body_sha256", "secret")},
		{"no hash", "signature is of another body", plaidtest.SignedClaim("request_body_sha256", nil)},
		{"no time", "signature has no time", plaidtest.SignedClaim("iat", nil)},
		{"too old", "signature is too old", plaidtest.SignedAt(e.now.Add(-5*time.Minute - time.Second))},
		{"too new", "signature is from the future", plaidtest.SignedAt(e.now.Add(time.Minute + time.Second))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.T = t
			e.requireForged(0, tc.reason, unknown, tc.fault)
			e.requireForged(0, tc.reason, tc.fault)
		})
	}
	for name, keyID := range map[string]any{
		"no key id": nil, "empty": "", "number": 7, "odd": "key 1", "path": "../key", "long": strings.Repeat("a", 65),
	} {
		t.Run("key id, "+name, func(t *testing.T) {
			e.T = t
			e.requireForged(0, "signature names no key", plaidtest.SignedUnderKeyID(keyID))
		})
	}
	e.T = t

	// What is left takes the key.
	e.requireForged(1, "plaid has no such key", unknown)
	e.requireForged(0, "signature does not hold", plaidtest.SignedByAnother)

	// The ends of what is let through.
	e.requireVerifies(plaidtest.SignedAt(e.now.Add(-5*time.Minute + time.Second)))
	e.requireVerifies(plaidtest.SignedAt(e.now.Add(time.Minute)))
	require.Empty(t, e.logs.All())
}

// TestWebhookVerifier_Undecided checks that a webhook which could be Plaid's is
// not refused because Plaid gave no key.
func TestWebhookVerifier_Undecided(t *testing.T) {
	e := newVerifierEnv(t)
	for _, code := range []string{plaid.CodeInternalServerError, "RATE_LIMIT", plaid.CodeInvalidAPIKeys} {
		e.fake.FailNext(code)
		e.requireUndecided()
	}
	e.fake.FailNextStatus(http.StatusBadGateway)
	e.requireUndecided()
	e.fake.LoseNextAnswer("/webhook_verification_key/get")
	e.requireUndecided()

	// A key that is none is no answer.
	e.api.change = func(key *plaid.WebhookVerificationKey, err error) (*plaid.WebhookVerificationKey, error) {
		key.Curve = "P-384"
		return key, err
	}
	e.requireUndecided()
	e.api.change = nil

	require.Equal(t, 6, e.logs.FilterMessage("Failed to get a webhook verification key from plaid").Len())
	require.Equal(t, 6, e.logs.Len())

	// Nothing of it sticks.
	e.requireVerifies()
}

func TestWebhookVerifier_Keys(t *testing.T) {
	e := newVerifierEnv(t)
	first := e.fake.RotateWebhookKey()

	// One key is asked for once, while it is fresh.
	e.requireVerifies()
	e.advance(time.Hour - time.Second)
	e.requireVerifies()
	require.Equal(t, 1, e.api.takeAsked())
	e.advance(time.Second)
	e.requireVerifies()
	e.requireVerifies()
	require.Equal(t, 1, e.api.takeAsked())

	// A key held goes on being used while Plaid does not say whether it has
	// expired, and Plaid is asked again a minute later, not every time.
	e.advance(time.Hour)
	for range 2 {
		e.fake.FailNext(plaid.CodeInternalServerError)
		e.requireVerifies()
		e.requireVerifies()
		require.Equal(t, 1, e.api.takeAsked())
		e.advance(time.Minute)
	}
	e.requireVerifies()
	e.requireVerifies()
	require.Equal(t, 1, e.api.takeAsked())

	// An expired key is refused, once Plaid is asked again, and not held.
	e.fake.ExpireWebhookKey(first)
	e.requireVerifies()
	e.advance(time.Hour)
	e.requireForged(1, "signed with a key that has expired")
	e.requireForged(1, "signed with a key that has expired")

	// The next key works, and the one before it still does not.
	e.fake.RotateWebhookKey()
	e.requireVerifies()
	e.requireForged(1, "signed with a key that has expired", plaidtest.SignedUnderKeyID(first))

	// A key that is to expire is good until then.
	last := e.fake.RotateWebhookKey()
	expires := e.now.Add(time.Minute).Unix()
	e.api.change = func(key *plaid.WebhookVerificationKey, err error) (*plaid.WebhookVerificationKey, error) {
		key.ExpiredAt = &expires
		return key, err
	}
	e.requireVerifies(plaidtest.SignedUnderKeyID(last))
}

// TestWebhookVerifier_UnknownKeys checks that a stranger naming key after key
// makes Plaid be asked only so often, and stops none of the webhooks signed with
// a key that is held.
func TestWebhookVerifier_UnknownKeys(t *testing.T) {
	e := newVerifierEnv(t)
	e.requireVerifies()
	require.Equal(t, 1, e.api.takeAsked())

	n := 0
	forge := func() error {
		n++
		_, err := e.verify(plaidtest.SignedUnderKeyID(fmt.Sprintf("forged-%d", n)))
		require.Error(t, err)
		return err
	}
	for range 9 {
		require.ErrorIs(t, forge(), plaid.ErrWebhookNotVerified)
	}
	require.Equal(t, 9, e.api.takeAsked())

	// Past the bound none is decided on.
	for range 20 {
		require.NotErrorIs(t, forge(), plaid.ErrWebhookNotVerified)
	}
	e.requireVerifies()
	require.Zero(t, e.api.takeAsked())

	// Asking again about a key that is held does not count.
	e.advance(time.Hour)
	for range 10 {
		_ = forge()
	}
	require.Equal(t, 10, e.api.takeAsked())
	e.requireVerifies()
	require.Equal(t, 1, e.api.takeAsked())

	// A key Plaid has just begun to use waits its turn.
	e.fake.RotateWebhookKey()
	e.requireUndecided()
	require.Zero(t, e.api.takeAsked())
	e.advance(10 * time.Second)
	e.requireVerifies()
	e.requireVerifies()
	require.Equal(t, 1, e.api.takeAsked())
	require.Empty(t, e.logs.All())
}

// TestWebhookVerifier_HoldsFewKeys checks that the oldest key makes room for a
// new one past the most that are held.
func TestWebhookVerifier_HoldsFewKeys(t *testing.T) {
	e := newVerifierEnv(t)
	const most = 16
	var webhooks []*http.Request
	for range most + 1 {
		e.advance(time.Second)
		e.fake.RotateWebhookKey()
		webhooks = append(webhooks, e.fake.NewWebhook("http://localhost", "body"))
	}
	verify := func(i int) {
		t.Helper()
		_, err := e.verifier.Verify(t.Context(), webhooks[i].Header.Get("Plaid-Verification"), []byte(`"body"`))
		require.NoError(t, err)
	}
	for i := range webhooks {
		e.advance(10 * time.Second)
		verify(i)
	}
	require.Equal(t, most+1, e.api.takeAsked())
	e.advance(10 * time.Second)
	for i := 1; i <= most; i++ {
		verify(i)
	}
	require.Zero(t, e.api.takeAsked())
	verify(0)
	require.Equal(t, 1, e.api.takeAsked())
}

// TestWebhookVerifier_AsksOnce checks that webhooks that arrive together, signed
// with a key that is not held, have Plaid asked for it once.
func TestWebhookVerifier_AsksOnce(t *testing.T) {
	const webhooks = 50
	e := newVerifierEnv(t)
	keyID := e.fake.RotateWebhookKey()
	token := e.fake.NewWebhook("http://localhost", "body").Header.Get("Plaid-Verification")
	key, err := e.api.GetWebhookVerificationKey(t.Context(), keyID)
	require.NoError(t, err)

	synctest.Test(t, func(t *testing.T) {
		api := &slowAPI{key: key}
		verifier := plaid.NewWebhookVerifier(zap.NewNop(), api, e.clock)
		results := make(chan error, webhooks)
		for range webhooks {
			go func() {
				_, err := verifier.Verify(t.Context(), token, []byte(`"body"`))
				results <- err
			}()
		}
		synctest.Wait()
		require.Equal(t, int64(1), api.asked.Load())
		require.Empty(t, results)
		for range webhooks {
			require.NoError(t, <-results)
		}
		require.Equal(t, int64(1), api.asked.Load())
	})
}

// TestWebhookVerifier_CallerLeaves checks that a webhook whose sender hangs up
// while Plaid is asked for a key does not take down another that waits for the
// same one. Anyone can send the first.
func TestWebhookVerifier_CallerLeaves(t *testing.T) {
	e := newVerifierEnv(t)
	keyID := e.fake.RotateWebhookKey()
	token := e.fake.NewWebhook("http://localhost", "body").Header.Get("Plaid-Verification")
	key, err := e.api.GetWebhookVerificationKey(t.Context(), keyID)
	require.NoError(t, err)

	synctest.Test(t, func(t *testing.T) {
		api := &slowAPI{key: key}
		verifier := plaid.NewWebhookVerifier(zap.NewNop(), api, e.clock)
		verify := func(ctx context.Context) chan error {
			result := make(chan error, 1)
			go func() {
				_, err := verifier.Verify(ctx, token, []byte(`"body"`))
				result <- err
			}()
			synctest.Wait()
			return result
		}
		leaves, leave := context.WithCancel(t.Context())
		first := verify(leaves)
		stays := verify(t.Context())
		leave()
		require.NoError(t, <-stays)
		require.NoError(t, <-first) // it is Plaid's, whoever still waits to hear so
		require.Equal(t, int64(1), api.asked.Load())
	})
}

// TestWebhookVerifier_SlowPlaid checks that a key Plaid does not give is given
// up on well within the 10 seconds it waits for an answer to the webhook.
func TestWebhookVerifier_SlowPlaid(t *testing.T) {
	e := newVerifierEnv(t)
	token := e.fake.NewWebhook("http://localhost", "body").Header.Get("Plaid-Verification")

	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		verifier := plaid.NewWebhookVerifier(zap.NewNop(), &slowAPI{takes: time.Hour}, e.clock)
		_, err := verifier.Verify(t.Context(), token, []byte(`"body"`))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotErrorIs(t, err, plaid.ErrWebhookNotVerified)
		require.Less(t, time.Since(started), 5*time.Second)
	})
}

// slowAPI gives the one key it has after a second, or after takes.
type slowAPI struct {
	plaid.API
	key   *plaid.WebhookVerificationKey
	takes time.Duration
	asked atomic.Int64
}

func (a *slowAPI) GetWebhookVerificationKey(ctx context.Context, _ string) (*plaid.WebhookVerificationKey, error) {
	a.asked.Add(1)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(cmp.Or(a.takes, time.Second)):
		return a.key, nil
	}
}

// TestWebhookVerifier_SaysNothing checks that no error or log entry quotes a
// webhook.
func TestWebhookVerifier_SaysNothing(t *testing.T) {
	e := newVerifierEnv(t)
	req := e.fake.NewWebhook("http://localhost", map[string]any{"item_id": "item-secret"})
	body, err := io.ReadAll(req.Body)
	require.NoError(t, err)
	token := req.Header.Get("Plaid-Verification")
	parts := strings.Split(token, ".")

	for name, tc := range map[string]struct {
		token string
		body  []byte
	}{
		"altered":      {token, bytes.ToUpper(body)},
		"two parts":    {parts[0] + "." + parts[1], body},
		"a key":        {parts[0] + "." + parts[1] + "." + strings.Repeat("A", 86), body},
		"not a claim":  {parts[0] + "." + parts[0] + "." + parts[2], body},
		"not a header": {parts[1] + "." + parts[1] + "." + parts[2], body},
	} {
		_, err := e.verifier.Verify(t.Context(), tc.token, tc.body)
		require.ErrorIs(t, err, plaid.ErrWebhookNotVerified, name)
		for _, part := range append(parts, "item-secret") {
			require.NotContains(t, err.Error(), part, name)
		}
	}
	require.Empty(t, e.logs.All())
}
