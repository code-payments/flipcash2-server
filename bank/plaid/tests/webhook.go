package tests

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
	"github.com/code-payments/flipcash2-server/plaid/plaidtest"
)

const (
	webhookURL = "https://flipcash.example/plaid/webhook"

	// webhookTimeout is how long the server works on a webhook, short of the 10
	// seconds Plaid waits.
	webhookTimeout = 8 * time.Second
)

// deliver has a webhook answered, and returns the status. The body of an answer
// may say only what the status does.
func (e *serverEnv) deliver(req *http.Request) int {
	e.t.Helper()
	w := httptest.NewRecorder()
	e.webhooks.ServeHTTP(w, req)
	if w.Code == http.StatusOK {
		require.Empty(e.t, w.Body.String())
	} else {
		require.Equal(e.t, http.StatusText(w.Code)+"\n", w.Body.String())
	}
	return w.Code
}

// send has Plaid send a webhook, spoiled by faults, and returns the status it is
// answered.
func (e *serverEnv) send(body any, faults ...plaidtest.WebhookFault) int {
	e.t.Helper()
	return e.deliver(e.plaid.NewWebhook(webhookURL, body, faults...))
}

// sendItem has Plaid send the webhook code about a connection, which is to be
// answered 200.
func (e *serverEnv) sendItem(itemID, code string) {
	e.t.Helper()
	require.Equal(e.t, http.StatusOK, e.send(plaidtest.ItemWebhook(itemID, code, nil)))
}

// sendDisconnect has Plaid announce it will disconnect a connection at at, for
// reason.
func (e *serverEnv) sendDisconnect(itemID, reason string, at time.Time) int {
	e.t.Helper()
	return e.send(plaidtest.ItemWebhook(itemID, plaid.WebhookCodePendingDisconnect, map[string]any{
		"reason": reason, "disconnect_time": at.Format(time.RFC3339Nano),
	}))
}

// storedLink is the only link a user has, as the store holds it.
func (e *serverEnv) storedLink(u testUser) *bankplaid.BankLink {
	e.t.Helper()
	return requireLinked(e.t, e.store, u.id, 1)[0]
}

// requireNothingLearned requires f to ask Plaid for no account and to leave the
// user's link as it is.
func (e *serverEnv) requireNothingLearned(u testUser, f func()) {
	e.t.Helper()
	before, reads := e.storedLink(u), e.count("GetAccounts")
	f()
	require.Equal(e.t, reads, e.count("GetAccounts"), "the link was read")
	requireLinkEqual(e.t, before, e.storedLink(u))
}

func requireRelinkBy(t *testing.T, want *time.Time, link *bankplaidpb.BankLink) {
	t.Helper()
	if want == nil {
		require.Nil(t, link.RelinkBy)
		return
	}
	require.NotNil(t, link.RelinkBy)
	requireTime(t, *want, link.RelinkBy.AsTime())
}

// testServer_WebhookRefused checks that what is not a webhook Plaid just sent
// is refused for good, and nothing done about it.
func testServer_WebhookRefused(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	body := plaidtest.ItemWebhook(bank.itemID, plaid.WebhookCodeError, nil)
	looked := env.count("GetConnection")

	env.requireNothingLearned(u, func() {
		for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodOptions} {
			req := env.plaid.NewWebhook(webhookURL, body)
			req.Method = method
			w := httptest.NewRecorder()
			env.webhooks.ServeHTTP(w, req)
			require.Equal(t, http.StatusMethodNotAllowed, w.Code)
			require.Equal(t, http.MethodPost, w.Header().Get("Allow"))
		}

		// A body too large is not looked into, whoever signed it.
		other := plaidtest.ItemWebhook(bank.itemID, "NEW_ACCOUNTS_AVAILABLE", map[string]any{"padding": ""})
		size := env.plaid.NewWebhook(webhookURL, other).ContentLength
		other["padding"] = strings.Repeat("a", int(64<<10-size))
		atMost := env.plaid.NewWebhook(webhookURL, other)
		require.EqualValues(t, 64<<10, atMost.ContentLength)
		other["padding"] = strings.Repeat("a", int(64<<10-size+1))
		require.Equal(t, http.StatusRequestEntityTooLarge, env.send(other))
		require.Zero(t, env.count("GetWebhookVerificationKey"))
		require.Equal(t, http.StatusOK, env.deliver(atMost))

		other["padding"] = ""
		now := env.clock.Now()
		for name, fault := range map[string]plaidtest.WebhookFault{
			"no header":      plaidtest.SignedWithToken(""),
			"not a token":    plaidtest.SignedWithToken("secret"),
			"alg none":       plaidtest.SignedWithNone,
			"alg HS256":      plaidtest.SignedWithHS256,
			"alg RS256":      plaidtest.SignedWithRS256,
			"another's key":  plaidtest.SignedByAnother,
			"unknown key":    plaidtest.SignedUnderKeyID("11111111-1111-4111-8111-111111111111"),
			"no key":         plaidtest.SignedUnderKeyID(nil),
			"body altered":   plaidtest.Altered,
			"hash altered":   plaidtest.SignedClaim("request_body_sha256", strings.Repeat("0", 64)),
			"no hash":        plaidtest.SignedClaim("request_body_sha256", nil),
			"old":            plaidtest.SignedAt(now.Add(-6 * time.Minute)),
			"from tomorrow":  plaidtest.SignedAt(now.Add(24 * time.Hour)),
			"never any time": plaidtest.SignedClaim("iat", nil),
		} {
			require.Equal(t, http.StatusUnauthorized, env.send(body, fault), name)
		}

		// A webhook of Plaid's is one only until it is old.
		replayed := func() *http.Request { return env.plaid.NewWebhook(webhookURL, other, plaidtest.SignedAt(now)) }
		require.Equal(t, http.StatusOK, env.deliver(replayed()))
		env.clock.Advance(6 * time.Minute)
		require.Equal(t, http.StatusUnauthorized, env.deliver(replayed()))

		// Nor is one signed with a key Plaid has given up.
		env.plaid.ExpireWebhookKey(env.plaid.RotateWebhookKey())
		require.Equal(t, http.StatusUnauthorized, env.send(body))
	})
	require.Equal(t, looked, env.count("GetConnection"), "the store was asked")
	require.Zero(t, env.logs.FilterLevelExact(zapcore.WarnLevel).Len(), "a stranger can fill the log with warnings")
}

// testServer_WebhookUnsigned checks that what has no signature costs as little as
// can be: it is neither read nor logged.
func testServer_WebhookUnsigned(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		req := httptest.NewRequest(method, webhookURL, iotest.ErrReader(errors.New("the body was read")))
		want := http.StatusUnauthorized
		if method != http.MethodPost {
			want = http.StatusMethodNotAllowed
		}
		require.Equal(t, want, env.deliver(req))
	}
	require.Zero(t, env.logs.Len())
}

// testServer_WebhookBodyCutOff checks that a sender has only so long to send the
// body, and that one that does not arrive whole is to be sent again.
func testServer_WebhookBodyCutOff(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	body := plaidtest.ItemWebhook(bank.itemID, plaid.WebhookCodeError, nil)

	w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	started := time.Now()
	env.webhooks.ServeHTTP(w, env.plaid.NewWebhook(webhookURL, body))
	require.Equal(t, http.StatusOK, w.Code)
	require.WithinRange(t, w.deadline, started.Add(webhookTimeout), time.Now().Add(webhookTimeout))

	env.requireNothingLearned(u, func() {
		req := env.plaid.NewWebhook(webhookURL, body)
		req.Body = io.NopCloser(io.MultiReader(io.LimitReader(req.Body, 10), iotest.ErrReader(os.ErrDeadlineExceeded)))
		require.Equal(t, http.StatusServiceUnavailable, env.deliver(req))
	})
}

// deadlineRecorder is a ResponseRecorder that takes a read deadline, as the
// ResponseWriter of a real server does.
type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (w *deadlineRecorder) SetReadDeadline(deadline time.Time) error {
	w.deadline = deadline
	return nil
}

// testServer_WebhookNotVerifiedYet checks that a webhook which may be Plaid's
// is sent again when Plaid's key could not be had, and is then handled.
func testServer_WebhookNotVerifiedYet(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	body := plaidtest.ItemWebhook(bank.itemID, plaid.WebhookCodeError, nil)

	env.requireNothingLearned(u, func() {
		for _, code := range []string{"RATE_LIMIT", plaid.CodeInternalServerError, plaid.CodeInvalidAPIKeys} {
			env.plaid.FailNextOn(webhookKeyGet, code)
			require.Equal(t, http.StatusServiceUnavailable, env.send(body), code)
		}
		env.plaid.LoseNextAnswer(webhookKeyGet)
		require.Equal(t, http.StatusServiceUnavailable, env.send(body))

		// A key it takes Plaid too long to give, with time left to say so.
		env.beforeNext("GetWebhookVerificationKey", func(ctx context.Context) error {
			deadline, ok := ctx.Deadline()
			require.True(t, ok && time.Until(deadline) < webhookTimeout-time.Second)
			return context.DeadlineExceeded
		})
		require.Equal(t, http.StatusServiceUnavailable, env.send(body))
		env.requireHooksUsed()
	})
	require.Equal(t, http.StatusOK, env.send(body))
	require.NotNil(t, env.storedLink(u).ItemError)

	// Strangers who name key after key use up the asking about unknown ones.
	// That stops no webhook signed with a key that is held.
	asked, forged := env.count("GetWebhookVerificationKey"), 0
	forge := func() int {
		forged++
		return env.send(body, plaidtest.SignedUnderKeyID(fmt.Sprintf("forged-%d", forged)))
	}
	for forge() == http.StatusUnauthorized {
		require.Less(t, forged, 100, "unknown keys are asked about without end")
	}
	require.Equal(t, http.StatusTooManyRequests, forge())
	require.Less(t, env.count("GetWebhookVerificationKey")-asked, forged)
	env.plaid.ClearItemError(bank.itemID)
	require.Equal(t, http.StatusOK, env.send(body))
	require.Nil(t, env.storedLink(u).ItemError)

	// One signed with a key Plaid has just taken into use waits until there is
	// room to ask again, and Plaid is told to send it again before long.
	env.plaid.RotateWebhookKey()
	w := httptest.NewRecorder()
	env.webhooks.ServeHTTP(w, env.plaid.NewWebhook(webhookURL, body))
	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.Equal(t, "30", w.Header().Get("Retry-After"))
	env.clock.Advance(30 * time.Second)
	require.Equal(t, http.StatusOK, env.send(body))
}

// testServer_WebhookIgnored checks that a webhook of Plaid's that is about
// nothing here is answered as handled, so Plaid does not send it again.
func testServer_WebhookIgnored(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	removed := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
	env.mustRemove(u, removed.link.Id)
	replaced := env.linkBank(u, plaidtest.ItemSpec{})
	env.failNext("RemoveItem")
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	env.requireLeftOver(replaced.itemID)
	_, notLinked := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})

	// A connection claimed and not linked yet.
	pendingToken, pending := env.plaid.CreatePublicToken(plaidtest.ItemSpec{InstitutionID: env.newBank()})
	pendingKey := newKey()
	env.plaid.FailNextOn(accountsGet, "RATE_LIMIT")
	_, err := env.complete(u, pendingKey, pendingToken)
	requireInternal(t, err)
	requireState(t, env.store, pending, bankplaid.ConnectionPending)

	codes := []string{
		plaid.WebhookCodeError, plaid.WebhookCodeLoginRepaired, plaid.WebhookCodeConsentUpdated, plaid.WebhookCodeUserPermissionRevoked,
		plaid.WebhookCodeUserAccountRevoked, plaid.WebhookCodePendingDisconnect,
	}
	env.requireNothingLearned(u, func() {
		for name, itemID := range map[string]string{
			"another customer's": "item-elsewhere", "never sent here": notLinked, "no item": "",
			"removed": removed.itemID, "replaced": replaced.itemID, "pending": pending,
		} {
			for _, code := range codes {
				require.Equal(t, http.StatusOK, env.send(plaidtest.ItemWebhook(itemID, code, nil)), "%s: %s", name, code)
			}
			require.Equal(t, http.StatusOK, env.send(plaidtest.AuthWebhook(itemID, "acct-1")), name)
		}
		require.Zero(t, env.logs.FilterMessageSnippet("numbers").Len())

		// Webhooks nothing is done about, though they are about the link.
		looked := env.count("GetConnection")
		for _, code := range []string{"NEW_ACCOUNTS_AVAILABLE", "WEBHOOK_UPDATE_ACKNOWLEDGED", "PENDING_EXPIRATION", "SOMETHING_NEW", plaid.WebhookCodeDefaultUpdate} {
			env.sendItem(bank.itemID, code)
		}
		for _, webhookType := range []string{"TRANSACTIONS", "ASSETS", plaid.WebhookTypeAuth, "SOMETHING_NEW"} {
			body := plaidtest.ItemWebhook(bank.itemID, plaid.WebhookCodeError, map[string]any{"webhook_type": webhookType})
			require.Equal(t, http.StatusOK, env.send(body), webhookType)
		}

		// And ones that cannot be understood.
		for _, body := range []any{"a string", nil, []string{"a", "list"}, map[string]any{}, map[string]any{"webhook_type": plaid.WebhookTypeItem, "item_id": bank.itemID}} {
			require.Equal(t, http.StatusOK, env.send(body), "%v", body)
		}
		require.Equal(t, looked, env.count("GetConnection"))
	})

	// None of it got in the way of anything.
	env.requireLeftOver(replaced.itemID)
	env.requireCompletes(u, pendingKey, pendingToken, completeOK)
}

// testServer_WebhookReadsLink checks that a webhook has the link read, whatever
// was read when, and that what the user then sees is what Plaid says of the
// link, not what the webhook did.
func testServer_WebhookReadsLink(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	in := func(d time.Duration) *time.Time {
		at := env.clock.Now().Add(d).Truncate(time.Second)
		return &at
	}
	soon, nextYear := in(5*24*time.Hour), in(365*24*time.Hour)

	for _, tc := range []struct {
		name     string
		before   func(itemID string)
		change   func(itemID string)
		code     string
		action   bankplaidpb.BankLink_NextAction
		relinkBy *time.Time
	}{
		{
			name:   "broken",
			change: func(itemID string) { env.plaid.SetItemError(itemID, plaid.CodeItemLoginRequired) },
			code:   plaid.WebhookCodeError, action: bankplaidpb.BankLink_RECONNECT,
		},
		{
			name:   "locked",
			change: func(itemID string) { env.plaid.SetItemError(itemID, plaid.CodeItemLocked) },
			code:   plaid.WebhookCodeError, action: bankplaidpb.BankLink_FIX_AT_BANK,
		},
		{
			name: "broken, and repaired before it came", change: func(string) {},
			code: plaid.WebhookCodeError, action: bankplaidpb.BankLink_NONE,
		},
		{
			name:   "repaired",
			before: func(itemID string) { env.plaid.SetItemError(itemID, plaid.CodeItemLoginRequired) },
			change: env.plaid.ClearItemError,
			code:   plaid.WebhookCodeLoginRepaired, action: bankplaidpb.BankLink_NONE,
		},
		{
			name:   "repaired, and broken again",
			change: func(itemID string) { env.plaid.SetItemError(itemID, plaid.CodeItemLoginRequired) },
			code:   plaid.WebhookCodeLoginRepaired, action: bankplaidpb.BankLink_RECONNECT,
		},
		{
			name:   "consent prolonged",
			before: func(itemID string) { env.plaid.SetConsentExpirationTime(itemID, soon) },
			change: func(itemID string) { env.plaid.SetConsentExpirationTime(itemID, nextYear) },
			code:   plaid.WebhookCodeConsentUpdated, action: bankplaidpb.BankLink_NONE, relinkBy: nextYear,
		},
		{
			name:   "consent cut short",
			before: func(itemID string) { env.plaid.SetConsentExpirationTime(itemID, nextYear) },
			change: func(itemID string) { env.plaid.SetConsentExpirationTime(itemID, soon) },
			code:   plaid.WebhookCodeConsentUpdated, action: bankplaidpb.BankLink_RENEW, relinkBy: soon,
		},
		{
			name:   "permission revoked",
			change: func(itemID string) { env.plaid.SetItemError(itemID, plaid.CodeUserPermissionRevoked) },
			code:   plaid.WebhookCodeUserPermissionRevoked, action: bankplaidpb.BankLink_RECONNECT,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := env.in(t)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{})
			if tc.before != nil {
				tc.before(bank.itemID)
				env.requireUpdated(u, bank.link.Id)
			}
			tc.change(bank.itemID)

			// Sent twice, as Plaid may, it changes nothing more.
			reads := env.count("GetAccounts")
			for range 2 {
				env.sendItem(bank.itemID, tc.code)
			}
			require.Equal(t, reads+2, env.count("GetAccounts"))
			requireTime(t, env.clock.Now(), env.storedLink(u).ReadAt)

			// The list has it without a read of its own.
			listed := env.mustListOne(u)
			requireAction(t, tc.action, listed)
			requireRelinkBy(t, tc.relinkBy, listed)
			require.Len(t, listed.Accounts, 1)
			require.Equal(t, reads+2, env.count("GetAccounts"))
		})
	}

	// A connection that is gone takes its link with it, whatever the webhook
	// says happened.
	for _, code := range []string{plaid.WebhookCodeUserPermissionRevoked, plaid.WebhookCodeError} {
		u := env.newUser()
		bank := env.linkBank(u, plaidtest.ItemSpec{})
		env.plaid.RemoveItem(bank.itemID)
		env.sendItem(bank.itemID, code)
		requireLinked(t, env.store, u.id, 0)
		requireNoConnection(t, env.store, bank.itemID)
		env.sendItem(bank.itemID, code)
		require.Empty(t, env.mustList(u))
	}
}

func testServer_WebhookAccountRevoked(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{Accounts: []plaidtest.AccountSpec{{}, {}, {}}})
	accounts := env.plaid.AccountIDs(bank.itemID)
	revoke := func(accountID string) {
		t.Helper()
		body := plaidtest.ItemWebhook(bank.itemID, plaid.WebhookCodeUserAccountRevoked, map[string]any{"account_id": accountID})
		require.Equal(t, http.StatusOK, env.send(body))
	}
	stillShared := func() int {
		return env.logs.FilterMessageSnippet("still returns an account").FilterLevelExact(zapcore.WarnLevel).Len()
	}

	// What Plaid no longer returns is gone.
	env.plaid.RemoveAccount(bank.itemID, accounts[1])
	revoke(accounts[1])
	listed := env.mustListOne(u)
	require.Len(t, listed.Accounts, 2)
	requireProtoEqual(t, bank.link.Accounts[0], listed.Accounts[0])
	requireProtoEqual(t, bank.link.Accounts[2], listed.Accounts[1])
	require.Zero(t, stillShared())

	// What it still returns stays, and is told of.
	revoke(accounts[0])
	requireProtoEqual(t, listed, env.mustListOne(u))
	require.Equal(t, 1, stillShared())

	// A read that fails over the connection does not say Plaid returns it.
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	revoke(accounts[0])
	require.Len(t, env.mustListOne(u).Accounts, 2)
	require.Equal(t, 1, stillShared())
	env.plaid.ClearItemError(bank.itemID)

	// The last one leaves the link with none.
	env.plaid.RemoveAccount(bank.itemID, accounts[0])
	env.plaid.RemoveAccount(bank.itemID, accounts[2])
	revoke(accounts[2])
	listed = env.mustListOne(u)
	require.Empty(t, listed.Accounts)
	requireAction(t, bankplaidpb.BankLink_CHOOSE_ACCOUNT, listed)
}

func testServer_WebhookNumbersChanged(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	env.requireNothingLearned(u, func() {
		require.Equal(t, http.StatusOK, env.send(plaidtest.AuthWebhook(bank.itemID, env.plaid.AccountIDs(bank.itemID)...)))
	})
	logged := env.logs.FilterMessageSnippet("numbers of a linked bank account").FilterLevelExact(zapcore.WarnLevel).All()
	require.Len(t, logged, 1)
	require.Equal(t, map[string]any{
		"webhook_type": "AUTH", "webhook_code": "DEFAULT_UPDATE", "item_id": bank.itemID,
		"user_id": model.UserIDString(u.id), "bank_link_id": env.storedLink(u).ID.String(),
	}, logged[0].ContextMap())
}

// testServer_WebhookFails checks that a webhook is sent again when the store
// fails, or Plaid does not say how the link is, and that it then does what it
// would have.
func testServer_WebhookFails(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	for _, tc := range []struct {
		name string
		code string
		fail func()
	}{
		{"getting the connection", plaid.WebhookCodeError, func() { env.failNext("GetConnection") }},
		{"getting the links", plaid.WebhookCodeError, func() { env.failNext("GetLinks") }},
		{"recording the read", plaid.WebhookCodeError, func() { env.failNext("RecordRead") }},
		{"recording the read, and it was", plaid.WebhookCodeError, func() { env.loseNext("RecordRead") }},
		{"decrypting the token", plaid.WebhookCodeError, func() { env.failNext("Decrypt") }},
		{"a rate limit", plaid.WebhookCodeError, func() { env.plaid.FailNextOn(accountsGet, "RATE_LIMIT") }},
		{"plaid down", plaid.WebhookCodeError, func() { env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError) }},
		{"no answer", plaid.WebhookCodeError, func() { env.plaid.LoseNextAnswer(accountsGet) }},

		{"getting the connection to disconnect", plaid.WebhookCodePendingDisconnect, func() { env.failNext("GetConnection") }},
		{"recording the disconnect", plaid.WebhookCodePendingDisconnect, func() { env.failNext("RecordDisconnect") }},
		{"recording the disconnect, and it was", plaid.WebhookCodePendingDisconnect, func() { env.loseNext("RecordDisconnect") }},

		{"getting the connection whose numbers changed", plaid.WebhookCodeDefaultUpdate, func() { env.failNext("GetConnection") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := env.in(t)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{})
			env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
			body := plaidtest.ItemWebhook(bank.itemID, tc.code, nil)
			if tc.code == plaid.WebhookCodeDefaultUpdate {
				body = plaidtest.AuthWebhook(bank.itemID)
			}
			tc.fail()
			require.Equal(t, http.StatusServiceUnavailable, env.send(body))
			env.requireHooksUsed()
			env.clock.Advance(30 * time.Second)
			require.Equal(t, http.StatusOK, env.send(body))

			stored := env.storedLink(u)
			require.Equal(t, tc.code == plaid.WebhookCodePendingDisconnect, stored.DisconnectsAt != nil)
			require.False(t, stored.Unreachable)
			listed := env.mustListOne(u)
			if tc.code == plaid.WebhookCodeError {
				requireAction(t, bankplaidpb.BankLink_RECONNECT, listed)
			}
		})
	}
}

// testServer_WebhookSlowPlaid checks that the server gives up on Plaid in time
// to answer it, and takes that to say nothing about the link.
func testServer_WebhookSlowPlaid(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	before := env.storedLink(u)

	over := make(chan struct{})
	env.beforeNext("GetConnection", func(ctx context.Context) error {
		require.True(t, withinNext(ctx, webhookTimeout))
		return nil
	})
	env.beforeNext("GetAccounts", func(ctx context.Context) error {
		require.True(t, withinNext(ctx, webhookTimeout))
		close(over)
		<-ctx.Done()
		return ctx.Err()
	})
	req := env.plaid.NewWebhook(webhookURL, plaidtest.ItemWebhook(bank.itemID, plaid.WebhookCodeError, nil))
	require.Equal(t, http.StatusServiceUnavailable, env.deliver(req.WithContext(timedContext{Context: env.ctx, over: over})))
	env.requireHooksUsed()
	requireLinkEqual(t, before, env.storedLink(u))
	requireAction(t, bankplaidpb.BankLink_NONE, env.mustListOne(u))
}

// testServer_WebhookDisconnect checks that a disconnect Plaid announces is
// shown as the end of the link, unless the user's consent ends before it.
func testServer_WebhookDisconnect(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	now := env.clock.Now()
	in := func(d time.Duration) time.Time { return now.Add(d).Truncate(time.Millisecond) }
	days := func(n int) time.Time { return in(time.Duration(n) * 24 * time.Hour) }
	second := func(at time.Time) *time.Time { return ptr(at.Truncate(time.Second)) }

	for name, tc := range map[string]struct {
		reason   any
		at       any
		consent  *time.Time
		relinkBy time.Time
		action   bankplaidpb.BankLink_NextAction
	}{
		"no consent":             {reason: plaid.DisconnectReasonMigration, at: days(7), relinkBy: days(7), action: bankplaidpb.BankLink_RENEW},
		"before the consent":     {reason: plaid.DisconnectReasonMigration, at: days(7), consent: second(days(300)), relinkBy: days(7), action: bankplaidpb.BankLink_RENEW},
		"after the consent":      {reason: plaid.DisconnectReasonMigration, at: days(7), consent: second(days(5)), relinkBy: *second(days(5)), action: bankplaidpb.BankLink_RENEW},
		"far off":                {reason: plaid.DisconnectReasonMigration, at: days(40), relinkBy: days(40), action: bankplaidpb.BankLink_NONE},
		"a reason not known":     {reason: "SOMETHING_NEW", at: days(7), relinkBy: days(7), action: bankplaidpb.BankLink_RENEW},
		"no reason":              {at: days(7), relinkBy: days(7), action: bankplaidpb.BankLink_RENEW},
		"no time":                {reason: plaid.DisconnectReasonMigration, relinkBy: now.Truncate(time.Second).Add(7 * 24 * time.Hour), action: bankplaidpb.BankLink_RENEW},
		"a time that is none":    {reason: plaid.DisconnectReasonMigration, at: "soon", relinkBy: now.Truncate(time.Second).Add(7 * 24 * time.Hour), action: bankplaidpb.BankLink_RENEW},
		"a time of another kind": {reason: plaid.DisconnectReasonMigration, at: 1579094717, relinkBy: now.Truncate(time.Second).Add(7 * 24 * time.Hour), action: bankplaidpb.BankLink_RENEW},
	} {
		t.Run(name, func(t *testing.T) {
			env := env.in(t)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{})
			env.plaid.SetConsentExpirationTime(bank.itemID, tc.consent)
			env.requireUpdated(u, bank.link.Id)
			before, reads := env.storedLink(u), env.count("GetAccounts")

			body := plaidtest.ItemWebhook(bank.itemID, plaid.WebhookCodePendingDisconnect, map[string]any{"reason": tc.reason, "disconnect_time": tc.at})
			require.Equal(t, http.StatusOK, env.send(body))
			require.Equal(t, reads, env.count("GetAccounts"), "no read tells of it")
			stored := env.storedLink(u)
			require.Equal(t, before.Version+1, stored.Version)

			listed := env.mustListOne(u)
			requireAction(t, tc.action, listed)
			requireRelinkBy(t, &tc.relinkBy, listed)

			// Reads of a link that still works leave it as it is.
			env.sendItem(bank.itemID, plaid.WebhookCodeLoginRepaired)
			listed = env.mustListOne(u)
			requireAction(t, tc.action, listed)
			requireRelinkBy(t, &tc.relinkBy, listed)
		})
	}

	// The last time Plaid gives is the one that counts, put off or brought
	// forward.
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	for _, day := range []int{7, 10, 10, 5} {
		require.Equal(t, http.StatusOK, env.sendDisconnect(bank.itemID, plaid.DisconnectReasonMigration, days(day)))
		listed := env.mustListOne(u)
		requireAction(t, bankplaidpb.BankLink_RENEW, listed)
		requireRelinkBy(t, ptr(days(day)), listed)
	}

	// One without a time puts off neither that nor one worked out before, which
	// would be later each time it is sent.
	noTime := func() {
		t.Helper()
		require.Equal(t, http.StatusOK, env.send(plaidtest.ItemWebhook(bank.itemID, plaid.WebhookCodePendingDisconnect, nil)))
	}
	noTime()
	requireRelinkBy(t, ptr(days(5)), env.mustListOne(u))
	env.requireUpdated(u, bank.link.Id)
	noTime()
	first := env.mustListOne(u)
	requireAction(t, bankplaidpb.BankLink_RENEW, first)
	env.clock.Advance(time.Second)
	noTime()
	requireProtoEqual(t, first, env.mustListOne(u))
}

// testServer_WebhookDisconnectOfConsent checks that a disconnect because the
// user's consent ends has the link read, and leaves nothing behind that would
// outlive the user moving their consent.
func testServer_WebhookDisconnectOfConsent(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	announced := env.clock.Now().Add(7 * 24 * time.Hour).Truncate(time.Second)
	requireShown := func(ends *time.Time, action bankplaidpb.BankLink_NextAction) {
		t.Helper()
		require.Nil(t, env.storedLink(u).DisconnectsAt)
		listed := env.mustListOne(u)
		requireAction(t, action, listed)
		requireRelinkBy(t, ends, listed)
	}

	ends := announced.Add(time.Hour)
	env.plaid.SetConsentExpirationTime(bank.itemID, &ends)
	require.Equal(t, http.StatusOK, env.sendDisconnect(bank.itemID, plaid.DisconnectReasonConsent, announced))
	requireShown(&ends, bankplaidpb.BankLink_RENEW)

	// Plaid gives no answer, so it is to send it again. By then the user has
	// renewed for a year, and after that for good.
	env.plaid.FailNextOn(accountsGet, "RATE_LIMIT")
	require.Equal(t, http.StatusServiceUnavailable, env.sendDisconnect(bank.itemID, plaid.DisconnectReasonConsent, announced))
	renewed := ends.Add(365 * 24 * time.Hour)
	for _, ends := range []*time.Time{&renewed, nil} {
		env.plaid.SetConsentExpirationTime(bank.itemID, ends)
		require.Equal(t, http.StatusOK, env.sendDisconnect(bank.itemID, plaid.DisconnectReasonConsent, announced))
		requireShown(ends, bankplaidpb.BankLink_NONE)
	}
}

// testServer_WebhookDisconnectUpdated checks that an update deals with an
// announced disconnect, though nothing Plaid says of the link tells so.
func testServer_WebhookDisconnectUpdated(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	announce := func() {
		t.Helper()
		require.Equal(t, http.StatusOK, env.sendDisconnect(bank.itemID, plaid.DisconnectReasonMigration, env.clock.Now().Add(7*24*time.Hour)))
		requireAction(t, bankplaidpb.BankLink_RENEW, env.mustListOne(u))
	}
	requireDealtWith := func(link *bankplaidpb.BankLink) {
		t.Helper()
		requireAction(t, bankplaidpb.BankLink_NONE, link)
		requireRelinkBy(t, nil, link)
	}

	announce()
	requireDealtWith(env.requireUpdated(u, bank.link.Id))
	requireDealtWith(env.mustListOne(u))

	// The same one arriving again only now is taken for another, until the next
	// update.
	announce()
	requireDealtWith(env.requireUpdated(u, bank.link.Id))

	// It is dealt with whatever comes of the read.
	for _, fail := range []func(){
		func() { env.plaid.FailNextOn(accountsGet, "RATE_LIMIT") },
		func() { env.failNext("RecordRead") },
	} {
		announce()
		fail()
		_, err := env.completeUpdate(u, bank.link.Id)
		requireInternal(t, err)
		require.Nil(t, env.storedLink(u).DisconnectsAt)
		requireDealtWith(env.mustListOne(u))
	}
	announce()
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	updated := env.requireUpdated(u, bank.link.Id)
	requireAction(t, bankplaidpb.BankLink_RECONNECT, updated)
	requireRelinkBy(t, nil, updated)
	env.plaid.ClearItemError(bank.itemID)
	requireDealtWith(env.requireUpdated(u, bank.link.Id))

	// An update that could not clear it fails, and is tried again.
	announce()
	env.failNext("ClearDisconnect")
	_, err := env.completeUpdate(u, bank.link.Id)
	requireInternal(t, err)
	requireAction(t, bankplaidpb.BankLink_RENEW, env.mustListOne(u))
	requireDealtWith(env.requireUpdated(u, bank.link.Id))

	// An update of one connection says nothing of the next one's. The user links
	// the bank again, and the new connection is to be disconnected, while the
	// update of the old one is being told of.
	announce()
	var again linked
	env.beforeNext("ClearDisconnect", func(context.Context) error {
		again = env.linkBank(u, plaidtest.ItemSpec{})
		require.Equal(t, http.StatusOK, env.sendDisconnect(again.itemID, plaid.DisconnectReasonMigration, env.clock.Now().Add(7*24*time.Hour)))
		return nil
	})
	requireAction(t, bankplaidpb.BankLink_RENEW, env.requireUpdated(u, bank.link.Id))
	env.requireHooksUsed()
	require.Equal(t, again.itemID, env.storedLink(u).ItemID)

	// Linking the bank again leaves what was announced behind.
	env.linkBank(u, plaidtest.ItemSpec{})
	requireDealtWith(env.mustListOne(u))
}

// testServer_WebhookDisconnectPassed checks that a link is not left to be
// repaired for a disconnect that never happened.
func testServer_WebhookDisconnectPassed(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	const notice = 7 * 24 * time.Hour
	announce := func() {
		t.Helper()
		require.Equal(t, http.StatusOK, env.sendDisconnect(bank.itemID, plaid.DisconnectReasonMigration, env.clock.Now().Add(notice)))
		requireAction(t, bankplaidpb.BankLink_RENEW, env.mustListOne(u))
	}

	// It did not happen: the next read finds the link working.
	announce()
	env.clock.Advance(notice + time.Second)
	listed := env.mustListOne(u)
	requireAction(t, bankplaidpb.BankLink_NONE, listed)
	requireRelinkBy(t, nil, listed)

	// Plaid does not answer, so it may have.
	announce()
	announced := env.storedLink(u).DisconnectsAt
	env.clock.Advance(notice + time.Second)
	env.plaid.FailNextOn(accountsGet, "RATE_LIMIT")
	requireAction(t, bankplaidpb.BankLink_TRY_LATER, env.mustListOne(u))
	requireTimePtr(t, announced, env.storedLink(u).DisconnectsAt)

	// It did happen.
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	listed = env.mustListOne(u)
	requireAction(t, bankplaidpb.BankLink_RECONNECT, listed)
	requireRelinkBy(t, announced, listed)

	// And it was repaired at the bank, of which a webhook tells.
	env.plaid.ClearItemError(bank.itemID)
	env.sendItem(bank.itemID, plaid.WebhookCodeLoginRepaired)
	listed = env.mustListOne(u)
	requireAction(t, bankplaidpb.BankLink_NONE, listed)
	requireRelinkBy(t, nil, listed)

	// One whose time has come is replaced by the next.
	announce()
	env.clock.Advance(notice)
	announce()
	requireTimePtr(t, ptr(env.clock.Now().Add(notice)), env.storedLink(u).DisconnectsAt)
}

// testServer_WebhookMeanwhile has the user act while a webhook about their bank
// is handled.
func testServer_WebhookMeanwhile(t *testing.T, deps serverDeps) {
	disconnect := plaid.WebhookCodePendingDisconnect
	for _, tc := range []struct{ code, method string }{
		{plaid.WebhookCodeError, "GetLinks"},
		{plaid.WebhookCodeError, "Decrypt"},
		{plaid.WebhookCodeError, "GetAccounts"},
		{plaid.WebhookCodeError, "RecordRead"},
		{disconnect, "GetLinks"},
		{disconnect, "RecordDisconnect"},
	} {
		t.Run("removed before "+tc.method+" "+tc.code, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{})
			env.beforeNext(tc.method, func(context.Context) error {
				env.mustRemove(u, bank.link.Id)
				return nil
			})
			env.sendItem(bank.itemID, tc.code)
			env.requireHooksUsed()
			require.Empty(t, env.mustList(u))
			env.requireDisconnected(bank.itemID)
		})
		t.Run("linked again before "+tc.method+" "+tc.code, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{})
			env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
			var again linked
			env.beforeNext(tc.method, func(context.Context) error {
				again = env.linkBank(u, plaidtest.ItemSpec{})
				return nil
			})
			env.sendItem(bank.itemID, tc.code)
			env.requireHooksUsed()

			// Nothing of the old connection is on the link.
			stored := env.storedLink(u)
			require.Equal(t, again.itemID, stored.ItemID)
			require.Nil(t, stored.DisconnectsAt)
			requireProtoEqual(t, again.link, env.mustListOne(u))
			env.requireLive(again.itemID)
			env.requireDisconnected(bank.itemID)
		})
	}
}

// testServer_WebhooksAtOnce sends every kind of webhook about a link at once,
// each twice, with the user listing it.
func testServer_WebhooksAtOnce(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)

	var (
		fs       []func()
		answered [12]int
	)
	for i, code := range []string{
		plaid.WebhookCodeError, plaid.WebhookCodeLoginRepaired, plaid.WebhookCodeConsentUpdated,
		plaid.WebhookCodeUserPermissionRevoked, plaid.WebhookCodeUserAccountRevoked, plaid.WebhookCodePendingDisconnect,
	} {
		for j := range 2 {
			req := env.plaid.NewWebhook(webhookURL, plaidtest.ItemWebhook(bank.itemID, code, nil))
			fs = append(fs, func() {
				w := httptest.NewRecorder()
				env.webhooks.ServeHTTP(w, req)
				answered[2*i+j] = w.Code
			})
		}
	}
	var listErr error
	fs = append(fs, func() { _, listErr = env.listIn(env.ctx, u) })
	together(fs...)
	require.NoError(t, listErr)
	for _, code := range answered {
		// A link written by many at once may be given up on, and is then sent
		// again.
		require.Contains(t, []int{http.StatusOK, http.StatusServiceUnavailable}, code)
	}
	env.sendItem(bank.itemID, plaid.WebhookCodeError)
	env.sendItem(bank.itemID, plaid.WebhookCodePendingDisconnect)
	stored := env.storedLink(u)
	require.NotNil(t, stored.ItemError)
	require.NotNil(t, stored.DisconnectsAt)
}

// testServer_WebhookNotLogged checks what is logged of a webhook: of one that is
// not Plaid's only why, and of one that is only its kind and what it is about.
func testServer_WebhookNotLogged(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	allowed := map[string]bool{
		"error": true, "webhook_type": true, "webhook_code": true, "item_id": true, "user_id": true, "bank_link_id": true,
		// The Plaid client's.
		"endpoint": true, "http_status": true, "request_id": true, "error_type": true, "error_code": true,
	}
	logged := func(req *http.Request) string {
		t.Helper()
		body, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		req.Body = io.NopCloser(strings.NewReader(string(body)))
		before := env.logs.Len()
		env.deliver(req)
		var text strings.Builder
		for _, entry := range env.logs.All()[before:] {
			for key := range entry.ContextMap() {
				require.True(t, allowed[key], "%q logs %q", entry.Message, key)
			}
			text.WriteString(renderEntry(t, entry))
		}
		require.NotEmpty(t, text.String(), "nothing was logged")
		for part := range strings.SplitSeq(req.Header.Get(plaid.WebhookVerificationHeader), ".") {
			if part != "" {
				require.NotContains(t, text.String(), part)
			}
		}
		require.NotContains(t, text.String(), "private")
		return text.String()
	}

	body := plaidtest.ItemWebhook(bank.itemID, plaid.WebhookCodeError, map[string]any{"private": "private", "account_id": "private"})
	for _, fault := range []plaidtest.WebhookFault{
		plaidtest.SignedByAnother, plaidtest.SignedWithHS256, plaidtest.SignedWithToken("private"), plaidtest.SignedUnderKeyID("private"),
		plaidtest.SignedAt(time.Unix(0, 0)), plaidtest.Altered, plaidtest.SignedClaim("iat", "private"),
	} {
		text := logged(env.plaid.NewWebhook(webhookURL, body, fault))
		require.NotContains(t, text, bank.itemID)
		require.NotContains(t, text, plaid.WebhookCodeError)
	}

	handled := func() *http.Request { return env.plaid.NewWebhook(webhookURL, body) }
	require.Contains(t, logged(handled()), bank.itemID)
	env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
	require.Contains(t, logged(handled()), plaid.CodeInternalServerError)
	env.failNext("GetLinks")
	logged(handled())
	logged(env.plaid.NewWebhook(webhookURL, map[string]any{"webhook_type": 7, "private": "private"}))
}
