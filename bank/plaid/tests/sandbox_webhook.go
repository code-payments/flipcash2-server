//go:build plaidsandbox

package tests

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/plaid"
)

// SandboxWebhookConfig is how Plaid reaches the tests. The tests that need it to
// are skipped unless both are set.
type SandboxWebhookConfig struct {
	// URL is a public address, without a trailing slash, that forwards to
	// Listen.
	URL string
	// Listen is the local address the tests listen on.
	Listen string
}

// sandboxWebhooks receives the webhooks of a run, each test's at a path of its
// own.
type sandboxWebhooks struct {
	url string
	// ready is the path that says the listener is reached.
	ready string

	mu      sync.Mutex
	inboxes map[string]*sandboxInbox
}

// newSandboxWebhooks listens for webhooks until t ends, and returns once the
// public address reaches the listener. It is nil when cfg is not set.
func newSandboxWebhooks(t *testing.T, cfg SandboxWebhookConfig) *sandboxWebhooks {
	t.Helper()
	if cfg.URL == "" || cfg.Listen == "" {
		return nil
	}
	w := &sandboxWebhooks{url: cfg.URL, ready: uuid.NewString(), inboxes: make(map[string]*sandboxInbox)}
	listener, err := net.Listen("tcp", cfg.Listen)
	require.NoError(t, err)
	server := &http.Server{Handler: w, ReadTimeout: 10 * time.Second}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("listening for webhooks: %v", err)
		}
	})

	client := &http.Client{Timeout: 5 * time.Second}
	reached := func() error {
		resp, err := client.Get(w.url + "/" + w.ready)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if body, err := io.ReadAll(io.LimitReader(resp.Body, 1024)); err != nil || string(body) != w.ready {
			return errors.New("something else answers there: " + resp.Status)
		}
		return nil
	}
	for tries := 0; ; tries++ {
		err := reached()
		if err == nil {
			return w
		}
		require.Less(t, tries, 30, "%s does not reach %s: %v", cfg.URL, cfg.Listen, err)
		time.Sleep(time.Second)
	}
}

// ServeHTTP goes by the last element of the path only, since what forwards here
// may add to the front of it or not.
func (w *sandboxWebhooks) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	name := path.Base(r.URL.Path)
	if name == w.ready {
		_, _ = io.WriteString(rw, w.ready)
		return
	}
	w.mu.Lock()
	inbox := w.inboxes[name]
	w.mu.Unlock()
	if inbox == nil {
		http.NotFound(rw, r)
		return
	}
	inbox.receive(rw, r)
}

// sandboxInbox hands the webhooks of one test to its server, and keeps them.
type sandboxInbox struct {
	t       *testing.T
	url     string
	handler http.Handler
	secrets *sandboxSecrets

	// open is held while a webhook is being handled, and is taken to close the
	// inbox: what comes after the test is over must not reach its server.
	open   sync.RWMutex
	closed bool

	mu       sync.Mutex
	received []*sandboxWebhook
}

// sandboxWebhook is a webhook Plaid sent, and how the server answered. The token
// and body are for replaying it, and are never to be logged.
type sandboxWebhook struct {
	*plaid.Webhook
	token    string
	body     []byte
	at       time.Time
	answered int
	// taken is set once a test has waited for it.
	taken bool
}

func (b *sandboxInbox) receive(w http.ResponseWriter, r *http.Request) {
	b.open.RLock()
	defer b.open.RUnlock()
	if b.closed {
		return // with a 200, so Plaid does not send it again
	}
	at := time.Now()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	token := r.Header.Get(plaid.WebhookVerificationHeader)
	b.secrets.add(token)

	r.Body = io.NopCloser(bytes.NewReader(body))
	answer := httptest.NewRecorder()
	b.handler.ServeHTTP(answer, r)
	for name, values := range answer.Header() {
		w.Header()[name] = values
	}
	w.WriteHeader(answer.Code)
	_, _ = w.Write(answer.Body.Bytes())

	webhook, err := plaid.ParseWebhook(body)
	if err != nil {
		b.t.Errorf("plaid sent a webhook that is none: %v", err)
		return
	}
	b.t.Logf("plaid sent %s %s; answered %d in %v", webhook.Type, webhook.Code, answer.Code, time.Since(at).Round(time.Millisecond))
	b.mu.Lock()
	defer b.mu.Unlock()
	b.received = append(b.received, &sandboxWebhook{Webhook: webhook, token: token, body: body, at: at, answered: answer.Code})
}

func (b *sandboxInbox) close() {
	b.open.Lock()
	defer b.open.Unlock()
	b.closed = true
}

func (b *sandboxInbox) take(webhookType, code string) *sandboxWebhook {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, w := range b.received {
		if !w.taken && w.Type == webhookType && w.Code == code {
			w.taken = true
			return w
		}
	}
	return nil
}

// newWebhookEnv builds an env whose server gets the webhooks of the Items the
// env creates. Its clock runs, since webhooks are as old as they are.
func (s *sandboxSuite) newWebhookEnv(t *testing.T) *sandboxEnv {
	t.Helper()
	if s.receiver == nil {
		t.Skip("PLAID_WEBHOOK_URL must be a public address that forwards to the local one in PLAID_WEBHOOK_LISTEN, for Plaid to send webhooks to")
	}
	name := uuid.NewString()
	inbox := &sandboxInbox{t: t, url: s.receiver.url + "/" + name}
	cfg := s.cfg
	cfg.Link.Webhook = inbox.url
	now := time.Now()
	e := s.newEnvWith(t, &testClock{now: now, started: now}, cfg)
	inbox.handler, inbox.secrets = e.webhooks, e.secrets
	e.inbox = inbox

	s.receiver.mu.Lock()
	s.receiver.inboxes[name] = inbox
	s.receiver.mu.Unlock()
	t.Cleanup(inbox.close)
	return e
}

// fire has Plaid send a webhook about an Item. Nothing about the Item changes.
func (e *sandboxEnv) fire(item *sandboxItem, webhookType, code string) {
	e.t.Helper()
	accessToken := e.mustAccessToken(item)
	_, err := retrying(e.ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, e.sandbox.FireWebhook(ctx, accessToken, webhookType, code)
	})
	require.NoError(e.t, err, "firing %s %s", webhookType, code)
}

// requireArrives waits for the next webhook of a kind that no one has waited
// for yet, requires the server to have answered it so, and returns it.
func (e *sandboxEnv) requireArrives(answered int, webhookType, code string) *sandboxWebhook {
	e.t.Helper()
	for deadline := time.Now().Add(3 * time.Minute); time.Now().Before(deadline) && e.ctx.Err() == nil; time.Sleep(50 * time.Millisecond) {
		if w := e.inbox.take(webhookType, code); w != nil {
			require.Equal(e.t, answered, w.answered, "%s %s", webhookType, code)
			return w
		}
	}
	require.FailNow(e.t, "plaid did not send it", "%s %s", webhookType, code)
	return nil
}

// fireItem fires a webhook of type ITEM, and waits for it to be handled.
func (e *sandboxEnv) fireItem(item *sandboxItem, code string) *sandboxWebhook {
	e.t.Helper()
	e.fire(item, plaid.WebhookTypeItem, code)
	return e.requireArrives(http.StatusOK, plaid.WebhookTypeItem, code)
}

// replay has the server answer a webhook again, with the body given, and
// returns the status.
func (e *sandboxEnv) replay(w *sandboxWebhook, body []byte) int {
	e.t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
	req.Header.Set(plaid.WebhookVerificationHeader, w.token)
	return e.deliver(req)
}

// testSandbox_WebhookCodes has Plaid send every webhook it can be had to, which
// the server verifies with Plaid's key.
func testSandbox_WebhookCodes(t *testing.T, s *sandboxSuite) {
	e := s.newWebhookEnv(t)
	u := e.newUser()
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
	// Chase's, since Plaid sends USER_ACCOUNT_REVOKED for a few banks only.
	bank := e.link(u, sandboxTANBank)

	for _, code := range []string{
		plaid.WebhookCodeLoginRepaired, plaid.WebhookCodeConsentUpdated, plaid.WebhookCodeUserPermissionRevoked, plaid.WebhookCodeUserAccountRevoked,
	} {
		reads := e.count("GetAccounts")
		sent := e.fireItem(bank.item, code)
		require.Equal(t, bank.item.exchange.ItemID, sent.ItemID)
		require.Equal(t, reads+1, e.count("GetAccounts"), "%s: the link was not read", code)
		if code == plaid.WebhookCodeUserAccountRevoked {
			t.Logf("plaid named an account: %t; one the link holds, which it still returns: %t", sent.AccountID != "",
				e.logs.FilterMessageSnippet("still returns an account").Len() > 0)
		}
	}
	// Nothing had happened to the Item, and nothing is shown to have.
	requireProtoEqual(t, bank.link, e.mustListOne(u))

	e.requireNothingLearned(u, func() {
		// Meant for banks in Europe, and one nothing is done about.
		e.fireItem(bank.item, "PENDING_EXPIRATION")
		e.fire(bank.item, plaid.WebhookTypeAuth, plaid.WebhookCodeDefaultUpdate)
		e.requireArrives(http.StatusOK, plaid.WebhookTypeAuth, plaid.WebhookCodeDefaultUpdate)
	})
	require.Equal(t, 1, e.logs.FilterMessageSnippet("numbers of a linked bank account").FilterLevelExact(zapcore.WarnLevel).Len())

	e.fireItem(bank.item, plaid.WebhookCodePendingDisconnect)
	require.NotNil(t, e.storedLink(u).DisconnectsAt)

	// The keys are held: there were seven webhooks.
	asked := e.count("GetWebhookVerificationKey")
	t.Logf("plaid was asked for a key %d times", asked)
	require.Less(t, asked, 4)
}

// testSandbox_WebhookLoginRequired checks that a link that breaks is shown as
// broken by the webhook Plaid sends of itself, with no one asking about it.
func testSandbox_WebhookLoginRequired(t *testing.T, s *sandboxSuite) {
	e := s.newWebhookEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)

	e.resetLogin(bank.item)
	sent := e.requireArrives(http.StatusOK, plaid.WebhookTypeItem, plaid.WebhookCodeError)
	stored := e.storedLink(u)
	require.NotNil(t, stored.ItemError)
	require.Equal(t, plaid.CodeItemLoginRequired, stored.ItemError.ErrorCode)
	requireAction(t, bankplaidpb.BankLink_RECONNECT, e.mustListOne(u))

	// Coming twice, it changes nothing.
	require.Equal(t, http.StatusOK, e.replay(sent, sent.body))
	requireAction(t, bankplaidpb.BankLink_RECONNECT, e.mustListOne(u))
}

// testSandbox_WebhookLoginRepaired checks that a link shown as broken is shown
// as working once Plaid says it is. The Item was never broken, since only Link
// repairs one: the store is made to say it was.
func testSandbox_WebhookLoginRepaired(t *testing.T, s *sandboxSuite) {
	e := s.newWebhookEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	stored := e.storedLink(u)
	_, _, err := e.store.RecordRead(e.ctx, u.id, stored.ID, &bankplaid.LinkRead{
		ItemID: stored.ItemID, StartedAt: e.clock.Now(),
		ItemError: &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLoginRequired},
	})
	require.NoError(t, err)

	e.fireItem(bank.item, plaid.WebhookCodeLoginRepaired)
	require.Nil(t, e.storedLink(u).ItemError)
	requireProtoEqual(t, bank.link, e.mustListOne(u))
}

// testSandbox_WebhookDisconnect checks that the user is asked to renew a link
// Plaid announces it will disconnect, by when it says, until they have.
func testSandbox_WebhookDisconnect(t *testing.T, s *sandboxSuite) {
	e := s.newWebhookEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	require.Nil(t, bank.link.RelinkBy)

	sent := e.fireItem(bank.item, plaid.WebhookCodePendingDisconnect)
	announced := e.storedLink(u).DisconnectsAt
	require.NotNil(t, announced)
	t.Logf("plaid gave the reason %q, and a time: %t; the link is to be disconnected in %v", sent.Reason, sent.DisconnectTime != nil, time.Until(*announced).Round(time.Hour))
	if sent.DisconnectTime != nil {
		requireTime(t, *sent.DisconnectTime, *announced)
	}
	require.WithinDuration(t, time.Now().Add(7*24*time.Hour), *announced, 24*time.Hour)
	listed := e.mustListOne(u)
	requireAction(t, bankplaidpb.BankLink_RENEW, listed)
	requireRelinkBy(t, announced, listed)

	// Each one fired is announced anew, and the last counts.
	again := e.fireItem(bank.item, plaid.WebhookCodePendingDisconnect)
	if again.DisconnectTime != nil {
		requireTimePtr(t, again.DisconnectTime, e.storedLink(u).DisconnectsAt)
	}

	updated := e.requireUpdated(u, bank.link.Id)
	requireProtoEqual(t, bank.link, updated)
	requireProtoEqual(t, bank.link, e.mustListOne(u))
}

// testSandbox_WebhookConsentUpdated checks that the end of the user's consent
// follows Plaid's. What moved it is the store, made to hold another than the
// Item has.
func testSandbox_WebhookConsentUpdated(t *testing.T, s *sandboxSuite) {
	e := s.newWebhookEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxConsentBanks[0])
	require.NotNil(t, bank.link.RelinkBy)
	stored := e.storedLink(u)
	soon := time.Now().Add(24 * time.Hour)
	_, _, err := e.store.RecordRead(e.ctx, u.id, stored.ID, &bankplaid.LinkRead{ItemID: stored.ItemID, StartedAt: e.clock.Now(), ConsentExpiresAt: &soon})
	require.NoError(t, err)
	requireAction(t, bankplaidpb.BankLink_RENEW, e.mustListOne(u))

	e.fireItem(bank.item, plaid.WebhookCodeConsentUpdated)
	requireProtoEqual(t, bank.link, e.mustListOne(u))
	e.requireAsAtPlaid(bank.item, bank.link)

	// A disconnect announced for before then counts instead.
	sent := e.fireItem(bank.item, plaid.WebhookCodePendingDisconnect)
	listed := e.mustListOne(u)
	if sent.Reason == plaid.DisconnectReasonConsent {
		requireProtoEqual(t, bank.link, listed)
	} else {
		requireAction(t, bankplaidpb.BankLink_RENEW, listed)
		requireRelinkBy(t, e.storedLink(u).DisconnectsAt, listed)
	}
}

// testSandbox_WebhookReplayed checks that a webhook of Plaid's is refused once
// anything about it has changed, or it is old.
func testSandbox_WebhookReplayed(t *testing.T, s *sandboxSuite) {
	e := s.newWebhookEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	sent := e.fireItem(bank.item, plaid.WebhookCodeLoginRepaired)
	require.Equal(t, http.StatusOK, e.replay(sent, sent.body))

	e.requireNothingLearned(u, func() {
		for _, i := range []int{0, len(sent.body) / 2, len(sent.body) - 1} {
			changed := bytes.Clone(sent.body)
			changed[i] ^= 1
			require.Equal(t, http.StatusUnauthorized, e.replay(sent, changed))
		}
		require.Equal(t, http.StatusUnauthorized, e.replay(sent, append(bytes.Clone(sent.body), '\n')))

		e.clock.Advance(6 * time.Minute)
		require.Equal(t, http.StatusUnauthorized, e.replay(sent, sent.body))
	})
	refused := e.logs.FilterMessage("Refused a plaid webhook").All()
	require.Len(t, refused, 5)
	require.True(t, strings.Contains(renderEntry(t, refused[0]), "another body"))
	require.True(t, strings.Contains(renderEntry(t, refused[4]), "too old"))
}

// testSandbox_WebhookNotOurs checks that a webhook about an Item this server
// never linked, which Plaid signs all the same, is done nothing about.
func testSandbox_WebhookNotOurs(t *testing.T, s *sandboxSuite) {
	e := s.newWebhookEnv(t)
	item := e.create(sandboxBank)
	for _, code := range []string{plaid.WebhookCodeUserPermissionRevoked, plaid.WebhookCodePendingDisconnect} {
		e.fireItem(item, code)
	}
	require.Equal(t, 2, e.count("GetConnection"))
	for _, method := range []string{"GetLinks", "GetAccounts", "RecordRead", "RecordDisconnect", "RemoveLink"} {
		require.Zero(t, e.count(method), method)
	}
	requireNoConnection(t, e.store, item.exchange.ItemID)
}

// testSandbox_WebhookSentAgain checks that a webhook the server could not handle
// comes again, and is then handled. Plaid goes on for 24 hours and a signature is
// good for 5 minutes, so what comes late is of use only because Plaid signs it
// anew, which its docs do not say.
func testSandbox_WebhookSentAgain(t *testing.T, s *sandboxSuite) {
	e := s.newWebhookEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)

	e.failNext("GetConnection")
	e.fire(bank.item, plaid.WebhookTypeItem, plaid.WebhookCodePendingDisconnect)
	first := e.requireArrives(http.StatusServiceUnavailable, plaid.WebhookTypeItem, plaid.WebhookCodePendingDisconnect)
	require.Nil(t, e.storedLink(u).DisconnectsAt)

	again := e.requireArrives(http.StatusOK, plaid.WebhookTypeItem, plaid.WebhookCodePendingDisconnect)
	require.NotNil(t, e.storedLink(u).DisconnectsAt)
	require.True(t, bytes.Equal(first.body, again.body), "it was sent again with another body")
	later, signedLater := again.at.Sub(first.at), again.signedAt(t).Sub(first.signedAt(t))
	t.Logf("plaid sent it again after %v, signed %v later", later.Round(time.Second), signedLater)
	require.InDelta(t, later.Seconds(), signedLater.Seconds(), 5, "it was not signed anew")
}

func (w *sandboxWebhook) signedAt(t *testing.T) time.Time {
	t.Helper()
	var claims jwt.RegisteredClaims
	_, _, err := jwt.NewParser().ParseUnverified(w.token, &claims)
	require.True(t, err == nil && claims.IssuedAt != nil, "a signature that cannot be read")
	return claims.IssuedAt.Time
}
