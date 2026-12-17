//go:build plaidsandbox

package tests

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/plaid"
)

// sandboxSuite is what the Sandbox tests share: the stores, the Plaid keys,
// and the count of what was created at Plaid. Each test has a server, users, a
// clock and hooks of its own, so they run at once.
type sandboxSuite struct {
	deps serverDeps
	cfg  plaid.Config

	// direct is a client of the tests' own, to look at Plaid's side with. What
	// it does is in none of the servers' logs.
	direct  *plaid.Client
	sandbox *plaid.Sandbox

	items *sandboxItems
	// receiver gets the webhooks Plaid sends, nil when it cannot reach the
	// tests.
	receiver *sandboxWebhooks
}

func newSandboxSuite(t *testing.T, deps serverDeps, cfg plaid.Config, webhooks SandboxWebhookConfig) *sandboxSuite {
	t.Helper()
	require.Equal(t, plaid.SandboxBaseURL, cfg.BaseURL)
	direct, err := plaid.NewClient(zap.NewNop(), cfg)
	require.NoError(t, err)
	sandbox, err := plaid.NewSandbox(direct)
	require.NoError(t, err)
	return &sandboxSuite{deps: deps, cfg: cfg, direct: direct, sandbox: sandbox, items: &sandboxItems{}, receiver: newSandboxWebhooks(t, webhooks)}
}

// sandboxEnv is a server whose Plaid is the Sandbox.
type sandboxEnv struct {
	*serverEnv
	*sandboxSuite
	t *testing.T

	// secrets are the tokens this env's Items and answers had, none of which
	// may be in its logs.
	secrets *sandboxSecrets

	// inbox is where Plaid sends the webhooks of the Items the env creates, nil
	// for nowhere (see newWebhookEnv).
	inbox *sandboxInbox
}

func (s *sandboxSuite) newEnv(t *testing.T) *sandboxEnv {
	t.Helper()
	return s.newEnvWith(t, &testClock{now: time.Now()}, s.cfg)
}

// newEnvWith builds an env on a clock and with other Plaid settings. Its users
// and their links are any other env's of the suite with the same stores.
func (s *sandboxSuite) newEnvWith(t *testing.T, clock *testClock, cfg plaid.Config) *sandboxEnv {
	t.Helper()
	deps := s.deps
	deps.teardown = func() {} // the suite's, once every test is done

	secrets := &sandboxSecrets{}
	env := &sandboxEnv{sandboxSuite: s, t: t, secrets: secrets}
	env.serverEnv = newServerEnvOn(t, deps, clock, func(log *zap.Logger) plaid.API {
		client, err := plaid.NewClient(log, cfg)
		require.NoError(t, err)
		return &sandboxAPI{API: client, items: s.items, secrets: secrets}
	})

	// Calls end before the test binary is killed for taking too long, which
	// would skip every cleanup and leave the Items at Plaid.
	if deadline, ok := t.Deadline(); ok {
		ctx, cancel := context.WithDeadline(env.ctx, deadline.Add(-2*time.Minute))
		t.Cleanup(cancel)
		env.ctx = ctx
	}

	t.Cleanup(func() {
		secrets.add(cfg.Secret)
		for _, entry := range env.logs.All() {
			if secrets.in(renderEntry(t, entry)) {
				// Never what it is: this is logged.
				t.Errorf("log entry %q holds a token, or the secret", entry.Message)
			}
		}
	})
	return env
}

// sandboxSecrets are values no log may hold.
type sandboxSecrets struct {
	mu     sync.Mutex
	values []string
}

// add also adds what is left of a token without the prefix that names its
// kind, which is as much a secret as the whole.
func (s *sandboxSecrets) add(value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if parts := strings.SplitN(value, "-sandbox-", 2); len(parts) == 2 {
		value = parts[1]
	}
	s.values = append(s.values, value)
}

func (s *sandboxSecrets) in(text string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, value := range s.values {
		if strings.Contains(text, value) {
			return true
		}
	}
	return false
}

// sandboxAPI is the server's client, through which the suite learns the access
// token of an Item as the server does.
type sandboxAPI struct {
	plaid.API
	items   *sandboxItems
	secrets *sandboxSecrets
}

func (a *sandboxAPI) ExchangePublicToken(ctx context.Context, publicToken string) (*plaid.PublicTokenExchange, error) {
	exchange, err := a.API.ExchangePublicToken(ctx, publicToken)
	if err == nil {
		a.secrets.add(exchange.AccessToken)
		a.items.exchanged(publicToken, exchange)
	}
	return exchange, err
}

// CreateProcessorToken keeps the token as a secret too: the server returns it to
// its caller, and never logs it.
func (a *sandboxAPI) CreateProcessorToken(ctx context.Context, accessToken, accountID, processor string) (string, error) {
	token, err := a.API.CreateProcessorToken(ctx, accessToken, accountID, processor)
	if err == nil {
		a.secrets.add(token)
	}
	return token, err
}

// sandboxItems is every Item the suite created, and whether each is gone.
type sandboxItems struct {
	mu    sync.Mutex
	items []*sandboxItem

	// next is when the next one may be created (see sandboxCreatePace).
	next time.Time
}

// sandboxCreatePace is how far apart the suite creates Items. Plaid allows 50
// in a minute and refuses the rest (SANDBOX_PUBLIC_TOKEN_CREATE_LIMIT, observed
// on 2026-12-10). Evenly apart, no minute has more, whenever it begins, the
// last of a run and the first of the next included.
const sandboxCreatePace = 1250 * time.Millisecond

// waitToCreate returns when one more Item may be created.
func (s *sandboxItems) waitToCreate(ctx context.Context) error {
	s.mu.Lock()
	if now := time.Now(); s.next.Before(now) {
		s.next = now
	}
	at := s.next
	s.next = at.Add(sandboxCreatePace)
	s.mu.Unlock()

	select {
	case <-time.After(time.Until(at)):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// sandboxItem is an Item at Plaid, from the moment it is created until it is
// known to be gone.
type sandboxItem struct {
	institutionID string
	publicToken   string

	mu       sync.Mutex
	exchange *plaid.PublicTokenExchange
	gone     bool
}

func (s *sandboxItems) add(item *sandboxItem) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items = append(s.items, item)
}

func (s *sandboxItems) exchanged(publicToken string, exchange *plaid.PublicTokenExchange) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, item := range s.items {
		if item.publicToken == publicToken {
			item.mu.Lock()
			item.exchange = exchange
			item.mu.Unlock()
		}
	}
}

// report says what was created and removed, and fails the test unless all of
// it was.
func (s *sandboxItems) report(t *testing.T) {
	s.mu.Lock()
	defer s.mu.Unlock()
	gone := 0
	for _, item := range s.items {
		if item.gone {
			gone++
		} else {
			t.Errorf("an Item at %s may be left at Plaid", item.institutionID)
		}
	}
	t.Logf("created %d Items at Plaid; %d confirmed gone", len(s.items), gone)
}

// retrying makes a call of the suite's own again while it fails in a way that
// may pass. The server's are never retried: what it makes of a failure is what
// is tested.
func retrying[T any](ctx context.Context, call func(ctx context.Context) (T, error)) (T, error) {
	for wait := time.Second; ; wait *= 2 {
		out, err := call(ctx)
		if err == nil || !plaid.IsRetryable(err) || wait > 16*time.Second {
			return out, err
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return out, err
		}
	}
}

// create has a user go through Link at a bank, as Plaid's default test user
// when none is given. The Item is removed when the test ends, pass or fail,
// whatever became of it.
func (e *sandboxEnv) create(institutionID string, users ...plaid.SandboxUser) *sandboxItem {
	e.t.Helper()
	var (
		user    plaid.SandboxUser
		webhook string
	)
	if len(users) > 0 {
		user = users[0]
	}
	if e.inbox != nil {
		webhook = e.inbox.url
	}
	publicToken, err := retrying(e.ctx, func(ctx context.Context) (string, error) {
		if err := e.items.waitToCreate(ctx); err != nil {
			return "", err
		}
		return e.sandbox.CreatePublicTokenAs(ctx, institutionID, user, webhook)
	})
	require.NoError(e.t, err, "creating an Item at %s", institutionID)

	item := &sandboxItem{institutionID: institutionID, publicToken: publicToken}
	e.items.add(item)
	e.secrets.add(publicToken)
	e.t.Cleanup(func() {
		// The test's context may be over.
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := e.removeForGood(ctx, item); err != nil {
			e.t.Errorf("cleanup: removing an Item at %s: %v", institutionID, err)
		}
	})
	require.True(e.t, strings.HasPrefix(publicToken, tokenPrefixes[0]), "a public token of another shape than the log check looks for")
	return item
}

// createAll creates an Item at each bank, one after the other: which of two at
// one bank was made last decides which is kept.
func (e *sandboxEnv) createAll(institutionIDs ...string) []*sandboxItem {
	e.t.Helper()
	var items []*sandboxItem
	for _, id := range institutionIDs {
		items = append(items, e.create(id))
	}
	return items
}

// removeForGood removes an Item that may be gone already, and asks Plaid
// whether it is.
func (e *sandboxEnv) removeForGood(ctx context.Context, item *sandboxItem) error {
	accessToken, err := e.accessTokenOf(ctx, item)
	if err != nil {
		return err
	}
	_, err = retrying(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, e.direct.RemoveItem(ctx, accessToken)
	})
	if err != nil && !plaid.IsItemNotFound(err) {
		return err
	}
	_, err = retrying(ctx, func(ctx context.Context) (*plaid.Item, error) { return e.direct.GetItem(ctx, accessToken) })
	switch {
	case err == nil:
		return errors.New("it is still there")
	case !plaid.IsItemNotFound(err):
		return fmt.Errorf("asking whether it is gone: %w", err)
	}
	item.mu.Lock()
	item.gone = true
	item.mu.Unlock()
	return nil
}

// accessTokenOf returns an Item's access token, from the server's exchange of
// its public token or else from one of the suite's own, which takes nothing
// from the server: Plaid exchanges a public token again for the same.
func (e *sandboxEnv) accessTokenOf(ctx context.Context, item *sandboxItem) (string, error) {
	item.mu.Lock()
	defer item.mu.Unlock()
	if item.exchange == nil {
		exchange, err := retrying(ctx, func(ctx context.Context) (*plaid.PublicTokenExchange, error) {
			return e.direct.ExchangePublicToken(ctx, item.publicToken)
		})
		if err != nil {
			return "", err
		}
		item.exchange = exchange
	}
	e.secrets.add(item.exchange.AccessToken)
	return item.exchange.AccessToken, nil
}

func (e *sandboxEnv) mustAccessToken(item *sandboxItem) string {
	e.t.Helper()
	accessToken, err := e.accessTokenOf(e.ctx, item)
	require.NoError(e.t, err)
	require.True(e.t, strings.HasPrefix(accessToken, tokenPrefixes[1]), "an access token of another shape than the log check looks for")
	return accessToken
}

// What others do to an Item at Plaid.

// resetLogin has the bank ask the user to sign in again.
func (e *sandboxEnv) resetLogin(item *sandboxItem) {
	e.t.Helper()
	accessToken := e.mustAccessToken(item)
	_, err := retrying(e.ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, e.sandbox.ResetLogin(ctx, accessToken)
	})
	require.NoError(e.t, err)
}

// removeAtPlaid removes an Item with the server knowing nothing of it, as the
// user can.
func (e *sandboxEnv) removeAtPlaid(item *sandboxItem) {
	e.t.Helper()
	accessToken := e.mustAccessToken(item)
	_, err := retrying(e.ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, e.direct.RemoveItem(ctx, accessToken)
	})
	require.NoError(e.t, err)
}

// What Plaid says of an Item.

func (e *sandboxEnv) requireAtPlaid(items ...*sandboxItem) {
	e.t.Helper()
	for _, item := range items {
		accessToken := e.mustAccessToken(item)
		_, err := retrying(e.ctx, func(ctx context.Context) (*plaid.Item, error) { return e.direct.GetItem(ctx, accessToken) })
		require.NoError(e.t, err, "the Item at %s is not at Plaid", item.institutionID)
	}
}

func (e *sandboxEnv) requireGone(items ...*sandboxItem) {
	e.t.Helper()
	for _, item := range items {
		accessToken := e.mustAccessToken(item)
		_, err := retrying(e.ctx, func(ctx context.Context) (*plaid.Item, error) { return e.direct.GetItem(ctx, accessToken) })
		require.True(e.t, plaid.IsItemNotFound(err), "the Item at %s is still at Plaid: %v", item.institutionID, err)
	}
}

func (e *sandboxEnv) accountsAtPlaid(item *sandboxItem) *plaid.Accounts {
	e.t.Helper()
	accessToken := e.mustAccessToken(item)
	accounts, err := retrying(e.ctx, func(ctx context.Context) (*plaid.Accounts, error) {
		return e.direct.GetAccounts(ctx, accessToken)
	})
	require.NoError(e.t, err)
	return accounts
}

// requireAsAtPlaid requires a link to show what Plaid reports of the Item, read
// here apart from the server: the bank, every checking and savings account in
// US dollars and no other, and when the consent ends.
func (e *sandboxEnv) requireAsAtPlaid(item *sandboxItem, link *bankplaidpb.BankLink) {
	e.t.Helper()
	institution, err := retrying(e.ctx, func(ctx context.Context) (*plaid.Institution, error) {
		return e.direct.GetInstitution(ctx, item.institutionID)
	})
	require.NoError(e.t, err)
	require.Equal(e.t, item.institutionID, link.Institution.Id)
	require.Equal(e.t, institution.Name, link.Institution.Name)

	type account struct{ name, mask, kind string }
	var want, got []account
	plaidSays := e.accountsAtPlaid(item)
	for _, a := range plaidSays.Accounts {
		kind := map[string]bankplaidpb.AccountType{
			"checking": bankplaidpb.AccountType_ACCOUNT_TYPE_CHECKING,
			"savings":  bankplaidpb.AccountType_ACCOUNT_TYPE_SAVINGS,
		}[a.Subtype]
		if a.Type != plaid.AccountTypeDepository || kind == 0 || a.Balances.ISOCurrencyCode != "USD" {
			continue
		}
		name := a.Name
		if name == "" {
			name = a.OfficialName
		}
		if characters := []rune(name); len(characters) > 256 {
			name = string(characters[:256])
		}
		want = append(want, account{name, a.Mask, kind.String()})
	}
	seen := make(map[string]bool)
	for _, a := range link.Accounts {
		got = append(got, account{a.Name, a.Mask, a.AccountType.String()})
		require.False(e.t, seen[string(a.Id.Value)], "two accounts with one id")
		seen[string(a.Id.Value)] = true
	}
	require.NotEmpty(e.t, want)
	require.Equal(e.t, want, got)

	if ends := plaidSays.Item.ConsentExpirationTime; ends != nil {
		requireTime(e.t, *ends, link.RelinkBy.AsTime())
	} else {
		require.Nil(e.t, link.RelinkBy)
	}
}

// exhaustReads reads an Item until Plaid limits it. Plaid allows 100 reads of
// an Item in each minute of the clock, whenever in it they come (observed on
// 2026-12-10), so the Item stays limited until the minute is over. It is done
// early enough in one to leave the test 15 seconds at the least.
func (e *sandboxEnv) exhaustReads(item *sandboxItem) {
	e.t.Helper()
	accessToken := e.mustAccessToken(item)
	if into := time.Duration(time.Now().Second()) * time.Second; into > 35*time.Second {
		time.Sleep(time.Minute - into + time.Second)
	}

	limited := false
	for calls := 0; !limited && calls < 200; calls += 25 {
		errs := make([]error, 25)
		var fs []func()
		for i := range errs {
			fs = append(fs, func() { _, errs[i] = e.direct.GetAccounts(e.ctx, accessToken) })
		}
		together(fs...)
		for _, err := range errs {
			limited = limited || plaid.IsRateLimited(err)
		}
	}
	require.True(e.t, limited, "Plaid never limited the reads")
	require.Less(e.t, time.Now().Second(), 45, "reading took too long to leave the test its time")
}

// sandboxLink is a bank a user linked at the Sandbox.
type sandboxLink struct {
	item *sandboxItem
	key  bankplaid.IdempotencyKey
	link *bankplaidpb.BankLink
}

// linkItem links the bank of an Item, under a key of its own.
func (e *sandboxEnv) linkItem(u testUser, item *sandboxItem) sandboxLink {
	e.t.Helper()
	l := sandboxLink{item: item, key: newKey()}
	l.link = e.mustComplete(u, l.key, item.publicToken, completeOK)
	return l
}

// link has a user link a bank, from Link to the answer.
func (e *sandboxEnv) link(u testUser, institutionID string, users ...plaid.SandboxUser) sandboxLink {
	e.t.Helper()
	return e.linkItem(u, e.create(institutionID, users...))
}

// mustComplete is requireCompletes, which any env has, failing this test.
func (e *sandboxEnv) mustComplete(u testUser, key bankplaid.IdempotencyKey, publicToken string, want bankplaidpb.CompleteBankLinkResponse_Result) *bankplaidpb.BankLink {
	e.t.Helper()
	return e.requireCompletes(u, key, publicToken, want)
}

// requireStarts requires StartBankLink to answer want, with a link token
// exactly when that is OK, and returns the token.
func (e *sandboxEnv) requireStarts(u testUser, want bankplaidpb.StartBankLinkResponse_Result) string {
	e.t.Helper()
	resp, err := e.startLink(u)
	require.NoError(e.t, err)
	require.Equal(e.t, want.String(), resp.Result.String())
	require.Equal(e.t, want == bankplaidpb.StartBankLinkResponse_OK, resp.LinkToken != "")
	if resp.LinkToken != "" {
		e.secrets.add(resp.LinkToken)
	}
	return resp.LinkToken
}

// requireIssued requires a link token to be one Plaid issued, for the platform
// and by Flipcash's policy, and to have as long to live as Plaid gives one.
func (e *sandboxEnv) requireIssued(linkToken string, platform commonpb.Platform, lifetime time.Duration) *plaid.LinkTokenDetails {
	e.t.Helper()
	require.True(e.t, strings.HasPrefix(linkToken, tokenPrefixes[2]), "a link token of another shape than the log check looks for")
	e.secrets.add(linkToken)
	details, err := retrying(e.ctx, func(ctx context.Context) (*plaid.LinkTokenDetails, error) {
		return e.sandbox.GetLinkToken(ctx, linkToken)
	})
	require.NoError(e.t, err)
	require.True(e.t, linkToken == details.LinkToken, "another token than asked about")
	require.Equal(e.t, e.cfg.Link.ClientName, details.Metadata.ClientName)
	require.Equal(e.t, []string{"US"}, details.Metadata.CountryCodes)
	require.ElementsMatch(e.t, []string{"checking", "savings"}, details.Metadata.AccountFilters.Depository.AccountSubtypes)
	if platform == commonpb.Platform_APPLE {
		require.Equal(e.t, e.cfg.Link.RedirectURI, details.Metadata.RedirectURI)
	} else {
		require.Empty(e.t, details.Metadata.RedirectURI)
	}
	require.WithinDuration(e.t, time.Now().Add(lifetime), details.Expiration, 5*time.Minute)
	return details
}
