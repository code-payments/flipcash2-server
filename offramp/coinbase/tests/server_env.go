package tests

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/auth"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	bankplaid_memory "github.com/code-payments/flipcash2-server/bank/plaid/memory"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/offramp/coinbase"
	"github.com/code-payments/flipcash2-server/plaid/plaidtest"
	"github.com/code-payments/flipcash2-server/testutil"
)

// serverDeps is what a driver gives the suite to build servers on. The store is
// emptied by teardown when an env ends, so one env at a time.
type serverDeps struct {
	accounts account.Store
	store    coinbase.Store
	teardown func()
}

// serverEnv is an Offramp server to call as a client does, over gRPC, on the
// store under test, with bank linking's Links over its in-memory store and a
// fake of Plaid. Banks are linked in bank linking's store, as CompleteBankLink
// links them, since nothing here calls Plaid.
type serverEnv struct {
	t   *testing.T
	ctx context.Context

	accounts *staffAccounts
	// store is the store under test and banks bank linking's, as they are, to
	// set up and look into what the server did. The server's fail as failures
	// say.
	store    coinbase.Store
	banks    bankplaid.Store
	failures *failures
	links    *bankplaid.Links

	authz       auth.Authorizer
	requesterIP *testResolver
	userAgents  *userAgents
	clock       *testClock
	log         *zap.Logger
	logs        *observer.ObservedLogs

	// client calls a server on testConfig; serve starts one on another.
	client offrampcoinbasepb.OfframpClient
}

// testAchVersion and testAchText are the ACH authorization the servers of
// these tests hold: placeholders, not any real text or version.
const (
	testAchVersion = "test-ach-version-1"
	testAchText    = "Placeholder ACH authorization text for tests."
)

// testConfig is the config of an env's client's server: the placeholder text,
// and no limits.
func testConfig() coinbase.Config {
	return coinbase.Config{AchAuthorization: coinbase.AchAuthorization{VersionID: testAchVersion, Text: testAchText}}
}

// defaultRequesterIP is the address the env's resolver gives unless a test
// sets another: one of the range set aside for documentation.
var defaultRequesterIP = netip.MustParseAddr("203.0.113.7")

// newServerEnv builds an env on the driver's store.
//
// Whatever a test does with it, nothing logged at any level may hold an IP
// address or a user agent a request came with, which is checked when the test
// ends.
func newServerEnv(t *testing.T, deps serverDeps) *serverEnv {
	t.Helper()

	// Everything the process logs is observed, at every level: the server and
	// what sees a request before its handler does.
	observed, logs := observer.New(zapcore.DebugLevel)
	log := zap.New(zapcore.NewTee(zaptest.NewLogger(t).Core(), observed))

	clock := &testClock{now: time.Now().UTC().Truncate(time.Second).Add(123_456_789 * time.Nanosecond)}
	fake := plaidtest.NewServer(plaidtest.WithClock(clock.Now))
	t.Cleanup(fake.Close)

	env := &serverEnv{
		t:           t,
		ctx:         context.Background(),
		accounts:    newStaffAccounts(deps.accounts),
		store:       deps.store,
		banks:       bankplaid_memory.NewInMemory(),
		failures:    &failures{next: make(map[string]int)},
		requesterIP: &testResolver{addr: defaultRequesterIP},
		userAgents:  &userAgents{},
		clock:       clock,
		log:         log,
		logs:        logs,
	}
	env.authz = account.NewAuthorizer(log, env.accounts, auth.NewKeyPairAuthenticator(log))
	env.links = bankplaid.NewLinks(
		log,
		&failingBanks{Store: env.banks, failures: env.failures},
		bankplaid_memory.NewTokenCipher(),
		fake.NewClient(log),
		bankplaid.WithClock(clock.Now),
	)
	env.client = env.serve(testConfig())

	t.Cleanup(deps.teardown)
	t.Cleanup(func() { env.requireNothingSensitiveLogged() })
	return env
}

// newServer builds a server on the env's store and links with the config.
func (e *serverEnv) newServer(config coinbase.Config) (*coinbase.Server, error) {
	return coinbase.NewServer(
		e.log,
		e.authz,
		e.accounts,
		&failingStore{Store: e.store, failures: e.failures},
		e.links,
		e.requesterIP.resolve,
		config,
		coinbase.WithClock(e.clock.Now),
	)
}

// serve starts a server with the config, and returns a client of it.
func (e *serverEnv) serve(config coinbase.Config) offrampcoinbasepb.OfframpClient {
	e.t.Helper()
	server, err := e.newServer(config)
	require.NoError(e.t, err)
	cc := testutil.RunGRPCServer(e.t, e.log,
		testutil.WithService(func(s *grpc.Server) { offrampcoinbasepb.RegisterOfframpServer(s, server) }),
		testutil.WithUnaryServerInterceptor(e.userAgents.intercept),
	)
	return offrampcoinbasepb.NewOfframpClient(cc)
}

// in is the env for a subtest, which fails that and not the test it is in. It
// is the same server and store, so each subtest is to have users of its own.
func (e *serverEnv) in(t *testing.T) *serverEnv {
	sub := *e
	sub.t = t
	t.Cleanup(e.failures.clear)
	t.Cleanup(e.userAgents.reset)
	t.Cleanup(e.requesterIP.reset)
	return &sub
}

// testClock is a clock that stands still unless advanced.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type testUser struct {
	id      *commonpb.UserId
	keyPair model.KeyPair
}

// newUser is a user who may use every RPC: registered, and staff.
func (e *serverEnv) newUser() testUser {
	e.t.Helper()
	u := testUser{id: model.MustGenerateUserID(), keyPair: model.MustGenerateKeyPair()}
	_, err := e.accounts.Bind(e.ctx, u.id, u.keyPair.Proto())
	require.NoError(e.t, err)
	e.accounts.setStaff(u.id, true)
	return u
}

// The RPCs, as a client calls them, on the env's client or another.

func (e *serverEnv) getOptionsOn(client offrampcoinbasepb.OfframpClient, u testUser) (*offrampcoinbasepb.GetPayoutOptionsResponse, error) {
	req := &offrampcoinbasepb.GetPayoutOptionsRequest{}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return client.GetPayoutOptions(e.ctx, req)
}

func (e *serverEnv) getOptions(u testUser) (*offrampcoinbasepb.GetPayoutOptionsResponse, error) {
	return e.getOptionsOn(e.client, u)
}

// mustGetOptionsOn requires GetPayoutOptions to answer OK, and returns the
// options.
func (e *serverEnv) mustGetOptionsOn(client offrampcoinbasepb.OfframpClient, u testUser) *offrampcoinbasepb.PayoutOptions {
	e.t.Helper()
	resp, err := e.getOptionsOn(client, u)
	require.NoError(e.t, err)
	require.Equal(e.t, offrampcoinbasepb.GetPayoutOptionsResponse_OK.String(), resp.Result.String())
	require.NotNil(e.t, resp.PayoutOptions)
	return resp.PayoutOptions
}

func (e *serverEnv) mustGetOptions(u testUser) *offrampcoinbasepb.PayoutOptions {
	e.t.Helper()
	return e.mustGetOptionsOn(e.client, u)
}

func (e *serverEnv) authorize(u testUser, versionID string) (*offrampcoinbasepb.AuthorizeAchResponse, error) {
	req := &offrampcoinbasepb.AuthorizeAchRequest{VersionId: versionID}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return e.client.AuthorizeAch(e.ctx, req)
}

// requireAuthorized requires AuthorizeAch of the env's version to answer want.
func (e *serverEnv) requireAuthorized(u testUser, want offrampcoinbasepb.AuthorizeAchResponse_Result) {
	e.t.Helper()
	resp, err := e.authorize(u, testAchVersion)
	require.NoError(e.t, err)
	require.Equal(e.t, want.String(), resp.Result.String())
}

func (e *serverEnv) getPayout(u testUser, id []byte) (*offrampcoinbasepb.GetPayoutStatusResponse, error) {
	req := &offrampcoinbasepb.GetPayoutStatusRequest{Id: &offrampcoinbasepb.PayoutId{Value: id}}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return e.client.GetPayoutStatus(e.ctx, req)
}

// mustGetPayout requires GetPayoutStatus to answer OK, and returns the payout.
func (e *serverEnv) mustGetPayout(u testUser, id coinbase.PayoutID) *offrampcoinbasepb.Payout {
	e.t.Helper()
	resp, err := e.getPayout(u, id[:])
	require.NoError(e.t, err)
	require.Equal(e.t, offrampcoinbasepb.GetPayoutStatusResponse_OK.String(), resp.Result.String())
	require.NotNil(e.t, resp.Payout)
	return resp.Payout
}

// requirePayoutNotFound requires GetPayoutStatus to answer NOT_FOUND.
func (e *serverEnv) requirePayoutNotFound(u testUser, id []byte) {
	e.t.Helper()
	resp, err := e.getPayout(u, id)
	require.NoError(e.t, err)
	require.Equal(e.t, offrampcoinbasepb.GetPayoutStatusResponse_NOT_FOUND.String(), resp.Result.String())
	require.Nil(e.t, resp.Payout)
}

func (e *serverEnv) list(u testUser, options *commonpb.QueryOptions) (*offrampcoinbasepb.ListPayoutsResponse, error) {
	req := &offrampcoinbasepb.ListPayoutsRequest{QueryOptions: options}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return e.client.ListPayouts(e.ctx, req)
}

// mustList requires ListPayouts to answer OK, with a paging token exactly when
// it has more, and returns the page.
func (e *serverEnv) mustList(u testUser, options *commonpb.QueryOptions) *offrampcoinbasepb.ListPayoutsResponse {
	e.t.Helper()
	resp, err := e.list(u, options)
	require.NoError(e.t, err)
	require.Equal(e.t, offrampcoinbasepb.ListPayoutsResponse_OK.String(), resp.Result.String())
	require.Equal(e.t, resp.HasMore, resp.PagingToken != nil)
	return resp
}

// linkBank links a bank new to the user in bank linking's store, as
// CompleteBankLink does, with the accounts given, and returns the link. Linking
// one the user has linked already carries its link over to a new connection.
// The clock moves on a second after, so links are linked one after another.
func (e *serverEnv) linkBank(u testUser, institutionID string, accounts ...bankplaid.SharedAccount) *bankplaid.BankLink {
	e.t.Helper()
	key := bankplaid.IdempotencyKey(uuid.New())
	now := e.clock.Now()
	_, err := e.banks.ClaimConnection(e.ctx, &bankplaid.ConnectionClaim{
		UserID:      u.id,
		Attempt:     key,
		ItemID:      newItemID(),
		AccessToken: bankplaid.EncryptedToken("sealed"),
	}, now)
	require.NoError(e.t, err)
	completed, err := e.banks.CompleteLink(e.ctx, &bankplaid.LinkCompletion{
		UserID:          u.id,
		Attempt:         key,
		InstitutionID:   institutionID,
		InstitutionName: "Bank " + institutionID,
		Accounts:        accounts,
		ReadAt:          now,
	}, now)
	require.NoError(e.t, err)
	e.clock.Advance(time.Second)
	return completed.Link
}

// newInstitutionID is a bank of Plaid's no user has linked.
func newInstitutionID() string { return "ins_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12] }

// sharedAccount is an account a user shares at their bank, which the bank
// gives a persistent ID, so it keeps its ID when the bank is linked again.
func sharedAccount(mask string) bankplaid.SharedAccount {
	return bankplaid.SharedAccount{
		PlaidAccountID:      uuid.NewString(),
		PersistentAccountID: uuid.NewString(),
		Name:                "Checking " + mask,
		Mask:                mask,
		Type:                bankplaid.AccountTypeChecking,
	}
}

// sharedAgain is the account as Plaid reports it on another connection: under
// another of Plaid's IDs, with the same persistent one.
func sharedAgain(a *bankplaid.BankAccount) bankplaid.SharedAccount {
	shared := a.SharedAccount
	shared.PlaidAccountID = uuid.NewString()
	return shared
}

// take takes the account's enabling lease, as an enable does, and returns the
// account's record.
func (e *serverEnv) take(u testUser, link *bankplaid.BankLink, id bankplaid.AccountID) *coinbase.BankAccount {
	e.t.Helper()
	now := e.clock.Now()
	record, err := e.store.TakeEnableLease(e.ctx, u.id, id, link.ID, now, now.Add(time.Minute))
	require.NoError(e.t, err)
	return record
}

// finish finishes an enable of the account with outcome, and returns its
// record.
func (e *serverEnv) finish(u testUser, link *bankplaid.BankLink, id bankplaid.AccountID, outcome *coinbase.EnableOutcome) *coinbase.BankAccount {
	e.t.Helper()
	taken := e.take(u, link, id)
	record, err := e.store.FinishEnable(e.ctx, u.id, id, taken.Version, outcome, e.clock.Now())
	require.NoError(e.t, err)
	return record
}

// enableOn records the account as enabled with a payment method made on the
// connection itemID, and returns its record.
func (e *serverEnv) enableOn(u testUser, link *bankplaid.BankLink, id bankplaid.AccountID, itemID string) *coinbase.BankAccount {
	e.t.Helper()
	return e.finish(u, link, id, &coinbase.EnableOutcome{PaymentMethodID: newCoinbaseID("paymentMethod"), ItemID: itemID, Ach: versionAt(0)})
}

// refuse records the account as refused by Coinbase, and returns its record.
func (e *serverEnv) refuse(u testUser, link *bankplaid.BankLink, id bankplaid.AccountID) *coinbase.BankAccount {
	e.t.Helper()
	return e.finish(u, link, id, refusedBy(coinbase.RefusedByCoinbase, "account_refused"))
}

// setState moves the account's record to state, keeping its payment method,
// as the worker does.
func (e *serverEnv) setState(record *coinbase.BankAccount, state coinbase.BankAccountState) *coinbase.BankAccount {
	e.t.Helper()
	update := record.Clone()
	update.State = state
	out, err := e.store.UpdateBankAccount(e.ctx, update, e.clock.Now())
	require.NoError(e.t, err)
	require.Equal(e.t, state, out.State)
	return out
}

// requireAgreement requires the user's recorded ACH agreement to be want, nil
// for none.
func (e *serverEnv) requireAgreement(u testUser, want *coinbase.AchAgreement) {
	e.t.Helper()
	user, err := e.store.GetUser(e.ctx, u.id)
	if want == nil {
		if errors.Is(err, coinbase.ErrUserNotFound) {
			return
		}
		require.NoError(e.t, err)
		require.Nil(e.t, user.Ach)
		return
	}
	require.NoError(e.t, err)
	require.Equal(e.t, canonAch(want), canonAch(user.Ach))
}

func requireCode(t *testing.T, want codes.Code, err error) {
	t.Helper()
	require.Equal(t, want, status.Code(err), "%v", err)
}

// failures makes the next calls of a method of the server's store, or of bank
// linking's, fail.
type failures struct {
	mu   sync.Mutex
	next map[string]int
}

// errInjected is what a failure fails a call with.
var errInjected = errors.New("injected failure")

func (f *failures) failNext(method string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next[method]++
}

// take reports whether the call of the method is to fail.
func (f *failures) take(method string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.next[method] == 0 {
		return false
	}
	f.next[method]--
	return true
}

func (f *failures) clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.next)
}

// failingStore is the server's store, which fails as its failures say.
type failingStore struct {
	coinbase.Store
	failures *failures
}

func (s *failingStore) GetUserAndBankAccounts(ctx context.Context, userID *commonpb.UserId) (*coinbase.User, []*coinbase.BankAccount, error) {
	if s.failures.take("GetUserAndBankAccounts") {
		return nil, nil, errInjected
	}
	return s.Store.GetUserAndBankAccounts(ctx, userID)
}

func (s *failingStore) RecordAchAgreement(ctx context.Context, userID *commonpb.UserId, ach coinbase.AchAgreement) (*coinbase.User, error) {
	if s.failures.take("RecordAchAgreement") {
		return nil, errInjected
	}
	return s.Store.RecordAchAgreement(ctx, userID, ach)
}

func (s *failingStore) GetPayout(ctx context.Context, userID *commonpb.UserId, id coinbase.PayoutID) (*coinbase.Payout, error) {
	if s.failures.take("GetPayout") {
		return nil, errInjected
	}
	return s.Store.GetPayout(ctx, userID, id)
}

func (s *failingStore) ListPayouts(ctx context.Context, userID *commonpb.UserId, cursor *coinbase.PayoutID, limit int) ([]*coinbase.Payout, error) {
	if s.failures.take("ListPayouts") {
		return nil, errInjected
	}
	return s.Store.ListPayouts(ctx, userID, cursor, limit)
}

// failingBanks is bank linking's store under the Links, which fails as its
// failures say.
type failingBanks struct {
	bankplaid.Store
	failures *failures
}

func (s *failingBanks) GetLinks(ctx context.Context, userID *commonpb.UserId) ([]*bankplaid.BankLink, error) {
	if s.failures.take("GetLinks") {
		return nil, errInjected
	}
	return s.Store.GetLinks(ctx, userID)
}

// testResolver is the requester IP resolver the servers are given: it gives
// the address set, or fails, and counts its calls. Every address it gives is
// remembered, to check that none is logged.
type testResolver struct {
	mu    sync.Mutex
	addr  netip.Addr
	err   error
	calls int
	given []string
}

func (r *testResolver) resolve(context.Context) (netip.Addr, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.err != nil {
		return netip.Addr{}, r.err
	}
	if r.addr.IsValid() {
		r.given = append(r.given, r.addr.String(), r.addr.Unmap().String())
	}
	return r.addr, nil
}

// set has the resolver give addr from now on.
func (r *testResolver) set(addr netip.Addr) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addr, r.err = addr, nil
}

// fail has the resolver fail with err from now on.
func (r *testResolver) fail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.err = err
}

func (r *testResolver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func (r *testResolver) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.addr, r.err = defaultRequesterIP, nil
}

func (r *testResolver) addresses() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{defaultRequesterIP.String()}, r.given...)
}

// userAgents is an interceptor that has requests reach the server with the
// user-agent metadata a test sets, in place of the one the client sent, as a
// client other than grpc-go's may send it. Every user agent set is remembered,
// to check that none is logged.
type userAgents struct {
	mu     sync.Mutex
	set    bool
	values []string
	seen   []string
}

// send has requests come with these user-agent values from now on, none for
// none.
func (u *userAgents) send(values ...string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.set, u.values = true, values
	u.seen = append(u.seen, values...)
}

// reset has requests come with the user agent the client sends.
func (u *userAgents) reset() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.set, u.values = false, nil
}

func (u *userAgents) sent() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string{}, u.seen...)
}

func (u *userAgents) intercept(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	u.mu.Lock()
	set, values := u.set, u.values
	u.mu.Unlock()
	if set {
		md, _ := metadata.FromIncomingContext(ctx)
		md = md.Copy()
		md.Delete("user-agent")
		if len(values) > 0 {
			md.Set("user-agent", values...)
		}
		ctx = metadata.NewIncomingContext(ctx, md)
	}
	return handler(ctx, req)
}

// requireNothingSensitiveLogged requires that nothing logged holds an IP
// address the resolver gave, the one a payout was started from, or a user
// agent a request came with.
func (e *serverEnv) requireNothingSensitiveLogged() {
	e.t.Helper()
	sensitive := append(e.requesterIP.addresses(), newPayout(model.MustGenerateUserID(), time.Now()).RequesterIPAddress)
	for _, ua := range e.userAgents.sent() {
		// Only those that say something: a blank one is found everywhere.
		if strings.TrimSpace(ua) != "" {
			sensitive = append(sensitive, ua)
		}
	}
	for _, entry := range e.logs.All() {
		text := renderEntry(e.t, entry)
		for _, value := range sensitive {
			require.NotContains(e.t, text, value, "log entry %q", entry.Message)
		}
	}
}

// renderEntry is everything an observed log entry says: its message, its
// fields as fmt prints them, and the entry as zap's JSON encoder writes it.
func renderEntry(t *testing.T, entry observer.LoggedEntry) string {
	t.Helper()
	buf, err := zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()).EncodeEntry(entry.Entry, entry.Context)
	require.NoError(t, err)
	defer buf.Free()
	return entry.Message + " " + fmt.Sprint(entry.ContextMap()) + " " + buf.String()
}

// staffAccounts is an account.Store whose staff flag a test sets: the
// in-memory store answers IsStaff false for everyone and has no setter.
type staffAccounts struct {
	account.Store

	mu        sync.Mutex
	staff     map[string]bool
	failStaff bool
}

func newStaffAccounts(db account.Store) *staffAccounts {
	return &staffAccounts{Store: db, staff: make(map[string]bool)}
}

func (a *staffAccounts) setStaff(userID *commonpb.UserId, isStaff bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.staff[string(userID.Value)] = isStaff
}

func (a *staffAccounts) setFailStaff(fail bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.failStaff = fail
}

func (a *staffAccounts) IsStaff(_ context.Context, userID *commonpb.UserId) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.failStaff {
		return false, errors.New("staff flag unavailable")
	}
	return a.staff[string(userID.Value)], nil
}
