package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	kyccoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/kyc/coinbase/v1"
	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/auth"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	bankplaid_memory "github.com/code-payments/flipcash2-server/bank/plaid/memory"
	"github.com/code-payments/flipcash2-server/cdp/customers/customerstest"
	cdppayments "github.com/code-payments/flipcash2-server/cdp/payments"
	"github.com/code-payments/flipcash2-server/cdp/payments/paymentstest"
	kyccoinbase "github.com/code-payments/flipcash2-server/kyc/coinbase"
	kyc_memory "github.com/code-payments/flipcash2-server/kyc/coinbase/memory"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/offramp/coinbase"
	"github.com/code-payments/flipcash2-server/plaid"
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
// fake of Plaid, and fakes of Coinbase's Customers API, which says where a
// user stands, and of its payment APIs. Banks are linked in bank linking's
// store, as CompleteBankLink links them: at Plaid's fake too when a test
// enables their accounts (linkAtPlaid), and only in the store otherwise
// (linkBank).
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
	cipher   bankplaid.TokenCipher

	// plaid is Plaid's fake, plaidAPI a client of it for what a test does at
	// Plaid itself, and plaidCalls counts what the server asked of it.
	plaid      *plaidtest.Server
	plaidAPI   plaid.API
	plaidCalls *countingPlaid

	// customers is Coinbase's Customers API, which verifies users through the
	// Kyc server kyc, whose store is kycStore.
	customers *customerstest.Server
	kycStore  kyccoinbase.Store
	kyc       *kyccoinbase.Server

	// payments is Coinbase's payment APIs, which the server reaches over wire,
	// and cdp a client of them for what a test reads there.
	payments *paymentstest.Server
	wire     *cdpWire
	cdp      *cdppayments.Client

	// tokens are the processor tokens tests made, none of which may be
	// logged.
	tokens *sensitive

	authz       auth.Authorizer
	requesterIP *testResolver
	userAgents  *userAgents
	handling    *handling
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
	plaidFake := plaidtest.NewServer(plaidtest.WithClock(clock.Now))
	t.Cleanup(plaidFake.Close)
	customersFake := customerstest.NewServer(customerstest.WithClock(clock.Now))
	t.Cleanup(customersFake.Close)
	paymentsFake := paymentstest.NewServer(paymentstest.WithClock(clock.Now))
	t.Cleanup(paymentsFake.Close)

	env := &serverEnv{
		t:           t,
		ctx:         context.Background(),
		accounts:    newStaffAccounts(deps.accounts),
		store:       deps.store,
		banks:       bankplaid_memory.NewInMemory(),
		failures:    &failures{next: make(map[string]int)},
		cipher:      bankplaid_memory.NewTokenCipher(),
		plaid:       plaidFake,
		plaidAPI:    plaidFake.NewClient(log),
		customers:   customersFake,
		kycStore:    kyc_memory.NewInMemory(),
		payments:    paymentsFake,
		wire:        &cdpWire{next: paymentsFake.HTTPClient().Transport},
		tokens:      &sensitive{},
		requesterIP: &testResolver{addr: defaultRequesterIP},
		userAgents:  &userAgents{},
		handling:    &handling{},
		clock:       clock,
		log:         log,
		logs:        logs,
	}
	env.authz = account.NewAuthorizer(log, env.accounts, auth.NewKeyPairAuthenticator(log))
	env.plaidCalls = &countingPlaid{API: plaidFake.NewClient(log)}
	env.links = bankplaid.NewLinks(
		log,
		&failingBanks{Store: env.banks, failures: env.failures},
		env.cipher,
		env.plaidCalls,
		bankplaid.WithClock(clock.Now),
	)
	// The Kyc server is called directly, to start users' verification, with
	// an address of its own: it reads no profile to start one.
	kycIP := func(context.Context) (netip.Addr, error) { return netip.MustParseAddr("192.0.2.55"), nil }
	env.kyc = kyccoinbase.NewServer(log, env.authz, env.accounts, nil, env.kycStore, customersFake.Client(), kycIP)
	var err error
	env.cdp, err = cdppayments.NewClient(&http.Client{Transport: env.wire}, paymentsFake.BaseURL(), paymentstest.KeyID, paymentsFake.PrivateKey())
	require.NoError(t, err)
	env.client = env.serve(testConfig())

	t.Cleanup(deps.teardown)
	t.Cleanup(func() { env.requireNothingSensitiveLogged() })
	return env
}

// newServer builds a server on the env's store and links with the config.
func (e *serverEnv) newServer(config coinbase.Config, opts ...coinbase.ServerOption) (*coinbase.Server, error) {
	return coinbase.NewServer(
		e.log,
		e.authz,
		e.accounts,
		&failingStore{Store: e.store, failures: e.failures},
		e.links,
		kyccoinbase.NewStatusReader(e.kycStore, e.customers.Client()),
		&failingKyc{Store: e.kycStore, failures: e.failures},
		e.cdp,
		e.requesterIP.resolve,
		config,
		append([]coinbase.ServerOption{coinbase.WithClock(e.clock.Now)}, opts...)...,
	)
}

// serve starts a server with the config, and returns a client of it.
func (e *serverEnv) serve(config coinbase.Config, opts ...coinbase.ServerOption) offrampcoinbasepb.OfframpClient {
	e.t.Helper()
	server, err := e.newServer(config, opts...)
	require.NoError(e.t, err)
	cc := testutil.RunGRPCServer(e.t, e.log,
		testutil.WithService(func(s *grpc.Server) { offrampcoinbasepb.RegisterOfframpServer(s, server) }),
		testutil.WithUnaryServerInterceptor(e.handling.intercept),
		testutil.WithUnaryServerInterceptor(e.userAgents.intercept),
	)
	return offrampcoinbasepb.NewOfframpClient(cc)
}

// in is the env for a subtest, which fails that and not the test it is in. It
// is the same server and store, so each subtest is to have users of its own.
// What Plaid and Coinbase were asked is counted afresh.
func (e *serverEnv) in(t *testing.T) *serverEnv {
	sub := *e
	sub.t = t
	e.wire.reset()
	e.plaidCalls.reset()
	t.Cleanup(e.failures.clear)
	t.Cleanup(e.userAgents.reset)
	t.Cleanup(e.requesterIP.reset)
	t.Cleanup(e.wire.clear)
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

// createPayouts records n payouts of the user's, set up first, started a
// millisecond apart from now on, and returns their IDs, the latest first.
func (e *serverEnv) createPayouts(u testUser, n int) []coinbase.PayoutID {
	e.t.Helper()
	mustSetUp(e.t, e.store, u.id)
	var ids []coinbase.PayoutID
	for range n {
		e.clock.Advance(time.Millisecond)
		payout, created, err := e.store.CreatePayout(e.ctx, newPayout(u.id, e.clock.Now()))
		require.NoError(e.t, err)
		require.True(e.t, created)
		ids = append(ids, payout.ID)
	}
	slices.Reverse(ids)
	return ids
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
// connection itemID, under the Plaid account ID the link holds for it (see
// plaidAccountIDOf), and returns its record.
func (e *serverEnv) enableOn(u testUser, link *bankplaid.BankLink, id bankplaid.AccountID, itemID string) *coinbase.BankAccount {
	e.t.Helper()
	return e.finish(u, link, id, &coinbase.EnableOutcome{PaymentMethodID: newCoinbaseID("paymentMethod"), ItemID: itemID, PlaidAccountID: plaidAccountIDOf(link, id), Ach: versionAt(0)})
}

// plaidAccountIDOf is Plaid's ID of the account the link holds with the ID,
// or a new one for an account it does not hold.
func plaidAccountIDOf(link *bankplaid.BankLink, id bankplaid.AccountID) string {
	if account := heldAccount(link, id); account != nil {
		return account.PlaidAccountID
	}
	return newPlaidAccountID()
}

// refuse records the account as refused by Coinbase, and returns its record.
func (e *serverEnv) refuse(u testUser, link *bankplaid.BankLink, id bankplaid.AccountID) *coinbase.BankAccount {
	e.t.Helper()
	return e.finish(u, link, id, refusedBy(coinbase.RefusedByCoinbase, "account_refused"))
}

// relinkOnItem records the account as to be linked again, not to be enabled
// on the connection itemID under the Plaid account ID the link holds for it
// (see plaidAccountIDOf), with no payment method of it, as an enable that
// finds the account's processor token spent does, and returns its record.
func (e *serverEnv) relinkOnItem(u testUser, link *bankplaid.BankLink, id bankplaid.AccountID, itemID string) *coinbase.BankAccount {
	e.t.Helper()
	return e.finish(u, link, id, relinkOn(itemID, plaidAccountIDOf(link, id)))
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

// failures makes the next calls of a method of the server's store, of bank
// linking's, or of the KYC store the server reads customers from, fail, and
// runs what a test says before the next call of one.
type failures struct {
	mu     sync.Mutex
	next   map[string]int
	before map[string]func()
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

// beforeNext has do run before the next call of the method.
func (f *failures) beforeNext(method string, do func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.before == nil {
		f.before = make(map[string]func())
	}
	f.before[method] = do
}

// runBefore runs what is to run before this call of the method, if anything.
func (f *failures) runBefore(method string) {
	f.mu.Lock()
	do := f.before[method]
	delete(f.before, method)
	f.mu.Unlock()
	if do != nil {
		do()
	}
}

func (f *failures) clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.next)
	clear(f.before)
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

func (s *failingBanks) GetLink(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID) (*bankplaid.BankLink, error) {
	if s.failures.take("GetLink") {
		return nil, errInjected
	}
	return s.Store.GetLink(ctx, userID, id)
}

// failingKyc is the KYC store the server reads users' Coinbase customers
// from, which fails as its failures say. The status reader the server is
// given reads the store as it is.
type failingKyc struct {
	kyccoinbase.Store
	failures *failures
}

func (s *failingKyc) GetCustomer(ctx context.Context, userID *commonpb.UserId) (*kyccoinbase.CustomerRecord, error) {
	if s.failures.take("GetCustomer") {
		return nil, errInjected
	}
	return s.Store.GetCustomer(ctx, userID)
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

// handling is an interceptor that counts the RPCs the env's servers are
// serving, so that a test whose client stopped waiting for one can wait for
// the server to be done with it.
type handling struct {
	wg sync.WaitGroup
}

func (h *handling) intercept(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	h.wg.Add(1)
	defer h.wg.Done()
	return handler(ctx, req)
}

// wait waits for every RPC the servers are serving to be done. No RPC may
// start meanwhile.
func (h *handling) wait() {
	h.wg.Wait()
}

// requireNothingSensitiveLogged requires that nothing logged holds an IP
// address the resolver gave, the one a payout was started from, a user agent
// a request came with, or a processor token a test made.
func (e *serverEnv) requireNothingSensitiveLogged() {
	e.t.Helper()
	sensitive := append(e.requesterIP.addresses(), newPayout(model.MustGenerateUserID(), time.Now()).RequesterIPAddress)
	sensitive = append(sensitive, e.tokens.all()...)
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

// Enabling bank accounts: users who may, banks linked at Plaid's fake, the
// RPC as a client calls it, and what the fakes of Plaid and Coinbase were
// asked.

// coinbaseProcessor is Coinbase, as Plaid names it for processor tokens.
const coinbaseProcessor = "coinbase"

// newVerifiedUser is a user who may enable bank accounts: staff, verified with
// Coinbase for PRODUCT_OFFRAMP, and a customer Coinbase's payment APIs know.
// They have not agreed to the ACH authorization.
func (e *serverEnv) newVerifiedUser() testUser {
	e.t.Helper()
	u := e.newUser()
	e.startKyc(u)
	customerID := e.customerID(u)
	require.True(e.t, e.customers.Approve(customerID))
	e.payments.RegisterCustomer(customerID)
	return u
}

// newReadyUser is a verified user who has agreed to the ACH authorization in
// force.
func (e *serverEnv) newReadyUser() testUser {
	e.t.Helper()
	u := e.newVerifiedUser()
	e.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	return u
}

// startKyc starts the user's verification for PRODUCT_OFFRAMP, as the app
// does, which makes them a customer of Coinbase's.
func (e *serverEnv) startKyc(u testUser) {
	e.t.Helper()
	req := &kyccoinbasepb.StartKycRequest{Product: kyccoinbasepb.Product_PRODUCT_OFFRAMP}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	resp, err := e.kyc.StartKyc(e.ctx, req)
	require.NoError(e.t, err)
	require.Equal(e.t, kyccoinbasepb.StartKycResponse_OK.String(), resp.Result.String())
}

func (e *serverEnv) customerID(u testUser) string {
	e.t.Helper()
	record, err := e.kycStore.GetCustomer(e.ctx, u.id)
	require.NoError(e.t, err)
	return record.CustomerID
}

// newPlaidInstitution is a US bank new to Plaid's fake, which gives the
// accounts there persistent IDs when tan is set, as banks with tokenized
// account numbers do.
func (e *serverEnv) newPlaidInstitution(tan bool) string {
	id := newInstitutionID()
	e.plaid.AddInstitution(id, "Bank "+id, tan)
	return id
}

// linkAtPlaid links a bank at Plaid's fake, as a user finishing Link does, and
// in bank linking's store, as CompleteBankLink does, with an account for each
// spec, and returns the link. Linking a bank the user has linked already
// carries the link over to the new connection.
//
// The processor token for Coinbase of each account Plaid makes one for is
// asked for here first, as the server is given the same one later, and is
// registered at Coinbase's fake as one it accepts (see registerToken), when
// there is a fake: an env against Coinbase's Sandbox has none.
func (e *serverEnv) linkAtPlaid(u testUser, institutionID string, specs ...plaidtest.AccountSpec) *bankplaid.BankLink {
	e.t.Helper()
	publicToken, itemID := e.plaid.CreatePublicToken(plaidtest.ItemSpec{InstitutionID: institutionID, Accounts: specs})
	exchange, err := e.plaidAPI.ExchangePublicToken(e.ctx, publicToken)
	require.NoError(e.t, err)
	accounts, err := e.plaidAPI.GetAccounts(e.ctx, exchange.AccessToken)
	require.NoError(e.t, err)
	require.Len(e.t, accounts.Accounts, len(specs))
	sealed, err := e.cipher.Encrypt(e.ctx, bankplaid.TokenOwner{UserID: u.id, ItemID: itemID}, exchange.AccessToken)
	require.NoError(e.t, err)

	var shared []bankplaid.SharedAccount
	for i, a := range accounts.Accounts {
		shared = append(shared, bankplaid.SharedAccount{
			PlaidAccountID:      a.AccountID,
			PersistentAccountID: a.PersistentAccountID,
			Name:                a.Name,
			Mask:                a.Mask,
			Type:                bankplaid.AccountType(a.Subtype),
		})
		token, err := e.plaidAPI.CreateProcessorToken(e.ctx, exchange.AccessToken, a.AccountID, coinbaseProcessor)
		if specs[i].NotPayable {
			require.True(e.t, plaid.IsInvalidAccountID(err), "%v", err)
			continue
		}
		require.NoError(e.t, err)
		e.tokens.add(token)
		if e.payments != nil {
			e.payments.RegisterProcessorToken(token, paymentstest.ProcessorToken{})
		}
	}

	key := bankplaid.IdempotencyKey(uuid.New())
	now := e.clock.Now()
	_, err = e.banks.ClaimConnection(e.ctx, &bankplaid.ConnectionClaim{UserID: u.id, Attempt: key, ItemID: itemID, AccessToken: sealed}, now)
	require.NoError(e.t, err)
	completed, err := e.banks.CompleteLink(e.ctx, &bankplaid.LinkCompletion{
		UserID:          u.id,
		Attempt:         key,
		InstitutionID:   institutionID,
		InstitutionName: "Bank " + institutionID,
		Accounts:        shared,
		ReadAt:          now,
	}, now)
	require.NoError(e.t, err)
	e.clock.Advance(time.Second)
	return completed.Link
}

// checking is an account a user shares at their bank, with the mask.
func checking(mask string) plaidtest.AccountSpec { return plaidtest.AccountSpec{Mask: mask} }

// tokenOf is the processor token for Coinbase that Plaid made for the account
// on the link's connection.
func (e *serverEnv) tokenOf(link *bankplaid.BankLink, account *bankplaid.BankAccount) string {
	e.t.Helper()
	for _, token := range e.plaid.ProcessorTokens(link.ItemID) {
		if token.AccountID == account.PlaidAccountID && token.Processor == coinbaseProcessor {
			return token.Token
		}
	}
	e.t.Fatalf("no processor token for account %s", account.ID)
	return ""
}

// renumber has Plaid give the account another ID on the link's connection, as
// Plaid may at a bank with tokenized account numbers, and has bank linking
// read the link, which keeps the account's ID, matched by its persistent one
// (see bankplaid.ReconcileAccounts). The processor token of the new ID is
// accepted at Coinbase's fake (acceptToken). It returns the link as it then
// stands, and the account on it.
func (e *serverEnv) renumber(u testUser, link *bankplaid.BankLink, account *bankplaid.BankAccount) (*bankplaid.BankLink, *bankplaid.BankAccount) {
	e.t.Helper()
	plaidAccountID := e.plaid.ChangeAccountID(link.ItemID, account.PlaidAccountID)
	read, err := e.links.ReadLink(e.ctx, u.id, link.ID)
	require.NoError(e.t, err)
	require.False(e.t, read.Unreachable)
	require.Equal(e.t, link.ItemID, read.ItemID)
	held := heldAccount(read, account.ID)
	require.NotNil(e.t, held, "the account keeps its ID")
	require.Equal(e.t, plaidAccountID, held.PlaidAccountID)
	e.acceptToken(u, read, held)
	return read, held
}

// heldAccount is the account the link holds with the ID, nil for none.
func heldAccount(link *bankplaid.BankLink, id bankplaid.AccountID) *bankplaid.BankAccount {
	for _, account := range link.Accounts {
		if account.ID == id {
			return account
		}
	}
	return nil
}

// acceptToken asks Plaid's fake for the processor token for Coinbase of the
// account on the link's connection, under the Plaid account ID it has there,
// as the server is given the same one later, and registers it at Coinbase's
// fake as one it accepts.
func (e *serverEnv) acceptToken(u testUser, link *bankplaid.BankLink, account *bankplaid.BankAccount) {
	e.t.Helper()
	connection, err := e.banks.GetConnection(e.ctx, link.ItemID)
	require.NoError(e.t, err)
	accessToken, err := e.cipher.Decrypt(e.ctx, bankplaid.TokenOwner{UserID: u.id, ItemID: link.ItemID}, connection.AccessToken)
	require.NoError(e.t, err)
	token, err := e.plaidAPI.CreateProcessorToken(e.ctx, accessToken, account.PlaidAccountID, coinbaseProcessor)
	require.NoError(e.t, err)
	e.tokens.add(token)
	e.payments.RegisterProcessorToken(token, paymentstest.ProcessorToken{})
}

// rejectedWhile enables the account, whose processor token Coinbase's fake
// is made to reject, with change made while the payment method's request is
// on its way: after the token was made, and before the server reads the link
// again. It returns the answer.
func (e *serverEnv) rejectedWhile(u testUser, link *bankplaid.BankLink, account *bankplaid.BankAccount, change func()) (*offrampcoinbasepb.EnableBankAccountResponse, error) {
	e.t.Helper()
	e.registerToken(link, account, paymentstest.TokenRejected)
	reached, release := e.wire.hold(http.MethodPost, "payment-methods")
	var (
		resp *offrampcoinbasepb.EnableBankAccountResponse
		err  error
	)
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err = e.enableBank(u, account.ID)
	}()
	awaitHeld(e.t, reached, done)
	change()
	release()
	<-done
	return resp, err
}

// registerToken has Coinbase's fake make of the account's processor token
// what outcome says.
func (e *serverEnv) registerToken(link *bankplaid.BankLink, account *bankplaid.BankAccount, outcome paymentstest.TokenOutcome) {
	e.t.Helper()
	e.payments.RegisterProcessorToken(e.tokenOf(link, account), paymentstest.ProcessorToken{Outcome: outcome})
}

// The RPC, as a client calls it.

func (e *serverEnv) enableBankOn(client offrampcoinbasepb.OfframpClient, u testUser, id bankplaid.AccountID) (*offrampcoinbasepb.EnableBankAccountResponse, error) {
	return e.enableBankWithin(e.ctx, client, u, id)
}

// enableBankWithin is enableBankOn with ctx as the client's context, which the
// client may cancel, or give a deadline.
func (e *serverEnv) enableBankWithin(ctx context.Context, client offrampcoinbasepb.OfframpClient, u testUser, id bankplaid.AccountID) (*offrampcoinbasepb.EnableBankAccountResponse, error) {
	req := &offrampcoinbasepb.EnableBankAccountRequest{BankAccountId: &bankplaidpb.BankAccountId{Value: id[:]}}
	if err := u.keyPair.Auth(req, &req.Auth); err != nil {
		return nil, err
	}
	return client.EnableBankAccount(ctx, req)
}

func (e *serverEnv) enableBank(u testUser, id bankplaid.AccountID) (*offrampcoinbasepb.EnableBankAccountResponse, error) {
	return e.enableBankOn(e.client, u, id)
}

// requireEnable requires EnableBankAccount to answer want, with options
// exactly when it is OK, and returns the answer.
func (e *serverEnv) requireEnable(u testUser, id bankplaid.AccountID, want offrampcoinbasepb.EnableBankAccountResponse_Result) *offrampcoinbasepb.EnableBankAccountResponse {
	e.t.Helper()
	resp, err := e.enableBank(u, id)
	require.NoError(e.t, err)
	require.Equal(e.t, want.String(), resp.Result.String())
	require.Equal(e.t, want == offrampcoinbasepb.EnableBankAccountResponse_OK, resp.PayoutOptions != nil)
	return resp
}

// requireStatus requires the user's options to list the account, among
// others, with the status.
func (e *serverEnv) requireStatus(u testUser, id bankplaid.AccountID, want offrampcoinbasepb.PayoutAccount_Status) {
	e.t.Helper()
	for _, account := range e.mustGetOptions(u).BankAccounts {
		if bytes.Equal(account.BankAccount.Id.Value, id[:]) {
			require.Equal(e.t, want.String(), account.Status.String())
			return
		}
	}
	e.t.Fatalf("bank account %s not listed", id)
}

// record is what is recorded of the user's bank account, nil for nothing.
func (e *serverEnv) record(u testUser, id bankplaid.AccountID) *coinbase.BankAccount {
	e.t.Helper()
	record, err := e.store.GetBankAccount(e.ctx, u.id, id)
	if errors.Is(err, coinbase.ErrBankAccountNotFound) {
		return nil
	}
	require.NoError(e.t, err)
	return record
}

// userRecord is what is recorded of the user, at Version 0 for nothing.
func (e *serverEnv) userRecord(u testUser) *coinbase.User {
	e.t.Helper()
	user, err := e.store.GetUser(e.ctx, u.id)
	if errors.Is(err, coinbase.ErrUserNotFound) {
		return coinbase.NewUser(u.id)
	}
	require.NoError(e.t, err)
	return user
}

// requireNoLease requires the account to hold no enabling lease: never
// enabled, or let go of.
func (e *serverEnv) requireNoLease(u testUser, id bankplaid.AccountID) {
	e.t.Helper()
	if record := e.record(u, id); record != nil {
		require.Nil(e.t, record.EnablingUntil, "the lease is let go")
	}
}

// requireEnabledOn requires the account to be recorded as enabled, with a
// payment method made on the connection itemID under the agreement version,
// and, while the account's link is still on that connection, under the Plaid
// account ID the account has there, and returns its record.
func (e *serverEnv) requireEnabledOn(u testUser, id bankplaid.AccountID, itemID string) *coinbase.BankAccount {
	e.t.Helper()
	record := e.record(u, id)
	require.NotNil(e.t, record)
	require.Equal(e.t, coinbase.BankAccountEnabled, record.State)
	require.Equal(e.t, itemID, record.ItemID)
	require.NotEmpty(e.t, record.PlaidAccountID)
	if link, account, err := e.links.GetAccount(e.ctx, u.id, id); err == nil && link.ItemID == itemID {
		require.Equal(e.t, account.PlaidAccountID, record.PlaidAccountID)
	}
	require.NotEmpty(e.t, record.PaymentMethodID)
	require.Nil(e.t, record.EnablingUntil)
	require.NotNil(e.t, record.Ach)
	require.Equal(e.t, testAchVersion, record.Ach.VersionID)
	return record
}

// addressesPending has the deposit addresses Coinbase's fake makes start
// pending, until the test ends.
func (e *serverEnv) addressesPending() {
	e.payments.SetNewDepositAddressStatus(cdppayments.DepositAddressStatusPending)
	e.t.Cleanup(func() { e.payments.SetNewDepositAddressStatus(cdppayments.DepositAddressStatusActive) })
}

// accountsNotReady has the accounts Coinbase's fake makes refuse deposit
// addresses until they are made ready, as new ones are until the test ends.
func (e *serverEnv) accountsNotReady() {
	e.payments.SetNewAccountsReady(false)
	e.t.Cleanup(func() { e.payments.SetNewAccountsReady(true) })
}

// newPendingUser is a user ready to enable a bank account who has enabled one,
// whose deposit address Coinbase made pending, and the user as recorded.
func (e *serverEnv) newPendingUser() (testUser, *coinbase.User) {
	e.t.Helper()
	u := e.newReadyUser()
	link := e.linkAtPlaid(u, e.newPlaidInstitution(false), checking("1111"))
	e.payments.SetNewDepositAddressStatus(cdppayments.DepositAddressStatusPending)
	defer e.payments.SetNewDepositAddressStatus(cdppayments.DepositAddressStatusActive)
	e.requireEnable(u, link.Accounts[0].ID, offrampcoinbasepb.EnableBankAccountResponse_OK)
	user := e.userRecord(u)
	require.NotEmpty(e.t, user.DepositAddress)
	require.False(e.t, user.DepositAddressActive)
	return u, user
}

// makeAddresses has Coinbase's fake make deposit addresses for the user's
// Coinbase account, as recorded, one in each status, oldest first, and returns
// them in that order.
func (e *serverEnv) makeAddresses(u testUser, statuses ...cdppayments.DepositAddressStatus) []*cdppayments.DepositAddress {
	e.t.Helper()
	var made []*cdppayments.DepositAddress
	for _, status := range statuses {
		address, err := e.payments.Client().CreateDepositAddress(e.ctx, uuid.NewString(), &cdppayments.DepositAddressInput{
			AccountID:          e.userRecord(u).CoinbaseAccountID,
			RequesterIPAddress: "192.0.2.80",
		})
		require.NoError(e.t, err)
		require.True(e.t, e.payments.SetDepositAddressStatus(address.ID, status))
		address.Status = status
		made = append(made, address)
	}
	return made
}

// toMinuteStart moves the clock on to the start of the next minute, so that
// what follows within a few seconds is in one minute.
func (e *serverEnv) toMinuteStart() {
	now := e.clock.Now()
	e.clock.Advance(now.Truncate(time.Minute).Add(time.Minute).Sub(now))
}

// depositAddresses are the deposit addresses of the user's Coinbase account,
// as recorded, at Coinbase's fake, newest first, read past the wire.
func (e *serverEnv) depositAddresses(u testUser) []cdppayments.DepositAddress {
	e.t.Helper()
	addresses, err := e.payments.Client().ListDepositAddresses(e.ctx, e.userRecord(u).CoinbaseAccountID)
	require.NoError(e.t, err)
	return addresses
}

// addressReads are the server's reads of the user's recorded deposit address
// by its ID.
func (e *serverEnv) addressReads(u testUser) int {
	e.t.Helper()
	return len(e.wire.requests(http.MethodGet, "deposit-destinations/"+e.userRecord(u).DepositAddressID))
}

// requireShown requires options to show the deposit address, none for empty.
func requireShown(t *testing.T, address string, options *offrampcoinbasepb.PayoutOptions) {
	t.Helper()
	if address == "" {
		require.Nil(t, options.DepositAddress)
		return
	}
	require.NotNil(t, options.DepositAddress)
	require.Equal(t, address, base58.Encode(options.DepositAddress.Value))
}

// countLogged is the number of entries logged so far at level whose message
// holds text.
func (e *serverEnv) countLogged(level zapcore.Level, text string) int {
	return e.logs.FilterLevelExact(level).FilterMessageSnippet(text).Len()
}

// coinbaseAccounts are the customer's accounts at Coinbase's fake.
func (e *serverEnv) coinbaseAccounts(u testUser) []cdppayments.Account {
	e.t.Helper()
	accounts, err := e.payments.Client().ListAccounts(e.ctx, e.customerID(u))
	require.NoError(e.t, err)
	return accounts
}

// paymentMethods are the customer's payment methods at Coinbase's fake.
func (e *serverEnv) paymentMethods(u testUser) []cdppayments.PaymentMethod {
	e.t.Helper()
	methods, err := e.payments.Client().ListPaymentMethods(e.ctx, e.customerID(u))
	require.NoError(e.t, err)
	return methods
}

// countingPlaid is Plaid's client under the server's Links, which counts the
// processor tokens asked of it, and the processors they were for, and the
// reads of links' accounts, which every read of a link makes.
type countingPlaid struct {
	plaid.API

	mu         sync.Mutex
	processors []string
	reads      int
}

func (p *countingPlaid) CreateProcessorToken(ctx context.Context, accessToken, accountID, processor string) (string, error) {
	p.mu.Lock()
	p.processors = append(p.processors, processor)
	p.mu.Unlock()
	return p.API.CreateProcessorToken(ctx, accessToken, accountID, processor)
}

func (p *countingPlaid) GetAccounts(ctx context.Context, accessToken string) (*plaid.Accounts, error) {
	p.mu.Lock()
	p.reads++
	p.mu.Unlock()
	return p.API.GetAccounts(ctx, accessToken)
}

func (p *countingPlaid) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.processors, p.reads = nil, 0
}

func (p *countingPlaid) asked() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.processors)
}

// linkReads is the number of reads of links' accounts made of Plaid.
func (p *countingPlaid) linkReads() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reads
}

// sensitive is a set of values none of which may be logged.
type sensitive struct {
	mu     sync.Mutex
	values []string
}

func (s *sensitive) add(value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values = append(s.values, value)
}

func (s *sensitive) all() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.values)
}

// cdpWire is the transport of the server's client of Coinbase's payment APIs,
// in front of the fake. It records every request, and does to the next request
// of a method to a path what a test says (see fail, lose, edit, hold).
type cdpWire struct {
	next http.RoundTripper

	mu    sync.Mutex
	sent  []cdpRequest
	hooks []*cdpHook
	n     int
}

// cdpRequest is a request as the server sent it.
type cdpRequest struct {
	method string
	// path is after /platform/v2/, as "payment-methods".
	path string
	key  string
	body map[string]any
}

// cdpHook is what is done to the next request of a method to a path.
type cdpHook struct {
	method, path string

	// reached is closed once the request comes, and hold, when set, keeps it
	// there until it is closed.
	reached chan struct{}
	hold    chan struct{}

	// status and errorType answer the request, with an error of Coinbase's:
	// before it reaches the fake, or once the fake has applied it when
	// afterApply is set.
	status     int
	errorType  string
	afterApply bool

	// edit changes the fake's answer.
	edit func(body map[string]any)
}

// fail has the next request of method to path answered status, with Coinbase's
// error type, without reaching the fake.
func (w *cdpWire) fail(method, path string, status int, errorType string) {
	w.add(&cdpHook{method: method, path: path, status: status, errorType: errorType})
}

// lose has the next request of method to path applied by the fake, and its
// answer replaced by status, with Coinbase's error type.
func (w *cdpWire) lose(method, path string, status int, errorType string) {
	w.add(&cdpHook{method: method, path: path, status: status, errorType: errorType, afterApply: true})
}

// edit has the fake's answer to the next request of method to path changed.
func (w *cdpWire) edit(method, path string, edit func(body map[string]any)) {
	w.add(&cdpHook{method: method, path: path, edit: edit})
}

// hold keeps the next request of method to path from the fake until release
// is called, and returns a channel closed once it comes.
func (w *cdpWire) hold(method, path string) (reached <-chan struct{}, release func()) {
	hook := &cdpHook{method: method, path: path, reached: make(chan struct{}), hold: make(chan struct{})}
	w.add(hook)
	var once sync.Once
	return hook.reached, func() { once.Do(func() { close(hook.hold) }) }
}

// awaitHeld waits for a held request to come, failing the test should the
// enable that is to send it end first (done), or the request not come in time.
func awaitHeld(t *testing.T, reached, done <-chan struct{}) {
	t.Helper()
	select {
	case <-reached:
	case <-done:
		t.Fatal("the enable ended before its request was held")
	case <-time.After(10 * time.Second):
		t.Fatal("the held request did not come")
	}
}

func (w *cdpWire) add(hook *cdpHook) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.hooks = append(w.hooks, hook)
}

// reset forgets the requests sent so far.
func (w *cdpWire) reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.sent = nil
}

// clear drops the hooks no request met.
func (w *cdpWire) clear() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.hooks = nil
}

// requests are the requests of method to path, in the order they were sent.
func (w *cdpWire) requests(method, path string) []cdpRequest {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []cdpRequest
	for _, r := range w.sent {
		if r.method == method && r.path == path {
			out = append(out, r)
		}
	}
	return out
}

// count is the number of requests sent so far.
func (w *cdpWire) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.sent)
}

func (w *cdpWire) RoundTrip(req *http.Request) (*http.Response, error) {
	var raw []byte
	if req.Body != nil {
		var err error
		if raw, err = io.ReadAll(req.Body); err != nil {
			return nil, err
		}
		_ = req.Body.Close()
		req.Body = io.NopCloser(bytes.NewReader(raw))
	}
	sent := cdpRequest{
		method: req.Method,
		path:   strings.TrimPrefix(req.URL.Path, "/platform/v2/"),
		key:    req.Header.Get("X-Idempotency-Key"),
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &sent.body); err != nil {
			return nil, err
		}
	}

	w.mu.Lock()
	w.sent = append(w.sent, sent)
	var hook *cdpHook
	if i := slices.IndexFunc(w.hooks, func(h *cdpHook) bool { return h.method == sent.method && h.path == sent.path }); i >= 0 {
		hook = w.hooks[i]
		w.hooks = slices.Delete(w.hooks, i, i+1)
	}
	w.n++
	n := w.n
	w.mu.Unlock()

	if hook == nil {
		return w.next.RoundTrip(req)
	}
	if hook.reached != nil {
		close(hook.reached)
	}
	if hook.hold != nil {
		select {
		case <-hook.hold:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	}
	if hook.status != 0 && !hook.afterApply {
		return hook.answer(req, n), nil
	}
	resp, err := w.next.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	switch {
	case hook.status != 0:
		_ = resp.Body.Close()
		return hook.answer(req, n), nil
	case hook.edit != nil:
		raw, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return nil, err
		}
		var body map[string]any
		if err := json.Unmarshal(raw, &body); err != nil {
			return nil, err
		}
		hook.edit(body)
		if raw, err = json.Marshal(body); err != nil {
			return nil, err
		}
		resp.Body = io.NopCloser(bytes.NewReader(raw))
		resp.ContentLength = int64(len(raw))
		resp.Header.Del("Content-Length")
	}
	return resp, nil
}

// answer is the hook's error, as Coinbase answers one.
func (h *cdpHook) answer(req *http.Request, n int) *http.Response {
	body, _ := json.Marshal(map[string]string{
		"errorType":     h.errorType,
		"errorMessage":  "Injected by the test.",
		"correlationId": fmt.Sprintf("wire%08x", n),
	})
	return &http.Response{
		Status:        fmt.Sprintf("%d %s", h.status, http.StatusText(h.status)),
		StatusCode:    h.status,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": {"application/json"}},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
		Request:       req,
	}
}

// field is the value at the path of names in a request's body, nil for none.
func field(body map[string]any, names ...string) any {
	var v any = body
	for _, name := range names {
		m, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		v = m[name]
	}
	return v
}

// The failing store's methods for enables.

func (s *failingStore) TakeEnableLease(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, linkID bankplaid.LinkID, now, until time.Time) (*coinbase.BankAccount, error) {
	s.failures.runBefore("TakeEnableLease")
	if s.failures.take("TakeEnableLease") {
		return nil, errInjected
	}
	return s.Store.TakeEnableLease(ctx, userID, id, linkID, now, until)
}

// FinishEnable fails as "FinishEnable" says, before it is applied, and as
// "FinishEnable lost" says, once it is.
func (s *failingStore) FinishEnable(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64, outcome *coinbase.EnableOutcome, now time.Time) (*coinbase.BankAccount, error) {
	if s.failures.take("FinishEnable") {
		return nil, errInjected
	}
	out, err := s.Store.FinishEnable(ctx, userID, id, version, outcome, now)
	if err == nil && s.failures.take("FinishEnable lost") {
		return nil, errInjected
	}
	return out, err
}

func (s *failingStore) MarkDepositAddressActive(ctx context.Context, userID *commonpb.UserId, address, addressID string) (*coinbase.User, error) {
	s.failures.runBefore("MarkDepositAddressActive")
	if s.failures.take("MarkDepositAddressActive") {
		return nil, errInjected
	}
	return s.Store.MarkDepositAddressActive(ctx, userID, address, addressID)
}

func (s *failingStore) SetCoinbaseAccount(ctx context.Context, userID *commonpb.UserId, accountID string) (*coinbase.User, error) {
	if s.failures.take("SetCoinbaseAccount") {
		return nil, errInjected
	}
	return s.Store.SetCoinbaseAccount(ctx, userID, accountID)
}

func (s *failingStore) ReleaseEnableLease(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64, now time.Time) (*coinbase.BankAccount, error) {
	if s.failures.take("ReleaseEnableLease") {
		return nil, errInjected
	}
	return s.Store.ReleaseEnableLease(ctx, userID, id, version, now)
}

func (s *failingStore) SetDepositAddress(ctx context.Context, userID *commonpb.UserId, address, addressID string, active bool) (*coinbase.User, error) {
	if s.failures.take("SetDepositAddress") {
		return nil, errInjected
	}
	return s.Store.SetDepositAddress(ctx, userID, address, addressID, active)
}

// GetBankAccount is the server's read of an account again, when ending its
// lease met ErrStale.
func (s *failingStore) GetBankAccount(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID) (*coinbase.BankAccount, error) {
	if s.failures.take("GetBankAccount") {
		return nil, errInjected
	}
	return s.Store.GetBankAccount(ctx, userID, id)
}

func (s *failingStore) NudgeBankAccount(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, at time.Time) error {
	if s.failures.take("NudgeBankAccount") {
		return errInjected
	}
	return s.Store.NudgeBankAccount(ctx, userID, id, at)
}
