package tests

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	kyccoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/kyc/coinbase/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/auth"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/cdp/customers/customerstest"
	"github.com/code-payments/flipcash2-server/kyc/coinbase"
	kyc_memory "github.com/code-payments/flipcash2-server/kyc/coinbase/memory"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
	"github.com/code-payments/flipcash2-server/plaid/plaidtest"
	"github.com/code-payments/flipcash2-server/testutil"
)

// serverEnv is a Bank server to call as a client does, over gRPC, with
// everything behind it real but the two providers: a plaid.Client against the
// fake of Plaid, and the KYC status of a real Kyc server against the fake of
// Coinbase.
type serverEnv struct {
	t   *testing.T
	ctx context.Context

	accounts *staffAccounts
	// store is the store under test and tokens its cipher as they are, to look
	// into what the server did. The server's go through the hooks.
	store  bankplaid.Store
	tokens bankplaid.TokenCipher
	*hooks
	calls *callRecorder

	// worker is the cleanup worker, over the server's store, cipher and Plaid,
	// hooks included. newWorker returns one like it over another store.
	worker    *bankplaid.Worker
	newWorker func(store bankplaid.Store) *bankplaid.Worker

	// plaid is the fake of Plaid, nil in an env on another one (see
	// newServerEnvOn).
	plaid    *plaidtest.Server
	coinbase *customerstest.Server
	kycStore coinbase.Store

	// links are what the Bank server is built on, for what a payout service
	// calls in the same process. Clients call the server through bank.
	links *bankplaid.Links
	bank  bankplaidpb.BankClient
	kyc   kyccoinbasepb.KycClient
	// webhooks is the server's endpoint for Plaid.
	webhooks http.Handler
	logs     *observer.ObservedLogs

	// clock is the server's, and the fake's. It stands still unless advanced.
	clock *testClock
}

// serverDeps is what a driver gives the suite to build servers on. The store is
// emptied by teardown when an env ends, so one env at a time: every fake of
// Plaid counts its Items from one, and a store must not hold two fakes'.
type serverDeps struct {
	accounts account.Store
	store    bankplaid.Store
	tokens   bankplaid.TokenCipher
	teardown func()
}

// newServerEnv builds an env against a fresh fake of Plaid.
func newServerEnv(t *testing.T, deps serverDeps, opts ...bankplaid.LinksOption) *serverEnv {
	t.Helper()
	clock := &testClock{now: time.Now()}
	fake := plaidtest.NewServer(plaidtest.WithClock(clock.Now))
	t.Cleanup(fake.Close)
	env := newServerEnvOn(t, deps, clock, func(log *zap.Logger) plaid.API { return fake.NewClient(log) }, opts...)
	env.plaid = fake
	return env
}

// newServerEnvOn builds an env whose server calls the Plaid newPlaid returns a
// client for, which is to log to the logger it is given. The env's plaid is
// nil.
//
// Whatever a test does with it, nothing logged at any level may hold a token,
// which is checked when the test ends.
func newServerEnvOn(
	t *testing.T,
	deps serverDeps,
	clock *testClock,
	newPlaid func(*zap.Logger) plaid.API,
	opts ...bankplaid.LinksOption,
) *serverEnv {
	t.Helper()

	// Everything the process logs is observed, at every level: the server,
	// the Plaid client, and what sees a request before its handler does (the
	// gRPC harness's interceptors, the authorizer and its authenticator).
	observed, logs := observer.New(zapcore.DebugLevel)
	log := zap.New(zapcore.NewTee(zaptest.NewLogger(t).Core(), observed))

	coinbaseFake := customerstest.NewServer()
	t.Cleanup(coinbaseFake.Close)

	env := &serverEnv{
		t:        t,
		ctx:      context.Background(),
		accounts: newStaffAccounts(deps.accounts),
		store:    deps.store,
		tokens:   deps.tokens,
		hooks:    newHooks(),
		calls:    &callRecorder{},
		coinbase: coinbaseFake,
		kycStore: kyc_memory.NewInMemory(),
		logs:     logs,
		clock:    clock,
	}

	authz := account.NewAuthorizer(log, env.accounts, auth.NewKeyPairAuthenticator(log))
	requesterIP := func(context.Context) (netip.Addr, error) { return netip.MustParseAddr("203.0.113.7"), nil }
	// The Kyc server reads a profile only to submit, which no test here does.
	kycServer := coinbase.NewServer(log, authz, env.accounts, nil, env.kycStore, coinbaseFake.Client(), requesterIP)
	tokens := &hookedCipher{TokenCipher: deps.tokens, hooks: env.hooks}
	plaidAPI := &hookedAPI{API: newPlaid(log), hooks: env.hooks}
	env.newWorker = func(store bankplaid.Store) *bankplaid.Worker {
		return bankplaid.NewWorker(log, &hookedStore{Store: store, hooks: env.hooks}, tokens, plaidAPI, bankplaid.WithWorkerClock(clock.Now))
	}
	env.worker = env.newWorker(deps.store)
	env.links = bankplaid.NewLinks(
		log,
		&hookedStore{Store: deps.store, hooks: env.hooks},
		tokens,
		plaidAPI,
		append([]bankplaid.LinksOption{bankplaid.WithClock(clock.Now)}, opts...)...,
	)
	bankServer := bankplaid.NewServer(
		log,
		authz,
		env.accounts,
		coinbase.NewStatusReader(env.kycStore, coinbaseFake.Client()),
		env.links,
	)
	cc := testutil.RunGRPCServer(t, log,
		testutil.WithService(func(s *grpc.Server) {
			kyccoinbasepb.RegisterKycServer(s, kycServer)
			bankplaidpb.RegisterBankServer(s, bankServer)
		}),
		testutil.WithUnaryServerInterceptor(env.calls.intercept),
	)
	env.bank = bankplaidpb.NewBankClient(cc)
	env.kyc = kyccoinbasepb.NewKycClient(cc)
	env.webhooks = bankServer.WebhookHandler()

	t.Cleanup(deps.teardown)
	t.Cleanup(func() { requireNoTokensLogged(t, logs) })
	return env
}

// in is the env for a subtest, which fails that and not the test it is in. It
// is the same server and store, so each subtest is to have users of its own.
// Hooks a failed one left unused do not reach the next.
func (e *serverEnv) in(t *testing.T) *serverEnv {
	sub := *e
	sub.t = t
	t.Cleanup(e.hooks.clear)
	return &sub
}

// testClock is a clock that stands still unless advanced, or one that runs on
// from now when it has started.
type testClock struct {
	mu      sync.Mutex
	now     time.Time
	started time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started.IsZero() {
		return c.now
	}
	return c.now.Add(time.Since(c.started))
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

// newUser is a user who may link banks: staff, and verified with Coinbase.
func (e *serverEnv) newUser() testUser {
	e.t.Helper()
	u := e.newUnverifiedUser()
	e.startKyc(u)
	require.True(e.t, e.coinbase.Approve(e.customerID(u)))
	return u
}

// newUnverifiedUser is a staff user who has not started verification.
func (e *serverEnv) newUnverifiedUser() testUser {
	e.t.Helper()
	u := testUser{id: model.MustGenerateUserID(), keyPair: model.MustGenerateKeyPair()}
	_, err := e.accounts.Bind(e.ctx, u.id, u.keyPair.Proto())
	require.NoError(e.t, err)
	e.accounts.setStaff(u.id, true)
	return u
}

func (e *serverEnv) startKyc(u testUser) {
	e.t.Helper()
	req := &kyccoinbasepb.StartKycRequest{Product: kyccoinbasepb.Product_PRODUCT_OFFRAMP}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	resp, err := e.kyc.StartKyc(e.ctx, req)
	require.NoError(e.t, err)
	require.Equal(e.t, kyccoinbasepb.StartKycResponse_OK, resp.Result)
}

// block has Coinbase block a user for good.
func (e *serverEnv) block(u testUser) {
	e.t.Helper()
	require.True(e.t, e.coinbase.Block(e.customerID(u)))
}

// unverify has Coinbase ask a verified user for something more.
func (e *serverEnv) unverify(u testUser) {
	e.t.Helper()
	require.True(e.t, e.coinbase.AskAgain(e.customerID(u)))
}

func (e *serverEnv) customerID(u testUser) string {
	e.t.Helper()
	record, err := e.kycStore.GetCustomer(e.ctx, u.id)
	require.NoError(e.t, err)
	return record.CustomerID
}

// The RPCs, as a client calls them. Those that take a context are for a test
// that ends it; the rest use the env's.

func (e *serverEnv) startLinkOn(u testUser, platform commonpb.Platform) (*bankplaidpb.StartBankLinkResponse, error) {
	req := &bankplaidpb.StartBankLinkRequest{Platform: platform}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return e.bank.StartBankLink(e.ctx, req)
}

func (e *serverEnv) startLink(u testUser) (*bankplaidpb.StartBankLinkResponse, error) {
	return e.startLinkOn(u, commonpb.Platform_APPLE)
}

func (e *serverEnv) completeIn(ctx context.Context, u testUser, key bankplaid.IdempotencyKey, publicToken string) (*bankplaidpb.CompleteBankLinkResponse, error) {
	req := &bankplaidpb.CompleteBankLinkRequest{
		PublicToken:    publicToken,
		IdempotencyKey: &bankplaidpb.IdempotencyKey{Value: key[:]},
	}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return e.bank.CompleteBankLink(ctx, req)
}

func (e *serverEnv) complete(u testUser, key bankplaid.IdempotencyKey, publicToken string) (*bankplaidpb.CompleteBankLinkResponse, error) {
	return e.completeIn(e.ctx, u, key, publicToken)
}

func (e *serverEnv) listIn(ctx context.Context, u testUser) (*bankplaidpb.ListBankLinksResponse, error) {
	req := &bankplaidpb.ListBankLinksRequest{}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return e.bank.ListBankLinks(ctx, req)
}

func (e *serverEnv) getLinkIn(ctx context.Context, u testUser, id *bankplaidpb.BankLinkId) (*bankplaidpb.GetBankLinkResponse, error) {
	req := &bankplaidpb.GetBankLinkRequest{BankLinkId: id}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return e.bank.GetBankLink(ctx, req)
}

func (e *serverEnv) getLink(u testUser, id *bankplaidpb.BankLinkId) (*bankplaidpb.GetBankLinkResponse, error) {
	return e.getLinkIn(e.ctx, u, id)
}

func (e *serverEnv) startUpdateOn(u testUser, id *bankplaidpb.BankLinkId, platform commonpb.Platform) (*bankplaidpb.StartBankUpdateResponse, error) {
	req := &bankplaidpb.StartBankUpdateRequest{BankLinkId: id, Platform: platform}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return e.bank.StartBankUpdate(e.ctx, req)
}

func (e *serverEnv) startUpdate(u testUser, id *bankplaidpb.BankLinkId) (*bankplaidpb.StartBankUpdateResponse, error) {
	return e.startUpdateOn(u, id, commonpb.Platform_APPLE)
}

func (e *serverEnv) completeUpdate(u testUser, id *bankplaidpb.BankLinkId) (*bankplaidpb.CompleteBankUpdateResponse, error) {
	req := &bankplaidpb.CompleteBankUpdateRequest{BankLinkId: id}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return e.bank.CompleteBankUpdate(e.ctx, req)
}

func (e *serverEnv) removeIn(ctx context.Context, u testUser, id *bankplaidpb.BankLinkId) (*bankplaidpb.RemoveBankLinkResponse, error) {
	req := &bankplaidpb.RemoveBankLinkRequest{BankLinkId: id}
	require.NoError(e.t, u.keyPair.Auth(req, &req.Auth))
	return e.bank.RemoveBankLink(ctx, req)
}

func (e *serverEnv) remove(u testUser, id *bankplaidpb.BankLinkId) (*bankplaidpb.RemoveBankLinkResponse, error) {
	return e.removeIn(e.ctx, u, id)
}

// requireCompletes requires a CompleteBankLink to answer want, with a link
// exactly when that is OK, and returns the link.
func (e *serverEnv) requireCompletes(u testUser, key bankplaid.IdempotencyKey, publicToken string, want bankplaidpb.CompleteBankLinkResponse_Result) *bankplaidpb.BankLink {
	e.t.Helper()
	resp, err := e.complete(u, key, publicToken)
	return requireCompleted(e.t, resp, err, want)
}

func requireCompleted(t *testing.T, resp *bankplaidpb.CompleteBankLinkResponse, err error, want bankplaidpb.CompleteBankLinkResponse_Result) *bankplaidpb.BankLink {
	t.Helper()
	require.NoError(t, err)
	require.Equal(t, want.String(), resp.Result.String())
	require.Equal(t, want == bankplaidpb.CompleteBankLinkResponse_OK, resp.BankLink != nil)
	return resp.BankLink
}

func (e *serverEnv) mustList(u testUser) []*bankplaidpb.BankLink {
	e.t.Helper()
	resp, err := e.listIn(e.ctx, u)
	require.NoError(e.t, err)
	require.Equal(e.t, bankplaidpb.ListBankLinksResponse_OK, resp.Result)
	return resp.BankLinks
}

// mustListOne lists the only link a user has.
func (e *serverEnv) mustListOne(u testUser) *bankplaidpb.BankLink {
	e.t.Helper()
	links := e.mustList(u)
	require.Len(e.t, links, 1)
	return links[0]
}

// mustGetLink requires a GetBankLink to answer OK, and returns the link.
func (e *serverEnv) mustGetLink(u testUser, id *bankplaidpb.BankLinkId) *bankplaidpb.BankLink {
	e.t.Helper()
	resp, err := e.getLink(u, id)
	require.NoError(e.t, err)
	require.Equal(e.t, bankplaidpb.GetBankLinkResponse_OK.String(), resp.Result.String())
	require.NotNil(e.t, resp.BankLink)
	return resp.BankLink
}

// requireLinkNotFound requires a GetBankLink to answer NOT_FOUND.
func (e *serverEnv) requireLinkNotFound(u testUser, id *bankplaidpb.BankLinkId) {
	e.t.Helper()
	resp, err := e.getLink(u, id)
	require.NoError(e.t, err)
	require.Equal(e.t, bankplaidpb.GetBankLinkResponse_NOT_FOUND.String(), resp.Result.String())
	require.Nil(e.t, resp.BankLink)
}

// processorToken has a processor token made for one of a user's accounts, as a
// payout service does.
func (e *serverEnv) processorToken(u testUser, id *bankplaidpb.BankAccountId) (*bankplaid.ProcessorToken, error) {
	return e.links.CreateProcessorToken(e.ctx, u.id, bankplaid.AccountID(id.Value), testProcessor)
}

// testProcessor is the processor tokens are made for. The fake takes any.
const testProcessor = "coinbase"

// requireUpdated requires a CompleteBankUpdate to answer OK, and returns the
// link.
func (e *serverEnv) requireUpdated(u testUser, id *bankplaidpb.BankLinkId) *bankplaidpb.BankLink {
	e.t.Helper()
	resp, err := e.completeUpdate(u, id)
	require.NoError(e.t, err)
	require.Equal(e.t, bankplaidpb.CompleteBankUpdateResponse_OK, resp.Result)
	require.NotNil(e.t, resp.BankLink)
	return resp.BankLink
}

func (e *serverEnv) mustRemove(u testUser, id *bankplaidpb.BankLinkId) {
	e.t.Helper()
	resp, err := e.remove(u, id)
	require.NoError(e.t, err)
	require.Equal(e.t, bankplaidpb.RemoveBankLinkResponse_OK, resp.Result)
}

func requireInternal(t *testing.T, err error) {
	t.Helper()
	require.Equal(t, codes.Internal, status.Code(err), "%v", err)
}

// linked is a bank a user linked.
type linked struct {
	key         bankplaid.IdempotencyKey
	publicToken string
	itemID      string
	link        *bankplaidpb.BankLink
}

// linkBank has a user go through Link as spec says, and links the bank.
func (e *serverEnv) linkBank(u testUser, spec plaidtest.ItemSpec) linked {
	e.t.Helper()
	l := linked{key: newKey()}
	l.publicToken, l.itemID = e.plaid.CreatePublicToken(spec)
	l.link = e.requireCompletes(u, l.key, l.publicToken, bankplaidpb.CompleteBankLinkResponse_OK)
	return l
}

// linkBanks links n banks new to the user, one a second.
func (e *serverEnv) linkBanks(u testUser, n int) []linked {
	e.t.Helper()
	out := make([]linked, n)
	for i := range out {
		e.clock.Advance(time.Second)
		out[i] = e.linkBank(u, plaidtest.ItemSpec{InstitutionID: e.newBank()})
	}
	return out
}

// linkOften links one bank new to the user n times over.
func (e *serverEnv) linkOften(u testUser, n int) {
	e.t.Helper()
	bank := e.newBank()
	for range n {
		e.linkBank(u, plaidtest.ItemSpec{InstitutionID: bank})
	}
}

// newBank makes a US bank known to the fake, and returns its ID.
func (e *serverEnv) newBank() string {
	id := newInstitutionID()
	e.plaid.AddInstitution(id, "Bank "+id, false)
	return id
}

// requireLive requires a connection to be the one a link runs on, untouched at
// Plaid.
func (e *serverEnv) requireLive(itemID string) {
	e.t.Helper()
	require.False(e.t, e.plaid.IsItemRemoved(itemID), "disconnected at plaid")
	requireState(e.t, e.store, itemID, bankplaid.ConnectionLinked)
}

// requireDisconnected requires a connection to be gone, at Plaid and here.
func (e *serverEnv) requireDisconnected(itemID string) {
	e.t.Helper()
	require.True(e.t, e.plaid.IsItemRemoved(itemID), "still connected at plaid")
	requireNoConnection(e.t, e.store, itemID)
}

// requireLeftOver requires a connection to be waiting to be cleaned up, with a
// token that can still be read.
func (e *serverEnv) requireLeftOver(itemID string) {
	e.t.Helper()
	requireState(e.t, e.store, itemID, bankplaid.ConnectionRemoving)
	connection, err := e.store.GetConnection(e.ctx, itemID)
	require.NoError(e.t, err)
	require.False(e.t, connection.CleanupDueAt.After(e.clock.Now()))
	_, err = e.tokens.Decrypt(e.ctx, connection.Owner(), connection.AccessToken)
	require.NoError(e.t, err)
}

// tokenPrefixes are what every token of Plaid's that the server handles
// starts with, the fake's and the Sandbox's alike.
var tokenPrefixes = []string{"public-sandbox", "access-sandbox", "link-sandbox", "processor-sandbox"}

// requireNoTokensLogged requires that nothing logged holds a token.
func requireNoTokensLogged(t *testing.T, logs *observer.ObservedLogs) {
	t.Helper()
	for _, entry := range logs.All() {
		text := renderEntry(t, entry)
		for _, prefix := range tokenPrefixes {
			require.NotContains(t, text, prefix, "log entry %q", entry.Message)
		}
	}
}

// renderEntry is everything an observed log entry says: its message, its
// fields as fmt prints them, and the entry as zap's JSON encoder writes it. A
// string field that reads as base64 is rendered decoded as well, since a
// request logged as its marshalled bytes holds every string it carries.
func renderEntry(t *testing.T, entry observer.LoggedEntry) string {
	t.Helper()
	buf, err := zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()).EncodeEntry(entry.Entry, entry.Context)
	require.NoError(t, err)
	defer buf.Free()
	text := entry.Message + " " + fmt.Sprint(entry.ContextMap()) + " " + buf.String()
	for _, field := range entry.Context {
		if field.Type != zapcore.StringType {
			continue
		}
		for _, encoding := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
			if decoded, err := encoding.DecodeString(field.String); err == nil {
				text += " " + string(decoded)
			}
		}
	}
	return text
}

// errInjected is what a hook fails a call with.
var errInjected = errors.New("injected failure")

// hooks let a test act inside an RPC, at a call the server makes: a method of
// the store, of the Plaid client, or of the cipher, which no two share a name
// of. Each hook is used once, in the order set, so a hook may itself call the
// server.
type hooks struct {
	mu            sync.Mutex
	before, after map[string][]hook
	made          map[string]int
}

// hook is given the call's context. What it returns, if not nil, is returned
// for the call.
type hook func(ctx context.Context) error

func newHooks() *hooks {
	return &hooks{before: make(map[string][]hook), after: make(map[string][]hook), made: make(map[string]int)}
}

// beforeNext runs f in place of the next call of the method, which is then made
// unless f fails it.
func (h *hooks) beforeNext(method string, f hook) { h.add(h.before, method, f) }

// afterNext runs f after the next call of the method that succeeds.
func (h *hooks) afterNext(method string, f hook) { h.add(h.after, method, f) }

// failNext fails the next call of the method, which does nothing.
func (h *hooks) failNext(method string) {
	h.beforeNext(method, func(context.Context) error { return errInjected })
}

// loseNext lets the next call of the method take effect, and fails it.
func (h *hooks) loseNext(method string) {
	h.afterNext(method, func(context.Context) error { return errInjected })
}

// count is how many calls of the method were made, failed ones included.
func (h *hooks) count(method string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.made[method]
}

func (h *hooks) add(to map[string][]hook, method string, f hook) {
	h.mu.Lock()
	defer h.mu.Unlock()
	to[method] = append(to[method], f)
}

// requireHooksUsed requires every hook set to have been used, so a test that
// forces a race is known to have had it.
func (e *serverEnv) requireHooksUsed() {
	e.t.Helper()
	e.hooks.mu.Lock()
	defer e.hooks.mu.Unlock()
	for _, left := range []map[string][]hook{e.before, e.after} {
		for method, hooks := range left {
			require.Empty(e.t, hooks, "hooks on %s not used", method)
		}
	}
}

func (h *hooks) clear() {
	h.mu.Lock()
	defer h.mu.Unlock()
	clear(h.before)
	clear(h.after)
}

func (h *hooks) run(from map[string][]hook, method string, ctx context.Context) error {
	h.mu.Lock()
	var f hook
	if queue := from[method]; len(queue) > 0 {
		f, from[method] = queue[0], slices.Clone(queue[1:])
	}
	h.mu.Unlock()
	if f == nil {
		return nil
	}

	// A hook that fails the test ends the goroutine it is on, which must not be
	// the RPC's: the test would wait for an answer that never comes.
	err := errors.New("the hook failed the test")
	done := make(chan struct{})
	go func() {
		defer close(done)
		err = f(ctx)
	}()
	<-done
	return err
}

func hooked[T any](h *hooks, ctx context.Context, method string, call func() (T, error)) (T, error) {
	h.mu.Lock()
	h.made[method]++
	h.mu.Unlock()

	var zero T
	if err := h.run(h.before, method, ctx); err != nil {
		return zero, err
	}
	out, err := call()
	if err != nil {
		return out, err
	}
	if err := h.run(h.after, method, ctx); err != nil {
		return zero, err
	}
	return out, nil
}

func hookedErr(h *hooks, ctx context.Context, method string, call func() error) error {
	_, err := hooked(h, ctx, method, func() (struct{}, error) { return struct{}{}, call() })
	return err
}

// meet returns a hook for n calls, none of which goes on before all n have got
// there.
func meet(n int) hook {
	var mu sync.Mutex
	arrived, all := 0, make(chan struct{})
	return func(context.Context) error {
		mu.Lock()
		if arrived++; arrived == n {
			close(all)
		}
		mu.Unlock()
		select {
		case <-all:
			return nil
		case <-time.After(10 * time.Second):
			return errors.New("the calls to meet did not all come")
		}
	}
}

// meetBefore has the next n calls of the method wait for one another.
func (h *hooks) meetBefore(method string, n int) {
	f := meet(n)
	for range n {
		h.beforeNext(method, f)
	}
}

type hookedStore struct {
	bankplaid.Store
	hooks *hooks
}

func (s *hookedStore) GetAttempt(ctx context.Context, userID *commonpb.UserId, key bankplaid.IdempotencyKey) (*bankplaid.Attempt, error) {
	return hooked(s.hooks, ctx, "GetAttempt", func() (*bankplaid.Attempt, error) { return s.Store.GetAttempt(ctx, userID, key) })
}

func (s *hookedStore) ClaimConnection(ctx context.Context, claim *bankplaid.ConnectionClaim, now time.Time) (*bankplaid.Connection, error) {
	return hooked(s.hooks, ctx, "ClaimConnection", func() (*bankplaid.Connection, error) { return s.Store.ClaimConnection(ctx, claim, now) })
}

func (s *hookedStore) CompleteLink(ctx context.Context, completion *bankplaid.LinkCompletion, now time.Time) (*bankplaid.CompletedLink, error) {
	return hooked(s.hooks, ctx, "CompleteLink", func() (*bankplaid.CompletedLink, error) { return s.Store.CompleteLink(ctx, completion, now) })
}

func (s *hookedStore) RefuseAttempt(ctx context.Context, userID *commonpb.UserId, key bankplaid.IdempotencyKey, answer bankplaid.Answer, now time.Time) (*bankplaid.RefusedAttempt, error) {
	return hooked(s.hooks, ctx, "RefuseAttempt", func() (*bankplaid.RefusedAttempt, error) { return s.Store.RefuseAttempt(ctx, userID, key, answer, now) })
}

func (s *hookedStore) GetLinks(ctx context.Context, userID *commonpb.UserId) ([]*bankplaid.BankLink, error) {
	return hooked(s.hooks, ctx, "GetLinks", func() ([]*bankplaid.BankLink, error) { return s.Store.GetLinks(ctx, userID) })
}

func (s *hookedStore) GetLink(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID) (*bankplaid.BankLink, error) {
	return hooked(s.hooks, ctx, "GetLink", func() (*bankplaid.BankLink, error) { return s.Store.GetLink(ctx, userID, id) })
}

func (s *hookedStore) GetUsage(ctx context.Context, userID *commonpb.UserId) (*bankplaid.Usage, error) {
	return hooked(s.hooks, ctx, "GetUsage", func() (*bankplaid.Usage, error) { return s.Store.GetUsage(ctx, userID) })
}

func (s *hookedStore) RecordRead(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID, read *bankplaid.LinkRead) (*bankplaid.BankLink, bool, error) {
	return hookedChange(s.hooks, ctx, "RecordRead", func() (*bankplaid.BankLink, bool, error) { return s.Store.RecordRead(ctx, userID, id, read) })
}

func (s *hookedStore) RecordDisconnect(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID, itemID string, at time.Time) (*bankplaid.BankLink, bool, error) {
	return hookedChange(s.hooks, ctx, "RecordDisconnect", func() (*bankplaid.BankLink, bool, error) {
		return s.Store.RecordDisconnect(ctx, userID, id, itemID, at)
	})
}

func (s *hookedStore) ClearDisconnect(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID, itemID string) (*bankplaid.BankLink, bool, error) {
	return hookedChange(s.hooks, ctx, "ClearDisconnect", func() (*bankplaid.BankLink, bool, error) { return s.Store.ClearDisconnect(ctx, userID, id, itemID) })
}

// hookedChange is hooked for a write that says whether it changed a link.
func hookedChange(h *hooks, ctx context.Context, method string, call func() (*bankplaid.BankLink, bool, error)) (*bankplaid.BankLink, bool, error) {
	type change struct {
		link    *bankplaid.BankLink
		changed bool
	}
	out, err := hooked(h, ctx, method, func() (change, error) {
		link, changed, err := call()
		return change{link: link, changed: changed}, err
	})
	return out.link, out.changed, err
}

func (s *hookedStore) RemoveLink(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID, itemID string) (bool, error) {
	return hooked(s.hooks, ctx, "RemoveLink", func() (bool, error) { return s.Store.RemoveLink(ctx, userID, id, itemID) })
}

func (s *hookedStore) GetConnection(ctx context.Context, itemID string) (*bankplaid.Connection, error) {
	return hooked(s.hooks, ctx, "GetConnection", func() (*bankplaid.Connection, error) { return s.Store.GetConnection(ctx, itemID) })
}

func (s *hookedStore) DeleteConnection(ctx context.Context, itemID string) error {
	return hookedErr(s.hooks, ctx, "DeleteConnection", func() error { return s.Store.DeleteConnection(ctx, itemID) })
}

func (s *hookedStore) GetConnectionsDueForCleanup(ctx context.Context, asOf time.Time, limit int) ([]*bankplaid.Connection, error) {
	return hooked(s.hooks, ctx, "GetConnectionsDueForCleanup", func() ([]*bankplaid.Connection, error) {
		return s.Store.GetConnectionsDueForCleanup(ctx, asOf, limit)
	})
}

func (s *hookedStore) ClaimForCleanup(ctx context.Context, itemID string, asOf, until time.Time) (*bankplaid.Connection, error) {
	return hooked(s.hooks, ctx, "ClaimForCleanup", func() (*bankplaid.Connection, error) { return s.Store.ClaimForCleanup(ctx, itemID, asOf, until) })
}

type hookedAPI struct {
	plaid.API
	hooks *hooks
}

func (a *hookedAPI) CreateLinkToken(ctx context.Context, clientUserID string, platform plaid.Platform) (*plaid.LinkToken, error) {
	return hooked(a.hooks, ctx, "CreateLinkToken", func() (*plaid.LinkToken, error) { return a.API.CreateLinkToken(ctx, clientUserID, platform) })
}

func (a *hookedAPI) CreateUpdateLinkToken(ctx context.Context, clientUserID, accessToken string, platform plaid.Platform) (*plaid.LinkToken, error) {
	return hooked(a.hooks, ctx, "CreateUpdateLinkToken", func() (*plaid.LinkToken, error) {
		return a.API.CreateUpdateLinkToken(ctx, clientUserID, accessToken, platform)
	})
}

func (a *hookedAPI) ExchangePublicToken(ctx context.Context, publicToken string) (*plaid.PublicTokenExchange, error) {
	return hooked(a.hooks, ctx, "ExchangePublicToken", func() (*plaid.PublicTokenExchange, error) { return a.API.ExchangePublicToken(ctx, publicToken) })
}

func (a *hookedAPI) GetItem(ctx context.Context, accessToken string) (*plaid.Item, error) {
	return hooked(a.hooks, ctx, "GetItem", func() (*plaid.Item, error) { return a.API.GetItem(ctx, accessToken) })
}

func (a *hookedAPI) GetAccounts(ctx context.Context, accessToken string) (*plaid.Accounts, error) {
	return hooked(a.hooks, ctx, "GetAccounts", func() (*plaid.Accounts, error) { return a.API.GetAccounts(ctx, accessToken) })
}

func (a *hookedAPI) RemoveItem(ctx context.Context, accessToken string) error {
	return hookedErr(a.hooks, ctx, "RemoveItem", func() error { return a.API.RemoveItem(ctx, accessToken) })
}

func (a *hookedAPI) GetInstitution(ctx context.Context, institutionID string) (*plaid.Institution, error) {
	return hooked(a.hooks, ctx, "GetInstitution", func() (*plaid.Institution, error) { return a.API.GetInstitution(ctx, institutionID) })
}

func (a *hookedAPI) CreateProcessorToken(ctx context.Context, accessToken, accountID, processor string) (string, error) {
	return hooked(a.hooks, ctx, "CreateProcessorToken", func() (string, error) {
		return a.API.CreateProcessorToken(ctx, accessToken, accountID, processor)
	})
}

func (a *hookedAPI) GetWebhookVerificationKey(ctx context.Context, keyID string) (*plaid.WebhookVerificationKey, error) {
	return hooked(a.hooks, ctx, "GetWebhookVerificationKey", func() (*plaid.WebhookVerificationKey, error) { return a.API.GetWebhookVerificationKey(ctx, keyID) })
}

type hookedCipher struct {
	bankplaid.TokenCipher
	hooks *hooks
}

func (c *hookedCipher) Encrypt(ctx context.Context, owner bankplaid.TokenOwner, accessToken string) (bankplaid.EncryptedToken, error) {
	return hooked(c.hooks, ctx, "Encrypt", func() (bankplaid.EncryptedToken, error) { return c.TokenCipher.Encrypt(ctx, owner, accessToken) })
}

func (c *hookedCipher) Decrypt(ctx context.Context, owner bankplaid.TokenOwner, token bankplaid.EncryptedToken) (string, error) {
	return hooked(c.hooks, ctx, "Decrypt", func() (string, error) { return c.TokenCipher.Decrypt(ctx, owner, token) })
}

// callRecorder is an interceptor that keeps the server's end of each RPC of
// the Bank service, for a test whose client goes away: what the client gets
// then says nothing of when the server noticed or was done.
type callRecorder struct {
	mu   sync.Mutex
	last *recordedCall
	// outOfTime, when set, is when the deadline of the calls made passes.
	outOfTime chan struct{}
}

// deadlineOnDemand gives the calls made from now on a deadline, and returns
// what makes it pass. It is the server's because a client's own may reach the
// server as the client going away instead.
func (r *callRecorder) deadlineOnDemand() (pass func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	over := make(chan struct{})
	r.outOfTime = over
	return func() { close(over) }
}

// timedContext is a context whose deadline passes when over is closed.
type timedContext struct {
	context.Context
	over <-chan struct{}
}

func (c timedContext) Done() <-chan struct{} { return c.over }

func (c timedContext) Err() error {
	select {
	case <-c.over:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

type recordedCall struct {
	// ctx is the request's, which ends once the server knows the client has
	// gone.
	ctx context.Context
	// done is closed once the handler has returned err.
	done chan struct{}
	err  error
}

func (r *callRecorder) intercept(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if !strings.Contains(info.FullMethod, "flipcash.bank.plaid.v1.Bank") {
		return handler(ctx, req)
	}
	r.mu.Lock()
	if r.outOfTime != nil {
		ctx = timedContext{Context: ctx, over: r.outOfTime}
	}
	call := &recordedCall{ctx: ctx, done: make(chan struct{})}
	r.last = call
	r.mu.Unlock()
	defer close(call.done)
	resp, err := handler(ctx, req)
	call.err = err
	return resp, err
}

// current is the call made last.
func (r *callRecorder) current() *recordedCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.last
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
