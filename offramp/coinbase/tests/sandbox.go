//go:build cdpsandbox

package tests

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"reflect"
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
	"google.golang.org/grpc/status"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	kyccoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/kyc/coinbase/v1"
	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/auth"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	bankplaid_memory "github.com/code-payments/flipcash2-server/bank/plaid/memory"
	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/customers"
	"github.com/code-payments/flipcash2-server/cdp/customers/customerstest"
	cdppayments "github.com/code-payments/flipcash2-server/cdp/payments"
	kyccoinbase "github.com/code-payments/flipcash2-server/kyc/coinbase"
	kyc_memory "github.com/code-payments/flipcash2-server/kyc/coinbase/memory"
	"github.com/code-payments/flipcash2-server/offramp/coinbase"
	"github.com/code-payments/flipcash2-server/plaid/plaidtest"
	"github.com/code-payments/flipcash2-server/testutil"
)

// RunSandboxTests runs the Offramp server against Coinbase's CDP Sandbox, as
// key, a Sandbox API key, driving it only through GetPayoutOptions,
// AuthorizeAch and EnableBankAccount, as the app does, and looking at
// Coinbase's side with a client of its own. Each path is a subtest with fresh
// users and a server of its own, on real clients of Coinbase's Customers API,
// which says where a user stands, and of its payment APIs; teardown resets the
// store after each.
//
// Only Coinbase is real. A user is verified at the Sandbox directly, with its
// magic approve SSN and the placeholders the customers package's Sandbox test
// submits, and their customer recorded in the KYC store as the Kyc server
// records it. Banks are linked in bank linking's store, as CompleteBankLink
// links them, with nothing at Plaid, but for the refusals path's, linked at
// Plaid's fake too, since a token Coinbase rejects has the server read its
// link there. Plaid's Sandbox cannot make a processor token Coinbase's takes,
// so the server gets its tokens from WithProcessorTokenSource, Coinbase's
// synthetic processor-sandbox-<uuid> ones, the same for an account while its
// link runs on the same Item and Plaid keeps the account's ID there, as Plaid
// gives them, or the ones Coinbase reserves to force an outcome.
//
// Every customer is deleted when its path ends, pass or fail, looked up from
// the KYC store, and Coinbase is asked whether it is gone; the last thing
// logged is how many were created and deleted. Coinbase cannot delete an
// account, so each user who enables a bank account leaves theirs behind,
// named offramp-<hex user id>, with its deposit address.
//
// It does not cover what the Sandbox cannot be brought to do, or what asks
// nothing of Coinbase, all of which RunServerTests covers against the fakes:
//
//   - Plaid: refusing a processor token, a link that needs action, an
//     account or link gone there, and a link that moved on from a token
//     Coinbase rejects;
//   - customer_not_authorized from the payment APIs for a user whose status
//     reads VERIFIED, and link_provider_not_enabled_for_entity;
//   - a payment method Coinbase makes inactive, and a deposit address it holds
//     inactive. Its terminated token makes one active at first;
//   - an account not ready for a deposit address, and an address made
//     pending: the paths take either in their stride, as the app does, if the
//     Sandbox answers so, and log it;
//   - the staff gate, the order of the answers, an enable under way holding
//     the lease, a client gone, and the store's failures but the one the
//     lost answer's path makes;
//   - GetPayoutStatus and ListPayouts, which read the store alone, and
//     StartPayout, which is not built.
func RunSandboxTests(t *testing.T, accounts account.Store, store coinbase.Store, key cdp.APIKey, teardown func()) {
	s := newSandboxSuite(t, key)
	t.Cleanup(func() { s.ledger.report(t) })

	for _, path := range []struct {
		name string
		run  func(t *testing.T, e *sandboxEnv)
	}{
		{"main path", testSandbox_MainPath},
		{"accounts at once", testSandbox_AccountsAtOnce},
		{"answer lost", testSandbox_AnswerLost},
		{"relink required", testSandbox_RelinkRequired},
		{"refusals", testSandbox_Refusals},
		{"kyc", testSandbox_Kyc},
	} {
		t.Run(path.name, func(t *testing.T) {
			path.run(t, s.newEnv(t, serverDeps{accounts: accounts, store: store, teardown: teardown}))
		})
	}
}

const (
	// sandboxWait is how long the Sandbox gets to finish what it does on its
	// own.
	sandboxWait = 90 * time.Second

	// sandboxCallTimeout bounds each call to Coinbase, well within the
	// server's enableTimeout.
	sandboxCallTimeout = 30 * time.Second

	// sandboxUserAgent is the user agent of every request to the servers.
	sandboxUserAgent = "FlipcashSandboxTest/1.0 (synthetic)"
)

// sandboxIP is the requester address of every request to the servers, and
// the one the customers are verified from, from a documentation range.
var sandboxIP = netip.MustParseAddr("203.0.113.42")

// The values Coinbase reserves in its Sandbox, as package payments' Sandbox
// test has them.
const (
	// sandboxAgreementVersionID is the one agreement version it accepts, and
	// so the version of the servers' ACH authorization.
	sandboxAgreementVersionID = "2026-ach-test"

	// The processor tokens that force an outcome when a payment method is
	// created.
	sandboxTokenVerificationFailed = "processor-sandbox-cd000000-0000-4000-8000-000000000001"
	sandboxTokenRejected           = "processor-sandbox-cd000000-0000-4000-8000-000000000002"
	sandboxTokenUnsupported        = "processor-sandbox-cd000000-0000-4000-8000-000000000003"
	sandboxTokenUnavailable        = "processor-sandbox-cd000000-0000-4000-8000-000000000004"
	sandboxTokenRateLimited        = "processor-sandbox-cd000000-0000-4000-8000-000000000005"
	sandboxTokenAlreadyExists      = "processor-sandbox-cd000000-0000-4000-8000-000000000006"
	sandboxTokenInternalError      = "processor-sandbox-cd000000-0000-4000-8000-000000000007"
	sandboxTokenInvalid            = "processor-sandbox-cd000000-0000-4000-8000-000000000008"
)

// sandboxConfig is the servers' config: the agreement version Coinbase's
// Sandbox accepts, with the placeholder text, and no limits.
func sandboxConfig() coinbase.Config {
	return coinbase.Config{AchAuthorization: coinbase.AchAuthorization{VersionID: sandboxAgreementVersionID, Text: testAchText}}
}

// sandboxSuite is what the paths share: the key, the clients of the suite's
// own, and the count of what was made at Coinbase.
type sandboxSuite struct {
	key cdp.APIKey

	// customers is the Customers API, where users are verified, and which the
	// servers' status readers read.
	customers *customers.Client
	// direct is a client of the payment APIs, to look at Coinbase's side
	// with. What it does is on no server's wire.
	direct *cdppayments.Client

	ledger *sandboxLedger
}

func newSandboxSuite(t *testing.T, key cdp.APIKey) *sandboxSuite {
	t.Helper()
	httpClient := &http.Client{Timeout: sandboxCallTimeout}
	customersClient, err := customers.NewClient(httpClient, customers.SandboxBaseURL, key.ID, key.PrivateKey)
	require.NoError(t, err)
	direct, err := cdppayments.NewClient(httpClient, cdp.SandboxBaseURL, key.ID, key.PrivateKey)
	require.NoError(t, err)
	return &sandboxSuite{key: key, customers: customersClient, direct: direct, ledger: &sandboxLedger{deleted: make(map[string]bool)}}
}

// sandboxLedger is every customer the suite created at Coinbase, whether each
// is gone, and the accounts left behind.
type sandboxLedger struct {
	mu         sync.Mutex
	customers  []string
	deleted    map[string]bool
	leftBehind []string
}

func (l *sandboxLedger) created(customerID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.customers = append(l.customers, customerID)
}

func (l *sandboxLedger) gone(customerID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.deleted[customerID] = true
}

func (l *sandboxLedger) left(accountID string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.leftBehind = append(l.leftBehind, accountID)
}

// report says what was created and deleted, and fails the test unless every
// customer was.
func (l *sandboxLedger) report(t *testing.T) {
	l.mu.Lock()
	defer l.mu.Unlock()
	deleted := 0
	for _, id := range l.customers {
		if l.deleted[id] {
			deleted++
		} else {
			t.Errorf("customer %s may be left at Coinbase", id)
		}
	}
	t.Logf("created %d customers at Coinbase; %d deleted, each read back not_found", len(l.customers), deleted)
	t.Logf("left %d accounts behind, which Coinbase cannot delete: %s", len(l.leftBehind), strings.Join(l.leftBehind, ", "))
}

// sandboxEnv is a server whose Coinbase is the Sandbox. Its serverEnv has no
// fakes of Coinbase: only what does not use them may be called on it.
type sandboxEnv struct {
	*serverEnv
	suite *sandboxSuite

	// serverClock is the server's clock.
	serverClock *sandboxClock
	// processorTokens is where the server gets processor tokens.
	processorTokens *sandboxTokens
	// kycStatus reads where a user stands, as the server reads it.
	kycStatus *kyccoinbase.StatusReader
}

// newEnv builds an env on the driver's store. As newServerEnv's, nothing
// logged may hold an IP address, a user agent or a processor token, which is
// checked when the path ends; nor may Plaid have been asked for a processor
// token. Plaid's fake is only read, for a link whose token Coinbase rejects.
func (s *sandboxSuite) newEnv(t *testing.T, deps serverDeps) *sandboxEnv {
	t.Helper()
	observed, logs := observer.New(zapcore.DebugLevel)
	log := zap.New(zapcore.NewTee(zaptest.NewLogger(t).Core(), observed))

	// The clock of bank linking, which stands still: a link is read at
	// Plaid's fake only when Coinbase rejects its token, however old it is.
	clock := &testClock{now: time.Now().UTC()}
	plaidFake := plaidtest.NewServer(plaidtest.WithClock(clock.Now))
	t.Cleanup(plaidFake.Close)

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
		kycStore:    kyc_memory.NewInMemory(),
		wire:        &cdpWire{next: http.DefaultTransport},
		tokens:      &sensitive{},
		requesterIP: &testResolver{addr: sandboxIP},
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
	var err error
	env.cdp, err = cdppayments.NewClient(&http.Client{Transport: env.wire, Timeout: sandboxCallTimeout}, cdp.SandboxBaseURL, s.key.ID, s.key.PrivateKey)
	require.NoError(t, err)

	// Calls end before the test binary is killed for taking too long, which
	// would skip every cleanup and leave the customers at Coinbase.
	if deadline, ok := t.Deadline(); ok {
		ctx, cancel := context.WithDeadline(env.ctx, deadline.Add(-2*time.Minute))
		t.Cleanup(cancel)
		env.ctx = ctx
	}

	e := &sandboxEnv{
		serverEnv:       env,
		suite:           s,
		serverClock:     &sandboxClock{offset: -time.Minute},
		processorTokens: &sandboxTokens{links: env.links, issued: env.tokens, tokens: make(map[sandboxTokenKey]string)},
		kycStatus:       kyccoinbase.NewStatusReader(env.kycStore, s.customers),
	}
	e.client = e.serve(sandboxConfig())
	env.userAgents.send(sandboxUserAgent)

	t.Cleanup(deps.teardown)
	t.Cleanup(func() {
		require.Empty(t, env.plaidCalls.asked(), "Plaid was asked for a processor token")
		env.requireNothingSensitiveLogged()
	})
	return e
}

// serve starts a server with the config on the env's store, links, KYC store
// and wire, and returns a client of it.
func (e *sandboxEnv) serve(config coinbase.Config) offrampcoinbasepb.OfframpClient {
	e.t.Helper()
	server, err := coinbase.NewServer(
		e.log,
		e.authz,
		e.accounts,
		&failingStore{Store: e.store, failures: e.failures},
		e.links,
		e.kycStatus,
		&failingKyc{Store: e.kycStore, failures: e.failures},
		e.cdp,
		e.requesterIP.resolve,
		config,
		coinbase.WithClock(e.serverClock.Now),
		coinbase.WithProcessorTokenSource(e.processorTokens.source),
	)
	require.NoError(e.t, err)
	cc := testutil.RunGRPCServer(e.t, e.log,
		testutil.WithService(func(s *grpc.Server) { offrampcoinbasepb.RegisterOfframpServer(s, server) }),
		testutil.WithUnaryServerInterceptor(e.handling.intercept),
		testutil.WithUnaryServerInterceptor(e.userAgents.intercept),
	)
	return offrampcoinbasepb.NewOfframpClient(cc)
}

// sandboxClock is the server's clock: the time now, a minute behind, and
// moved on by what a test moves it on by. Behind, what the server stamps and
// sends Coinbase, when a user agreed, is in Coinbase's past whatever the two
// machines' clocks say, as Coinbase requires, and stays so when a test moves
// the clock on by less than that.
type sandboxClock struct {
	mu     sync.Mutex
	offset time.Duration
}

func (c *sandboxClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().UTC().Add(c.offset)
}

func (c *sandboxClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offset += d
}

// toMinuteStart moves the clock on to the start of its next minute, so that
// what follows within a few seconds is in one minute.
func (c *sandboxClock) toMinuteStart() {
	now := c.Now()
	c.Advance(now.Truncate(time.Minute).Add(time.Minute).Sub(now))
}

// sandboxTokens gives the server processor tokens: for an account on the Item
// its link runs on now, under the Plaid account ID it has there now, the one
// set for it (force), or else a synthetic one of its own, which it gives from
// then on, as Plaid does. Every one is a value no log may hold.
type sandboxTokens struct {
	links  *bankplaid.Links
	issued *sensitive

	mu     sync.Mutex
	tokens map[sandboxTokenKey]string
}

type sandboxTokenKey struct {
	account        bankplaid.AccountID
	itemID         string
	plaidAccountID string
}

// tokenKey is the key of the token for the account on the link's Item.
func tokenKey(link *bankplaid.BankLink, account *bankplaid.BankAccount) sandboxTokenKey {
	return sandboxTokenKey{account: account.ID, itemID: link.ItemID, plaidAccountID: account.PlaidAccountID}
}

// source is the server's ProcessorTokenSource.
func (s *sandboxTokens) source(ctx context.Context, userID *commonpb.UserId, accountID bankplaid.AccountID) (*bankplaid.ProcessorToken, error) {
	link, account, err := s.links.GetAccount(ctx, userID, accountID)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := tokenKey(link, account)
	token, ok := s.tokens[key]
	if !ok {
		token = "processor-sandbox-" + uuid.NewString()
		s.tokens[key] = token
		s.keepSecret(token)
	}
	return &bankplaid.ProcessorToken{Token: token, LinkID: link.ID, ItemID: link.ItemID, PlaidAccountID: account.PlaidAccountID}, nil
}

// force has the account's token on the link's Item be token.
func (s *sandboxTokens) force(link *bankplaid.BankLink, account *bankplaid.BankAccount, token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokens[tokenKey(link, account)] = token
	s.keepSecret(token)
}

// of is the token given for the account on the link's Item, empty for none.
func (s *sandboxTokens) of(link *bankplaid.BankLink, account *bankplaid.BankAccount) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tokens[tokenKey(link, account)]
}

// keepSecret adds a token to what no log may hold, and what is left of it
// without the prefix that names its kind, which is as much a secret.
func (s *sandboxTokens) keepSecret(token string) {
	s.issued.add(token)
	if _, rest, ok := strings.Cut(token, "-sandbox-"); ok {
		s.issued.add(rest)
	}
}

// Users and their customers at Coinbase.

// newCustomer makes the user a customer of Coinbase's, which knows nothing of
// them yet, and records it in the KYC store as the Kyc server records one,
// after arranging for the customer to be deleted when the path ends, pass or
// fail. The customer is looked up from the store at cleanup, and is the one
// made should recording it have failed.
func (e *sandboxEnv) newCustomer(u testUser) string {
	e.t.Helper()
	var made string
	e.t.Cleanup(func() { e.deleteCustomer(u, made) })

	customer, err := e.suite.customers.Create(e.ctx, uuid.NewString(), nil)
	require.NoError(e.t, err)
	made = customer.ID
	e.suite.ledger.created(customer.ID)
	e.t.Logf("created customer %s", customer.ID)

	_, created, err := e.kycStore.PutCustomer(e.ctx, &kyccoinbase.CustomerRecord{UserID: u.id, CustomerID: customer.ID, CreatedAt: time.Now()})
	require.NoError(e.t, err)
	require.True(e.t, created)
	return customer.ID
}

// deleteCustomer deletes the user's customer, and checks that a read answers
// not_found. The accounts it had are counted as left behind.
func (e *sandboxEnv) deleteCustomer(u testUser, made string) {
	t := e.t
	// The path's context may be over.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	id := made
	record, err := e.kycStore.GetCustomer(ctx, u.id)
	switch {
	case err == nil:
		id = record.CustomerID
	case !errors.Is(err, kyccoinbase.ErrNotFound):
		t.Errorf("cleanup: reading the customer record: %v", err)
	}
	if id == "" {
		return
	}

	if accounts, err := e.suite.direct.ListAccounts(ctx, id); err != nil {
		t.Errorf("cleanup: listing the accounts of customer %s: %v", id, err)
	} else {
		for _, a := range accounts {
			e.suite.ledger.left(a.ID)
		}
	}
	if err := e.suite.customers.Delete(ctx, id); err != nil && !customers.IsNotFound(err) {
		t.Errorf("cleanup: deleting customer %s: %v", id, err)
		return
	}
	if _, err := e.suite.customers.Get(ctx, id); customers.IsNotFound(err) {
		e.suite.ledger.gone(id)
		t.Logf("deleted customer %s; a read answers not_found", id)
	} else {
		t.Errorf("cleanup: customer %s still readable after delete: %v", id, err)
	}
}

// The placeholders the customers package's Sandbox test submits.
const (
	sandboxFirstName = "Jane"
	sandboxLastName  = "Doe"
	sandboxEmail     = "jane.doe@example.com"
	sandboxPhone     = "+15551234567"
)

// offrampCapabilities requests every capability PRODUCT_OFFRAMP is read from
// (productSets in package kyc/coinbase).
func offrampCapabilities() map[customers.CapabilityName]customers.CapabilityRequest {
	requested := make(map[customers.CapabilityName]customers.CapabilityRequest)
	for _, capability := range []customers.CapabilityName{
		customers.CapabilityCustodyCrypto, customers.CapabilityCustodyFiat, customers.CapabilityCustodyStablecoin,
		customers.CapabilityTransferStablecoin, customers.CapabilityTradeStablecoin, customers.CapabilityTransferFiat,
	} {
		requested[capability] = customers.CapabilityRequest{Requested: true}
	}
	return requested
}

// submit requests every capability for the customer, with the placeholder
// identity, the magic SSN and a W-9, and accepts the terms, which Coinbase
// lists once it has the address, when accept is set.
func (e *sandboxEnv) submit(customerID, ssn string, accept bool) {
	e.t.Helper()
	compliance := &customers.Compliance{RequesterIPAddress: sandboxIP.String()}
	acceptedAt := time.Now().Add(-5 * time.Second)
	_, err := e.suite.customers.Update(e.ctx, customerID, "", &customers.CustomerInput{
		Capabilities: offrampCapabilities(),
		Individual: &customers.IndividualInput{
			FirstName: sandboxFirstName, LastName: sandboxLastName,
			DateOfBirth: &customers.DateOfBirth{Day: "15", Month: "1", Year: "1990"},
			FullSsn:     ssn,
			Address:     &customers.AddressInput{Line1: "500 Main St", City: "Boston", State: "MA", PostCode: "02108", CountryCode: "US"},
			Email:       sandboxEmail, PhoneNumber: sandboxPhone,
			PurposeOfAccount: "payments_to_friends", SourceOfFunds: "salary",
		},
		TaxAttestations: []customers.TaxAttestation{{UsW9: &customers.UsW9Attestation{EdeliveryConsent: true, AcceptedAt: acceptedAt}}},
		Compliance:      compliance,
	})
	require.NoError(e.t, err)
	if !accept {
		return
	}
	_, err = e.suite.customers.Update(e.ctx, customerID, "", &customers.CustomerInput{
		TosAcceptances: []customers.TosAcceptance{{VersionID: customerstest.TosVersionID, Language: "en", AcceptedAt: acceptedAt}},
		Compliance:     compliance,
	})
	require.NoError(e.t, err)
}

// requestCapabilities requests every capability for the customer, and submits
// nothing else.
func (e *sandboxEnv) requestCapabilities(customerID string) {
	e.t.Helper()
	_, err := e.suite.customers.Update(e.ctx, customerID, "", &customers.CustomerInput{
		Capabilities: offrampCapabilities(),
		Compliance:   &customers.Compliance{RequesterIPAddress: sandboxIP.String()},
	})
	require.NoError(e.t, err)
}

// awaitStatus waits for the user's status for PRODUCT_OFFRAMP, read as the
// server reads it, to be want.
func (e *sandboxEnv) awaitStatus(u testUser, want kyccoinbasepb.KycState_Status) {
	e.t.Helper()
	var last kyccoinbasepb.KycState_Status
	took := e.eventually("the status is "+want.String(), func() bool {
		var err error
		last, err = e.kycStatus.GetStatus(e.ctx, u.id, kyccoinbasepb.Product_PRODUCT_OFFRAMP)
		require.NoError(e.t, err)
		if want == kyccoinbasepb.KycState_VERIFIED {
			require.NotEqual(e.t, kyccoinbasepb.KycState_BLOCKED.String(), last.String(), "the Sandbox blocked an approved customer")
		}
		return last == want
	})
	e.t.Logf("customer %s %s after %s", e.customerID(u), last, took.Round(100*time.Millisecond))
}

// verifiedUser is a staff user whose customer holds every capability
// PRODUCT_OFFRAMP asks for, so that their status reads VERIFIED. They have not
// agreed to the ACH authorization.
func (e *sandboxEnv) verifiedUser() testUser {
	e.t.Helper()
	u := e.newUser()
	e.submit(e.newCustomer(u), customerstest.SsnApprove, true)
	e.awaitStatus(u, kyccoinbasepb.KycState_VERIFIED)
	return u
}

// readyUser is a verified user who has agreed, and their agreement.
func (e *sandboxEnv) readyUser() (testUser, *coinbase.AchAgreement) {
	e.t.Helper()
	u := e.verifiedUser()
	return u, e.agree(u)
}

// eventually calls done once a second until it holds, failing after
// sandboxWait, and returns how long that took.
func (e *sandboxEnv) eventually(what string, done func() bool) time.Duration {
	e.t.Helper()
	began := time.Now()
	for deadline := began.Add(sandboxWait); !done(); time.Sleep(time.Second) {
		if time.Now().After(deadline) {
			e.t.Fatalf("not within %s: %s", sandboxWait, what)
		}
	}
	return time.Since(began)
}

// The RPCs, as the app makes them.

// agree has the user agree to the ACH authorization in force, and returns the
// agreement recorded, which replaced any before it.
func (e *sandboxEnv) agree(u testUser) *coinbase.AchAgreement {
	e.t.Helper()
	at := e.serverClock.Now()
	require.True(e.t, at.Before(time.Now()), "the server's clock is ahead: the agreement would be in Coinbase's future")
	resp, err := e.authorize(u, sandboxAgreementVersionID)
	require.NoError(e.t, err)
	require.Equal(e.t, offrampcoinbasepb.AuthorizeAchResponse_OK.String(), resp.Result.String())
	agreed := e.userRecord(u).Ach
	require.NotNil(e.t, agreed)
	require.False(e.t, agreed.AgreedAt.Before(at), "the agreement was not replaced")
	require.True(e.t, agreed.IPAddress == sandboxIP.String(), "the agreement is not kept with the request's address")
	require.True(e.t, agreed.UserAgent == sandboxUserAgent, "the agreement is not kept with the request's user agent")
	return agreed
}

// enableAsApp enables the account as the app does: again, after a second or
// two, while the server answers Unavailable, while the user's deposit address
// cannot be had yet, or Aborted, while another enable of the account is under
// way. Each such answer is logged. Safe to call from another goroutine.
func (e *sandboxEnv) enableAsApp(u testUser, id bankplaid.AccountID) (*offrampcoinbasepb.EnableBankAccountResponse, error) {
	deadline := time.Now().Add(sandboxWait)
	for {
		resp, err := e.enableBank(u, id)
		code := status.Code(err)
		if (code != codes.Unavailable && code != codes.Aborted) || time.Now().After(deadline) {
			return resp, err
		}
		e.t.Logf("bank account %s: %s, tried again as the app does", id, code)
		time.Sleep(2 * time.Second)
	}
}

// requireEnableAsApp is requireEnable through enableAsApp.
func (e *sandboxEnv) requireEnableAsApp(u testUser, id bankplaid.AccountID, want offrampcoinbasepb.EnableBankAccountResponse_Result) *offrampcoinbasepb.EnableBankAccountResponse {
	e.t.Helper()
	resp, err := e.enableAsApp(u, id)
	require.NoError(e.t, err)
	require.Equal(e.t, want.String(), resp.Result.String())
	require.Equal(e.t, want == offrampcoinbasepb.EnableBankAccountResponse_OK, resp.PayoutOptions != nil)
	return resp
}

// requireEnabled requires the account to be recorded as enabled, with a
// payment method made on the connection itemID under the agreement version
// the Sandbox accepts, and returns its record.
func (e *sandboxEnv) requireEnabled(u testUser, id bankplaid.AccountID, itemID string) *coinbase.BankAccount {
	e.t.Helper()
	record := e.record(u, id)
	require.NotNil(e.t, record)
	require.Equal(e.t, coinbase.BankAccountEnabled, record.State)
	require.Equal(e.t, itemID, record.ItemID)
	require.NotEmpty(e.t, record.PlaidAccountID)
	require.NotEmpty(e.t, record.PaymentMethodID)
	require.Nil(e.t, record.EnablingUntil)
	require.NotNil(e.t, record.Ach)
	require.Equal(e.t, sandboxAgreementVersionID, record.Ach.VersionID)
	return record
}

// requireShownOnceActive requires the options to show the user's deposit
// address once Coinbase has it active, and not before, waiting for it, and the
// address to be recorded active then.
func (e *sandboxEnv) requireShownOnceActive(u testUser, user *coinbase.User) {
	e.t.Helper()
	active := cdppayments.DepositAddressStatusActive
	activeAtOnce := user.DepositAddressActive
	took := e.eventually("the deposit address is shown", func() bool {
		before := e.addressAt(user).Status
		options := e.mustGetOptions(u)
		if options.DepositAddress == nil {
			require.NotEqual(e.t, active, before, "Coinbase had the address active, and the options did not show it")
			return false
		}
		requireShown(e.t, user.DepositAddress, options)
		require.Equal(e.t, active, e.addressAt(user).Status, "the options showed an address Coinbase does not have active")
		return true
	})
	require.True(e.t, e.userRecord(u).DepositAddressActive)
	e.t.Logf("deposit address %s shown after %s; recorded active by the enable: %t", user.DepositAddressID, took.Round(100*time.Millisecond), activeAtOnce)
}

// What Coinbase says, read past the servers' wires.

func (e *sandboxEnv) accountsAt(customerID string) []cdppayments.Account {
	e.t.Helper()
	accounts, err := e.suite.direct.ListAccounts(e.ctx, customerID)
	require.NoError(e.t, err)
	return accounts
}

func (e *sandboxEnv) addressesAt(accountID string) []cdppayments.DepositAddress {
	e.t.Helper()
	addresses, err := e.suite.direct.ListDepositAddresses(e.ctx, accountID)
	require.NoError(e.t, err)
	return addresses
}

// addressAt is the user's deposit address, as recorded, at Coinbase.
func (e *sandboxEnv) addressAt(user *coinbase.User) *cdppayments.DepositAddress {
	e.t.Helper()
	address, err := e.suite.direct.GetDepositAddress(e.ctx, user.CoinbaseAccountID, user.DepositAddressID)
	require.NoError(e.t, err)
	return address
}

func (e *sandboxEnv) methodsAt(customerID string) []cdppayments.PaymentMethod {
	e.t.Helper()
	methods, err := e.suite.direct.ListPaymentMethods(e.ctx, customerID)
	require.NoError(e.t, err)
	return methods
}

func (e *sandboxEnv) methodAt(customerID, id string) *cdppayments.PaymentMethod {
	e.t.Helper()
	method, err := e.suite.direct.GetPaymentMethod(e.ctx, customerID, id)
	require.NoError(e.t, err)
	return method
}

// What the server sent Coinbase.

// sent are the server's creates at path, in the order it sent them.
func (e *sandboxEnv) sent(path string) []cdpRequest {
	return e.wire.requests(http.MethodPost, path)
}

// requireSameSent requires the requests to have been sent under one key with
// one body, and prints neither: a body holds a processor token, an IP address
// or a user agent.
func requireSameSent(t *testing.T, requests []cdpRequest) {
	t.Helper()
	require.NotEmpty(t, requests)
	for i, r := range requests[1:] {
		require.True(t, r.key == requests[0].key, "request %d was sent under another key", i+1)
		require.True(t, reflect.DeepEqual(r.body, requests[0].body), "request %d was sent with another body", i+1)
	}
}

// requireTokenSent requires the payment method's request to carry the token,
// and prints neither.
func requireTokenSent(t *testing.T, token string, request cdpRequest) {
	t.Helper()
	require.NotEmpty(t, token)
	require.True(t, field(request.body, "plaid", "processorToken") == token, "another processor token was sent")
}

// requireRequesterIP requires the request to carry the requester's address,
// and prints neither.
func requireRequesterIP(t *testing.T, request cdpRequest) {
	t.Helper()
	require.True(t, field(request.body, "compliance", "requesterIpAddress") == sandboxIP.String(), "another requester address was sent")
}

// The paths.

// testSandbox_MainPath takes a user from linking a bank to its accounts
// enabled: their Coinbase account, named for them, and deposit address made
// once, each payment method made for their customer with the agreement as
// kept, and the address shown once Coinbase has it active.
func testSandbox_MainPath(t *testing.T, e *sandboxEnv) {
	u := e.verifiedUser()
	customerID := e.customerID(u)
	link := e.linkBank(u, newInstitutionID(), sharedAccount("1111"), sharedAccount("2222"))
	first, second := link.Accounts[0], link.Accounts[1]

	// Before: nothing enabled and no address, and the agreement first.
	options := e.mustGetOptions(u)
	requireStatusesOf(t, options, statusNotEnabled, statusNotEnabled)
	require.Nil(t, options.DepositAddress)
	require.Equal(t, sandboxAgreementVersionID, options.AchAuthorization.VersionId)
	e.requireEnable(u, first.ID, enableAuthorization)
	require.Zero(t, e.wire.count())

	agreed := e.agree(u)
	resp := e.requireEnableAsApp(u, first.ID, enableOK)
	requireStatusesOf(t, resp.PayoutOptions, statusEnabled, statusNotEnabled)
	record := e.requireEnabled(u, first.ID, link.ItemID)
	require.True(t, agreed.AgreedAt.Equal(record.Ach.AgreedAt), "the payment method is recorded with another agreement")
	user := e.userRecord(u)
	require.NotEmpty(t, user.CoinbaseAccountID)
	require.NotEmpty(t, user.DepositAddress)
	require.NotEmpty(t, user.DepositAddressID)
	t.Logf("enabled with payment method %s; account %s, deposit address %s", record.PaymentMethodID, user.CoinbaseAccountID, user.DepositAddressID)

	// At Coinbase: one account, the customer's, named for the user alone, with
	// the address recorded, and the payment method, for the customer.
	accounts := e.accountsAt(customerID)
	require.Len(t, accounts, 1)
	require.Equal(t, user.CoinbaseAccountID, accounts[0].ID)
	require.Equal(t, customerID, accounts[0].CustomerID)
	require.Equal(t, "offramp-"+hex.EncodeToString(u.id.Value), accounts[0].Name)
	addresses := e.addressesAt(user.CoinbaseAccountID)
	require.Len(t, addresses, 1)
	require.Equal(t, user.DepositAddressID, addresses[0].ID)
	require.True(t, user.DepositAddress == addresses[0].Address, "another address recorded than Coinbase has")
	method := e.methodAt(customerID, record.PaymentMethodID)
	require.Equal(t, customerID, method.CustomerID)
	require.True(t, method.Active)
	require.Equal(t, cdppayments.PaymentRailAch, method.PaymentRail)
	require.NotNil(t, method.Ach)
	require.Equal(t, cdppayments.LinkProviderPlaid, method.Ach.LinkProvider)
	require.Equal(t, cdppayments.LinkStatusLinked, method.Ach.LinkStatus)
	methods := e.methodsAt(customerID)
	require.Len(t, methods, 1)
	require.Equal(t, record.PaymentMethodID, methods[0].ID)

	// What was sent: the account and the address with the enable's address,
	// and the payment method with the agreement as kept.
	creates := e.sent("accounts")
	require.Equal(t, 1, len(creates))
	requireKey(t, creates[0].key)
	require.Equal(t, customerID, field(creates[0].body, "owner"))
	requireRequesterIP(t, creates[0])
	deposits := e.sent("deposit-destinations")
	require.Equal(t, 1, len(deposits))
	requireKey(t, deposits[0].key)
	requireRequesterIP(t, deposits[0])
	sent := e.sent("payment-methods")
	require.Equal(t, 1, len(sent))
	requireKey(t, sent[0].key)
	body := sent[0].body
	require.Equal(t, customerID, field(body, "customerId"))
	requireTokenSent(t, e.processorTokens.of(link, first), sent[0])
	require.Equal(t, sandboxAgreementVersionID, field(body, "achAuthorization", "agreementVersionId"))
	acceptedAt, _ := field(body, "achAuthorization", "acceptedAt").(string)
	at, err := time.Parse(time.RFC3339Nano, acceptedAt)
	require.NoError(t, err)
	require.True(t, agreed.AgreedAt.Equal(at), "accepted at %v, agreed at %v", at, agreed.AgreedAt)
	require.True(t, field(body, "achAuthorization", "ipAddress") == agreed.IPAddress, "another agreement address was sent")
	require.True(t, field(body, "achAuthorization", "userAgent") == agreed.UserAgent, "another agreement user agent was sent")

	e.requireShownOnceActive(u, user)

	// Enabled: answered at once, with nothing asked of Coinbase.
	count := e.wire.count()
	resp = e.requireEnable(u, first.ID, enableOK)
	requireShown(t, user.DepositAddress, resp.PayoutOptions)
	require.Equal(t, count, e.wire.count())

	// The second: the Coinbase account and address are neither made nor
	// looked for again, and the payment method has a key of its own.
	e.requireEnable(u, second.ID, enableOK)
	again := e.requireEnabled(u, second.ID, link.ItemID)
	require.NotEqual(t, record.PaymentMethodID, again.PaymentMethodID)
	require.Equal(t, 1, len(e.sent("accounts")))
	require.Equal(t, 1, len(e.sent("deposit-destinations")))
	requireDistinctKeys(t, e.sent("payment-methods"))
	require.Equal(t, 2, len(e.sent("payment-methods")))
	requireTokenSent(t, e.processorTokens.of(link, second), e.sent("payment-methods")[1])
	require.Len(t, e.methodsAt(customerID), 2)
	require.Len(t, e.accountsAt(customerID), 1)
	require.Len(t, e.addressesAt(user.CoinbaseAccountID), 1)
	e.requireStatuses(u, link, statusEnabled, statusEnabled)
}

// testSandbox_AccountsAtOnce enables every account of a bank at once, as the
// app does after a link: one Coinbase account, each create of it under a key
// of its own, one deposit address, under one key, and a payment method for
// each bank account.
func testSandbox_AccountsAtOnce(t *testing.T, e *sandboxEnv) {
	u, _ := e.readyUser()
	customerID := e.customerID(u)
	link := e.linkBank(u, newInstitutionID(), sharedAccount("1111"), sharedAccount("2222"), sharedAccount("3333"))

	// All in one minute of the server's, as enables at once are: either side
	// of one's end, two addresses may be made, as the package comment says.
	e.serverClock.toMinuteStart()
	type answer struct {
		resp *offrampcoinbasepb.EnableBankAccountResponse
		err  error
	}
	answers := make([]answer, len(link.Accounts))
	var wg sync.WaitGroup
	for i, a := range link.Accounts {
		wg.Go(func() { answers[i].resp, answers[i].err = e.enableAsApp(u, a.ID) })
	}
	wg.Wait()

	paymentMethods := make(map[string]bool)
	for i, a := range link.Accounts {
		require.NoError(t, answers[i].err, "bank account %d", i)
		require.Equal(t, enableOK.String(), answers[i].resp.Result.String(), "bank account %d", i)
		paymentMethods[e.requireEnabled(u, a.ID, link.ItemID).PaymentMethodID] = true
	}
	require.Len(t, paymentMethods, len(link.Accounts))

	user := e.userRecord(u)
	accounts := e.accountsAt(customerID)
	require.Len(t, accounts, 1)
	require.Equal(t, user.CoinbaseAccountID, accounts[0].ID)
	addresses := e.addressesAt(user.CoinbaseAccountID)
	require.Len(t, addresses, 1)
	require.Equal(t, user.DepositAddressID, addresses[0].ID)
	methods := e.methodsAt(customerID)
	require.Len(t, methods, len(link.Accounts))
	for _, m := range methods {
		require.True(t, paymentMethods[m.ID], "payment method %s is no account's", m.ID)
	}

	creates := e.sent("accounts")
	requireDistinctKeys(t, creates)
	deposits := e.sent("deposit-destinations")
	requireSameSent(t, deposits)
	requireKey(t, deposits[0].key)
	sent := e.sent("payment-methods")
	require.Equal(t, len(link.Accounts), len(sent))
	requireDistinctKeys(t, sent)
	t.Logf("%d creates of the account, %d of the address", len(creates), len(deposits))
	e.requireStatuses(u, link, statusEnabled, statusEnabled, statusEnabled)
}

// testSandbox_AnswerLost checks that a payment method Coinbase made whose
// answer was lost is sent again with the same key and body, and that
// Coinbase answers with the one it made, which is recorded: within the enable,
// when its answer is lost on the way back, and by the next enable, when its
// recording failed for good, once the lease runs out.
func testSandbox_AnswerLost(t *testing.T, e *sandboxEnv) {
	u, _ := e.readyUser()
	customerID := e.customerID(u)
	link := e.linkBank(u, newInstitutionID(), sharedAccount("1111"), sharedAccount("2222"))
	first, second := link.Accounts[0], link.Accounts[1]

	// Lost on the way back: Coinbase made it, and the next try gets it.
	e.wire.lose(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	e.requireEnableAsApp(u, first.ID, enableOK)
	sent := e.sent("payment-methods")
	require.Equal(t, 2, len(sent))
	requireSameSent(t, sent)
	record := e.requireEnabled(u, first.ID, link.ItemID)
	methods := e.methodsAt(customerID)
	require.Len(t, methods, 1)
	require.Equal(t, methods[0].ID, record.PaymentMethodID)

	// Made, and its recording failed for good: the RPC fails, the payment
	// method is not recorded, and the lease is held until it runs out.
	for range 3 {
		e.failures.failNext("FinishEnable")
	}
	_, err := e.enableBank(u, second.ID)
	requireCode(t, codes.Internal, err)
	held := e.record(u, second.ID)
	require.Equal(t, coinbase.BankAccountNotEnabled, held.State)
	require.Empty(t, held.PaymentMethodID)
	require.NotNil(t, held.EnablingUntil)
	methods = e.methodsAt(customerID)
	require.Len(t, methods, 2)
	var made string
	for _, m := range methods {
		if m.ID != record.PaymentMethodID {
			made = m.ID
		}
	}
	require.NotEmpty(t, made)
	t.Logf("payment method %s made, and not recorded", made)

	count := e.wire.count()
	_, err = e.enableBank(u, second.ID)
	requireCode(t, codes.Aborted, err)
	require.Equal(t, count, e.wire.count())

	// Run out: the same request under the same key, answered with the
	// payment method made the first time, which is recorded, and no other.
	e.serverClock.Advance(held.EnablingUntil.Sub(e.serverClock.Now()) + time.Second)
	e.requireEnable(u, second.ID, enableOK)
	recorded := e.requireEnabled(u, second.ID, link.ItemID)
	require.Equal(t, made, recorded.PaymentMethodID)
	require.Equal(t, uint64(2), recorded.EnableAttempt)
	sent = e.sent("payment-methods")
	require.Equal(t, 4, len(sent))
	requireSameSent(t, sent[2:])
	require.NotEqual(t, sent[0].key, sent[2].key)
	require.Len(t, e.methodsAt(customerID), 2, "a second payment method from the token")
	e.requireStatuses(u, link, statusEnabled, statusEnabled)
}

// testSandbox_RelinkRequired checks RELINK_REQUIRED for real: a payment
// method Coinbase made and the server never recorded, whose token is sent
// under a new key once the user agrees again, and Coinbase's token reserved
// for already_exists; each recorded, answered at once from then on, and
// enabled with a new payment method once the bank is linked again.
func testSandbox_RelinkRequired(t *testing.T, e *sandboxEnv) {
	u, agreed := e.readyUser()
	customerID := e.customerID(u)
	institutionID := newInstitutionID()
	link := e.linkBank(u, institutionID, sharedAccount("1111"), sharedAccount("2222"))
	orphaned, reserved := link.Accounts[0], link.Accounts[1]
	e.processorTokens.force(link, reserved, sandboxTokenAlreadyExists)

	// Made, and every answer lost: the RPC fails with nothing recorded, and
	// the payment method is an orphan.
	e.wire.lose(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	e.wire.fail(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	e.wire.fail(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	_, err := e.enableAsApp(u, orphaned.ID)
	requireCode(t, codes.Internal, err)
	e.requireNoLease(u, orphaned.ID)
	require.Equal(t, coinbase.BankAccountNotEnabled, e.record(u, orphaned.ID).State)
	lost := e.sent("payment-methods")
	require.Equal(t, 3, len(lost))
	requireSameSent(t, lost)
	methods := e.methodsAt(customerID)
	require.Len(t, methods, 1)
	orphan := methods[0].ID
	t.Logf("payment method %s made, and not recorded", orphan)

	// Agreed again: the token is sent under a new key, and Coinbase refuses
	// it as already_exists. The account is to be linked again, on the
	// token's Item, with a warning.
	again := e.agree(u)
	require.True(t, again.AgreedAt.After(agreed.AgreedAt))
	warned := e.countLogged(zapcore.WarnLevel, "never recorded")
	e.requireEnable(u, orphaned.ID, enableRelink)
	sent := e.sent("payment-methods")[3:]
	require.Equal(t, 1, len(sent))
	require.NotEqual(t, lost[0].key, sent[0].key)
	requireTokenSent(t, e.processorTokens.of(link, orphaned), sent[0])
	spent := e.record(u, orphaned.ID)
	require.Equal(t, coinbase.BankAccountRelinkRequired, spent.State)
	require.Equal(t, link.ItemID, spent.ItemID)
	require.Empty(t, spent.PaymentMethodID)
	require.Empty(t, spent.RefusedBy)
	require.Nil(t, spent.EnablingUntil)
	require.Equal(t, warned+1, e.countLogged(zapcore.WarnLevel, "never recorded"))

	// Answered at once from then on.
	count := e.wire.count()
	e.requireEnable(u, orphaned.ID, enableRelink)
	require.Equal(t, count, e.wire.count())
	requireAccount(t, spent, e.record(u, orphaned.ID))

	// The token Coinbase reserves for already_exists does the same.
	e.requireEnable(u, reserved.ID, enableRelink)
	require.Equal(t, 5, len(e.sent("payment-methods")))
	requireTokenSent(t, sandboxTokenAlreadyExists, e.sent("payment-methods")[4])
	reservedSpent := e.record(u, reserved.ID)
	require.Equal(t, coinbase.BankAccountRelinkRequired, reservedSpent.State)
	require.Equal(t, link.ItemID, reservedSpent.ItemID)
	require.Empty(t, reservedSpent.PaymentMethodID)
	require.Equal(t, warned+2, e.countLogged(zapcore.WarnLevel, "never recorded"))
	count = e.wire.count()
	e.requireEnable(u, reserved.ID, enableRelink)
	require.Equal(t, count, e.wire.count())
	e.requireStatuses(u, link, statusRelink, statusRelink)
	require.Len(t, e.methodsAt(customerID), 1)

	// Linked again, on a new Item with new tokens: not enabled, and then
	// enabled with new payment methods.
	relinked := e.linkBank(u, institutionID, sharedAgain(orphaned), sharedAgain(reserved))
	require.Equal(t, link.ID, relinked.ID)
	require.NotEqual(t, link.ItemID, relinked.ItemID)
	for i, a := range relinked.Accounts {
		require.Equal(t, link.Accounts[i].ID, a.ID, "the account keeps its id")
	}
	e.requireStatuses(u, relinked, statusNotEnabled, statusNotEnabled)
	for i, a := range relinked.Accounts {
		e.requireEnable(u, a.ID, enableOK)
		record := e.requireEnabled(u, a.ID, relinked.ItemID)
		require.NotEqual(t, orphan, record.PaymentMethodID)
		require.Equal(t, 6+i, len(e.sent("payment-methods")))
		requireTokenSent(t, e.processorTokens.of(relinked, a), e.sent("payment-methods")[5+i])
	}
	requireDistinctKeys(t, e.sent("payment-methods")[3:])
	e.requireStatuses(u, relinked, statusEnabled, statusEnabled)
	require.Len(t, e.methodsAt(customerID), 3)
}

// testSandbox_Refusals checks what each of Coinbase's refusals of a payment
// method forced by a reserved token comes to: the account refused, with the
// error type, for the three that refuse the account, the rejected token only
// once its link, read again at Plaid's fake, is found fine and still the
// token's; and a failed RPC with nothing recorded for the rest, after three
// tries of one request for those that may pass. None makes a payment method,
// and a refused account is tried again.
func testSandbox_Refusals(t *testing.T, e *sandboxEnv) {
	u, _ := e.readyUser()
	customerID := e.customerID(u)
	cases := []struct {
		name, token string
		// refusal is the code recorded, empty for an RPC that fails.
		refusal string
		tries   int
		// reads is how many times the link is read at Plaid's fake.
		reads int
	}{
		{"verification failed", sandboxTokenVerificationFailed, "account_verification_failed", 1, 0},
		{"rejected", sandboxTokenRejected, "processor_token_rejected", 1, 1},
		{"unsupported", sandboxTokenUnsupported, "unsupported_account", 1, 0},
		{"invalid", sandboxTokenInvalid, "", 1, 0},
		{"rate limited", sandboxTokenRateLimited, "", 3, 0},
		{"unavailable", sandboxTokenUnavailable, "", 3, 0},
		{"internal error", sandboxTokenInternalError, "", 3, 0},
	}
	var specs []plaidtest.AccountSpec
	for i := range cases {
		specs = append(specs, checking(fmt.Sprintf("%04d", i+1)))
	}
	link := e.linkAtPlaid(u, e.newPlaidInstitution(false), specs...)
	for i, c := range cases {
		e.processorTokens.force(link, link.Accounts[i], c.token)
	}

	var statuses []offrampcoinbasepb.PayoutAccount_Status
	for i, c := range cases {
		id := link.Accounts[i].ID
		before := len(e.sent("payment-methods"))
		reads := e.plaidCalls.linkReads()
		resp, err := e.enableAsApp(u, id)
		require.Equal(t, reads+c.reads, e.plaidCalls.linkReads(), "%s: reads of the link", c.name)
		record := e.record(u, id)
		require.NotNil(t, record, c.name)
		require.Nil(t, record.EnablingUntil, c.name)
		require.Empty(t, record.PaymentMethodID, c.name)
		if c.refusal != "" {
			require.NoError(t, err, c.name)
			require.Equal(t, enableRefused.String(), resp.Result.String(), c.name)
			require.Equal(t, coinbase.BankAccountRefused, record.State, c.name)
			require.Equal(t, coinbase.RefusedByCoinbase, record.RefusedBy, c.name)
			require.Equal(t, c.refusal, record.Refusal, c.name)
			statuses = append(statuses, statusRefused)
		} else {
			require.Equal(t, codes.Internal.String(), status.Code(err).String(), c.name)
			require.Equal(t, coinbase.BankAccountNotEnabled, record.State, c.name)
			statuses = append(statuses, statusNotEnabled)
		}
		sent := e.sent("payment-methods")[before:]
		require.Equal(t, c.tries, len(sent), "%s: tries of the payment method", c.name)
		requireSameSent(t, sent)
		requireKey(t, sent[0].key)
		requireTokenSent(t, c.token, sent[0])
	}
	e.requireStatuses(u, link, statuses...)
	require.Empty(t, e.methodsAt(customerID))

	// A refused account is tried again: the same request under the same key,
	// judged afresh, and refused again.
	first := e.sent("payment-methods")[0]
	e.requireEnable(u, link.Accounts[0].ID, enableRefused)
	sent := e.sent("payment-methods")
	requireSameSent(t, []cdpRequest{first, sent[len(sent)-1]})
	require.Equal(t, uint64(2), e.record(u, link.Accounts[0].ID).EnableAttempt)
	require.Empty(t, e.methodsAt(customerID))
}

// testSandbox_Kyc checks Coinbase's own answers on where a user stands: a
// customer not verified is KYC_REQUIRED, and one blocked DENIED, with nothing
// made at Coinbase or recorded.
func testSandbox_Kyc(t *testing.T, e *sandboxEnv) {
	// A customer Coinbase knows nothing of yet, and then one who has asked
	// for every capability and submitted nothing.
	u := e.newUser()
	customerID := e.newCustomer(u)
	link := e.linkBank(u, newInstitutionID(), sharedAccount("1111"))
	id := link.Accounts[0].ID
	e.agree(u)
	e.awaitStatus(u, kyccoinbasepb.KycState_NOT_STARTED)
	e.requireEnable(u, id, enableKycRequired)
	e.requestCapabilities(customerID)
	e.awaitStatus(u, kyccoinbasepb.KycState_ACTION_REQUIRED)
	e.requireEnable(u, id, enableKycRequired)

	require.Zero(t, e.wire.count())
	require.Empty(t, e.accountsAt(customerID))
	require.Nil(t, e.record(u, id))
	require.Empty(t, e.userRecord(u).CoinbaseAccountID)
	e.requireStatuses(u, link, statusNotEnabled)

	// Blocked: DENIED. Agreeing reads no verification.
	v := e.newUser()
	blockedID := e.newCustomer(v)
	e.submit(blockedID, customerstest.SsnBlock, false)
	e.awaitStatus(v, kyccoinbasepb.KycState_BLOCKED)
	theirs := e.linkBank(v, newInstitutionID(), sharedAccount("2222"))
	e.agree(v)
	e.requireEnable(v, theirs.Accounts[0].ID, enableDenied)

	require.Zero(t, e.wire.count())
	require.Empty(t, e.accountsAt(blockedID))
	require.Nil(t, e.record(v, theirs.Accounts[0].ID))
	e.requireStatuses(v, theirs, statusNotEnabled)
}
