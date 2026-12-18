package tests

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"

	"github.com/code-payments/flipcash2-server/account"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	cdppayments "github.com/code-payments/flipcash2-server/cdp/payments"
	"github.com/code-payments/flipcash2-server/cdp/payments/paymentstest"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/offramp/coinbase"
	"github.com/code-payments/flipcash2-server/plaid"
	"github.com/code-payments/flipcash2-server/plaid/plaidtest"
)

// RunServerTests runs the shared Offramp server test suite over accounts and
// store. teardown resets the store, and is called after each test.
func RunServerTests(t *testing.T, accounts account.Store, store coinbase.Store, teardown func()) {
	deps := serverDeps{accounts: accounts, store: store, teardown: teardown}
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, deps serverDeps)
	}{
		{"Auth", testServer_Auth},
		{"NotBuilt", testServer_NotBuilt},
		{"StaffGate", testServer_StaffGate},
		{"Config", testServer_Config},
		{"StoreFailures", testServer_StoreFailures},

		{"OptionsOfNewUser", testServer_OptionsOfNewUser},
		{"OptionsAccountOrder", testServer_OptionsAccountOrder},
		{"OptionsAccountStatus", testServer_OptionsAccountStatus},
		{"OptionsBankLinkedAgain", testServer_OptionsBankLinkedAgain},
		{"OptionsDepositAddress", testServer_OptionsDepositAddress},
		{"OptionsDepositAddressNotActive", testServer_OptionsDepositAddressNotActive},
		{"OptionsLimits", testServer_OptionsLimits},

		{"AuthorizeAch", testServer_AuthorizeAch},
		{"AuthorizeAchOutdated", testServer_AuthorizeAchOutdated},
		{"AuthorizeAchUserAgent", testServer_AuthorizeAchUserAgent},
		{"AuthorizeAchRequesterIP", testServer_AuthorizeAchRequesterIP},

		{"EnableRefusals", testServer_EnableRefusals},
		{"EnableNotFound", testServer_EnableNotFound},
		{"EnableSettled", testServer_EnableSettled},
		{"EnableRelinkRequired", testServer_EnableRelinkRequired},
		{"EnableAuthorizationRequired", testServer_EnableAuthorizationRequired},
		{"EnableFirst", testServer_EnableFirst},
		{"EnableConcurrentAccounts", testServer_EnableConcurrentAccounts},
		{"EnableConcurrentSameAccount", testServer_EnableConcurrentSameAccount},
		{"EnableClientGone", testServer_EnableClientGone},
		{"EnableRelinked", testServer_EnableRelinked},
		{"EnableRenumbered", testServer_EnableRenumbered},
		{"EnableRenumberedAfterLostAnswer", testServer_EnableRenumberedAfterLostAnswer},
		{"EnablePaymentMethodKeyRefused", testServer_EnablePaymentMethodKeyRefused},
		{"EnableTokenRejected", testServer_EnableTokenRejected},
		{"EnableRefusedByPlaid", testServer_EnableRefusedByPlaid},
		{"EnableRefusedByCoinbase", testServer_EnableRefusedByCoinbase},
		{"EnableCustomerNotAuthorized", testServer_EnableCustomerNotAuthorized},
		{"EnableDeploymentFaults", testServer_EnableDeploymentFaults},
		{"EnableRetries", testServer_EnableRetries},
		{"EnableMayHaveCreated", testServer_EnableMayHaveCreated},
		{"EnablePendingDepositAddress", testServer_EnablePendingDepositAddress},
		{"EnableAccountNotReady", testServer_EnableAccountNotReady},
		{"EnableDepositAddressFound", testServer_EnableDepositAddressFound},
		{"EnableDepositAddressRaces", testServer_EnableDepositAddressRaces},
		{"EnableAccountAnswerLost", testServer_EnableAccountAnswerLost},
		{"EnableInactivePaymentMethod", testServer_EnableInactivePaymentMethod},
		{"EnableStoreFailures", testServer_EnableStoreFailures},
		{"EnableProcessorTokenSource", testServer_EnableProcessorTokenSource},

		{"GetPayoutStatus", testServer_GetPayoutStatus},
		{"PayoutProtos", testServer_PayoutProtos},
		{"ListPayouts", testServer_ListPayouts},
		{"ListPayoutsPageSize", testServer_ListPayoutsPageSize},
		{"ListPayoutsBadToken", testServer_ListPayoutsBadToken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.run(t, deps)
		})
	}
}

func requireProtoEqual(t *testing.T, want, got proto.Message) {
	t.Helper()
	require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
}

// usd is an amount in US dollars as the API carries it.
func usd(dollars float64) *commonpb.FiatPaymentAmount {
	return &commonpb.FiatPaymentAmount{Currency: "usd", NativeAmount: dollars}
}

// requireAmount requires an amount to be want, nil for unset.
func requireAmount(t *testing.T, want, got *commonpb.FiatPaymentAmount) {
	t.Helper()
	if want == nil {
		require.Nil(t, got)
		return
	}
	requireProtoEqual(t, want, got)
}

// rpcs is every RPC built so far, as the user would make it, about the
// payout, and a bank account of no one's.
func (e *serverEnv) rpcs(u testUser, payoutID coinbase.PayoutID) map[string]func() error {
	return map[string]func() error{
		"GetPayoutOptions":  func() error { _, err := e.getOptions(u); return err },
		"AuthorizeAch":      func() error { _, err := e.authorize(u, testAchVersion); return err },
		"EnableBankAccount": func() error { _, err := e.enableBank(u, bankplaid.NewAccountID()); return err },
		"GetPayoutStatus":   func() error { _, err := e.getPayout(u, payoutID[:]); return err },
		"ListPayouts":       func() error { _, err := e.list(u, nil); return err },
	}
}

func testServer_Auth(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	payout := mustCreate(t, env.store, newPayout(u.id, env.clock.Now()))

	stranger := testUser{id: model.MustGenerateUserID(), keyPair: model.MustGenerateKeyPair()}
	for name, call := range env.rpcs(stranger, payout.ID) {
		requireCode(t, codes.PermissionDenied, call())
		require.Zero(t, env.requesterIP.count(), name)
	}

	// Signed for something else, or not by the key it names.
	auth := func() *commonpb.Auth {
		req := &offrampcoinbasepb.ListPayoutsRequest{Auth: &commonpb.Auth{}}
		require.NoError(t, model.MustGenerateKeyPair().Auth(req, &req.Auth))
		req.Auth.GetKeyPair().PubKey = u.keyPair.Proto()
		return req.Auth
	}
	_, err := env.client.GetPayoutOptions(env.ctx, &offrampcoinbasepb.GetPayoutOptionsRequest{Auth: auth()})
	requireCode(t, codes.Unauthenticated, err)
	_, err = env.client.AuthorizeAch(env.ctx, &offrampcoinbasepb.AuthorizeAchRequest{VersionId: testAchVersion, Auth: auth()})
	requireCode(t, codes.Unauthenticated, err)
	accountID := bankplaid.NewAccountID()
	_, err = env.client.EnableBankAccount(env.ctx, &offrampcoinbasepb.EnableBankAccountRequest{BankAccountId: &bankplaidpb.BankAccountId{Value: accountID[:]}, Auth: auth()})
	requireCode(t, codes.Unauthenticated, err)
	_, err = env.client.GetPayoutStatus(env.ctx, &offrampcoinbasepb.GetPayoutStatusRequest{Id: &offrampcoinbasepb.PayoutId{Value: payout.ID[:]}, Auth: auth()})
	requireCode(t, codes.Unauthenticated, err)
	_, err = env.client.ListPayouts(env.ctx, &offrampcoinbasepb.ListPayoutsRequest{Auth: auth()})
	requireCode(t, codes.Unauthenticated, err)

	env.requireAgreement(u, nil)
	require.Zero(t, env.requesterIP.count())
	require.Zero(t, env.wire.count())
}

// testServer_NotBuilt checks that the RPC not built yet says so.
func testServer_NotBuilt(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	accountID := bankplaid.NewAccountID()
	swapID := newSwapID()

	start := &offrampcoinbasepb.StartPayoutRequest{
		Source:        &offrampcoinbasepb.PayoutSource{Kind: &offrampcoinbasepb.PayoutSource_SwapId{SwapId: &commonpb.SwapId{Value: swapID[:]}}},
		BankAccountId: &bankplaidpb.BankAccountId{Value: accountID[:]},
	}
	require.NoError(t, u.keyPair.Auth(start, &start.Auth))
	_, err := env.client.StartPayout(env.ctx, start)
	requireCode(t, codes.Unimplemented, err)
}

// testServer_StaffGate checks that the gate is on GetPayoutOptions,
// AuthorizeAch and EnableBankAccount and on nothing else.
func testServer_StaffGate(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	payout := mustCreate(t, env.store, newPayout(u.id, env.clock.Now()))
	want := env.mustGetPayout(u, payout.ID)

	requireFollows := func() {
		t.Helper()
		requireProtoEqual(t, want, env.mustGetPayout(u, payout.ID))
		page := env.mustList(u, nil)
		require.Len(t, page.Payouts, 1)
		requireProtoEqual(t, want, page.Payouts[0])
	}

	env.accounts.setStaff(u.id, false)
	options, err := env.getOptions(u)
	require.NoError(t, err)
	require.Equal(t, offrampcoinbasepb.GetPayoutOptionsResponse_DENIED.String(), options.Result.String())
	require.Nil(t, options.PayoutOptions)
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_DENIED)
	env.requireEnable(u, bankplaid.NewAccountID(), offrampcoinbasepb.EnableBankAccountResponse_DENIED)
	env.requireAgreement(u, nil)
	require.Zero(t, env.requesterIP.count())
	require.Zero(t, env.wire.count())
	requireFollows()

	// A flag that cannot be read is not an answer.
	env.accounts.setFailStaff(true)
	_, err = env.getOptions(u)
	requireCode(t, codes.Internal, err)
	_, err = env.authorize(u, testAchVersion)
	requireCode(t, codes.Internal, err)
	_, err = env.enableBank(u, bankplaid.NewAccountID())
	requireCode(t, codes.Internal, err)
	env.requireAgreement(u, nil)
	requireFollows()
	env.accounts.setFailStaff(false)

	env.accounts.setStaff(u.id, true)
	env.mustGetOptions(u)
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	requireFollows()
}

// testServer_Config checks that a server is built only on a config that can
// be served, and keeps its own copy of it.
func testServer_Config(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	longest := strings.Repeat("v", coinbase.MaxAchVersionIDLength)
	longestText := strings.Repeat("t", coinbase.MaxAchTextLength)

	for name, change := range map[string]func(c *coinbase.Config){
		"no version id":       func(c *coinbase.Config) { c.AchAuthorization.VersionID = "" },
		"blank version id":    func(c *coinbase.Config) { c.AchAuthorization.VersionID = " \t" },
		"long version id":     func(c *coinbase.Config) { c.AchAuthorization.VersionID = longest + "v" },
		"version id not utf8": func(c *coinbase.Config) { c.AchAuthorization.VersionID = "v\xff" },
		"no text":             func(c *coinbase.Config) { c.AchAuthorization.Text = "" },
		"blank text":          func(c *coinbase.Config) { c.AchAuthorization.Text = "\n \n" },
		"long text":           func(c *coinbase.Config) { c.AchAuthorization.Text = longestText + "t" },
		"text not utf8":       func(c *coinbase.Config) { c.AchAuthorization.Text = "text \xff" },
		"no ach authorization": func(c *coinbase.Config) {
			c.AchAuthorization = coinbase.AchAuthorization{}
		},
		"zero minimum": func(c *coinbase.Config) { c.MinPayoutCents = ptr(uint64(0)) },
		"zero maximum": func(c *coinbase.Config) { c.MaxPayoutCents = ptr(uint64(0)) },
		"minimum over maximum": func(c *coinbase.Config) {
			c.MinPayoutCents, c.MaxPayoutCents = ptr(uint64(1_001)), ptr(uint64(1_000))
		},
	} {
		config := testConfig()
		change(&config)
		require.Error(t, config.Validate(), name)
		server, err := env.newServer(config)
		require.Error(t, err, name)
		require.Nil(t, server, name)
	}

	for name, change := range map[string]func(c *coinbase.Config){
		"longest version id": func(c *coinbase.Config) { c.AchAuthorization.VersionID = longest },
		"longest version id in runes": func(c *coinbase.Config) {
			c.AchAuthorization.VersionID = strings.Repeat("é", coinbase.MaxAchVersionIDLength)
		},
		"longest text":                 func(c *coinbase.Config) { c.AchAuthorization.Text = longestText },
		"longest text in runes":        func(c *coinbase.Config) { c.AchAuthorization.Text = strings.Repeat("é", coinbase.MaxAchTextLength) },
		"minimum only":                 func(c *coinbase.Config) { c.MinPayoutCents = ptr(uint64(1)) },
		"maximum only":                 func(c *coinbase.Config) { c.MaxPayoutCents = ptr(uint64(1)) },
		"minimum is maximum":           func(c *coinbase.Config) { c.MinPayoutCents, c.MaxPayoutCents = ptr(uint64(500)), ptr(uint64(500)) },
		"minimum under maximum":        func(c *coinbase.Config) { c.MinPayoutCents, c.MaxPayoutCents = ptr(uint64(500)), ptr(uint64(501)) },
		"text with spaces around it":   func(c *coinbase.Config) { c.AchAuthorization.Text = "  " + testAchText + "\n" },
		"version id with spaces in it": func(c *coinbase.Config) { c.AchAuthorization.VersionID = "ach version 1" },
	} {
		config := testConfig()
		change(&config)
		require.NoError(t, config.Validate(), name)
		server, err := env.newServer(config)
		require.NoError(t, err, name)
		require.NotNil(t, server, name)
	}

	// What it was given, as it was given, whatever becomes of the config
	// after.
	u := env.newUser()
	config := testConfig()
	config.AchAuthorization.Text = "  " + testAchText + "\n"
	config.MinPayoutCents, config.MaxPayoutCents = ptr(uint64(100)), ptr(uint64(200))
	client := env.serve(config)
	*config.MinPayoutCents, *config.MaxPayoutCents = 1, 2
	config.AchAuthorization.Text = "changed"
	options := env.mustGetOptionsOn(client, u)
	requireProtoEqual(t, &offrampcoinbasepb.AchAuthorization{VersionId: testAchVersion, Text: "  " + testAchText + "\n"}, options.AchAuthorization)
	requireAmount(t, usd(1), options.MinAmount)
	requireAmount(t, usd(2), options.MaxAmount)
}

// testServer_StoreFailures checks that a store that fails is never taken for
// an answer, and is logged as a warning that names the user.
func testServer_StoreFailures(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	for _, tc := range []struct {
		rpc    string
		method string
	}{
		{rpc: "GetPayoutOptions", method: "GetUserAndBankAccounts"},
		{rpc: "GetPayoutOptions", method: "GetLinks"},
		{rpc: "AuthorizeAch", method: "RecordAchAgreement"},
		{rpc: "GetPayoutStatus", method: "GetPayout"},
		{rpc: "ListPayouts", method: "ListPayouts"},
	} {
		t.Run(tc.rpc+" "+tc.method, func(t *testing.T) {
			env := shared.in(t)
			u := env.newUser()
			env.linkBank(u, newInstitutionID(), sharedAccount("0000"))
			payout := mustCreate(t, env.store, newPayout(u.id, env.clock.Now()))

			failures := func() []observer.LoggedEntry { return env.logs.FilterMessageSnippet("Failed to").All() }
			before := len(failures())
			env.failures.failNext(tc.method)
			requireCode(t, codes.Internal, env.rpcs(u, payout.ID)[tc.rpc]())
			env.requireAgreement(u, nil)

			failed := failures()[before:]
			require.Len(t, failed, 1)
			require.Equal(t, zapcore.WarnLevel, failed[0].Level)
			require.Equal(t, model.UserIDString(u.id), failed[0].ContextMap()["user_id"])
			require.Empty(t, env.logs.FilterLevelExact(zapcore.ErrorLevel).All())

			// Nothing was remembered of it.
			require.NoError(t, env.rpcs(u, payout.ID)[tc.rpc]())
		})
	}
}

// testServer_OptionsOfNewUser checks the options of a user nothing is recorded
// for, with no bank linked.
func testServer_OptionsOfNewUser(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	requireProtoEqual(t, &offrampcoinbasepb.PayoutOptions{
		AchAuthorization: &offrampcoinbasepb.AchAuthorization{VersionId: testAchVersion, Text: testAchText},
	}, env.mustGetOptions(u))
	_, err := env.store.GetUser(env.ctx, u.id)
	require.ErrorIs(t, err, coinbase.ErrUserNotFound, "reading options records nothing")
}

// requireAccounts requires the options to list want, in that order.
func requireAccounts(t *testing.T, want []*offrampcoinbasepb.PayoutAccount, options *offrampcoinbasepb.PayoutOptions) {
	t.Helper()
	require.Len(t, options.BankAccounts, len(want))
	for i := range want {
		requireProtoEqual(t, want[i], options.BankAccounts[i])
	}
}

// payoutAccount is an account of a link as the options are to list it.
func payoutAccount(link *bankplaid.BankLink, account *bankplaid.BankAccount, status offrampcoinbasepb.PayoutAccount_Status) *offrampcoinbasepb.PayoutAccount {
	return &offrampcoinbasepb.PayoutAccount{
		BankAccount: bankplaid.AccountProto(account),
		BankLinkId:  bankplaid.LinkIDProto(link.ID),
		Institution: bankplaid.InstitutionProto(link),
		Status:      status,
	}
}

// requireStatuses requires the options to list the link's accounts alone, in
// its order, with the statuses.
func (e *serverEnv) requireStatuses(u testUser, link *bankplaid.BankLink, want ...offrampcoinbasepb.PayoutAccount_Status) {
	e.t.Helper()
	require.Len(e.t, link.Accounts, len(want))
	var accounts []*offrampcoinbasepb.PayoutAccount
	for i, account := range link.Accounts {
		accounts = append(accounts, payoutAccount(link, account, want[i]))
	}
	requireAccounts(e.t, accounts, e.mustGetOptions(u))
}

// testServer_OptionsAccountOrder checks that every account of every link is
// listed, in the order ListBankLinks lists them, whatever is recorded of them
// here, and that another user's records count for nothing.
func testServer_OptionsAccountOrder(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	first := env.linkBank(u, newInstitutionID(), sharedAccount("1111"), sharedAccount("2222"), sharedAccount("3333"))
	second := env.linkBank(u, newInstitutionID(), sharedAccount("4444"))
	third := env.linkBank(u, newInstitutionID(), sharedAccount("5555"), sharedAccount("6666"))

	// Records made in another order than the accounts are listed in.
	env.enableOn(u, third, third.Accounts[1].ID, third.ItemID)
	env.refuse(u, first, first.Accounts[2].ID)
	env.enableOn(u, second, second.Accounts[0].ID, second.ItemID)

	// Another user's, of the same bank, and of an account of the user's own.
	other := env.newUser()
	theirs := env.linkBank(other, first.InstitutionID, sharedAccount("7777"))
	env.enableOn(other, theirs, theirs.Accounts[0].ID, theirs.ItemID)
	env.enableOn(other, first, first.Accounts[0].ID, first.ItemID)

	want := []*offrampcoinbasepb.PayoutAccount{
		payoutAccount(first, first.Accounts[0], offrampcoinbasepb.PayoutAccount_NOT_ENABLED),
		payoutAccount(first, first.Accounts[1], offrampcoinbasepb.PayoutAccount_NOT_ENABLED),
		payoutAccount(first, first.Accounts[2], offrampcoinbasepb.PayoutAccount_REFUSED),
		payoutAccount(second, second.Accounts[0], offrampcoinbasepb.PayoutAccount_ENABLED),
		payoutAccount(third, third.Accounts[0], offrampcoinbasepb.PayoutAccount_NOT_ENABLED),
		payoutAccount(third, third.Accounts[1], offrampcoinbasepb.PayoutAccount_ENABLED),
	}
	options := env.mustGetOptions(u)
	requireAccounts(t, want, options)
	var masks []string
	for _, account := range options.BankAccounts {
		masks = append(masks, account.BankAccount.Mask)
	}
	require.Equal(t, []string{"1111", "2222", "3333", "4444", "5555", "6666"}, masks)

	// The same order as bank linking lists the links in.
	links, err := env.links.GetLinks(env.ctx, u.id)
	require.NoError(t, err)
	var ids [][]byte
	for _, link := range links {
		for range link.Accounts {
			ids = append(ids, link.ID[:])
		}
	}
	for i, account := range options.BankAccounts {
		require.Equal(t, ids[i], account.BankLinkId.Value)
	}

	requireStatusesOf(t, env.mustGetOptions(other), offrampcoinbasepb.PayoutAccount_ENABLED)
}

func requireStatusesOf(t *testing.T, options *offrampcoinbasepb.PayoutOptions, want ...offrampcoinbasepb.PayoutAccount_Status) {
	t.Helper()
	var got []string
	for _, account := range options.BankAccounts {
		got = append(got, account.Status.String())
	}
	var wanted []string
	for _, status := range want {
		wanted = append(wanted, status.String())
	}
	require.Equal(t, wanted, got)
}

// testServer_OptionsAccountStatus checks each status an account can be
// listed with, from what is recorded of it here.
func testServer_OptionsAccountStatus(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	var shared []bankplaid.SharedAccount
	for i := range 16 {
		shared = append(shared, sharedAccount(fmt.Sprintf("%04d", i)))
	}
	link := env.linkBank(u, newInstitutionID(), shared...)
	a := link.Accounts
	another := newItemID()

	// 0: nothing recorded.
	// 1: an enable that let go of its lease with nothing learned.
	taken := env.take(u, link, a[1].ID)
	_, err := env.store.ReleaseEnableLease(env.ctx, u.id, a[1].ID, taken.Version, env.clock.Now())
	require.NoError(t, err)
	// 2: enabled on the connection the link runs on.
	env.enableOn(u, link, a[2].ID, link.ItemID)
	// 3: enabled on another connection.
	env.enableOn(u, link, a[3].ID, another)
	// 4: needing repair, on the link's connection.
	env.setState(env.enableOn(u, link, a[4].ID, link.ItemID), coinbase.BankAccountNeedsRepair)
	// 5: needing repair, on another connection.
	env.setState(env.enableOn(u, link, a[5].ID, another), coinbase.BankAccountNeedsRepair)
	// 6: refused, never enabled.
	env.refuse(u, link, a[6].ID)
	// 7: refused once enabled on another connection, whose payment method it
	// keeps.
	env.enableOn(u, link, a[7].ID, another)
	refused := env.refuse(u, link, a[7].ID)
	require.Equal(t, another, refused.ItemID)
	// 8: to be linked again, on the link's connection, keeping its payment
	// method, as the upkeep moves one Coinbase will never use again.
	upkept := env.setState(env.enableOn(u, link, a[8].ID, link.ItemID), coinbase.BankAccountRelinkRequired)
	require.NotEmpty(t, upkept.PaymentMethodID)
	// 9: to be linked again, on the link's connection, with no payment
	// method, as an enable records one whose token is spent.
	env.relinkOnItem(u, link, a[9].ID, link.ItemID)
	// 10 and 11: the same, on another connection.
	env.setState(env.enableOn(u, link, a[10].ID, another), coinbase.BankAccountRelinkRequired)
	env.relinkOnItem(u, link, a[11].ID, another)
	// 12 to 15: enabled, needing repair, and to be linked again with and
	// without a payment method, on the link's connection but under another of
	// Plaid's IDs for the account than the one it has there now.
	renumbered := func(id bankplaid.AccountID) *coinbase.BankAccount {
		return env.finish(u, link, id, &coinbase.EnableOutcome{PaymentMethodID: newCoinbaseID("paymentMethod"), ItemID: link.ItemID, PlaidAccountID: newPlaidAccountID(), Ach: versionAt(0)})
	}
	renumbered(a[12].ID)
	env.setState(renumbered(a[13].ID), coinbase.BankAccountNeedsRepair)
	env.setState(renumbered(a[14].ID), coinbase.BankAccountRelinkRequired)
	env.finish(u, link, a[15].ID, relinkOn(link.ItemID, newPlaidAccountID()))

	// The record of an account no link holds, enabled on the link's
	// connection, is not listed.
	env.enableOn(u, link, bankplaid.NewAccountID(), link.ItemID)

	env.requireStatuses(u, link,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_NEEDS_REPAIR,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_REFUSED,
		offrampcoinbasepb.PayoutAccount_REFUSED,
		offrampcoinbasepb.PayoutAccount_RELINK_REQUIRED,
		offrampcoinbasepb.PayoutAccount_RELINK_REQUIRED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
	)
}

// testServer_OptionsBankLinkedAgain checks that accounts enabled on the
// connection a link ran on, or to be linked again from it, must be enabled
// again once the bank is linked again, which carries the link over to a new
// connection.
func testServer_OptionsBankLinkedAgain(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := newInstitutionID()
	link := env.linkBank(u, bank, sharedAccount("1111"), sharedAccount("2222"), sharedAccount("3333"), sharedAccount("4444"), sharedAccount("5555"))
	a := link.Accounts
	env.enableOn(u, link, a[0].ID, link.ItemID)
	env.setState(env.enableOn(u, link, a[1].ID, link.ItemID), coinbase.BankAccountNeedsRepair)
	env.refuse(u, link, a[2].ID)
	env.setState(env.enableOn(u, link, a[3].ID, link.ItemID), coinbase.BankAccountRelinkRequired)
	env.relinkOnItem(u, link, a[4].ID, link.ItemID)
	env.requireStatuses(u, link,
		offrampcoinbasepb.PayoutAccount_ENABLED,
		offrampcoinbasepb.PayoutAccount_NEEDS_REPAIR,
		offrampcoinbasepb.PayoutAccount_REFUSED,
		offrampcoinbasepb.PayoutAccount_RELINK_REQUIRED,
		offrampcoinbasepb.PayoutAccount_RELINK_REQUIRED,
	)

	var shared []bankplaid.SharedAccount
	for _, account := range a {
		shared = append(shared, sharedAgain(account))
	}
	again := env.linkBank(u, bank, shared...)
	require.Equal(t, link.ID, again.ID)
	require.NotEqual(t, link.ItemID, again.ItemID)
	for i := range a {
		require.Equal(t, a[i].ID, again.Accounts[i].ID, "the account keeps its id")
	}
	env.requireStatuses(u, again,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_REFUSED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
	)

	// Enabled again, on the new connection.
	env.enableOn(u, again, a[0].ID, again.ItemID)
	env.enableOn(u, again, a[4].ID, again.ItemID)
	env.requireStatuses(u, again,
		offrampcoinbasepb.PayoutAccount_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_REFUSED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_ENABLED,
	)
}

// testServer_OptionsDepositAddress checks that the deposit address is the
// user's own, and unset until it is made. One recorded active is shown with
// nothing asked of Coinbase (see testServer_OptionsDepositAddressNotActive for
// one that is not).
func testServer_OptionsDepositAddress(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	other := env.newUser()
	mustSetUp(t, env.store, other.id)

	require.Nil(t, env.mustGetOptions(u).DepositAddress)
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	require.Nil(t, env.mustGetOptions(u).DepositAddress, "a user recorded with no address")
	_, err := env.store.SetCoinbaseAccount(env.ctx, u.id, coinbaseAccountOf(u.id))
	require.NoError(t, err)
	require.Nil(t, env.mustGetOptions(u).DepositAddress, "an account with no address yet")

	mustSetUp(t, env.store, u.id)
	requireProtoEqual(t, &commonpb.PublicKey{Value: append(slices.Clone(u.id.Value), u.id.Value...)}, env.mustGetOptions(u).DepositAddress)
	requireProtoEqual(t, &commonpb.PublicKey{Value: append(slices.Clone(other.id.Value), other.id.Value...)}, env.mustGetOptions(other).DepositAddress)
	require.Zero(t, env.wire.count())
}

// testServer_OptionsDepositAddressNotActive checks that a deposit address
// recorded not active yet is read again from Coinbase by each options, with no
// IP address and nothing made, and shown, and recorded active, once Coinbase
// says it is; and that nothing going wrong with it fails the options: Coinbase
// failing or slow to answer, the address not recorded active, or Coinbase
// holding it inactive leave it unset, logged as a warning, and the next
// options ask again. A caller who stops waiting, or whose deadline is shorter
// than the read's, is no failure, and no warning.
func testServer_OptionsDepositAddressNotActive(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	// activate has Coinbase hold the user's address active, so that it is
	// shown once nothing goes wrong.
	activate := func(env *serverEnv, user *coinbase.User) {
		require.True(t, env.payments.SetDepositAddressStatus(user.DepositAddressID, cdppayments.DepositAddressStatusActive))
	}
	// requireShownOnce requires the next options to show the address and
	// record it active, and the options after them not to ask Coinbase.
	requireShownOnce := func(t *testing.T, env *serverEnv, u testUser, user *coinbase.User) {
		t.Helper()
		requireShown(t, user.DepositAddress, env.mustGetOptions(u))
		activated := env.userRecord(u)
		require.True(t, activated.DepositAddressActive)
		require.Equal(t, user.Version+1, activated.Version)
		reads := env.addressReads(u)
		requireShown(t, user.DepositAddress, env.mustGetOptions(u))
		require.Equal(t, reads, env.addressReads(u))
	}
	const readFailed = "Failed to read a deposit address"

	t.Run("pending", func(t *testing.T) {
		env := env.in(t)
		u, user := env.newPendingUser()
		resolved := env.requesterIP.count()
		sent := len(env.wire.requests(http.MethodPost, "deposit-destinations"))
		warned := env.logs.FilterLevelExact(zapcore.WarnLevel).Len()
		reads := env.addressReads(u)
		for range 2 {
			requireShown(t, "", env.mustGetOptions(u))
		}
		require.Equal(t, reads+2, env.addressReads(u))
		require.Equal(t, resolved, env.requesterIP.count())
		require.Len(t, env.wire.requests(http.MethodPost, "deposit-destinations"), sent)
		require.Equal(t, warned, env.logs.FilterLevelExact(zapcore.WarnLevel).Len(), "pending is no failure")
		requireUser(t, user, env.userRecord(u))

		activate(env, user)
		requireShownOnce(t, env, u, user)
	})

	t.Run("coinbase fails", func(t *testing.T) {
		env := env.in(t)
		u, user := env.newPendingUser()
		activate(env, user)
		warned := env.countLogged(zapcore.WarnLevel, readFailed)
		env.wire.fail(http.MethodGet, "deposit-destinations/"+user.DepositAddressID, http.StatusServiceUnavailable, "service_unavailable")
		requireShown(t, "", env.mustGetOptions(u))
		require.Equal(t, warned+1, env.countLogged(zapcore.WarnLevel, readFailed))
		requireUser(t, user, env.userRecord(u))

		// Logged by what Coinbase answered, never by its message.
		entries := env.logs.FilterLevelExact(zapcore.WarnLevel).FilterMessageSnippet(readFailed).All()
		text := renderEntry(t, entries[len(entries)-1])
		require.Contains(t, text, "service_unavailable")
		require.Contains(t, text, "correlation id wire")
		require.NotContains(t, text, "Injected by the test")

		requireShownOnce(t, env, u, user)
	})

	t.Run("times out", func(t *testing.T) {
		env := env.in(t)
		u, user := env.newPendingUser()
		activate(env, user)
		warned := env.countLogged(zapcore.WarnLevel, readFailed)
		_, release := env.wire.hold(http.MethodGet, "deposit-destinations/"+user.DepositAddressID)
		defer release()

		var (
			resp *offrampcoinbasepb.GetPayoutOptionsResponse
			err  error
		)
		done := make(chan struct{})
		go func() {
			defer close(done)
			resp, err = env.getOptions(u)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("the options waited on Coinbase")
		}
		require.NoError(t, err)
		require.Equal(t, offrampcoinbasepb.GetPayoutOptionsResponse_OK.String(), resp.Result.String())
		requireShown(t, "", resp.PayoutOptions)
		require.Equal(t, warned+1, env.countLogged(zapcore.WarnLevel, readFailed))
		requireUser(t, user, env.userRecord(u))

		release()
		requireShownOnce(t, env, u, user)
	})

	t.Run("caller gone", func(t *testing.T) {
		env := env.in(t)
		u, user := env.newPendingUser()
		activate(env, user)
		warned := env.logs.FilterLevelExact(zapcore.WarnLevel).Len()
		reads := env.addressReads(u)

		// The server is called directly, not over gRPC, so that the handler
		// gets the caller's context as the test leaves it: cancelled, or past
		// a deadline of its own, which over gRPC may reach it as either.
		server, err := env.newServer(testConfig())
		require.NoError(t, err)
		req := &offrampcoinbasepb.GetPayoutOptionsRequest{}
		require.NoError(t, u.keyPair.Auth(req, &req.Auth))
		requireAnsweredWithout := func(resp *offrampcoinbasepb.GetPayoutOptionsResponse, err error) {
			t.Helper()
			require.NoError(t, err)
			require.Equal(t, offrampcoinbasepb.GetPayoutOptionsResponse_OK.String(), resp.Result.String())
			requireShown(t, "", resp.PayoutOptions)
		}

		// within has the options answered within ctx while Coinbase holds the
		// read of the address, and runs gone once the read is held.
		within := func(ctx context.Context, gone func()) {
			t.Helper()
			reached, release := env.wire.hold(http.MethodGet, "deposit-destinations/"+user.DepositAddressID)
			defer release()
			var (
				resp *offrampcoinbasepb.GetPayoutOptionsResponse
				err  error
			)
			done := make(chan struct{})
			go func() {
				defer close(done)
				resp, err = server.GetPayoutOptions(ctx, req)
			}()
			awaitHeld(t, reached, done)
			gone()
			<-done
			requireAnsweredWithout(resp, err)
		}

		// The caller stops waiting while Coinbase is slow.
		cancelled, cancel := context.WithCancel(env.ctx)
		defer cancel()
		within(cancelled, cancel)

		// The caller's deadline, shorter than the read's, passes while
		// Coinbase is slow.
		short, cancelShort := context.WithTimeout(env.ctx, time.Second)
		defer cancelShort()
		within(short, func() {})
		require.Equal(t, reads+2, env.addressReads(u))

		// Coinbase answers that the address is active, and the caller stops
		// waiting before it is recorded so.
		marking, cancelMarking := context.WithCancel(env.ctx)
		defer cancelMarking()
		env.failures.beforeNext("MarkDepositAddressActive", cancelMarking)
		env.failures.failNext("MarkDepositAddressActive")
		requireAnsweredWithout(server.GetPayoutOptions(marking, req))
		require.Equal(t, reads+3, env.addressReads(u))

		require.Equal(t, warned, env.logs.FilterLevelExact(zapcore.WarnLevel).Len(), "a caller gone is no failure")
		requireUser(t, user, env.userRecord(u))
		requireShownOnce(t, env, u, user)
		env.requireNothingSensitiveLogged()
	})

	t.Run("not recorded active", func(t *testing.T) {
		env := env.in(t)
		u, user := env.newPendingUser()
		activate(env, user)
		const recordFailed = "Failed to record a deposit address active"
		warned := env.countLogged(zapcore.WarnLevel, recordFailed)
		env.failures.failNext("MarkDepositAddressActive")
		requireShown(t, "", env.mustGetOptions(u))
		require.Equal(t, warned+1, env.countLogged(zapcore.WarnLevel, recordFailed))
		requireUser(t, user, env.userRecord(u))

		requireShownOnce(t, env, u, user)
	})

	t.Run("inactive", func(t *testing.T) {
		env := env.in(t)
		u, user := env.newPendingUser()
		require.True(t, env.payments.SetDepositAddressStatus(user.DepositAddressID, cdppayments.DepositAddressStatusInactive))
		const inactive = "neither active nor pending"
		warned := env.countLogged(zapcore.WarnLevel, inactive)
		reads := env.addressReads(u)
		for range 2 {
			requireShown(t, "", env.mustGetOptions(u))
		}
		require.Equal(t, warned+2, env.countLogged(zapcore.WarnLevel, inactive))
		require.Equal(t, reads+2, env.addressReads(u))
		requireUser(t, user, env.userRecord(u))
		require.Len(t, env.depositAddresses(u), 1, "nothing replaces it")
	})

	env.requireNothingSensitiveLogged()
}

// testServer_OptionsLimits checks that the limits are the config's, in US
// dollars, each unset when there is none.
func testServer_OptionsLimits(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	for _, tc := range []struct {
		name             string
		min, max         *uint64
		wantMin, wantMax *commonpb.FiatPaymentAmount
	}{
		{name: "none"},
		{name: "minimum only", min: ptr(uint64(1)), wantMin: usd(0.01)},
		{name: "maximum only", max: ptr(uint64(1_000_000)), wantMax: usd(10_000)},
		{name: "both", min: ptr(uint64(1_000)), max: ptr(uint64(250_075)), wantMin: usd(10), wantMax: usd(2_500.75)},
		{name: "the same", min: ptr(uint64(12_345)), max: ptr(uint64(12_345)), wantMin: usd(123.45), wantMax: usd(123.45)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := testConfig()
			config.MinPayoutCents, config.MaxPayoutCents = tc.min, tc.max
			options := env.mustGetOptionsOn(env.serve(config), u)
			requireAmount(t, tc.wantMin, options.MinAmount)
			requireAmount(t, tc.wantMax, options.MaxAmount)
			requireProtoEqual(t, &offrampcoinbasepb.AchAuthorization{VersionId: testAchVersion, Text: testAchText}, options.AchAuthorization)
		})
	}
}

// testServer_AuthorizeAch checks what an agreement records, and that a later
// one replaces it.
func testServer_AuthorizeAch(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	other := env.newUser()

	// As grpc-go sends it, with no user agent of the app's own.
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	first := &coinbase.AchAgreement{
		VersionID: testAchVersion,
		AgreedAt:  env.clock.Now(),
		IPAddress: "203.0.113.7",
		UserAgent: "grpc-go/" + grpc.Version,
	}
	env.requireAgreement(u, first)
	env.requireAgreement(other, nil)
	require.Equal(t, 1, env.requesterIP.count())

	// A later one replaces it whole, as Coinbase is to be sent it.
	env.clock.Advance(time.Minute)
	env.requesterIP.set(netip.MustParseAddr("::ffff:198.51.100.4"))
	env.userAgents.send("TestAgent/iOS/1.2.3 grpc-swift-nio/1.0")
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	second := &coinbase.AchAgreement{
		VersionID: testAchVersion,
		AgreedAt:  env.clock.Now(),
		IPAddress: "198.51.100.4",
		UserAgent: "TestAgent/iOS/1.2.3 grpc-swift-nio/1.0",
	}
	env.requireAgreement(u, second)

	env.clock.Advance(time.Minute)
	env.requesterIP.set(netip.MustParseAddr("2001:db8::7"))
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	third := *second
	third.AgreedAt, third.IPAddress = env.clock.Now(), "2001:db8::7"
	env.requireAgreement(u, &third)

	// One at the same moment is answered OK, and changes nothing.
	env.requesterIP.set(netip.MustParseAddr("198.51.100.5"))
	env.userAgents.send("TestAgent/Android/9.9.9")
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	env.requireAgreement(u, &third)

	// The other user's is their own.
	env.requireAuthorized(other, offrampcoinbasepb.AuthorizeAchResponse_OK)
	env.requireAgreement(other, &coinbase.AchAgreement{
		VersionID: testAchVersion,
		AgreedAt:  env.clock.Now(),
		IPAddress: "198.51.100.5",
		UserAgent: "TestAgent/Android/9.9.9",
	})
	env.requireAgreement(u, &third)
}

// testServer_AuthorizeAchOutdated checks that only the version a server holds
// is agreed to, exactly as it is, and that nothing is recorded otherwise.
func testServer_AuthorizeAchOutdated(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()

	requireOutdated := func(client offrampcoinbasepb.OfframpClient, versionID string) {
		t.Helper()
		calls := env.requesterIP.count()
		req := &offrampcoinbasepb.AuthorizeAchRequest{VersionId: versionID}
		require.NoError(t, u.keyPair.Auth(req, &req.Auth))
		resp, err := client.AuthorizeAch(env.ctx, req)
		require.NoError(t, err)
		require.Equal(t, offrampcoinbasepb.AuthorizeAchResponse_OUTDATED.String(), resp.Result.String(), versionID)
		require.Equal(t, calls, env.requesterIP.count(), "the request's address is not looked at")
	}

	for _, versionID := range []string{"other", "test-ach-version-2", strings.ToUpper(testAchVersion), testAchVersion + " ", " " + testAchVersion} {
		requireOutdated(env.client, versionID)
	}
	env.requireAgreement(u, nil)

	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	agreed := &coinbase.AchAgreement{VersionID: testAchVersion, AgreedAt: env.clock.Now(), IPAddress: "203.0.113.7", UserAgent: "grpc-go/" + grpc.Version}
	env.requireAgreement(u, agreed)

	// A server with a new version, as during a deploy that changes the text:
	// each takes its own only.
	config := testConfig()
	config.AchAuthorization = coinbase.AchAuthorization{VersionID: "test-ach-version-2", Text: "Another placeholder text."}
	next := env.serve(config)
	env.clock.Advance(time.Minute)
	requireOutdated(next, testAchVersion)
	requireOutdated(env.client, "test-ach-version-2")
	env.requireAgreement(u, agreed)

	req := &offrampcoinbasepb.AuthorizeAchRequest{VersionId: "test-ach-version-2"}
	require.NoError(t, u.keyPair.Auth(req, &req.Auth))
	resp, err := next.AuthorizeAch(env.ctx, req)
	require.NoError(t, err)
	require.Equal(t, offrampcoinbasepb.AuthorizeAchResponse_OK.String(), resp.Result.String())
	agreed.VersionID, agreed.AgreedAt = "test-ach-version-2", env.clock.Now()
	env.requireAgreement(u, agreed)
}

// testServer_AuthorizeAchUserAgent checks that the user agent is kept as the
// request came with it, and that a request with none the store can keep
// records nothing.
func testServer_AuthorizeAchUserAgent(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	longest := "TestAgent/" + strings.Repeat("x", coinbase.MaxUserAgentLength-len("TestAgent/"))

	for name, userAgent := range map[string]string{
		"spaces kept":  " TestAgent/iOS/1.2.3  (build 7) ",
		"the longest":  longest,
		"not ascii":    "TestAgent/iOS/1.2.3 (iPhone de Zoé)",
		"of a browser": "TestAgent/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15",
	} {
		t.Run(name, func(t *testing.T) {
			env := env.in(t)
			u := env.newUser()
			env.userAgents.send(userAgent)
			env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
			env.requireAgreement(u, &coinbase.AchAgreement{VersionID: testAchVersion, AgreedAt: env.clock.Now(), IPAddress: "203.0.113.7", UserAgent: userAgent})
		})
	}

	for name, values := range map[string][]string{
		"none":      nil,
		"empty":     {""},
		"blank":     {" \t "},
		"too long":  {longest + "x"},
		"not utf-8": {"TestAgent/iOS/\xff"},
		"two":       {"TestAgent/iOS/1.2.3", "TestAgent/Android/1.2.3"},
	} {
		t.Run(name, func(t *testing.T) {
			env := env.in(t)
			u := env.newUser()
			warnings := func() int {
				return len(env.logs.FilterMessageSnippet("no user agent").FilterLevelExact(zapcore.WarnLevel).All())
			}
			before := warnings()

			env.userAgents.send(values...)
			_, err := env.authorize(u, testAchVersion)
			requireCode(t, codes.InvalidArgument, err)
			env.requireAgreement(u, nil)
			require.Equal(t, before+1, warnings())

			// Nor does one replace an agreement recorded.
			env.userAgents.send("TestAgent/iOS/1.2.3")
			env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
			agreed := &coinbase.AchAgreement{VersionID: testAchVersion, AgreedAt: env.clock.Now(), IPAddress: "203.0.113.7", UserAgent: "TestAgent/iOS/1.2.3"}
			env.clock.Advance(time.Minute)
			env.userAgents.send(values...)
			_, err = env.authorize(u, testAchVersion)
			requireCode(t, codes.InvalidArgument, err)
			env.requireAgreement(u, agreed)
		})
	}
}

// testServer_AuthorizeAchRequesterIP checks that the requester's address is
// vetted as the Kyc service vets it, and that one that cannot be resolved or
// is refused records nothing.
func testServer_AuthorizeAchRequesterIP(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	for addr, kept := range map[string]string{
		"198.51.100.9":        "198.51.100.9",
		"::ffff:198.51.100.9": "198.51.100.9",
		"2001:db8::9":         "2001:db8::9",
		"2001:0db8:0:0::a":    "2001:db8::a",
	} {
		t.Run(addr, func(t *testing.T) {
			env := env.in(t)
			u := env.newUser()
			env.requesterIP.set(netip.MustParseAddr(addr))
			env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
			env.requireAgreement(u, &coinbase.AchAgreement{VersionID: testAchVersion, AgreedAt: env.clock.Now(), IPAddress: kept, UserAgent: "grpc-go/" + grpc.Version})
		})
	}

	requireRefused := func(t *testing.T, env *serverEnv, snippet string) {
		t.Helper()
		u := env.newUser()
		warnings := func() int {
			return len(env.logs.FilterMessageSnippet(snippet).FilterLevelExact(zapcore.WarnLevel).All())
		}
		before := warnings()
		_, err := env.authorize(u, testAchVersion)
		requireCode(t, codes.Internal, err)
		env.requireAgreement(u, nil)
		require.Equal(t, before+1, warnings())
	}
	for _, addr := range []string{"10.0.0.1", "192.168.1.1", "127.0.0.1", "::1", "100.64.0.1", "0.0.0.0", "fe80::1%eth0", "::ffff:10.0.0.1", "fd00::1"} {
		t.Run("refused "+addr, func(t *testing.T) {
			env := env.in(t)
			env.requesterIP.set(netip.MustParseAddr(addr))
			requireRefused(t, env, "not one an end user connects from")
		})
	}
	t.Run("invalid", func(t *testing.T) {
		env := env.in(t)
		env.requesterIP.set(netip.Addr{})
		requireRefused(t, env, "not one an end user connects from")
	})
	t.Run("not resolved", func(t *testing.T) {
		env := env.in(t)
		env.requesterIP.fail(errors.New("no forwarded address"))
		requireRefused(t, env, "Failed to resolve requester ip address")
	})
}

// EnableBankAccount.

const (
	enableOK            = offrampcoinbasepb.EnableBankAccountResponse_OK
	enableDenied        = offrampcoinbasepb.EnableBankAccountResponse_DENIED
	enableKycRequired   = offrampcoinbasepb.EnableBankAccountResponse_KYC_REQUIRED
	enableNotFound      = offrampcoinbasepb.EnableBankAccountResponse_NOT_FOUND
	enableNeedsAction   = offrampcoinbasepb.EnableBankAccountResponse_BANK_LINK_NEEDS_ACTION
	enableAuthorization = offrampcoinbasepb.EnableBankAccountResponse_AUTHORIZATION_REQUIRED
	enableRefused       = offrampcoinbasepb.EnableBankAccountResponse_ACCOUNT_REFUSED
	enableRelink        = offrampcoinbasepb.EnableBankAccountResponse_RELINK_REQUIRED

	statusEnabled    = offrampcoinbasepb.PayoutAccount_ENABLED
	statusNotEnabled = offrampcoinbasepb.PayoutAccount_NOT_ENABLED
	statusRefused    = offrampcoinbasepb.PayoutAccount_REFUSED
	statusRelink     = offrampcoinbasepb.PayoutAccount_RELINK_REQUIRED
)

// requireKey requires an idempotency key to be what Coinbase takes: a
// version 4 UUID, in lowercase.
func requireKey(t *testing.T, key string) {
	t.Helper()
	id, err := uuid.Parse(key)
	require.NoError(t, err)
	require.Equal(t, uuid.Version(4), id.Version())
	require.Equal(t, uuid.RFC4122, id.Variant())
	require.Equal(t, id.String(), key)
}

// requireDistinctKeys requires every request to have been sent with a key of
// its own, each one Coinbase takes.
func requireDistinctKeys(t *testing.T, requests []cdpRequest) {
	t.Helper()
	require.NotEmpty(t, requests)
	seen := make(map[string]bool)
	for _, r := range requests {
		requireKey(t, r.key)
		require.False(t, seen[r.key], "key sent twice")
		seen[r.key] = true
	}
}

// requireSameRequests requires every request to have been sent with one key
// and one body.
func requireSameRequests(t *testing.T, requests []cdpRequest) {
	t.Helper()
	require.NotEmpty(t, requests)
	for _, r := range requests[1:] {
		require.Equal(t, requests[0].key, r.key)
		require.Equal(t, requests[0].body, r.body)
	}
}

// testServer_EnableRefusals checks the answers to a caller who may not enable
// a bank account, before the account is looked at, with nothing asked of
// Plaid's processor tokens or of Coinbase's payment APIs, and nothing
// recorded.
func testServer_EnableRefusals(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
	id := link.Accounts[0].ID
	unknown := bankplaid.NewAccountID()

	requireNothingDone := func() {
		t.Helper()
		require.Zero(t, env.wire.count())
		require.Empty(t, env.plaidCalls.asked())
		require.Nil(t, env.record(u, id))
		require.Zero(t, env.userRecord(u).Version)
		require.Zero(t, env.requesterIP.count())
	}

	// Not started, then started and not verified yet: the user is to verify,
	// whatever the account.
	env.requireEnable(u, id, enableKycRequired)
	env.requireEnable(u, unknown, enableKycRequired)
	env.startKyc(u)
	env.requireEnable(u, id, enableKycRequired)
	env.requireEnable(u, unknown, enableKycRequired)
	requireNothingDone()

	// Verified, and on to the next checks.
	customerID := env.customerID(u)
	require.True(t, env.customers.Approve(customerID))
	env.payments.RegisterCustomer(customerID)
	env.requireEnable(u, unknown, enableNotFound)
	env.requireEnable(u, id, enableAuthorization)
	requireNothingDone()

	// The gate comes first.
	env.accounts.setStaff(u.id, false)
	env.requireEnable(u, id, enableDenied)
	env.accounts.setStaff(u.id, true)

	// A status that cannot be read is not an answer.
	env.customers.FailNext(1, http.StatusServiceUnavailable)
	_, err := env.enableBank(u, id)
	requireCode(t, codes.Internal, err)

	// Blocked, the user is denied, whatever the account.
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	require.True(t, env.customers.Block(customerID))
	env.requireEnable(u, id, enableDenied)
	env.requireEnable(u, unknown, enableDenied)
	require.Zero(t, env.wire.count())
	require.Empty(t, env.plaidCalls.asked())
	require.Nil(t, env.record(u, id))
	env.accounts.setStaff(u.id, false)
	env.requireEnable(u, id, enableDenied)
}

// testServer_EnableNotFound checks that an account the caller has not linked
// is NOT_FOUND, with nothing asked of anyone and nothing recorded.
func testServer_EnableNotFound(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	other := env.newReadyUser()
	theirs := env.linkAtPlaid(other, env.newPlaidInstitution(false), checking("1111"))
	env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("2222"))

	for _, id := range []bankplaid.AccountID{bankplaid.NewAccountID(), theirs.Accounts[0].ID} {
		env.requireEnable(u, id, enableNotFound)
		require.Nil(t, env.record(u, id))
	}
	require.Nil(t, env.record(other, theirs.Accounts[0].ID))
	require.Zero(t, env.wire.count())
	require.Empty(t, env.plaidCalls.asked())
	require.Empty(t, env.userRecord(u).CoinbaseAccountID)

	// Reading the links fails the RPC.
	env.failures.failNext("GetLinks")
	_, err := env.enableBank(u, theirs.Accounts[0].ID)
	requireCode(t, codes.Internal, err)
}

// testServer_EnableSettled checks that an account ENABLED, NEEDS_REPAIR or
// RELINK_REQUIRED is answered at once, before the agreement is checked, with
// nothing asked of Plaid or Coinbase and nothing written.
func testServer_EnableSettled(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newVerifiedUser() // who has not agreed
	link := env.linkBank(u, newInstitutionID(), sharedAccount("1111"), sharedAccount("2222"), sharedAccount("3333"), sharedAccount("4444"), sharedAccount("5555"))
	a := link.Accounts
	enabled := env.enableOn(u, link, a[0].ID, link.ItemID)
	repair := env.setState(env.enableOn(u, link, a[1].ID, link.ItemID), coinbase.BankAccountNeedsRepair)
	refused := env.refuse(u, link, a[2].ID)
	spent := env.relinkOnItem(u, link, a[3].ID, link.ItemID)
	unusable := env.setState(env.enableOn(u, link, a[4].ID, link.ItemID), coinbase.BankAccountRelinkRequired)

	resp := env.requireEnable(u, enabled.ID, enableOK)
	requireProtoEqual(t, env.mustGetOptions(u), resp.PayoutOptions)
	env.requireEnable(u, repair.ID, enableNeedsAction)
	env.requireEnable(u, spent.ID, enableRelink)
	env.requireEnable(u, unusable.ID, enableRelink)

	// One refused goes on, to the agreement.
	env.requireEnable(u, refused.ID, enableAuthorization)

	for _, record := range []*coinbase.BankAccount{enabled, repair, refused, spent, unusable} {
		requireAccount(t, record, env.record(u, record.ID))
	}
	require.Zero(t, env.wire.count())
	require.Empty(t, env.plaidCalls.asked())
	require.Zero(t, env.requesterIP.count())

	// Settled on a connection the link no longer runs on, they go on too.
	relinked := env.linkBank(u, link.InstitutionID, sharedAgain(a[0]), sharedAgain(a[1]), sharedAgain(a[3]), sharedAgain(a[4]))
	require.NotEqual(t, link.ItemID, relinked.ItemID)
	for _, record := range []*coinbase.BankAccount{enabled, repair, spent, unusable} {
		env.requireEnable(u, record.ID, enableAuthorization)
	}
	require.Zero(t, env.wire.count())
}

// testServer_EnableRelinkRequired checks where RELINK_REQUIRED stands among
// the answers: after DENIED, KYC_REQUIRED and NOT_FOUND, and before
// AUTHORIZATION_REQUIRED, with nothing asked of Plaid or Coinbase and nothing
// written; and that once the bank is linked again, on a new connection, the
// account is NOT_ENABLED, and is enabled with a new payment method.
func testServer_EnableRelinkRequired(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser() // neither verified nor agreed
	institutionID := env.newPlaidInstitution(true)
	link := env.linkAtPlaid(u, institutionID, checking("1111"), checking("2222"))
	spent := env.relinkOnItem(u, link, link.Accounts[0].ID, link.ItemID)
	unusable := env.setState(env.enableOn(u, link, link.Accounts[1].ID, link.ItemID), coinbase.BankAccountRelinkRequired)
	// The record of an account no link holds.
	gone := env.relinkOnItem(u, link, bankplaid.NewAccountID(), link.ItemID)

	requireNothingDone := func() {
		t.Helper()
		require.Zero(t, env.wire.count())
		require.Empty(t, env.plaidCalls.asked())
		for _, record := range []*coinbase.BankAccount{spent, unusable, gone} {
			requireAccount(t, record, env.record(u, record.ID))
		}
	}

	env.requireEnable(u, spent.ID, enableKycRequired)
	env.accounts.setStaff(u.id, false)
	env.requireEnable(u, spent.ID, enableDenied)
	env.accounts.setStaff(u.id, true)

	// Verified, and not agreed.
	env.startKyc(u)
	customerID := env.customerID(u)
	require.True(t, env.customers.Approve(customerID))
	env.payments.RegisterCustomer(customerID)
	env.requireEnable(u, gone.ID, enableNotFound)
	env.requireEnable(u, spent.ID, enableRelink)
	env.requireEnable(u, unusable.ID, enableRelink)
	require.Zero(t, env.requesterIP.count())
	requireNothingDone()
	env.requireStatuses(u, link, statusRelink, statusRelink)

	// Agreed, all the same.
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	env.requireEnable(u, spent.ID, enableRelink)
	env.requireEnable(u, unusable.ID, enableRelink)
	requireNothingDone()

	// Linked again, on a new connection: not enabled, and then enabled.
	relinked := env.linkAtPlaid(u, institutionID, checking("1111"), checking("2222"))
	require.Equal(t, link.ID, relinked.ID)
	require.NotEqual(t, link.ItemID, relinked.ItemID)
	for i, account := range relinked.Accounts {
		require.Equal(t, link.Accounts[i].ID, account.ID, "the account keeps its id")
	}
	env.requireStatuses(u, relinked, statusNotEnabled, statusNotEnabled)
	for _, account := range relinked.Accounts {
		env.requireEnable(u, account.ID, enableOK)
		record := env.requireEnabledOn(u, account.ID, relinked.ItemID)
		require.NotEqual(t, unusable.PaymentMethodID, record.PaymentMethodID)
		submitted, ok := env.payments.Submission(record.PaymentMethodID)
		require.True(t, ok)
		require.Equal(t, env.tokenOf(relinked, account), submitted.ProcessorToken)
	}
	env.requireStatuses(u, relinked, statusEnabled, statusEnabled)
	require.Len(t, env.wire.requests(http.MethodPost, "payment-methods"), 2)
	env.requireNothingSensitiveLogged()
}

// testServer_EnableAuthorizationRequired checks that a user who has not
// agreed to the ACH authorization in force is to agree, and is enabled once
// they have.
func testServer_EnableAuthorizationRequired(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newVerifiedUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
	id := link.Accounts[0].ID

	env.requireEnable(u, id, enableAuthorization)

	// Agreed to another version, served by another server.
	old := testConfig()
	old.AchAuthorization.VersionID = "test-ach-version-0"
	oldClient := env.serve(old)
	req := &offrampcoinbasepb.AuthorizeAchRequest{VersionId: old.AchAuthorization.VersionID}
	require.NoError(t, u.keyPair.Auth(req, &req.Auth))
	agreed, err := oldClient.AuthorizeAch(env.ctx, req)
	require.NoError(t, err)
	require.Equal(t, offrampcoinbasepb.AuthorizeAchResponse_OK.String(), agreed.Result.String())
	env.requireEnable(u, id, enableAuthorization)

	require.Zero(t, env.wire.count())
	require.Empty(t, env.plaidCalls.asked())
	require.Nil(t, env.record(u, id))

	env.clock.Advance(time.Second)
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	env.requireEnable(u, id, enableOK)
	env.requireEnabledOn(u, id, link.ItemID)
}

// testServer_EnableFirst checks a user's first enables: their Coinbase
// account and deposit address made once, with the address of the request
// that made them, and each bank account's payment method made with the
// agreement as kept.
func testServer_EnableFirst(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newVerifiedUser()
	env.userAgents.send("AgreeAgent/1.0 (synthetic)")
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	agreed := env.userRecord(u).Ach
	require.Equal(t, "AgreeAgent/1.0 (synthetic)", agreed.UserAgent)
	require.Equal(t, defaultRequesterIP.String(), agreed.IPAddress)

	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))
	first, second := link.Accounts[0], link.Accounts[1]
	env.requireStatuses(u, link, statusNotEnabled, statusNotEnabled)
	require.Nil(t, env.mustGetOptions(u).DepositAddress)

	// The enable comes from elsewhere, later, with another user agent: none
	// of them is sent as the agreement's.
	enableIP := netip.MustParseAddr("198.51.100.23")
	env.requesterIP.set(enableIP)
	env.userAgents.send("EnableAgent/2.0 (synthetic)")
	env.clock.Advance(time.Hour)
	resolved := env.requesterIP.count()
	resp := env.requireEnable(u, first.ID, enableOK)
	require.Equal(t, resolved+1, env.requesterIP.count())

	user := env.userRecord(u)
	require.NotEmpty(t, user.CoinbaseAccountID)
	require.NotEmpty(t, user.DepositAddress)
	require.True(t, user.DepositAddressActive)
	requireProtoEqual(t, env.mustGetOptions(u), resp.PayoutOptions)
	requireShown(t, user.DepositAddress, resp.PayoutOptions)
	require.Zero(t, env.addressReads(u), "an address recorded active is not read again")
	env.requireStatuses(u, link, statusEnabled, statusNotEnabled)

	// One account, named for the user alone.
	accounts := env.coinbaseAccounts(u)
	require.Len(t, accounts, 1)
	require.Equal(t, user.CoinbaseAccountID, accounts[0].ID)
	require.Equal(t, "offramp-"+hex.EncodeToString(u.id.Value), accounts[0].Name)
	creates := env.wire.requests(http.MethodPost, "accounts")
	require.Len(t, creates, 1)
	requireKey(t, creates[0].key)
	require.Equal(t, env.customerID(u), field(creates[0].body, "owner"))
	require.Equal(t, enableIP.String(), field(creates[0].body, "compliance", "requesterIpAddress"))

	addresses, err := env.cdp.ListDepositAddresses(env.ctx, user.CoinbaseAccountID)
	require.NoError(t, err)
	require.Len(t, addresses, 1)
	require.Equal(t, user.DepositAddress, addresses[0].Address)
	require.Equal(t, user.DepositAddressID, addresses[0].ID)
	deposits := env.wire.requests(http.MethodPost, "deposit-destinations")
	require.Len(t, deposits, 1)
	requireKey(t, deposits[0].key)
	require.NotEqual(t, creates[0].key, deposits[0].key)
	require.Equal(t, enableIP.String(), field(deposits[0].body, "compliance", "requesterIpAddress"))

	// The payment method, with the agreement as kept.
	record := env.requireEnabledOn(u, first.ID, link.ItemID)
	require.Equal(t, uint64(1), record.EnableAttempt)
	require.Nil(t, record.DueAt)
	version := agreed.Version()
	require.Equal(t, canonAchVersion(&version), canonAchVersion(record.Ach))
	methods := env.wire.requests(http.MethodPost, "payment-methods")
	require.Len(t, methods, 1)
	requireKey(t, methods[0].key)
	submitted, ok := env.payments.Submission(record.PaymentMethodID)
	require.True(t, ok)
	require.Equal(t, env.customerID(u), submitted.CustomerID)
	require.Equal(t, env.tokenOf(link, first), submitted.ProcessorToken)
	require.Equal(t, agreed.VersionID, submitted.AchAuthorization.AgreementVersionID)
	require.True(t, agreed.AgreedAt.Equal(submitted.AchAuthorization.AcceptedAt), "accepted at %v", submitted.AchAuthorization.AcceptedAt)
	require.Equal(t, agreed.IPAddress, submitted.AchAuthorization.IPAddress)
	require.Equal(t, agreed.UserAgent, submitted.AchAuthorization.UserAgent)
	require.Equal(t, []string{coinbaseProcessor}, env.plaidCalls.asked())

	// The second: the user's Coinbase account and address are not made
	// again, nor looked for, and the request's address is not asked for.
	resolved = env.requesterIP.count()
	env.requireEnable(u, second.ID, enableOK)
	require.Equal(t, resolved, env.requesterIP.count())
	require.Len(t, env.wire.requests(http.MethodPost, "accounts"), 1)
	require.Len(t, env.wire.requests(http.MethodGet, "accounts"), 1)
	require.Len(t, env.wire.requests(http.MethodPost, "deposit-destinations"), 1)
	require.Len(t, env.wire.requests(http.MethodGet, "deposit-destinations"), 2) // the server's, then the test's
	methods = env.wire.requests(http.MethodPost, "payment-methods")
	require.Len(t, methods, 2)
	requireKey(t, methods[1].key)
	require.NotEqual(t, methods[0].key, methods[1].key)
	again := env.requireEnabledOn(u, second.ID, link.ItemID)
	require.NotEqual(t, record.PaymentMethodID, again.PaymentMethodID)
	env.requireStatuses(u, link, statusEnabled, statusEnabled)
	require.Len(t, env.paymentMethods(u), 2)

	// Enabled already: answered at once.
	sent := env.wire.count()
	env.requireEnable(u, first.ID, enableOK)
	require.Equal(t, sent, env.wire.count())
	require.Len(t, env.plaidCalls.asked(), 2)
	requireAccount(t, record, env.record(u, first.ID))
	requireUser(t, user, env.userRecord(u))

	env.requireNothingSensitiveLogged()
}

// testServer_EnableConcurrentAccounts checks that enables of a user's
// accounts at once make them one Coinbase account and one deposit address,
// each create of the account under a key of its own, and that two first
// enables from two addresses both succeed, the later create finding the
// account the earlier made.
func testServer_EnableConcurrentAccounts(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	t.Run("same address", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"), checking("3333"))

		errs := make([]error, len(link.Accounts))
		results := make([]offrampcoinbasepb.EnableBankAccountResponse_Result, len(link.Accounts))
		var wg sync.WaitGroup
		for i, account := range link.Accounts {
			wg.Go(func() {
				resp, err := env.enableBank(u, account.ID)
				errs[i] = err
				if err == nil {
					results[i] = resp.Result
				}
			})
		}
		wg.Wait()
		for i, account := range link.Accounts {
			require.NoError(t, errs[i])
			require.Equal(t, enableOK.String(), results[i].String())
			env.requireEnabledOn(u, account.ID, link.ItemID)
		}

		user := env.userRecord(u)
		accounts := env.coinbaseAccounts(u)
		require.Len(t, accounts, 1)
		require.Equal(t, user.CoinbaseAccountID, accounts[0].ID)
		addresses, err := env.cdp.ListDepositAddresses(env.ctx, user.CoinbaseAccountID)
		require.NoError(t, err)
		require.Len(t, addresses, 1)
		require.Equal(t, user.DepositAddress, addresses[0].Address)
		require.True(t, user.DepositAddressActive)
		requireDistinctKeys(t, env.wire.requests(http.MethodPost, "accounts"))
		deposits := env.wire.requests(http.MethodPost, "deposit-destinations")
		requireSameRequests(t, deposits)
		requireKey(t, deposits[0].key)
		require.Len(t, env.paymentMethods(u), 3)
	})

	t.Run("two addresses", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))
		first, second := link.Accounts[0], link.Accounts[1]

		reached, release := env.wire.hold(http.MethodPost, "accounts")
		defer release()
		var firstErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, firstErr = env.enableBank(u, first.ID)
		}()
		awaitHeld(t, reached, done)

		// The second, from elsewhere, makes the account; the first, let go,
		// is refused the name and finds it.
		env.requesterIP.set(netip.MustParseAddr("198.51.100.99"))
		env.requireEnable(u, second.ID, enableOK)
		release()
		<-done
		require.NoError(t, firstErr)
		env.requireEnabledOn(u, first.ID, link.ItemID)
		env.requireEnabledOn(u, second.ID, link.ItemID)
		creates := env.wire.requests(http.MethodPost, "accounts")
		require.Len(t, creates, 2)
		requireDistinctKeys(t, creates)
		require.NotEqual(t, creates[0].body, creates[1].body)
		require.Len(t, env.coinbaseAccounts(u), 1)
		env.requireNothingSensitiveLogged()
	})
}

// testServer_EnableConcurrentSameAccount checks that one enable of an account
// runs at a time, that a lease no one let go of runs out, and that an account
// settled after it was read is not enabled again.
func testServer_EnableConcurrentSameAccount(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	t.Run("held", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID

		reached, release := env.wire.hold(http.MethodPost, "payment-methods")
		defer release()
		var firstErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, firstErr = env.enableBank(u, id)
		}()
		awaitHeld(t, reached, done)

		_, err := env.enableBank(u, id)
		requireCode(t, codes.Aborted, err)
		release()
		<-done
		require.NoError(t, firstErr)
		env.requireEnabledOn(u, id, link.ItemID)
		require.Len(t, env.wire.requests(http.MethodPost, "payment-methods"), 1)
		require.Len(t, env.plaidCalls.asked(), 1)
		require.Len(t, env.paymentMethods(u), 1)
	})

	t.Run("runs out", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID

		// Taken by an enable that died, for a minute.
		env.take(u, link, id)
		_, err := env.enableBank(u, id)
		requireCode(t, codes.Aborted, err)
		require.Zero(t, env.wire.count())
		require.Empty(t, env.plaidCalls.asked())

		env.clock.Advance(time.Minute)
		env.requireEnable(u, id, enableOK)
		record := env.requireEnabledOn(u, id, link.ItemID)
		require.Equal(t, uint64(2), record.EnableAttempt)
	})

	t.Run("settled meanwhile", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"), checking("3333"))
		id := link.Accounts[0].ID

		// Another enable settles the account after this one read it, and
		// before it takes the lease: it answers as for one settled.
		var enabled *coinbase.BankAccount
		env.failures.beforeNext("TakeEnableLease", func() { enabled = env.enableOn(u, link, id, link.ItemID) })
		resp := env.requireEnable(u, id, enableOK)
		requireProtoEqual(t, env.mustGetOptions(u), resp.PayoutOptions)
		record := env.record(u, id)
		require.Nil(t, record.EnablingUntil)
		require.Equal(t, coinbase.BankAccountEnabled, record.State)
		require.Equal(t, enabled.PaymentMethodID, record.PaymentMethodID)

		repairID := link.Accounts[1].ID
		env.failures.beforeNext("TakeEnableLease", func() {
			env.setState(env.enableOn(u, link, repairID, link.ItemID), coinbase.BankAccountNeedsRepair)
		})
		env.requireEnable(u, repairID, enableNeedsAction)
		env.requireNoLease(u, repairID)
		require.Equal(t, coinbase.BankAccountNeedsRepair, env.record(u, repairID).State)

		relinkID := link.Accounts[2].ID
		env.failures.beforeNext("TakeEnableLease", func() { env.relinkOnItem(u, link, relinkID, link.ItemID) })
		env.requireEnable(u, relinkID, enableRelink)
		env.requireNoLease(u, relinkID)
		record = env.record(u, relinkID)
		require.Equal(t, coinbase.BankAccountRelinkRequired, record.State)
		require.Equal(t, link.ItemID, record.ItemID)

		require.Empty(t, env.wire.requests(http.MethodPost, "payment-methods"))
		require.Empty(t, env.plaidCalls.asked())
	})
}

// testServer_EnableClientGone checks that an enable whose client stops
// waiting once the lease is taken goes on without it: the client gets its
// context's status, and what Coinbase makes is recorded, the lease let go of.
func testServer_EnableClientGone(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
	id := link.Accounts[0].ID

	reached, release := env.wire.hold(http.MethodPost, "payment-methods")
	defer release()
	ctx, cancel := context.WithCancel(env.ctx)
	defer cancel()
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, err = env.enableBankWithin(ctx, env.client, u, id)
	}()
	awaitHeld(t, reached, done)

	cancel()
	<-done
	requireCode(t, codes.Canceled, err)
	require.NotNil(t, env.record(u, id).EnablingUntil, "the enable goes on")

	release()
	env.handling.wait()
	record := env.requireEnabledOn(u, id, link.ItemID)
	methods := env.paymentMethods(u)
	require.Len(t, methods, 1)
	require.Equal(t, methods[0].ID, record.PaymentMethodID)
	require.Len(t, env.wire.requests(http.MethodPost, "payment-methods"), 1)
	require.NotEmpty(t, env.userRecord(u).DepositAddress)

	// Settled, the account is answered at once.
	sent := env.wire.count()
	env.requireEnable(u, id, enableOK)
	require.Equal(t, sent, env.wire.count())
	requireAccount(t, record, env.record(u, id))
	env.requireNothingSensitiveLogged()
}

// testServer_EnableRelinked checks that an account enabled on a connection
// its link no longer runs on is enabled again, on the new one.
func testServer_EnableRelinked(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	institutionID := env.newPlaidInstitution(true)
	link := env.linkAtPlaid(u, institutionID, checking("1111"))
	id := link.Accounts[0].ID
	env.requireEnable(u, id, enableOK)
	before := env.requireEnabledOn(u, id, link.ItemID)

	relinked := env.linkAtPlaid(u, institutionID, checking("1111"))
	require.Equal(t, link.ID, relinked.ID)
	require.Equal(t, id, relinked.Accounts[0].ID)
	require.NotEqual(t, link.ItemID, relinked.ItemID)
	env.requireStatuses(u, relinked, statusNotEnabled)

	env.requireEnable(u, id, enableOK)
	after := env.requireEnabledOn(u, id, relinked.ItemID)
	require.Equal(t, uint64(2), after.EnableAttempt)
	require.NotEqual(t, before.PaymentMethodID, after.PaymentMethodID)
	submitted, ok := env.payments.Submission(after.PaymentMethodID)
	require.True(t, ok)
	require.Equal(t, env.tokenOf(relinked, relinked.Accounts[0]), submitted.ProcessorToken)
	methods := env.wire.requests(http.MethodPost, "payment-methods")
	require.Len(t, methods, 2)
	require.NotEqual(t, methods[0].key, methods[1].key)
	env.requireStatuses(u, relinked, statusEnabled)
}

// testServer_EnableRenumbered checks that an account Plaid gave another ID on
// the connection its link runs on, as it may at a bank with tokenized account
// numbers, is NOT_ENABLED whether it was enabled, needed repair or was to be
// linked again, since its payment method was made with a token that stops
// working, or that token is the one it could not be enabled with; and that it
// is enabled on the same connection with the token of its new ID. Accounts
// Plaid kept the IDs of are as they were.
func testServer_EnableRenumbered(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(true),
		checking("1111"), checking("2222"), checking("3333"), checking("4444"), checking("5555"), checking("6666"))
	var ids []bankplaid.AccountID
	for _, account := range link.Accounts {
		ids = append(ids, account.ID)
	}
	// 0: enabled; 1: needing repair; 2: to be linked again, keeping its
	// payment method, as the upkeep moves one; 3: to be linked again with no
	// payment method, as an enable records one whose token is spent. All on
	// the link's connection, under the IDs Plaid gave them first.
	old := []*coinbase.BankAccount{
		env.enableOn(u, link, ids[0], link.ItemID),
		env.setState(env.enableOn(u, link, ids[1], link.ItemID), coinbase.BankAccountNeedsRepair),
		env.setState(env.enableOn(u, link, ids[2], link.ItemID), coinbase.BankAccountRelinkRequired),
		env.relinkOnItem(u, link, ids[3], link.ItemID),
	}
	// 4 and 5: enabled, and to be linked again, both kept as they are.
	kept := env.enableOn(u, link, ids[4], link.ItemID)
	env.relinkOnItem(u, link, ids[5], link.ItemID)
	env.requireStatuses(u, link, statusEnabled, offrampcoinbasepb.PayoutAccount_NEEDS_REPAIR, statusRelink, statusRelink, statusEnabled, statusRelink)

	for i := range old {
		var renumbered *bankplaid.BankAccount
		link, renumbered = env.renumber(u, link, heldAccount(link, ids[i]))
		require.NotEqual(t, old[i].PlaidAccountID, renumbered.PlaidAccountID)
	}
	require.Equal(t, ids[4], link.Accounts[4].ID)
	require.Equal(t, kept.PlaidAccountID, link.Accounts[4].PlaidAccountID)
	env.requireStatuses(u, link, statusNotEnabled, statusNotEnabled, statusNotEnabled, statusNotEnabled, statusEnabled, statusRelink)
	for i, record := range old {
		requireAccount(t, record, env.record(u, ids[i]))
	}

	// Each is enabled on the same connection, with the token of its new ID,
	// under a key of its own.
	env.wire.reset()
	for i := range old {
		env.requireEnable(u, ids[i], enableOK)
		record := env.requireEnabledOn(u, ids[i], link.ItemID)
		account := heldAccount(link, ids[i])
		require.Equal(t, account.PlaidAccountID, record.PlaidAccountID)
		require.NotEqual(t, old[i].PaymentMethodID, record.PaymentMethodID)
		submitted, ok := env.payments.Submission(record.PaymentMethodID)
		require.True(t, ok)
		require.Equal(t, env.tokenOf(link, account), submitted.ProcessorToken)
	}
	methods := env.wire.requests(http.MethodPost, "payment-methods")
	require.Len(t, methods, len(old))
	requireDistinctKeys(t, methods)

	// The others are answered as they stand, with nothing asked of Coinbase.
	sent := env.wire.count()
	env.requireEnable(u, ids[4], enableOK)
	env.requireEnable(u, ids[5], enableRelink)
	require.Equal(t, sent, env.wire.count())
	requireAccount(t, kept, env.record(u, ids[4]))
	env.requireStatuses(u, link, statusEnabled, statusEnabled, statusEnabled, statusEnabled, statusEnabled, statusRelink)
	env.requireNothingSensitiveLogged()
}

// testServer_EnableRenumberedAfterLostAnswer checks that a payment method
// whose every answer was lost, made from the token of an account Plaid then
// gave another ID on the same connection, does not stand in the way: the next
// enable sends the token of the new ID under a key of its own, which Coinbase
// takes, and the account is enabled with a new payment method. The first is
// left an orphan (see "Orphan payment methods").
func testServer_EnableRenumberedAfterLostAnswer(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(true), checking("1111"))
	account := link.Accounts[0]

	env.wire.lose(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	env.wire.fail(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	env.wire.fail(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	_, err := env.enableBank(u, account.ID)
	requireCode(t, codes.Internal, err)
	env.requireNoLease(u, account.ID)
	require.Len(t, env.paymentMethods(u), 1)
	lost := env.wire.requests(http.MethodPost, "payment-methods")
	require.Len(t, lost, 3)
	requireSameRequests(t, lost)

	link, renumbered := env.renumber(u, link, account)
	require.Equal(t, account.ID, renumbered.ID)
	env.requireStatuses(u, link, statusNotEnabled)

	env.requireEnable(u, account.ID, enableOK)
	record := env.requireEnabledOn(u, account.ID, link.ItemID)
	require.Equal(t, renumbered.PlaidAccountID, record.PlaidAccountID)
	methods := env.wire.requests(http.MethodPost, "payment-methods")
	require.Len(t, methods, 4)
	requireKey(t, methods[3].key)
	require.NotEqual(t, lost[0].key, methods[3].key)
	submitted, ok := env.payments.Submission(record.PaymentMethodID)
	require.True(t, ok)
	require.Equal(t, env.tokenOf(link, renumbered), submitted.ProcessorToken)
	require.Len(t, env.paymentMethods(u), 2)
	env.requireStatuses(u, link, statusEnabled)
	require.Zero(t, env.countLogged(zapcore.WarnLevel, "idempotency key"))
}

// testServer_EnablePaymentMethodKeyRefused checks that Coinbase refusing the
// payment method's key as one it holds for another request, which the key is
// made never to be, fails the RPC with a warning of its own and no other,
// with nothing recorded, nothing tried again, and nothing Coinbase said in
// words logged.
func testServer_EnablePaymentMethodKeyRefused(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
	id := link.Accounts[0].ID

	warned := env.logs.FilterLevelExact(zapcore.WarnLevel).Len()
	env.wire.fail(http.MethodPost, "payment-methods", http.StatusUnprocessableEntity, "idempotency_error")
	_, err := env.enableBank(u, id)
	requireCode(t, codes.Internal, err)
	require.Equal(t, 1, env.countLogged(zapcore.WarnLevel, "Coinbase refused the payment method's idempotency key"))
	require.Equal(t, warned+1, env.logs.FilterLevelExact(zapcore.WarnLevel).Len(), "one warning, and no other")
	for _, entry := range env.logs.All() {
		require.NotContains(t, renderEntry(t, entry), "Injected by the test")
	}
	env.requireNoLease(u, id)
	require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, id).State)
	require.Len(t, env.wire.requests(http.MethodPost, "payment-methods"), 1)
	require.Empty(t, env.paymentMethods(u))

	env.requireEnable(u, id, enableOK)
	env.requireEnabledOn(u, id, link.ItemID)
}

// testServer_EnableTokenRejected checks that a processor token Coinbase
// rejects has the server read the token's link again, and answer as the link
// then stands: NOT_FOUND when it or the account is gone,
// BANK_LINK_NEEDS_ACTION when Plaid reports a problem with it, Aborted when it
// moved on from the token, by the bank linked again or the account given
// another ID, and a failure when the read gives no answer or fails; each with
// nothing recorded of the account, its lease let go of, and the payment
// method asked for once. A link fine and still the token's has the account
// refused (see testServer_EnableRefusedByCoinbase).
func testServer_EnableTokenRejected(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	// requireUnchanged requires the account's record to be as before, nil
	// for one not enabled, with its lease let go of.
	requireUnchanged := func(t *testing.T, env *serverEnv, u testUser, before *coinbase.BankAccount, id bankplaid.AccountID) {
		t.Helper()
		env.requireNoLease(u, id)
		record := env.record(u, id)
		require.NotNil(t, record)
		require.Empty(t, record.PaymentMethodID)
		if before == nil {
			require.Equal(t, coinbase.BankAccountNotEnabled, record.State)
			require.Empty(t, record.ItemID)
			require.Empty(t, record.PlaidAccountID)
			return
		}
		require.Equal(t, before.State, record.State)
		require.Equal(t, before.RefusedBy, record.RefusedBy)
		require.Equal(t, before.Refusal, record.Refusal)
	}
	// requireAskedOnce requires the payment method to have been asked for
	// once, and the link read from Plaid reads times.
	requireAskedOnce := func(t *testing.T, env *serverEnv, reads int) {
		t.Helper()
		require.Len(t, env.wire.requests(http.MethodPost, "payment-methods"), 1)
		require.Equal(t, reads, env.plaidCalls.linkReads())
	}
	moved := "moved on from its processor token"

	t.Run("link gone", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		account := link.Accounts[0]

		resp, err := env.rejectedWhile(u, link, account, func() { env.plaid.RemoveItem(link.ItemID) })
		require.NoError(t, err)
		require.Equal(t, enableNotFound.String(), resp.Result.String())
		requireUnchanged(t, env, u, nil, account.ID)
		requireAskedOnce(t, env, 1)
		links, err := env.banks.GetLinks(env.ctx, u.id)
		require.NoError(t, err)
		require.Empty(t, links, "bank linking removed the link")
		env.requireEnable(u, account.ID, enableNotFound)
	})

	t.Run("account gone", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))
		account := link.Accounts[0]

		resp, err := env.rejectedWhile(u, link, account, func() { env.plaid.RemoveAccount(link.ItemID, account.PlaidAccountID) })
		require.NoError(t, err)
		require.Equal(t, enableNotFound.String(), resp.Result.String())
		requireUnchanged(t, env, u, nil, account.ID)
		requireAskedOnce(t, env, 1)
		current, err := env.banks.GetLink(env.ctx, u.id, link.ID)
		require.NoError(t, err)
		require.Len(t, current.Accounts, 1)
		require.Equal(t, link.Accounts[1].ID, current.Accounts[0].ID)
		env.requireEnable(u, account.ID, enableNotFound)
	})

	t.Run("needs action", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		account := link.Accounts[0]
		// Refused before, so that its status is seen to stay.
		refused := env.refuse(u, link, account.ID)

		resp, err := env.rejectedWhile(u, link, account, func() { env.plaid.SetItemError(link.ItemID, plaid.CodeItemLoginRequired) })
		require.NoError(t, err)
		require.Equal(t, enableNeedsAction.String(), resp.Result.String())
		requireUnchanged(t, env, u, refused, account.ID)
		requireAskedOnce(t, env, 1)
		current, err := env.banks.GetLink(env.ctx, u.id, link.ID)
		require.NoError(t, err)
		require.True(t, current.HasProblem(), "bank linking recorded the problem")
		env.requireStatuses(u, link, statusRefused)
	})

	t.Run("linked again", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		institutionID := env.newPlaidInstitution(true)
		link := env.linkAtPlaid(u, institutionID, checking("1111"))
		account := link.Accounts[0]

		var relinked *bankplaid.BankLink
		informed := env.countLogged(zapcore.InfoLevel, moved)
		_, err := env.rejectedWhile(u, link, account, func() { relinked = env.linkAtPlaid(u, institutionID, checking("1111")) })
		requireCode(t, codes.Aborted, err)
		require.Equal(t, informed+1, env.countLogged(zapcore.InfoLevel, moved))
		require.Equal(t, link.ID, relinked.ID)
		require.NotEqual(t, link.ItemID, relinked.ItemID)
		requireUnchanged(t, env, u, nil, account.ID)
		requireAskedOnce(t, env, 1)

		// Tried again, as after any gRPC error, it is enabled on the new
		// connection.
		env.requireEnable(u, account.ID, enableOK)
		env.requireEnabledOn(u, account.ID, relinked.ItemID)
		env.requireStatuses(u, relinked, statusEnabled)
	})

	t.Run("renumbered", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(true), checking("1111"))
		account := link.Accounts[0]

		informed := env.countLogged(zapcore.InfoLevel, moved)
		_, err := env.rejectedWhile(u, link, account, func() { env.plaid.ChangeAccountID(link.ItemID, account.PlaidAccountID) })
		requireCode(t, codes.Aborted, err)
		require.Equal(t, informed+1, env.countLogged(zapcore.InfoLevel, moved))
		requireUnchanged(t, env, u, nil, account.ID)
		requireAskedOnce(t, env, 1)

		// The read recorded the new ID, which the account is enabled under
		// when tried again, under a key of its own.
		current, held, err := env.links.GetAccount(env.ctx, u.id, account.ID)
		require.NoError(t, err)
		require.Equal(t, link.ItemID, current.ItemID)
		require.NotEqual(t, account.PlaidAccountID, held.PlaidAccountID)
		env.acceptToken(u, current, held)
		env.requireEnable(u, account.ID, enableOK)
		record := env.requireEnabledOn(u, account.ID, link.ItemID)
		require.Equal(t, held.PlaidAccountID, record.PlaidAccountID)
		methods := env.wire.requests(http.MethodPost, "payment-methods")
		require.Len(t, methods, 2)
		require.NotEqual(t, methods[0].key, methods[1].key)
	})

	t.Run("no answer", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		account := link.Accounts[0]

		failed := env.countLogged(zapcore.WarnLevel, "Failed to enable bank account")
		_, err := env.rejectedWhile(u, link, account, func() { env.plaid.FailNextOn("/accounts/get", plaid.CodeInternalServerError) })
		requireCode(t, codes.Internal, err)
		require.Equal(t, failed+1, env.countLogged(zapcore.WarnLevel, "Failed to enable bank account"))
		requireUnchanged(t, env, u, nil, account.ID)
		requireAskedOnce(t, env, 1)

		// Rejected again, with the link read fine, it is refused.
		env.requireEnable(u, account.ID, enableRefused)
		record := env.record(u, account.ID)
		require.Equal(t, coinbase.RefusedByCoinbase, record.RefusedBy)
		require.Equal(t, "processor_token_rejected", record.Refusal)
		require.Equal(t, 2, env.plaidCalls.linkReads())
	})

	t.Run("store fails", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		account := link.Accounts[0]

		_, err := env.rejectedWhile(u, link, account, func() { env.failures.failNext("GetLink") })
		requireCode(t, codes.Internal, err)
		requireUnchanged(t, env, u, nil, account.ID)
		requireAskedOnce(t, env, 0)
	})
}

// testServer_EnableRefusedByPlaid checks what Plaid answers for a processor
// token: an account it will not let Coinbase reach is refused, and may be
// tried again; a link that needs action, or is gone, records nothing of the
// account.
func testServer_EnableRefusedByPlaid(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), plaidtest.AccountSpec{Mask: "1111", NotPayable: true}, checking("2222"))
	refused, payable := link.Accounts[0], link.Accounts[1]

	env.requireEnable(u, refused.ID, enableRefused)
	record := env.record(u, refused.ID)
	require.Equal(t, coinbase.BankAccountRefused, record.State)
	require.Equal(t, coinbase.RefusedByPlaid, record.RefusedBy)
	require.Equal(t, "no_processor_token", record.Refusal)
	require.Nil(t, record.EnablingUntil)
	require.Empty(t, record.PaymentMethodID)
	env.requireStatuses(u, link, statusRefused, statusNotEnabled)
	require.Empty(t, env.wire.requests(http.MethodPost, "payment-methods"))

	// The user's Coinbase account was made first, all the same.
	require.NotEmpty(t, env.userRecord(u).CoinbaseAccountID)
	require.NotEmpty(t, env.userRecord(u).DepositAddress)

	// Refused, it may be tried again.
	env.requireEnable(u, refused.ID, enableRefused)
	require.Equal(t, uint64(2), env.record(u, refused.ID).EnableAttempt)

	// A link that needs action.
	env.plaid.SetItemError(link.ItemID, plaid.CodeItemLoginRequired)
	env.requireEnable(u, payable.ID, enableNeedsAction)
	env.requireNoLease(u, payable.ID)
	require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, payable.ID).State)
	require.Empty(t, env.wire.requests(http.MethodPost, "payment-methods"))
	stored, err := env.banks.GetLinks(env.ctx, u.id)
	require.NoError(t, err)
	require.Len(t, stored, 1)
	require.NotNil(t, stored[0].ItemError)

	// Its problem fixed, the account is enabled.
	env.plaid.ClearItemError(link.ItemID)
	env.requireEnable(u, payable.ID, enableOK)
	env.requireEnabledOn(u, payable.ID, link.ItemID)

	// A link gone at Plaid: the account is not found.
	gone := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("3333"))
	env.plaid.RemoveItem(gone.ItemID)
	env.requireEnable(u, gone.Accounts[0].ID, enableNotFound)
	env.requireNoLease(u, gone.Accounts[0].ID)
	require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, gone.Accounts[0].ID).State)
	env.requireEnable(u, gone.Accounts[0].ID, enableNotFound)

	env.requireNothingSensitiveLogged()
}

// testServer_EnableRefusedByCoinbase checks that each refusal of the account
// by Coinbase is recorded with its error type, a rejected processor token
// only once the link, read again, is found fine and still the token's, and
// that an account refused is enabled when tried again, under the same key:
// the same request, judged afresh, since Coinbase keeps no refusal under it.
func testServer_EnableRefusedByCoinbase(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"), checking("3333"))
	for i, refusal := range []struct {
		outcome paymentstest.TokenOutcome
		code    string
		reads   int
	}{
		{paymentstest.TokenRejected, "processor_token_rejected", 1},
		{paymentstest.TokenUnsupportedAccount, "unsupported_account", 0},
		{paymentstest.TokenVerificationFailed, "account_verification_failed", 0},
	} {
		account := link.Accounts[i]
		env.registerToken(link, account, refusal.outcome)
		reads := env.plaidCalls.linkReads()
		env.requireEnable(u, account.ID, enableRefused)
		require.Equal(t, reads+refusal.reads, env.plaidCalls.linkReads(), refusal.code)
		record := env.record(u, account.ID)
		require.Equal(t, coinbase.BankAccountRefused, record.State)
		require.Equal(t, coinbase.RefusedByCoinbase, record.RefusedBy)
		require.Equal(t, refusal.code, record.Refusal)
		require.Nil(t, record.EnablingUntil)
	}
	env.requireStatuses(u, link, statusRefused, statusRefused, statusRefused)
	require.Empty(t, env.paymentMethods(u))
	require.Len(t, env.wire.requests(http.MethodPost, "payment-methods"), 3) // none tried again

	// Accepted now, the first is enabled: the same request under the same
	// key, which Coinbase judges afresh, since it keeps no refusal under it.
	first := link.Accounts[0]
	env.registerToken(link, first, paymentstest.TokenAccepted)
	env.requireEnable(u, first.ID, enableOK)
	record := env.requireEnabledOn(u, first.ID, link.ItemID)
	require.Equal(t, uint64(2), record.EnableAttempt)
	require.Empty(t, record.RefusedBy)
	require.Empty(t, record.Refusal)
	methods := env.wire.requests(http.MethodPost, "payment-methods")
	require.Len(t, methods, 4)
	requireSameRequests(t, []cdpRequest{methods[0], methods[3]})
	env.requireStatuses(u, link, statusEnabled, statusRefused, statusRefused)
}

// testServer_EnableCustomerNotAuthorized checks that Coinbase not holding the
// user verified, for their account, their deposit address or a payment
// method, is KYC_REQUIRED, with nothing recorded of the bank account and its
// lease let go of.
func testServer_EnableCustomerNotAuthorized(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	t.Run("account", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID

		env.payments.SetCustodyCapabilities(env.customerID(u), false)
		env.requireEnable(u, id, enableKycRequired)
		env.requireNoLease(u, id)
		require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, id).State)
		require.Empty(t, env.userRecord(u).CoinbaseAccountID)
		require.Empty(t, env.coinbaseAccounts(u))
		require.Empty(t, env.plaidCalls.asked())

		// Coinbase remembers a refusal under its key, but each create has a
		// key of its own, so once the customer holds the capabilities the
		// account is made: see "The user's Coinbase account".
		env.payments.SetCustodyCapabilities(env.customerID(u), true)
		env.requireEnable(u, id, enableOK)
		env.requireEnabledOn(u, id, link.ItemID)
		creates := env.wire.requests(http.MethodPost, "accounts")
		require.Len(t, creates, 2)
		requireDistinctKeys(t, creates)
	})

	t.Run("payment method", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID

		env.wire.fail(http.MethodPost, "payment-methods", http.StatusForbidden, "customer_not_authorized")
		env.requireEnable(u, id, enableKycRequired)
		env.requireNoLease(u, id)
		require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, id).State)
		require.Len(t, env.wire.requests(http.MethodPost, "payment-methods"), 1)
		require.NotEmpty(t, env.userRecord(u).DepositAddress)

		env.requireEnable(u, id, enableOK)
		env.requireEnabledOn(u, id, link.ItemID)
	})

	t.Run("deposit address", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID
		env.toMinuteStart()
		warned := env.logs.FilterLevelExact(zapcore.WarnLevel).Len()

		// Coinbase remembers the refusal under the minute's key, so an enable
		// within the minute is refused again.
		for range 2 {
			informed := env.countLogged(zapcore.InfoLevel, "does not hold the user verified for a deposit address")
			env.wire.fail(http.MethodPost, "deposit-destinations", http.StatusForbidden, "customer_not_authorized")
			env.requireEnable(u, id, enableKycRequired)
			require.Equal(t, informed+1, env.countLogged(zapcore.InfoLevel, "does not hold the user verified for a deposit address"))
			env.requireNoLease(u, id)
			require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, id).State)
			user := env.userRecord(u)
			require.NotEmpty(t, user.CoinbaseAccountID, "the Coinbase account stays recorded")
			require.Empty(t, user.DepositAddress)
			require.Empty(t, user.DepositAddressID)
			env.clock.Advance(20 * time.Second)
		}
		env.requireStatuses(u, link, statusNotEnabled)
		deposits := env.wire.requests(http.MethodPost, "deposit-destinations")
		require.Len(t, deposits, 2)
		require.Equal(t, deposits[0].key, deposits[1].key)
		require.Empty(t, env.depositAddresses(u))
		require.Empty(t, env.wire.requests(http.MethodPost, "payment-methods"))
		require.Empty(t, env.plaidCalls.asked())

		// In the next minute, under a new key, Coinbase judges it afresh.
		env.clock.Advance(30 * time.Second)
		env.requireEnable(u, id, enableOK)
		env.requireEnabledOn(u, id, link.ItemID)
		deposits = env.wire.requests(http.MethodPost, "deposit-destinations")
		require.Len(t, deposits, 3)
		require.NotEqual(t, deposits[1].key, deposits[2].key)
		require.Len(t, env.depositAddresses(u), 1)
		require.Len(t, env.coinbaseAccounts(u), 1)
		require.Equal(t, warned, env.logs.FilterLevelExact(zapcore.WarnLevel).Len(), "nothing failed")
	})
}

// testServer_EnableDeploymentFaults checks that Coinbase refusing what is
// asked of it, for a fault of the deployment or the server, fails the RPC,
// with nothing recorded, nothing tried again, and nothing it said of the
// token logged.
func testServer_EnableDeploymentFaults(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))

	env.payments.SetLinkProviderEnabled(false)
	_, err := env.enableBank(u, link.Accounts[0].ID)
	requireCode(t, codes.Internal, err)
	env.requireNoLease(u, link.Accounts[0].ID)
	require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, link.Accounts[0].ID).State)
	require.Len(t, env.wire.requests(http.MethodPost, "payment-methods"), 1)
	env.payments.SetLinkProviderEnabled(true)

	env.registerToken(link, link.Accounts[1], paymentstest.TokenMalformed)
	_, err = env.enableBank(u, link.Accounts[1].ID)
	requireCode(t, codes.Internal, err)
	env.requireNoLease(u, link.Accounts[1].ID)
	require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, link.Accounts[1].ID).State)
	require.Len(t, env.wire.requests(http.MethodPost, "payment-methods"), 2)
	require.Empty(t, env.paymentMethods(u))

	env.requireNothingSensitiveLogged()
}

// testServer_EnableRetries checks that a payment method's failure that may
// pass is tried again, with the same key and token, a bounded number of
// times.
func testServer_EnableRetries(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))
	first, second := link.Accounts[0], link.Accounts[1]

	env.wire.fail(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	env.wire.fail(http.MethodPost, "payment-methods", http.StatusTooManyRequests, "rate_limit_exceeded")
	env.requireEnable(u, first.ID, enableOK)
	methods := env.wire.requests(http.MethodPost, "payment-methods")
	require.Len(t, methods, 3)
	requireSameRequests(t, methods)
	env.requireEnabledOn(u, first.ID, link.ItemID)
	require.Len(t, env.plaidCalls.asked(), 1)

	// Three failures, and the RPC fails, the account not enabled, its lease
	// let go of.
	for range 3 {
		env.wire.fail(http.MethodPost, "payment-methods", http.StatusInternalServerError, "internal_server_error")
	}
	_, err := env.enableBank(u, second.ID)
	requireCode(t, codes.Internal, err)
	methods = env.wire.requests(http.MethodPost, "payment-methods")[3:]
	require.Len(t, methods, 3)
	requireSameRequests(t, methods)
	env.requireNoLease(u, second.ID)
	require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, second.ID).State)

	// Tried again by the next attempt, the same request under the same key.
	env.requireEnable(u, second.ID, enableOK)
	again := env.wire.requests(http.MethodPost, "payment-methods")[6:]
	require.Len(t, again, 1)
	requireSameRequests(t, append(methods, again...))
	require.Equal(t, uint64(2), env.requireEnabledOn(u, second.ID, link.ItemID).EnableAttempt)
}

// testServer_EnableMayHaveCreated checks a payment method whose answer was
// lost: found under its key when tried again, within the enable or by the
// next one, and an orphan, with a warning, when the request changed since,
// which leaves the account to be linked again.
func testServer_EnableMayHaveCreated(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))
	first, second := link.Accounts[0], link.Accounts[1]

	// Lost once: the next try gets the answer that was lost.
	env.wire.lose(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	env.requireEnable(u, first.ID, enableOK)
	record := env.requireEnabledOn(u, first.ID, link.ItemID)
	methods := env.paymentMethods(u)
	require.Len(t, methods, 1)
	require.Equal(t, methods[0].ID, record.PaymentMethodID)

	// Made, and every answer lost.
	env.wire.lose(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	env.wire.fail(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	env.wire.fail(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	_, err := env.enableBank(u, second.ID)
	requireCode(t, codes.Internal, err)
	env.requireNoLease(u, second.ID)
	require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, second.ID).State)
	require.Empty(t, env.record(u, second.ID).PaymentMethodID)
	require.Len(t, env.paymentMethods(u), 2) // the orphan
	env.requireStatuses(u, link, statusEnabled, statusNotEnabled)

	// The next enable sends the same request under the same key, and is
	// answered with the payment method that was made.
	env.requireEnable(u, second.ID, enableOK)
	recorded := env.requireEnabledOn(u, second.ID, link.ItemID)
	methods = env.paymentMethods(u)
	require.Len(t, methods, 2)
	require.Contains(t, []string{methods[0].ID, methods[1].ID}, recorded.PaymentMethodID)
	require.NotEqual(t, record.PaymentMethodID, recorded.PaymentMethodID)
	sent := env.wire.requests(http.MethodPost, "payment-methods")
	requireSameRequests(t, sent[len(sent)-4:])

	// Made, every answer lost, and the user agrees again before the next
	// enable: a new request, under a new key, which Coinbase refuses the
	// token, and the account is to be linked again, on the token's
	// connection, with a warning.
	institutionID := env.newPlaidInstitution(true)
	thirdLink := env.linkAtPlaid(u, institutionID, checking("3333"))
	third := thirdLink.Accounts[0]
	env.wire.lose(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	env.wire.fail(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	env.wire.fail(http.MethodPost, "payment-methods", http.StatusServiceUnavailable, "service_unavailable")
	_, err = env.enableBank(u, third.ID)
	requireCode(t, codes.Internal, err)
	require.Len(t, env.paymentMethods(u), 3) // the orphan

	env.clock.Advance(time.Minute)
	env.requireAuthorized(u, offrampcoinbasepb.AuthorizeAchResponse_OK)
	env.requireEnable(u, third.ID, enableRelink)
	env.requireNoLease(u, third.ID)
	spent := env.record(u, third.ID)
	require.Equal(t, coinbase.BankAccountRelinkRequired, spent.State)
	require.Equal(t, thirdLink.ItemID, spent.ItemID)
	require.Empty(t, spent.PaymentMethodID)
	require.Empty(t, spent.RefusedBy)
	require.Len(t, env.paymentMethods(u), 3)
	sent = env.wire.requests(http.MethodPost, "payment-methods")
	require.NotEqual(t, sent[len(sent)-2].key, sent[len(sent)-1].key)
	require.Equal(t, 1, env.countLogged(zapcore.WarnLevel, "never recorded"))
	env.requireStatus(u, third.ID, statusRelink)

	// Answered at once from then on, with nothing asked of Plaid or
	// Coinbase.
	requests, asked := env.wire.count(), len(env.plaidCalls.asked())
	env.requireEnable(u, third.ID, enableRelink)
	require.Equal(t, requests, env.wire.count())
	require.Len(t, env.plaidCalls.asked(), asked)
	requireAccount(t, spent, env.record(u, third.ID))

	// Once its bank is linked again, on a new connection, it is not enabled,
	// and is enabled with a payment method from the new connection's token.
	relinked := env.linkAtPlaid(u, institutionID, checking("3333"))
	require.Equal(t, third.ID, relinked.Accounts[0].ID)
	require.NotEqual(t, thirdLink.ItemID, relinked.ItemID)
	env.requireStatus(u, third.ID, statusNotEnabled)
	env.requireEnable(u, third.ID, enableOK)
	enabled := env.requireEnabledOn(u, third.ID, relinked.ItemID)
	require.Len(t, env.paymentMethods(u), 4)
	submitted, ok := env.payments.Submission(enabled.PaymentMethodID)
	require.True(t, ok)
	require.Equal(t, env.tokenOf(relinked, relinked.Accounts[0]), submitted.ProcessorToken)
	env.requireStatus(u, third.ID, statusEnabled)
	env.requireNothingSensitiveLogged()
}

// testServer_EnablePendingDepositAddress checks that a deposit address Coinbase
// makes pending is recorded at once, the bank account enabled all the same,
// and the address shown only once Coinbase has it active, which the options
// then record, asking Coinbase no more.
func testServer_EnablePendingDepositAddress(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	env.addressesPending()
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))
	first, second := link.Accounts[0], link.Accounts[1]

	resp := env.requireEnable(u, first.ID, enableOK)
	requireShown(t, "", resp.PayoutOptions)
	requireStatusesOf(t, resp.PayoutOptions, statusEnabled, statusNotEnabled)
	env.requireEnabledOn(u, first.ID, link.ItemID)
	user := env.userRecord(u)
	addresses := env.depositAddresses(u)
	require.Len(t, addresses, 1)
	require.Equal(t, addresses[0].Address, user.DepositAddress)
	require.Equal(t, addresses[0].ID, user.DepositAddressID)
	require.False(t, user.DepositAddressActive)
	require.Equal(t, 1, env.addressReads(u), "the enable's answer asks Coinbase")

	// Still pending: the options ask Coinbase each time, with no IP address,
	// and make nothing.
	resolved := env.requesterIP.count()
	requireShown(t, "", env.mustGetOptions(u))
	require.Equal(t, 2, env.addressReads(u))
	require.Equal(t, resolved, env.requesterIP.count())

	// Another account is enabled, the address neither listed nor made again.
	resp = env.requireEnable(u, second.ID, enableOK)
	requireShown(t, "", resp.PayoutOptions)
	env.requireEnabledOn(u, second.ID, link.ItemID)
	require.Equal(t, resolved, env.requesterIP.count())
	require.Len(t, env.wire.requests(http.MethodGet, "deposit-destinations"), 1)
	require.Len(t, env.wire.requests(http.MethodPost, "deposit-destinations"), 1)
	requireUser(t, user, env.userRecord(u))

	// Active at Coinbase: shown, and recorded so, once.
	require.True(t, env.payments.SetDepositAddressStatus(user.DepositAddressID, cdppayments.DepositAddressStatusActive))
	requireShown(t, user.DepositAddress, env.mustGetOptions(u))
	activated := env.userRecord(u)
	require.True(t, activated.DepositAddressActive)
	require.Equal(t, user.Version+1, activated.Version)
	reads := env.addressReads(u)
	requireShown(t, user.DepositAddress, env.mustGetOptions(u))
	requireShown(t, user.DepositAddress, env.requireEnable(u, first.ID, enableOK).PayoutOptions)
	require.Equal(t, reads, env.addressReads(u), "Coinbase is asked no more")
	requireUser(t, activated, env.userRecord(u))
	require.Len(t, env.depositAddresses(u), 1)
	env.requireNothingSensitiveLogged()
}

// testServer_EnableAccountNotReady checks that a Coinbase account not ready
// for a deposit address fails the enable with Unavailable, logged as
// information, with nothing recorded of the bank account; and that the key of
// the address is the user's and the minute's, so that a refusal Coinbase
// remembers under it is met again only within the minute, and the next
// minute's request is judged afresh.
func testServer_EnableAccountNotReady(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	env.accountsNotReady()
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))
	id := link.Accounts[0].ID
	env.toMinuteStart()

	notReady := func(u testUser, id bankplaid.AccountID) {
		t.Helper()
		informed := env.countLogged(zapcore.InfoLevel, "cannot be had yet")
		_, err := env.enableBank(u, id)
		requireCode(t, codes.Unavailable, err)
		require.Equal(t, informed+1, env.countLogged(zapcore.InfoLevel, "cannot be had yet"))
		env.requireNoLease(u, id)
		require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, id).State)
		user := env.userRecord(u)
		require.NotEmpty(t, user.CoinbaseAccountID, "the Coinbase account stays recorded")
		require.Empty(t, user.DepositAddress)
		require.Empty(t, user.DepositAddressID)
	}
	notReady(u, id)
	env.requireStatuses(u, link, statusNotEnabled, statusNotEnabled)
	require.Empty(t, env.wire.requests(http.MethodPost, "payment-methods"))
	require.Empty(t, env.plaidCalls.asked())
	require.Empty(t, env.depositAddresses(u))
	deposits := env.wire.requests(http.MethodPost, "deposit-destinations")
	require.Len(t, deposits, 1)
	requireKey(t, deposits[0].key)

	// Ready now, but asked again within the minute, under the same key,
	// Coinbase answers as it did.
	require.True(t, env.payments.SetAccountReady(env.userRecord(u).CoinbaseAccountID, true))
	env.clock.Advance(50 * time.Second)
	notReady(u, id)
	deposits = env.wire.requests(http.MethodPost, "deposit-destinations")
	require.Len(t, deposits, 2)
	require.Equal(t, deposits[0].key, deposits[1].key)

	// In the next minute, under a new key, the address is made, and the
	// account enabled.
	env.clock.Advance(10 * time.Second)
	resp := env.requireEnable(u, id, enableOK)
	env.requireEnabledOn(u, id, link.ItemID)
	user := env.userRecord(u)
	require.True(t, user.DepositAddressActive)
	requireShown(t, user.DepositAddress, resp.PayoutOptions)
	deposits = env.wire.requests(http.MethodPost, "deposit-destinations")
	require.Len(t, deposits, 3)
	requireKey(t, deposits[2].key)
	require.NotEqual(t, deposits[1].key, deposits[2].key)
	require.Len(t, env.depositAddresses(u), 1)
	require.Len(t, env.coinbaseAccounts(u), 1)
	env.requireEnable(u, link.Accounts[1].ID, enableOK)
	require.Len(t, env.wire.requests(http.MethodPost, "deposit-destinations"), 3)

	// Another user's key of the same minute is their own.
	v := env.newReadyUser()
	theirs := env.linkAtPlaid(v, env.newPlaidInstitution(false), checking("3333"))
	notReady(v, theirs.Accounts[0].ID)
	deposits = env.wire.requests(http.MethodPost, "deposit-destinations")
	require.Len(t, deposits, 4)
	requireKey(t, deposits[3].key)
	require.NotEqual(t, deposits[2].key, deposits[3].key)

	require.Zero(t, env.logs.FilterLevelExact(zapcore.WarnLevel).Len(), "nothing failed")
	env.requireNothingSensitiveLogged()
}

// testServer_EnableDepositAddressFound checks that a deposit address an
// enable did not record, as when its answer was lost, is found by the next,
// in a later minute too, and not made again; that of the account's addresses
// the oldest active is recorded, or else the oldest pending, and an inactive
// one never, a new one made when there is no other; and that another failure
// of the address fails the enable.
func testServer_EnableDepositAddressFound(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	t.Run("answer lost", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID

		env.wire.lose(http.MethodPost, "deposit-destinations", http.StatusServiceUnavailable, "service_unavailable")
		_, err := env.enableBank(u, id)
		requireCode(t, codes.Internal, err)
		env.requireNoLease(u, id)
		require.Empty(t, env.userRecord(u).DepositAddress)
		made := env.depositAddresses(u)
		require.Len(t, made, 1)

		// A minute later, when a create would make another, it is found.
		env.clock.Advance(time.Minute)
		resp := env.requireEnable(u, id, enableOK)
		env.requireEnabledOn(u, id, link.ItemID)
		require.Len(t, env.wire.requests(http.MethodPost, "deposit-destinations"), 1)
		user := env.userRecord(u)
		require.Equal(t, made[0].Address, user.DepositAddress)
		require.Equal(t, made[0].ID, user.DepositAddressID)
		require.True(t, user.DepositAddressActive)
		requireShown(t, user.DepositAddress, resp.PayoutOptions)
		require.Len(t, env.depositAddresses(u), 1)
	})

	const (
		active   = cdppayments.DepositAddressStatusActive
		pending  = cdppayments.DepositAddressStatusPending
		inactive = cdppayments.DepositAddressStatusInactive
	)
	for _, tc := range []struct {
		name     string
		statuses []cdppayments.DepositAddressStatus
		// want is the index of the address recorded, or -1 for a new one.
		want int
	}{
		{"oldest active", []cdppayments.DepositAddressStatus{pending, active, inactive, active}, 1},
		{"oldest pending", []cdppayments.DepositAddressStatus{pending, inactive, pending}, 0},
		{"inactive passed over", []cdppayments.DepositAddressStatus{inactive, pending}, 1},
		{"only inactive", []cdppayments.DepositAddressStatus{inactive, inactive}, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := env.in(t)
			u := env.newReadyUser()
			link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
			id := link.Accounts[0].ID

			// The user's Coinbase account is recorded, and its addresses are
			// made elsewhere.
			env.wire.fail(http.MethodPost, "deposit-destinations", http.StatusServiceUnavailable, "service_unavailable")
			_, err := env.enableBank(u, id)
			requireCode(t, codes.Internal, err)
			made := env.makeAddresses(u, tc.statuses...)

			resp := env.requireEnable(u, id, enableOK)
			env.requireEnabledOn(u, id, link.ItemID)
			user := env.userRecord(u)
			if tc.want < 0 {
				// None may be taken: one is made, and recorded.
				require.Len(t, env.wire.requests(http.MethodPost, "deposit-destinations"), 2)
				for _, address := range made {
					require.NotEqual(t, address.ID, user.DepositAddressID, "an inactive address is never recorded")
					require.NotEqual(t, address.Address, user.DepositAddress)
				}
				addresses := env.depositAddresses(u)
				require.Len(t, addresses, len(made)+1)
				require.True(t, slices.ContainsFunc(addresses, func(a cdppayments.DepositAddress) bool {
					return a.ID == user.DepositAddressID && a.Address == user.DepositAddress
				}))
				require.True(t, user.DepositAddressActive)
				requireShown(t, user.DepositAddress, resp.PayoutOptions)
				return
			}
			require.Len(t, env.wire.requests(http.MethodPost, "deposit-destinations"), 1)
			require.Equal(t, made[tc.want].Address, user.DepositAddress)
			require.Equal(t, made[tc.want].ID, user.DepositAddressID)
			wantActive := tc.statuses[tc.want] == active
			require.Equal(t, wantActive, user.DepositAddressActive)
			if wantActive {
				requireShown(t, user.DepositAddress, resp.PayoutOptions)
			} else {
				requireShown(t, "", resp.PayoutOptions)
			}
		})
	}

	t.Run("failure", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID

		env.wire.fail(http.MethodPost, "deposit-destinations", http.StatusServiceUnavailable, "service_unavailable")
		_, err := env.enableBank(u, id)
		requireCode(t, codes.Internal, err)
		env.requireNoLease(u, id)
		require.NotEmpty(t, env.userRecord(u).CoinbaseAccountID)
		require.Empty(t, env.wire.requests(http.MethodPost, "payment-methods"))

		env.requireEnable(u, id, enableOK)
		require.NotEmpty(t, env.userRecord(u).DepositAddress)
	})
}

// testServer_EnableDepositAddressRaces checks first enables of a user's
// accounts that race for the deposit address. Either side of a minute's end
// two addresses are made, under two keys, and the one recorded first stands
// for both enables; within a minute, from two IP addresses, the later create
// is refused the key, and its enable takes the address the earlier made, or,
// with none made, as when Coinbase refused the earlier, fails with
// Unavailable, as an account not ready does, until a minute later.
func testServer_EnableDepositAddressRaces(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	// race holds the first enable's create of the deposit address, runs
	// meanwhile, and then lets it go, requiring both accounts enabled with
	// the address recorded meanwhile, and returns that user.
	race := func(t *testing.T, env *serverEnv, meanwhile func(u testUser, second bankplaid.AccountID)) (testUser, *coinbase.User) {
		t.Helper()
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))
		first, second := link.Accounts[0], link.Accounts[1]

		reached, release := env.wire.hold(http.MethodPost, "deposit-destinations")
		defer release()
		var firstErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, firstErr = env.enableBank(u, first.ID)
		}()
		awaitHeld(t, reached, done)

		meanwhile(u, second.ID)
		recorded := env.userRecord(u)
		require.NotEmpty(t, recorded.DepositAddress)
		release()
		<-done
		require.NoError(t, firstErr)
		env.requireEnabledOn(u, first.ID, link.ItemID)
		env.requireEnabledOn(u, second.ID, link.ItemID)
		requireUser(t, recorded, env.userRecord(u))
		requireShown(t, recorded.DepositAddress, env.mustGetOptions(u))
		return u, recorded
	}

	t.Run("either side of a minute", func(t *testing.T) {
		env := env.in(t)
		informed := env.countLogged(zapcore.InfoLevel, "recorded first")
		u, recorded := race(t, env, func(u testUser, second bankplaid.AccountID) {
			env.clock.Advance(time.Minute)
			env.requireEnable(u, second, enableOK)
		})
		deposits := env.wire.requests(http.MethodPost, "deposit-destinations")
		require.Len(t, deposits, 2)
		requireDistinctKeys(t, deposits)
		require.Equal(t, deposits[0].body, deposits[1].body)
		addresses := env.depositAddresses(u)
		require.Len(t, addresses, 2)
		require.Equal(t, addresses[1].ID, recorded.DepositAddressID, "the one made first, by the later enable")
		require.Equal(t, informed+1, env.countLogged(zapcore.InfoLevel, "recorded first"))
	})

	t.Run("one minute, two IP addresses", func(t *testing.T) {
		env := env.in(t)
		u, recorded := race(t, env, func(u testUser, second bankplaid.AccountID) {
			env.requesterIP.set(netip.MustParseAddr("198.51.100.99"))
			env.requireEnable(u, second, enableOK)
		})
		deposits := env.wire.requests(http.MethodPost, "deposit-destinations")
		require.Len(t, deposits, 2)
		require.Equal(t, deposits[0].key, deposits[1].key)
		require.NotEqual(t, deposits[0].body, deposits[1].body)
		addresses := env.depositAddresses(u)
		require.Len(t, addresses, 1)
		require.Equal(t, addresses[0].ID, recorded.DepositAddressID)
		require.Len(t, env.wire.requests(http.MethodGet, "deposit-destinations"), 3, "the refused create's enable lists again")
		env.requireNothingSensitiveLogged()
	})

	t.Run("one minute, two IP addresses, none made", func(t *testing.T) {
		env := env.in(t)
		env.accountsNotReady()
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))
		first, second := link.Accounts[0], link.Accounts[1]
		env.toMinuteStart()

		// The first enable's create is refused account_not_ready under the
		// minute's key, which Coinbase keeps with its request.
		_, err := env.enableBank(u, first.ID)
		requireCode(t, codes.Unavailable, err)
		require.True(t, env.payments.SetAccountReady(env.userRecord(u).CoinbaseAccountID, true))

		// Another, from another IP address within the minute, is refused the
		// key, and lists no address: it fails as the first did, with nothing
		// recorded of its bank account and its lease let go of.
		env.requesterIP.set(netip.MustParseAddr("198.51.100.99"))
		informed := env.countLogged(zapcore.InfoLevel, "cannot be had yet")
		warned := env.logs.FilterLevelExact(zapcore.WarnLevel).Len()
		_, err = env.enableBank(u, second.ID)
		requireCode(t, codes.Unavailable, err)
		require.Equal(t, informed+1, env.countLogged(zapcore.InfoLevel, "cannot be had yet"))
		require.Equal(t, warned, env.logs.FilterLevelExact(zapcore.WarnLevel).Len(), "nothing failed")
		env.requireNoLease(u, second.ID)
		record := env.record(u, second.ID)
		require.Equal(t, coinbase.BankAccountNotEnabled, record.State)
		require.Empty(t, record.PaymentMethodID)
		require.Empty(t, record.ItemID)
		require.Empty(t, record.RefusedBy)
		require.Nil(t, record.Ach)
		require.Empty(t, env.userRecord(u).DepositAddress)
		deposits := env.wire.requests(http.MethodPost, "deposit-destinations")
		require.Len(t, deposits, 2)
		require.Equal(t, deposits[0].key, deposits[1].key)
		require.NotEqual(t, deposits[0].body, deposits[1].body)
		require.Len(t, env.wire.requests(http.MethodGet, "deposit-destinations"), 3, "the refused create's enable lists again")
		require.Empty(t, env.depositAddresses(u))
		require.Empty(t, env.wire.requests(http.MethodPost, "payment-methods"))
		require.Empty(t, env.plaidCalls.asked())

		// A minute later, under a new key, the address is made, and the
		// account enabled; the other then takes the address.
		env.clock.Advance(time.Minute)
		resp := env.requireEnable(u, second.ID, enableOK)
		env.requireEnabledOn(u, second.ID, link.ItemID)
		user := env.userRecord(u)
		require.True(t, user.DepositAddressActive)
		requireShown(t, user.DepositAddress, resp.PayoutOptions)
		deposits = env.wire.requests(http.MethodPost, "deposit-destinations")
		require.Len(t, deposits, 3)
		require.NotEqual(t, deposits[1].key, deposits[2].key)
		addresses := env.depositAddresses(u)
		require.Len(t, addresses, 1)
		require.Equal(t, addresses[0].ID, user.DepositAddressID)
		env.requireEnable(u, first.ID, enableOK)
		env.requireEnabledOn(u, first.ID, link.ItemID)
		require.Len(t, env.wire.requests(http.MethodPost, "deposit-destinations"), 3)
		env.requireNothingSensitiveLogged()
	})
}

// testServer_EnableAccountAnswerLost checks that a Coinbase account made by an
// enable that did not record it is found by the next, from elsewhere, and not
// made again.
func testServer_EnableAccountAnswerLost(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
	id := link.Accounts[0].ID

	env.wire.lose(http.MethodPost, "accounts", http.StatusServiceUnavailable, "service_unavailable")
	_, err := env.enableBank(u, id)
	requireCode(t, codes.Internal, err)
	env.requireNoLease(u, id)
	require.Empty(t, env.userRecord(u).CoinbaseAccountID)
	require.Len(t, env.coinbaseAccounts(u), 1)

	env.requesterIP.set(netip.MustParseAddr("2001:db8::7"))
	env.requireEnable(u, id, enableOK)
	require.Equal(t, env.coinbaseAccounts(u)[0].ID, env.userRecord(u).CoinbaseAccountID)
	require.Len(t, env.wire.requests(http.MethodPost, "accounts"), 1)
	deposits := env.wire.requests(http.MethodPost, "deposit-destinations")
	require.Len(t, deposits, 1)
	require.Equal(t, "2001:db8::7", field(deposits[0].body, "compliance", "requesterIpAddress"))
	env.requesterIP.reset()

	// Made, and not recorded: found the same way.
	v := env.newReadyUser()
	theirs := env.linkAtPlaid(v, env.newPlaidInstitution(false), checking("2222"))
	env.failures.failNext("SetCoinbaseAccount")
	_, err = env.enableBank(v, theirs.Accounts[0].ID)
	requireCode(t, codes.Internal, err)
	require.Empty(t, env.userRecord(v).CoinbaseAccountID)
	env.requireEnable(v, theirs.Accounts[0].ID, enableOK)
	require.Len(t, env.coinbaseAccounts(v), 1)
	require.Equal(t, env.coinbaseAccounts(v)[0].ID, env.userRecord(v).CoinbaseAccountID)
	require.Len(t, env.wire.requests(http.MethodPost, "accounts"), 2)

	// Each user's is their own.
	require.NotEqual(t, env.userRecord(u).CoinbaseAccountID, env.userRecord(v).CoinbaseAccountID)
	require.NotEqual(t, env.coinbaseAccounts(u)[0].Name, env.coinbaseAccounts(v)[0].Name)
	env.requireNothingSensitiveLogged()
}

// testServer_EnableInactivePaymentMethod checks that a payment method Coinbase
// made but holds inactive is recorded as the account's, the account made due
// for the upkeep.
func testServer_EnableInactivePaymentMethod(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
	id := link.Accounts[0].ID

	env.wire.edit(http.MethodPost, "payment-methods", func(body map[string]any) { body["active"] = false })
	env.requireEnable(u, id, enableOK)
	record := env.requireEnabledOn(u, id, link.ItemID)
	require.NotNil(t, record.DueAt)
	require.Equal(t, uint64(1), record.Nudges)
	require.Equal(t, env.paymentMethods(u)[0].ID, record.PaymentMethodID)
	var warned bool
	for _, entry := range env.logs.All() {
		warned = warned || (entry.Level == zapcore.WarnLevel && strings.Contains(entry.Message, "not active"))
	}
	require.True(t, warned)
}

// testServer_EnableStoreFailures checks what a failure of the store, or of
// the KYC store the user's Coinbase customer is read from, does to an enable.
func testServer_EnableStoreFailures(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	t.Run("reads and lease", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID

		for _, method := range []string{"GetUserAndBankAccounts", "GetLinks", "GetCustomer", "TakeEnableLease"} {
			env.failures.failNext(method)
			_, err := env.enableBank(u, id)
			requireCode(t, codes.Internal, err)
		}
		require.Nil(t, env.record(u, id))
		require.Zero(t, env.wire.count())
		require.Empty(t, env.plaidCalls.asked())

		// The requester's address, needed for a user with no Coinbase
		// account, cannot be resolved.
		env.requesterIP.fail(errors.New("no address"))
		_, err := env.enableBank(u, id)
		requireCode(t, codes.Internal, err)
		require.Nil(t, env.record(u, id))
		env.requesterIP.reset()
	})

	t.Run("finish", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"), checking("3333"))

		// A try that fails is tried again.
		env.failures.failNext("FinishEnable")
		env.requireEnable(u, link.Accounts[0].ID, enableOK)
		env.requireEnabledOn(u, link.Accounts[0].ID, link.ItemID)

		// One that landed, though its answer was lost, is told by the
		// account.
		env.failures.failNext("FinishEnable lost")
		env.requireEnable(u, link.Accounts[1].ID, enableOK)
		env.requireEnabledOn(u, link.Accounts[1].ID, link.ItemID)

		// One that fails for good fails the RPC. The lease runs out by
		// itself, and the payment method made is an orphan.
		id := link.Accounts[2].ID
		for range 3 {
			env.failures.failNext("FinishEnable")
		}
		_, err := env.enableBank(u, id)
		requireCode(t, codes.Internal, err)
		record := env.record(u, id)
		require.Equal(t, coinbase.BankAccountNotEnabled, record.State)
		require.NotNil(t, record.EnablingUntil)
		_, err = env.enableBank(u, id)
		requireCode(t, codes.Aborted, err)
		require.Len(t, env.paymentMethods(u), 3)
	})

	t.Run("finish, read again", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))

		// A try that landed, though its answer was lost, is ErrStale when
		// tried again, and the account, read again, is told by it once a read
		// succeeds.
		env.failures.failNext("FinishEnable lost")
		env.failures.failNext("GetBankAccount")
		env.requireEnable(u, link.Accounts[0].ID, enableOK)
		env.requireEnabledOn(u, link.Accounts[0].ID, link.ItemID)

		// No read succeeds: the RPC fails, although the outcome was recorded,
		// and the lease let go of, in the write that landed; the next enable
		// is answered at once.
		id := link.Accounts[1].ID
		env.failures.failNext("FinishEnable lost")
		for range 2 {
			env.failures.failNext("GetBankAccount")
		}
		_, err := env.enableBank(u, id)
		requireCode(t, codes.Internal, err)
		record := env.requireEnabledOn(u, id, link.ItemID)
		sent := env.wire.count()
		env.requireEnable(u, id, enableOK)
		require.Equal(t, sent, env.wire.count())
		requireAccount(t, record, env.record(u, id))
		require.Len(t, env.paymentMethods(u), 2)
	})

	t.Run("deposit address", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID

		// The address made, and not recorded: the RPC fails, with nothing
		// recorded of the bank account, and its lease let go of.
		env.failures.failNext("SetDepositAddress")
		_, err := env.enableBank(u, id)
		requireCode(t, codes.Internal, err)
		env.requireNoLease(u, id)
		require.Equal(t, coinbase.BankAccountNotEnabled, env.record(u, id).State)
		user := env.userRecord(u)
		require.NotEmpty(t, user.CoinbaseAccountID)
		require.Empty(t, user.DepositAddress)
		made := env.depositAddresses(u)
		require.Len(t, made, 1)
		require.Empty(t, env.wire.requests(http.MethodPost, "payment-methods"))
		require.Empty(t, env.plaidCalls.asked())

		// The next, a minute later, finds it, and makes none.
		env.clock.Advance(time.Minute)
		resp := env.requireEnable(u, id, enableOK)
		env.requireEnabledOn(u, id, link.ItemID)
		user = env.userRecord(u)
		require.Equal(t, made[0].ID, user.DepositAddressID)
		require.Equal(t, made[0].Address, user.DepositAddress)
		requireShown(t, user.DepositAddress, resp.PayoutOptions)
		require.Len(t, env.wire.requests(http.MethodPost, "deposit-destinations"), 1)
	})

	t.Run("nudge", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID

		// A payment method Coinbase holds inactive, and the account not made
		// due: best effort, so the answer stands, the account recorded as
		// Coinbase made it, and the failure logged.
		const failed = "Failed to make a bank account with an inactive payment method due"
		warned := env.countLogged(zapcore.WarnLevel, failed)
		env.wire.edit(http.MethodPost, "payment-methods", func(body map[string]any) { body["active"] = false })
		env.failures.failNext("NudgeBankAccount")
		resp := env.requireEnable(u, id, enableOK)
		requireStatusesOf(t, resp.PayoutOptions, statusEnabled)
		record := env.requireEnabledOn(u, id, link.ItemID)
		require.Nil(t, record.DueAt)
		require.Zero(t, record.Nudges)
		require.Equal(t, env.paymentMethods(u)[0].ID, record.PaymentMethodID)
		require.Equal(t, warned+1, env.countLogged(zapcore.WarnLevel, failed))
		env.requireNothingSensitiveLogged()
	})

	t.Run("release", func(t *testing.T) {
		env := env.in(t)
		u := env.newReadyUser()
		link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"))
		id := link.Accounts[0].ID

		// A lease not let go of leaves the answer as it is.
		env.wire.fail(http.MethodPost, "payment-methods", http.StatusForbidden, "customer_not_authorized")
		for range 3 {
			env.failures.failNext("ReleaseEnableLease")
		}
		env.requireEnable(u, id, enableKycRequired)
		require.NotNil(t, env.record(u, id).EnablingUntil)
		_, err := env.enableBank(u, id)
		requireCode(t, codes.Aborted, err)
	})
}

// testServer_EnableProcessorTokenSource checks the seam that replaces where
// processor tokens come from.
func testServer_EnableProcessorTokenSource(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newReadyUser()
	link := env.linkAtPlaid(u, env.newPlaidInstitution(false), checking("1111"), checking("2222"))

	synthetic := "processor-sandbox-" + uuid.NewString()
	env.tokens.add(synthetic)
	env.payments.RegisterProcessorToken(synthetic, paymentstest.ProcessorToken{})
	var (
		mu    sync.Mutex
		asked []bankplaid.AccountID
		users [][]byte
	)
	client := env.serve(testConfig(), coinbase.WithProcessorTokenSource(func(ctx context.Context, userID *commonpb.UserId, accountID bankplaid.AccountID) (*bankplaid.ProcessorToken, error) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, accountID)
		users = append(users, userID.Value)
		if accountID == link.Accounts[1].ID {
			return nil, bankplaid.ErrAccountRefused
		}
		return &bankplaid.ProcessorToken{Token: synthetic, LinkID: link.ID, ItemID: link.ItemID, PlaidAccountID: link.Accounts[0].PlaidAccountID}, nil
	}))

	resp, err := env.enableBankOn(client, u, link.Accounts[0].ID)
	require.NoError(t, err)
	require.Equal(t, enableOK.String(), resp.Result.String())
	record := env.requireEnabledOn(u, link.Accounts[0].ID, link.ItemID)
	submitted, ok := env.payments.Submission(record.PaymentMethodID)
	require.True(t, ok)
	require.Equal(t, synthetic, submitted.ProcessorToken)

	resp, err = env.enableBankOn(client, u, link.Accounts[1].ID)
	require.NoError(t, err)
	require.Equal(t, enableRefused.String(), resp.Result.String())
	require.Equal(t, coinbase.RefusedByPlaid, env.record(u, link.Accounts[1].ID).RefusedBy)

	require.Equal(t, []bankplaid.AccountID{link.Accounts[0].ID, link.Accounts[1].ID}, asked)
	require.Equal(t, [][]byte{u.id.Value, u.id.Value}, users)
	require.Empty(t, env.plaidCalls.asked())
	env.requireNothingSensitiveLogged()
}

// testServer_GetPayoutStatus checks that a user gets their own payouts, and
// no one else's.
func testServer_GetPayoutStatus(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	other := env.newUser()
	payout := mustCreate(t, env.store, newPayout(u.id, env.clock.Now()))
	theirs := mustCreate(t, env.store, newPayout(other.id, env.clock.Now()))

	require.Equal(t, payout.ID[:], env.mustGetPayout(u, payout.ID).Id.Value)
	require.Equal(t, theirs.ID[:], env.mustGetPayout(other, theirs.ID).Id.Value)
	env.requirePayoutNotFound(other, payout.ID[:])
	env.requirePayoutNotFound(u, theirs.ID[:])
	unknown := coinbase.NewPayoutID(env.clock.Now())
	env.requirePayoutNotFound(u, unknown[:])
	env.requirePayoutNotFound(u, make([]byte, 16))
}

// testServer_PayoutProtos checks how a payout is shown in each status: its
// amounts only once known, and nothing of what is the server's.
func testServer_PayoutProtos(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	mustSetUp(t, env.store, u.id)

	for i, tc := range []struct {
		name         string
		status       coinbase.PayoutStatus
		reason       coinbase.ReturnReason
		bankCents    *uint64 // in place of what reach gives
		wantStatus   offrampcoinbasepb.Payout_Status
		wantReason   offrampcoinbasepb.Payout_ReturnReason
		wantBank     *commonpb.FiatPaymentAmount
		wantReturned *commonpb.FiatPaymentAmount
	}{
		{name: "awaiting deposit", status: coinbase.PayoutAwaitingDeposit, wantStatus: offrampcoinbasepb.Payout_AWAITING_DEPOSIT},
		{name: "paying", status: coinbase.PayoutPaying, wantStatus: offrampcoinbasepb.Payout_PAYING},
		{name: "paying with an estimate", status: coinbase.PayoutPaying, bankCents: ptr(uint64(12_300)), wantStatus: offrampcoinbasepb.Payout_PAYING, wantBank: usd(123)},
		{name: "paid", status: coinbase.PayoutPaid, bankCents: ptr(uint64(12_299)), wantStatus: offrampcoinbasepb.Payout_PAID, wantBank: usd(122.99)},
		{name: "returning unpaid", status: coinbase.PayoutReturning, reason: coinbase.ReturnReasonNotPaid, wantStatus: offrampcoinbasepb.Payout_RETURNING, wantReason: offrampcoinbasepb.Payout_NOT_PAID},
		{name: "returning sent back", status: coinbase.PayoutReturning, reason: coinbase.ReturnReasonSentBack, bankCents: ptr(uint64(12_299)), wantStatus: offrampcoinbasepb.Payout_RETURNING, wantReason: offrampcoinbasepb.Payout_SENT_BACK, wantBank: usd(122.99)},
		{name: "returned unpaid", status: coinbase.PayoutReturned, reason: coinbase.ReturnReasonNotPaid, wantStatus: offrampcoinbasepb.Payout_RETURNED, wantReason: offrampcoinbasepb.Payout_NOT_PAID, wantReturned: usd(99)},
		{name: "returned sent back", status: coinbase.PayoutReturned, reason: coinbase.ReturnReasonSentBack, wantStatus: offrampcoinbasepb.Payout_RETURNED, wantReason: offrampcoinbasepb.Payout_SENT_BACK, wantBank: usd(123.45), wantReturned: usd(99)},
		{name: "canceled", status: coinbase.PayoutCanceled, wantStatus: offrampcoinbasepb.Payout_CANCELED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPayout(u.id, env.clock.Now().Add(time.Duration(i)*time.Millisecond))
			p.AmountCents = 12_345
			stored, created, err := env.store.CreatePayout(env.ctx, p)
			require.NoError(t, err)
			require.True(t, created)
			if tc.status != coinbase.PayoutAwaitingDeposit {
				update := reach(stored, tc.status, tc.reason)
				if tc.bankCents != nil {
					update.BankAmountCents = tc.bankCents
				}
				stored, err = env.store.UpdatePayout(env.ctx, update, env.clock.Now())
				require.NoError(t, err)
			}
			require.Equal(t, tc.status, stored.Status)

			requireProtoEqual(t, &offrampcoinbasepb.Payout{
				Id: &offrampcoinbasepb.PayoutId{Value: p.ID[:]},
				Source: &offrampcoinbasepb.PayoutSource{Kind: &offrampcoinbasepb.PayoutSource_SwapId{
					SwapId: &commonpb.SwapId{Value: p.SwapID[:]},
				}},
				BankAccount: &bankplaidpb.BankAccount{
					Id:          &bankplaidpb.BankAccountId{Value: p.Account.ID[:]},
					Name:        "Plaid Checking",
					Mask:        "0000",
					AccountType: bankplaidpb.AccountType_ACCOUNT_TYPE_CHECKING,
					LinkedAt:    timestamppb.New(p.Account.LinkedAt),
				},
				Institution:    &bankplaidpb.Institution{Id: p.Account.InstitutionID, Name: "Bank"},
				Status:         tc.wantStatus,
				Amount:         usd(123.45),
				BankAmount:     tc.wantBank,
				ReturnReason:   tc.wantReason,
				ReturnedAmount: tc.wantReturned,
				StartedAt:      timestamppb.New(p.StartedAt),
			}, env.mustGetPayout(u, p.ID))
		})
	}
}

// requirePage requires the page to hold the payouts with the IDs, in that
// order, each as GetPayoutStatus shows it.
func (e *serverEnv) requirePage(u testUser, want []coinbase.PayoutID, page *offrampcoinbasepb.ListPayoutsResponse) {
	e.t.Helper()
	require.Len(e.t, page.Payouts, len(want))
	for i, id := range want {
		requireProtoEqual(e.t, e.mustGetPayout(u, id), page.Payouts[i])
	}
}

// testServer_ListPayouts checks that a user pages through their own payouts,
// the latest started first.
func testServer_ListPayouts(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	other := env.newUser()

	empty := env.mustList(u, nil)
	require.Empty(t, empty.Payouts)
	require.False(t, empty.HasMore)

	ids := env.createPayouts(u, 3)
	theirs := env.createPayouts(other, 2)
	ids = append(env.createPayouts(u, 2), ids...)

	// Pages of 2: the last holds what is left.
	page := env.mustList(u, &commonpb.QueryOptions{PageSize: 2})
	env.requirePage(u, ids[:2], page)
	require.True(t, page.HasMore)
	page = env.mustList(u, &commonpb.QueryOptions{PageSize: 2, PagingToken: page.PagingToken})
	env.requirePage(u, ids[2:4], page)
	require.True(t, page.HasMore)
	page = env.mustList(u, &commonpb.QueryOptions{PageSize: 2, PagingToken: page.PagingToken})
	env.requirePage(u, ids[4:], page)
	require.False(t, page.HasMore)

	// A page that ends with the last has no more after it.
	page = env.mustList(u, &commonpb.QueryOptions{PageSize: 5})
	env.requirePage(u, ids, page)
	require.False(t, page.HasMore)
	page = env.mustList(u, &commonpb.QueryOptions{PageSize: 4})
	env.requirePage(u, ids[:4], page)
	require.True(t, page.HasMore)
	page = env.mustList(u, &commonpb.QueryOptions{PageSize: 4, PagingToken: page.PagingToken})
	env.requirePage(u, ids[4:], page)
	require.False(t, page.HasMore)

	// The order asked for is not looked at.
	page = env.mustList(u, &commonpb.QueryOptions{PageSize: 3, Order: commonpb.QueryOptions_ASC})
	env.requirePage(u, ids[:3], page)
	page = env.mustList(u, &commonpb.QueryOptions{PageSize: 3, Order: commonpb.QueryOptions_DESC})
	env.requirePage(u, ids[:3], page)

	env.requirePage(other, theirs, env.mustList(other, nil))

	// A token made for another user names a position among the caller's own:
	// their latest payout was started after the caller's first three.
	page = env.mustList(other, &commonpb.QueryOptions{PageSize: 1})
	require.True(t, page.HasMore)
	page = env.mustList(u, &commonpb.QueryOptions{PagingToken: page.PagingToken})
	env.requirePage(u, ids[2:], page)
}

// testServer_ListPayoutsPageSize checks the cap on a page, and the size of
// one whose size is not given.
func testServer_ListPayoutsPageSize(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	ids := env.createPayouts(u, 101)

	for _, options := range []*commonpb.QueryOptions{nil, {}, {PageSize: 0}, {PageSize: -1}, {PageSize: 100}, {PageSize: 101}, {PageSize: 1024}} {
		page := env.mustList(u, options)
		require.Len(t, page.Payouts, 100, "%v", options)
		require.True(t, page.HasMore)
		require.Equal(t, ids[0][:], page.Payouts[0].Id.Value)
		require.Equal(t, ids[99][:], page.Payouts[99].Id.Value)

		next := env.mustList(u, &commonpb.QueryOptions{PageSize: options.GetPageSize(), PagingToken: page.PagingToken})
		env.requirePage(u, ids[100:], next)
		require.False(t, next.HasMore)
	}

	page := env.mustList(u, &commonpb.QueryOptions{PageSize: 1})
	env.requirePage(u, ids[:1], page)
	require.True(t, page.HasMore)
}

// testServer_ListPayoutsBadToken checks that a paging token the server did
// not make is refused.
func testServer_ListPayoutsBadToken(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	ids := env.createPayouts(u, 2)
	page := env.mustList(u, &commonpb.QueryOptions{PageSize: 1})
	token := page.PagingToken.Value

	for name, value := range map[string][]byte{
		"the version alone": token[:1],
		"the id alone":      token[1:],
		"cut short":         token[:len(token)-1],
		"too long":          append(slices.Clone(token), 0),
		"another version":   append([]byte{token[0] + 1}, token[1:]...),
		"no version at all": append([]byte{0}, token[1:]...),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := env.list(u, &commonpb.QueryOptions{PagingToken: &commonpb.PagingToken{Value: value}})
			requireCode(t, codes.InvalidArgument, err)
		})
	}

	// The token itself still works.
	env.requirePage(u, ids[1:], env.mustList(u, &commonpb.QueryOptions{PagingToken: page.PagingToken}))
}
