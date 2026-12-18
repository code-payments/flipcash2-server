package tests

import (
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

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
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/offramp/coinbase"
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
		{"OptionsLimits", testServer_OptionsLimits},

		{"AuthorizeAch", testServer_AuthorizeAch},
		{"AuthorizeAchOutdated", testServer_AuthorizeAchOutdated},
		{"AuthorizeAchUserAgent", testServer_AuthorizeAchUserAgent},
		{"AuthorizeAchRequesterIP", testServer_AuthorizeAchRequesterIP},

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
// payout.
func (e *serverEnv) rpcs(u testUser, payoutID coinbase.PayoutID) map[string]func() error {
	return map[string]func() error{
		"GetPayoutOptions": func() error { _, err := e.getOptions(u); return err },
		"AuthorizeAch":     func() error { _, err := e.authorize(u, testAchVersion); return err },
		"GetPayoutStatus":  func() error { _, err := e.getPayout(u, payoutID[:]); return err },
		"ListPayouts":      func() error { _, err := e.list(u, nil); return err },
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
	_, err = env.client.GetPayoutStatus(env.ctx, &offrampcoinbasepb.GetPayoutStatusRequest{Id: &offrampcoinbasepb.PayoutId{Value: payout.ID[:]}, Auth: auth()})
	requireCode(t, codes.Unauthenticated, err)
	_, err = env.client.ListPayouts(env.ctx, &offrampcoinbasepb.ListPayoutsRequest{Auth: auth()})
	requireCode(t, codes.Unauthenticated, err)

	env.requireAgreement(u, nil)
	require.Zero(t, env.requesterIP.count())
}

// testServer_NotBuilt checks that the RPCs not built yet say so.
func testServer_NotBuilt(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	accountID := bankplaid.NewAccountID()
	swapID := newSwapID()

	enable := &offrampcoinbasepb.EnableBankAccountRequest{BankAccountId: &bankplaidpb.BankAccountId{Value: accountID[:]}}
	require.NoError(t, u.keyPair.Auth(enable, &enable.Auth))
	_, err := env.client.EnableBankAccount(env.ctx, enable)
	requireCode(t, codes.Unimplemented, err)

	start := &offrampcoinbasepb.StartPayoutRequest{
		Source:        &offrampcoinbasepb.PayoutSource{Kind: &offrampcoinbasepb.PayoutSource_SwapId{SwapId: &commonpb.SwapId{Value: swapID[:]}}},
		BankAccountId: &bankplaidpb.BankAccountId{Value: accountID[:]},
	}
	require.NoError(t, u.keyPair.Auth(start, &start.Auth))
	_, err = env.client.StartPayout(env.ctx, start)
	requireCode(t, codes.Unimplemented, err)
}

// testServer_StaffGate checks that the gate is on GetPayoutOptions and
// AuthorizeAch and on nothing else.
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
	env.requireAgreement(u, nil)
	require.Zero(t, env.requesterIP.count())
	requireFollows()

	// A flag that cannot be read is not an answer.
	env.accounts.setFailStaff(true)
	_, err = env.getOptions(u)
	requireCode(t, codes.Internal, err)
	_, err = env.authorize(u, testAchVersion)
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
	for i := range 9 {
		shared = append(shared, sharedAccount(strings.Repeat(string(rune('0'+i)), 4)))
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
	// 8: enabled on the link's connection, and no longer, keeping its
	// payment method.
	notEnabled := env.setState(env.enableOn(u, link, a[8].ID, link.ItemID), coinbase.BankAccountNotEnabled)
	require.Equal(t, link.ItemID, notEnabled.ItemID)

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
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
	)
}

// testServer_OptionsBankLinkedAgain checks that accounts enabled on the
// connection a link ran on must be enabled again once the bank is linked
// again, which carries the link over to a new connection.
func testServer_OptionsBankLinkedAgain(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := newInstitutionID()
	link := env.linkBank(u, bank, sharedAccount("1111"), sharedAccount("2222"), sharedAccount("3333"))
	a := link.Accounts
	env.enableOn(u, link, a[0].ID, link.ItemID)
	env.setState(env.enableOn(u, link, a[1].ID, link.ItemID), coinbase.BankAccountNeedsRepair)
	env.refuse(u, link, a[2].ID)
	env.requireStatuses(u, link,
		offrampcoinbasepb.PayoutAccount_ENABLED,
		offrampcoinbasepb.PayoutAccount_NEEDS_REPAIR,
		offrampcoinbasepb.PayoutAccount_REFUSED,
	)

	again := env.linkBank(u, bank, sharedAgain(a[0]), sharedAgain(a[1]), sharedAgain(a[2]))
	require.Equal(t, link.ID, again.ID)
	require.NotEqual(t, link.ItemID, again.ItemID)
	for i := range a {
		require.Equal(t, a[i].ID, again.Accounts[i].ID, "the account keeps its id")
	}
	env.requireStatuses(u, again,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_REFUSED,
	)

	// Enabled again, on the new connection.
	env.enableOn(u, again, a[0].ID, again.ItemID)
	env.requireStatuses(u, again,
		offrampcoinbasepb.PayoutAccount_ENABLED,
		offrampcoinbasepb.PayoutAccount_NOT_ENABLED,
		offrampcoinbasepb.PayoutAccount_REFUSED,
	)
}

// testServer_OptionsDepositAddress checks that the deposit address is the
// user's own, and unset until it is made.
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
