//go:build plaidsandbox

package tests

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/account"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/plaid"
)

// RunSandboxTests runs the Bank server against Plaid's real Sandbox, which cfg
// is to name, driving it only through its seven RPCs, as an app does,
// CreateProcessorToken, as a payout service does, and its webhook endpoint, as
// Plaid does, and looking at Plaid's side with a client of its own. Only Plaid
// is real: Coinbase is the fake the rest of the suite uses.
//
// Processor tokens are made for sandboxProcessor, which has to be enabled for
// the keys' team under Integrations in Plaid's Dashboard.
//
// Plaid has to reach the tests to send them a webhook. Those that need one are
// skipped unless webhooks says how it can.
//
// An Item stands for a user who has been through Link: the Sandbox makes one
// without it. Every Item is removed when its test ends, pass or fail, whether
// or not the server ever exchanged its public token, and Plaid is asked whether
// it is gone. The last thing logged is how many there were. The tests run at
// once, each with users and a server of its own; teardown is called when all
// are done.
//
// It does not cover what the Sandbox cannot be brought to do without opening
// Link, all of which RunServerTests or RunLinksTests covers against the fake:
//
//   - an update changing what the user shares, or repairing the link. Only Link
//     does that, so here StartBankUpdate opens one and CompleteBankUpdate reads
//     what is unchanged. The public token Link returns from an update cannot be
//     had either;
//   - UPDATE_UNAVAILABLE: Plaid opens an update for every Item there is;
//   - a bank that is down, and what makes FIX_AT_BANK or REMOVE: needing to
//     sign in again is the one error an Item can be put in;
//   - CHOOSE_ACCOUNT, and NO_ACCOUNTS from Plaid: no Item loses its accounts;
//   - more than 16 accounts, since a test user has at most 14, and 10 when they
//     are the test's own;
//   - a bank that breaks its first link when it is linked again, as some do;
//   - accounts verified by anything but signing in, and an Item with no bank,
//     no auth method or no time it was made;
//   - Plaid disconnecting an Item, or announcing it by itself: the webhook is
//     fired, and changes nothing about the Item. Nor do the other ones fired,
//     so a link that was broken is had by writing that to the store;
//   - Plaid sending a webhook again later than the first time it does;
//   - a public token expiring, which takes 30 minutes;
//   - an account changing its ID on the same Item, or one with no name: Plaid
//     names the accounts of a test user that the test does not;
//   - a processor token refused for an account Flipcash links: the accounts
//     Plaid makes none for are ones Flipcash does not link.
func RunSandboxTests(t *testing.T, accounts account.Store, store bankplaid.Store, tokens bankplaid.TokenCipher, cfg plaid.Config, webhooks SandboxWebhookConfig, teardown func()) {
	s := newSandboxSuite(t, serverDeps{accounts: accounts, store: store, tokens: tokens}, cfg, webhooks)
	t.Cleanup(teardown)
	t.Cleanup(func() { s.items.report(t) })

	for _, tc := range []struct {
		name string
		run  func(t *testing.T, s *sandboxSuite)
	}{
		{"LinkTokens", testSandbox_LinkTokens},
		{"Gates", testSandbox_Gates},

		{"Banks", testSandbox_Banks},
		{"CustomAccounts", testSandbox_CustomAccounts},
		{"NoEligibleAccounts", testSandbox_NoEligibleAccounts},
		{"NoEligibleAccountsAtLinkedBank", testSandbox_NoEligibleAccountsAtLinkedBank},

		{"NotAPublicToken", testSandbox_NotAPublicToken},
		{"ItemRemovedBeforeExchange", testSandbox_ItemRemovedBeforeExchange},
		{"PublicTokenAgain", testSandbox_PublicTokenAgain},
		{"PublicTokenAgainAtOnce", testSandbox_PublicTokenAgainAtOnce},

		{"Replay", testSandbox_Replay},
		{"SameKeyAtOnce", testSandbox_SameKeyAtOnce},
		{"Resume", testSandbox_Resume},
		{"ResumeItemChanged", testSandbox_ResumeItemChanged},
		{"ClientGone", testSandbox_ClientGone},

		{"CarryOver", testSandbox_CarryOver},
		{"CarryOverRepairs", testSandbox_CarryOverRepairs},
		{"LateAttempt", testSandbox_LateAttempt},
		{"OneBankAtOnce", testSandbox_OneBankAtOnce},
		{"LimitOnBanks", testSandbox_LimitOnBanks},
		{"LimitOnHowOften", testSandbox_LimitOnHowOften},

		{"ListFreshness", testSandbox_ListFreshness},
		{"GetLink", testSandbox_GetLink},
		{"ReadLink", testSandbox_ReadLink},
		{"LoginRequired", testSandbox_LoginRequired},
		{"GoneAtPlaid", testSandbox_GoneAtPlaid},
		{"Consent", testSandbox_Consent},
		{"ReadLimit", testSandbox_ReadLimit},

		{"ProcessorToken", testSandbox_ProcessorToken},
		{"LinkChanged", testSandbox_LinkChanged},

		{"Remove", testSandbox_Remove},
		{"RemoveReadLimited", testSandbox_RemoveReadLimited},
		{"RemoveAtOnce", testSandbox_RemoveAtOnce},
		{"RemoveWhileListed", testSandbox_RemoveWhileListed},

		{"Worker", testSandbox_Worker},

		{"WebhookCodes", testSandbox_WebhookCodes},
		{"WebhookLoginRequired", testSandbox_WebhookLoginRequired},
		{"WebhookLoginRepaired", testSandbox_WebhookLoginRepaired},
		{"WebhookDisconnect", testSandbox_WebhookDisconnect},
		{"WebhookConsentUpdated", testSandbox_WebhookConsentUpdated},
		{"WebhookReplayed", testSandbox_WebhookReplayed},
		{"WebhookNotOurs", testSandbox_WebhookNotOurs},
		{"WebhookSentAgain", testSandbox_WebhookSentAgain},

		{"WrongSecret", testSandbox_WrongSecret},
		{"TokensNotLogged", testSandbox_TokensNotLogged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t, s)
		})
	}
}

// sandboxProcessor is the processor the Sandbox tests have tokens made for.
// It is Dwolla, standing in for Coinbase, which the Sandbox refused for the
// keys' team as INVALID_PRODUCT, not enabled (2026-12-17). Nothing here depends
// on which processor it is.
const sandboxProcessor = "dwolla"

// processorToken is serverEnv's, for sandboxProcessor.
func (e *sandboxEnv) processorToken(u testUser, id *bankplaidpb.BankAccountId) (*bankplaid.ProcessorToken, error) {
	return e.links.CreateProcessorToken(e.ctx, u.id, bankplaid.AccountID(id.Value), sandboxProcessor)
}

// The Sandbox's banks the tests use.
const (
	// sandboxBank is Plaid's plain test bank. Its accounts have no persistent
	// account ID.
	sandboxBank = "ins_109508"
	// sandboxTANBank is the Sandbox's Chase, whose accounts have one.
	sandboxTANBank = "ins_56"
	// sandboxLimitedPurposeBank is the one
	// plaid.SandboxLimitedPurposeChecking is at.
	sandboxLimitedPurposeBank = "ins_138395"
	// sandboxCanadianBank is in Canada, and has US dollar accounts all the
	// same.
	sandboxCanadianBank = "ins_43"
)

var (
	// sandboxBanks are the banks in the US that take Auth there.
	sandboxBanks = []string{
		sandboxBank, "ins_109509", "ins_109510", "ins_109511", sandboxTANBank,
		"ins_127287", "ins_129644", "ins_132241", sandboxLimitedPurposeBank,
	}
	// sandboxConsentBanks end the user's consent, 30 days on.
	sandboxConsentBanks = []string{"ins_129644", "ins_132241"}
	// sandboxBritishBanks are two banks in the UK.
	sandboxBritishBanks = []string{"ins_117650", "ins_117181"}
)

func sandboxChecking(name, mask string) plaid.SandboxAccount {
	return plaid.SandboxAccount{Type: plaid.AccountTypeDepository, Subtype: plaid.AccountSubtypeChecking, Currency: "USD", Name: name, Mask: mask}
}

func customUser(t *testing.T, accounts ...plaid.SandboxAccount) plaid.SandboxUser {
	t.Helper()
	user, err := plaid.CustomSandboxUser(accounts...)
	require.NoError(t, err)
	return user
}

func creditOnlyUser(t *testing.T) plaid.SandboxUser {
	t.Helper()
	return customUser(t, plaid.SandboxAccount{Type: plaid.AccountTypeCredit, Subtype: "credit card", Currency: "USD", Name: "Card", Mask: "4444"})
}

// testSandbox_LinkTokens checks that what StartBankLink and StartBankUpdate
// return is a token Plaid issued for that.
func testSandbox_LinkTokens(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	platforms := []commonpb.Platform{commonpb.Platform_APPLE, commonpb.Platform_GOOGLE}
	for _, platform := range platforms {
		resp, err := e.startLinkOn(u, platform)
		require.NoError(t, err)
		require.Equal(t, bankplaidpb.StartBankLinkResponse_OK, resp.Result)
		details := e.requireIssued(resp.LinkToken, platform, 4*time.Hour)
		require.Equal(t, []string{"auth"}, details.Metadata.InitialProducts)
	}

	bank := e.link(u, sandboxBank)
	requireUpdateOpens := func() {
		t.Helper()
		for _, platform := range platforms {
			resp, err := e.startUpdateOn(u, bank.link.Id, platform)
			require.NoError(t, err)
			require.Equal(t, bankplaidpb.StartBankUpdateResponse_OK, resp.Result)
			e.requireIssued(resp.LinkToken, platform, 30*time.Minute)
		}
	}
	requireUpdateOpens()
	e.resetLogin(bank.item)
	requireUpdateOpens()
	requireProtoEqual(t, bank.link, e.mustListOne(u))
}

// testSandbox_Gates checks that nothing is done with the public token of a user
// who may not link a bank: it can be used once they may.
func testSandbox_Gates(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	item := e.create(sandboxBank)

	u := e.newUnverifiedUser()
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_KYC_REQUIRED)
	e.mustComplete(u, newKey(), item.publicToken, completeKycRequired)
	e.startKyc(u)
	e.block(u)
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_DENIED)
	e.mustComplete(u, newKey(), item.publicToken, completeDenied)
	require.Zero(t, e.count("CreateLinkToken"))
	require.Zero(t, e.count("ExchangePublicToken"))
	e.requireAtPlaid(item)

	e.requireAsAtPlaid(item, e.linkItem(e.newUser(), item).link)
}

func testSandbox_Banks(t *testing.T, s *sandboxSuite) {
	for _, institutionID := range sandboxBanks {
		t.Run(institutionID, func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			u := e.newUser()
			e.requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
			bank := e.link(u, institutionID)
			t.Logf("linked %q, with a consent that ends: %t", bank.link.Institution.Name, bank.link.RelinkBy != nil)

			// Plaid's test user has fourteen accounts, two of which Flipcash
			// links.
			require.Greater(t, len(e.accountsAtPlaid(bank.item).Accounts), 2)
			require.Len(t, bank.link.Accounts, 2)
			checking, savings := bank.link.Accounts[0], bank.link.Accounts[1]
			require.Equal(t, "0000", checking.Mask)
			require.Equal(t, bankplaidpb.AccountType_ACCOUNT_TYPE_CHECKING, checking.AccountType)
			require.Equal(t, "1111", savings.Mask)
			require.Equal(t, bankplaidpb.AccountType_ACCOUNT_TYPE_SAVINGS, savings.AccountType)
			e.requireAsAtPlaid(bank.item, bank.link)
			requireAction(t, bankplaidpb.BankLink_NONE, bank.link)
			requireTime(t, e.clock.Now(), bank.link.LinkedAt.AsTime())

			requireProtoEqual(t, bank.link, e.mustListOne(u))
			e.requireAtPlaid(bank.item)
		})
	}
}

func testSandbox_CustomAccounts(t *testing.T, s *sandboxSuite) {
	var ten []plaid.SandboxAccount
	for i := range 10 {
		ten = append(ten, sandboxChecking(fmt.Sprintf("Account %d", i), fmt.Sprintf("%04d", 1000+i)))
	}
	with := func(a plaid.SandboxAccount, currency, subtype string) plaid.SandboxAccount {
		a.Currency, a.Subtype = currency, subtype
		return a
	}
	officialOnly := sandboxChecking("", "7777")
	officialOnly.OfficialName = "Official Everyday Checking"
	both := sandboxChecking("Everyday", "8888")
	both.OfficialName = "Official Everyday Checking"

	for name, tc := range map[string]struct {
		accounts []plaid.SandboxAccount
		linked   int
	}{
		"one": {[]plaid.SandboxAccount{sandboxChecking("Only", "1234")}, 1},
		"ten": {ten, 10},
		"mixed": {[]plaid.SandboxAccount{
			sandboxChecking("Dollars", "0001"),
			with(sandboxChecking("Euros", "0002"), "EUR", plaid.AccountSubtypeChecking),
			with(sandboxChecking("Dollars saved", "0003"), "USD", plaid.AccountSubtypeSavings),
			with(sandboxChecking("Pounds saved", "0004"), "GBP", plaid.AccountSubtypeSavings),
			with(sandboxChecking("Canadian dollars", "0005"), "CAD", plaid.AccountSubtypeChecking),
			with(sandboxChecking("Money market", "0006"), "USD", "money market"),
		}, 2},
		"long names": {[]plaid.SandboxAccount{
			sandboxChecking(strings.Repeat("a", 300), "0001"),
			sandboxChecking(strings.Repeat("é", 300), "0002"),
			sandboxChecking(strings.Repeat("銀行", 150), "0003"),
			sandboxChecking(strings.Repeat("🏦", 300), "0004"),
			sandboxChecking(strings.Repeat("é", 256), "0005"),
		}, 5},
		"official names": {[]plaid.SandboxAccount{officialOnly, both}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			u := e.newUser()
			bank := e.link(u, sandboxBank, customUser(t, tc.accounts...))
			for _, a := range e.accountsAtPlaid(bank.item).Accounts {
				t.Logf("plaid gives a %s with a name of %d characters, %d official, mask %q, in %s",
					a.Subtype, len([]rune(a.Name)), len([]rune(a.OfficialName)), a.Mask, a.Balances.ISOCurrencyCode)
			}
			require.Len(t, bank.link.Accounts, tc.linked)
			e.requireAsAtPlaid(bank.item, bank.link)
			requireProtoEqual(t, bank.link, e.mustListOne(u))
		})
	}
}

// testSandbox_NoEligibleAccounts has one user fail to link one bank after
// another: each connection is given up, the bank they have stays as it was, and
// every try counts toward how often they may link.
func testSandbox_NoEligibleAccounts(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	tries := 1

	dollars := customUser(t, sandboxChecking("Dollars", "1234"))
	euros := sandboxChecking("Euros", "1234")
	euros.Currency = "EUR"
	for _, tc := range []struct {
		name          string
		institutionID string
		user          plaid.SandboxUser
	}{
		{"credit only", sandboxTANBank, creditOnlyUser(t)},
		{"euros only", sandboxTANBank, customUser(t, euros)},
		{"limited purpose", sandboxLimitedPurposeBank, plaid.SandboxLimitedPurposeChecking},
		{"canadian", sandboxCanadianBank, dollars},
		{"british", sandboxBritishBanks[0], plaid.SandboxUser{}},
		{"british too", sandboxBritishBanks[1], plaid.SandboxUser{}},
	} {
		item := e.create(tc.institutionID, tc.user)
		for _, a := range e.accountsAtPlaid(item).Accounts {
			t.Logf("%s: plaid gives a %s %q in %s", tc.name, a.Type, a.Subtype, a.Balances.ISOCurrencyCode)
		}
		e.mustComplete(u, newKey(), item.publicToken, completeNoEligibleAccounts)
		tries++
		e.requireGone(item)
		requireProtoEqual(t, bank.link, e.mustListOne(u))
	}
	e.requireAtPlaid(bank.item)
	e.requireAsAtPlaid(bank.item, e.requireUpdated(u, bank.link.Id))

	for ; tries < bankplaid.MaxRecentLinks; tries++ {
		e.requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
		item := e.create(sandboxTANBank, creditOnlyUser(t))
		e.mustComplete(u, newKey(), item.publicToken, completeNoEligibleAccounts)
	}
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_RATE_LIMITED)
}

// testSandbox_NoEligibleAccountsAtLinkedBank checks that a bank linked again to
// no effect keeps its link, which is read again.
func testSandbox_NoEligibleAccountsAtLinkedBank(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	other := e.link(u, sandboxTANBank)

	// Broken, as linking it again breaks it at some banks.
	e.resetLogin(bank.item)
	item := e.create(sandboxBank, creditOnlyUser(t))
	read := e.count("GetAccounts")
	e.mustComplete(u, newKey(), item.publicToken, completeNoEligibleAccounts)
	require.Equal(t, read+2, e.count("GetAccounts"), "the new connection, and the link at that bank")
	e.requireGone(item)
	e.requireAtPlaid(bank.item, other.item)

	for _, link := range e.mustList(u) {
		if slices.Equal(link.Id.Value, bank.link.Id.Value) {
			requireAction(t, bankplaidpb.BankLink_RECONNECT, link)
			require.Len(t, link.Accounts, 2)
		} else {
			requireProtoEqual(t, other.link, link)
		}
	}
}

// testSandbox_NotAPublicToken sends what no bank was linked with. Plaid answers
// all of it alike.
func testSandbox_NotAPublicToken(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)

	unknown := "00000000-0000-4000-8000-000000000000"
	for name, token := range map[string]string{
		"a word":                  "garbage",
		"a space":                 " ",
		"a character":             "é",
		"a control character":     "public\x00token",
		"null":                    "null",
		"json":                    `{"public_token":"x"}`,
		"a uuid":                  unknown,
		"as long as can be":       strings.Repeat("x", 128),
		"an unknown one":          "public-sandbox-" + unknown,
		"production's":            "public-production-" + unknown,
		"one cut short":           bank.item.publicToken[:len(bank.item.publicToken)-1],
		"one in capitals":         strings.ToUpper(bank.item.publicToken),
		"one with a space":        bank.item.publicToken + " ",
		"an access token":         e.mustAccessToken(bank.item),
		"an unknown access token": "access-sandbox-" + unknown,
		"a link token":            e.requireStarts(u, bankplaidpb.StartBankLinkResponse_OK),
		"a processor token":       "processor-sandbox-" + unknown,
	} {
		resp, err := e.complete(u, newKey(), token)
		require.NoError(t, err, name)
		require.Equal(t, completeInvalidPublicToken.String(), resp.Result.String(), name)
		require.Nil(t, resp.BankLink, name)
	}

	require.Zero(t, e.count("RemoveItem"))
	e.requireAtPlaid(bank.item)
	requireProtoEqual(t, bank.link, e.mustListOne(u))
}

func testSandbox_ItemRemovedBeforeExchange(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	item := e.create(sandboxBank)
	e.removeAtPlaid(item)
	key := newKey()
	for range 2 {
		e.mustComplete(u, key, item.publicToken, completeInvalidPublicToken)
	}
	require.Equal(t, 1, e.count("ExchangePublicToken"))
	require.Empty(t, e.mustList(u))
}

// testSandbox_PublicTokenAgain sends a public token a bank was linked with,
// which Plaid exchanges again for the live connection.
func testSandbox_PublicTokenAgain(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u, other := e.newUser(), e.newUser()
	bank := e.link(u, sandboxBank)
	for _, sender := range []testUser{u, other, u} {
		e.mustComplete(sender, newKey(), bank.item.publicToken, completeInvalidPublicToken)
	}
	require.Equal(t, 4, e.count("ExchangePublicToken"))
	require.Zero(t, e.count("RemoveItem"))

	e.requireAtPlaid(bank.item)
	requireProtoEqual(t, bank.link, e.mustListOne(u))
	e.requireAsAtPlaid(bank.item, e.requireUpdated(u, bank.link.Id))
	require.Empty(t, e.mustList(other))

	// Once removed, the token is of no more use than any other.
	e.mustRemove(u, bank.link.Id)
	e.mustComplete(u, newKey(), bank.item.publicToken, completeInvalidPublicToken)
	require.Empty(t, e.mustList(u))
}

// testSandbox_PublicTokenAgainAtOnce has a public token exchanged twice at
// once, for one user and for two.
func testSandbox_PublicTokenAgainAtOnce(t *testing.T, s *sandboxSuite) {
	for _, sameUser := range []bool{true, false} {
		t.Run(fmt.Sprintf("same user=%t", sameUser), func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			users := []testUser{e.newUser(), e.newUser()}
			if sameUser {
				users[1] = users[0]
			}
			item := e.create(sandboxBank)

			e.meetBefore("ExchangePublicToken", 2)
			got := e.completeTogether(
				func() (*bankplaidpb.CompleteBankLinkResponse, error) {
					return e.complete(users[0], newKey(), item.publicToken)
				},
				func() (*bankplaidpb.CompleteBankLinkResponse, error) {
					return e.complete(users[1], newKey(), item.publicToken)
				},
			)
			e.requireHooksUsed()
			require.NoError(t, got[0].err)
			require.NoError(t, got[1].err)
			if got[0].resp.Result != completeOK {
				got[0], got[1] = got[1], got[0]
				users[0], users[1] = users[1], users[0]
			}
			link := requireCompleted(t, got[0].resp, nil, completeOK)
			requireCompleted(t, got[1].resp, nil, completeInvalidPublicToken)

			require.Zero(t, e.count("RemoveItem"))
			e.requireAsAtPlaid(item, link)
			requireProtoEqual(t, link, e.mustListOne(users[0]))
			if !sameUser {
				require.Empty(t, e.mustList(users[1]))
			}
		})
	}
}

func testSandbox_Replay(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	exchanged, read := e.count("ExchangePublicToken"), e.count("GetAccounts")
	for _, token := range []string{bank.item.publicToken, "something else"} {
		requireProtoEqual(t, bank.link, e.mustComplete(u, bank.key, token, completeOK))
	}
	require.Equal(t, exchanged, e.count("ExchangePublicToken"))
	require.Equal(t, read, e.count("GetAccounts"))

	// As it is now.
	e.resetLogin(bank.item)
	broken := e.requireUpdated(u, bank.link.Id)
	requireAction(t, bankplaidpb.BankLink_RECONNECT, broken)
	requireProtoEqual(t, broken, e.mustComplete(u, bank.key, bank.item.publicToken, completeOK))

	e.mustRemove(u, bank.link.Id)
	e.mustComplete(u, bank.key, bank.item.publicToken, completeInvalidPublicToken)
	require.Equal(t, exchanged, e.count("ExchangePublicToken"))
	e.requireGone(bank.item)
}

// testSandbox_SameKeyAtOnce has two requests with one key make each call to
// Plaid at once.
func testSandbox_SameKeyAtOnce(t *testing.T, s *sandboxSuite) {
	for _, method := range []string{"ExchangePublicToken", "GetAccounts", "GetInstitution"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			u := e.newUser()
			item := e.create(sandboxBank)
			key := newKey()
			request := func() (*bankplaidpb.CompleteBankLinkResponse, error) { return e.complete(u, key, item.publicToken) }

			e.meetBefore(method, 2)
			got := e.completeTogether(request, request)
			e.requireHooksUsed()
			links := []*bankplaidpb.BankLink{
				requireCompleted(t, got[0].resp, got[0].err, completeOK),
				requireCompleted(t, got[1].resp, got[1].err, completeOK),
			}
			requireProtoEqual(t, links[0], links[1])
			requireProtoEqual(t, links[0], e.mustListOne(u))
			require.Zero(t, e.count("RemoveItem"))
			e.requireAsAtPlaid(item, links[0])
		})
	}

	// Both refused, giving up the one connection between them.
	t.Run("refused", func(t *testing.T) {
		t.Parallel()
		e := s.newEnv(t)
		u := e.newUser()
		item := e.create(sandboxBank, creditOnlyUser(t))
		key := newKey()
		request := func() (*bankplaidpb.CompleteBankLinkResponse, error) { return e.complete(u, key, item.publicToken) }
		e.meetBefore("GetAccounts", 2)
		for _, got := range e.completeTogether(request, request) {
			requireCompleted(t, got.resp, got.err, completeNoEligibleAccounts)
		}
		e.requireHooksUsed()
		e.requireGone(item)
		require.Empty(t, e.mustList(u))
	})
}

// testSandbox_Resume fails a first try at each call to Plaid, after Plaid has
// answered it, and retries it: with the public token, or, as is enough from the
// moment the connection is claimed, with anything else.
func testSandbox_Resume(t *testing.T, s *sandboxSuite) {
	for _, tc := range []struct {
		method  string
		claimed bool
	}{
		{"ExchangePublicToken", false},
		{"Encrypt", false},
		{"ClaimConnection", true},
		{"GetAccounts", true},
		{"GetInstitution", true},
		{"GetItem", true},
		{"CompleteLink", true},
	} {
		for _, junk := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, junk=%t", tc.method, junk), func(t *testing.T) {
				t.Parallel()
				e := s.newEnv(t)
				u := e.newUser()
				item := e.create(sandboxBank)
				key := newKey()

				e.loseNext(tc.method)
				_, err := e.complete(u, key, item.publicToken)
				requireInternal(t, err)
				e.requireHooksUsed()
				require.Zero(t, e.count("RemoveItem"))
				e.requireAtPlaid(item)

				token := item.publicToken
				if junk {
					token = "public-sandbox-junk"
				}
				if junk && !tc.claimed {
					// Nothing was kept of the connection, so it is not the
					// server's to disconnect.
					for _, token := range []string{token, item.publicToken} {
						e.mustComplete(u, key, token, completeInvalidPublicToken)
					}
					require.Empty(t, e.mustList(u))
					e.requireAtPlaid(item)
					return
				}
				link := e.mustComplete(u, key, token, completeOK)
				e.requireAsAtPlaid(item, link)
				requireProtoEqual(t, link, e.mustListOne(u))
			})
		}
	}
}

// testSandbox_ResumeItemChanged checks an attempt whose connection stopped
// working, or is gone, by the time it is resumed. There is no link to repair
// yet, so the user starts over.
func testSandbox_ResumeItemChanged(t *testing.T, s *sandboxSuite) {
	for name, change := range map[string]func(e *sandboxEnv, item *sandboxItem){
		"broken": (*sandboxEnv).resetLogin,
		"gone":   (*sandboxEnv).removeAtPlaid,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			u := e.newUser()
			item := e.create(sandboxBank)
			key := newKey()
			e.failNext("GetAccounts")
			_, err := e.complete(u, key, item.publicToken)
			requireInternal(t, err)

			change(e, item)
			for range 2 {
				e.mustComplete(u, key, item.publicToken, completeInvalidPublicToken)
			}
			e.requireGone(item)
			require.Empty(t, e.mustList(u))

			// And does, with another sign-in.
			again := e.link(u, sandboxBank)
			e.requireAsAtPlaid(again.item, again.link)
		})
	}

	// The same, with no first try: it was broken in between Link and the call.
	t.Run("broken before the first try", func(t *testing.T) {
		t.Parallel()
		e := s.newEnv(t)
		u := e.newUser()
		item := e.create(sandboxBank)
		e.resetLogin(item)
		e.mustComplete(u, newKey(), item.publicToken, completeInvalidPublicToken)
		e.requireGone(item)
	})
}

// testSandbox_ClientGone has the client go away as Plaid is about to be asked,
// and checks that the server goes on alone.
func testSandbox_ClientGone(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	item := e.create(sandboxBank)
	key := newKey()
	ctx, leave := e.goneAway()
	e.beforeNext("ExchangePublicToken", leave)
	_, err := e.completeIn(ctx, u, key, item.publicToken)
	require.Equal(t, codes.Canceled, status.Code(err))
	require.NoError(t, e.requireServerDone())
	e.requireHooksUsed()
	link := e.mustListOne(u)
	e.requireAsAtPlaid(item, link)
	requireProtoEqual(t, link, e.mustComplete(u, key, item.publicToken, completeOK))

	ctx, leave = e.goneAway()
	e.beforeNext("RemoveItem", leave)
	_, err = e.removeIn(ctx, u, link.Id)
	require.Equal(t, codes.Canceled, status.Code(err))
	require.NoError(t, e.requireServerDone())
	e.requireGone(item)
	require.Empty(t, e.mustList(u))
}

// testSandbox_CarryOver links a bank twice: the link stays, and runs on the
// second connection. Its accounts stay too where the bank lets Plaid tell they
// are the same.
func testSandbox_CarryOver(t *testing.T, s *sandboxSuite) {
	for institutionID, persistent := range map[string]bool{
		sandboxBank:    false,
		sandboxTANBank: true,
		"ins_127287":   true,
	} {
		t.Run(institutionID, func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			u := e.newUser()
			first := e.link(u, institutionID)
			e.clock.Advance(time.Hour)
			second := e.link(u, institutionID)

			require.Equal(t, first.link.Id.Value, second.link.Id.Value)
			requireTime(t, first.link.LinkedAt.AsTime(), second.link.LinkedAt.AsTime())
			require.Len(t, second.link.Accounts, 2)
			for i, is := range second.link.Accounts {
				was := first.link.Accounts[i]
				require.Equal(t, was.Mask, is.Mask)
				require.Equal(t, persistent, slices.Equal(was.Id.Value, is.Id.Value))
				if persistent {
					requireTime(t, was.LinkedAt.AsTime(), is.LinkedAt.AsTime())
				} else {
					requireTime(t, e.clock.Now(), is.LinkedAt.AsTime())
				}
			}
			e.requireGone(first.item)
			e.requireAtPlaid(second.item)
			e.requireAsAtPlaid(second.item, second.link)

			// It is the second connection that is read from now on.
			e.clock.Advance(time.Hour)
			requireProtoEqual(t, second.link, e.mustListOne(u))
			requireProtoEqual(t, second.link, e.mustComplete(u, first.key, first.item.publicToken, completeOK))
		})
	}
}

// testSandbox_CarryOverRepairs checks that linking a bank again repairs its
// link, when it is broken and when it is gone with nobody knowing.
func testSandbox_CarryOverRepairs(t *testing.T, s *sandboxSuite) {
	for name, change := range map[string]func(e *sandboxEnv, item *sandboxItem){
		"broken": (*sandboxEnv).resetLogin,
		"gone":   (*sandboxEnv).removeAtPlaid,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			u := e.newUser()
			first := e.link(u, sandboxBank)
			change(e, first.item)
			if name == "broken" {
				requireAction(t, bankplaidpb.BankLink_RECONNECT, e.requireUpdated(u, first.link.Id))
			}
			second := e.link(u, sandboxBank)
			require.Equal(t, first.link.Id.Value, second.link.Id.Value)
			requireAction(t, bankplaidpb.BankLink_NONE, second.link)
			e.requireGone(first.item)
			e.requireAsAtPlaid(second.item, e.requireUpdated(u, second.link.Id))
		})
	}
}

// testSandbox_LateAttempt finishes an attempt after the bank was linked again
// with another: the link stays with the one Plaid made last, though the attempt
// claims its connection only now unless it had got that far.
func testSandbox_LateAttempt(t *testing.T, s *sandboxSuite) {
	for _, institutionID := range []string{sandboxBank, sandboxTANBank} {
		for name, stop := range map[string]func(e *sandboxEnv){
			"never arrived":        nil,
			"exchange answer lost": func(e *sandboxEnv) { e.loseNext("ExchangePublicToken") },
			"not claimed":          func(e *sandboxEnv) { e.failNext("ClaimConnection") },
			"claimed":              func(e *sandboxEnv) { e.failNext("GetAccounts") },
		} {
			t.Run(institutionID+" "+name, func(t *testing.T) {
				t.Parallel()
				e := s.newEnv(t)
				u := e.newUser()
				late := e.create(institutionID)
				key := newKey()
				if stop != nil {
					stop(e)
					_, err := e.complete(u, key, late.publicToken)
					requireInternal(t, err)
					e.requireHooksUsed()
				}

				// Plaid dates Items in whole seconds.
				time.Sleep(time.Second)
				e.clock.Advance(time.Minute)
				bank := e.link(u, institutionID)
				e.clock.Advance(time.Minute)
				for range 2 {
					e.mustComplete(u, key, late.publicToken, completeInvalidPublicToken)
				}
				e.requireGone(late)
				e.requireAtPlaid(bank.item)
				requireProtoEqual(t, bank.link, e.mustListOne(u))
				e.requireAsAtPlaid(bank.item, e.requireUpdated(u, bank.link.Id))
				require.Empty(t, e.logs.FilterMessageSnippet("did not say when").All())
			})
		}
	}
}

// testSandbox_OneBankAtOnce links a bank twice at once. There is one link in
// the end, and one connection at Plaid.
func testSandbox_OneBankAtOnce(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	items := e.createAll(sandboxBank, sandboxBank)
	e.meetBefore("CompleteLink", 2)
	for _, got := range e.completeTogether(
		func() (*bankplaidpb.CompleteBankLinkResponse, error) {
			return e.complete(u, newKey(), items[0].publicToken)
		},
		func() (*bankplaidpb.CompleteBankLinkResponse, error) {
			return e.complete(u, newKey(), items[1].publicToken)
		},
	) {
		require.NoError(t, got.err)
		require.Contains(t, []bankplaidpb.CompleteBankLinkResponse_Result{completeOK, completeInvalidPublicToken}, got.resp.Result)
	}
	e.requireHooksUsed()

	e.clock.Advance(time.Hour)
	link := e.mustListOne(u)
	requireAction(t, bankplaidpb.BankLink_NONE, link)
	var live []*sandboxItem
	for _, item := range items {
		if _, err := e.direct.GetItem(e.ctx, e.mustAccessToken(item)); err == nil {
			live = append(live, item)
		}
	}
	require.Len(t, live, 1)
	e.requireAsAtPlaid(live[0], link)
	e.mustRemove(u, link.Id)
	e.requireGone(items...)
}

func testSandbox_LimitOnBanks(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	items := e.createAll(sandboxBanks[:bankplaid.MaxBankLinks+1]...)
	var banks []sandboxLink
	for _, item := range items[:bankplaid.MaxBankLinks] {
		e.requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
		e.clock.Advance(time.Second)
		banks = append(banks, e.linkItem(u, item))
	}
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_LIMIT_REACHED)
	requireListed := func(want ...sandboxLink) {
		t.Helper()
		links := e.mustList(u)
		require.Len(t, links, len(want))
		for i, bank := range want {
			require.Equal(t, bank.link.Institution.Id, links[i].Institution.Id)
			require.Equal(t, bank.link.Id.Value, links[i].Id.Value)
			requireAction(t, bankplaidpb.BankLink_NONE, links[i])
		}
	}
	requireListed(banks...)

	sixth := items[bankplaid.MaxBankLinks]
	e.mustComplete(u, newKey(), sixth.publicToken, completeLimitReached)
	e.requireGone(sixth)
	requireListed(banks...)

	// A bank they have can still be linked again.
	again := e.link(u, banks[2].link.Institution.Id)
	require.Equal(t, banks[2].link.Id.Value, again.link.Id.Value)
	e.requireGone(banks[2].item)
	banks[2] = again
	requireListed(banks...)

	// Removing one makes room.
	e.mustRemove(u, banks[1].link.Id)
	e.requireGone(banks[1].item)
	banks = slices.Delete(banks, 1, 2)
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
	e.clock.Advance(time.Second)
	banks = append(banks, e.link(u, sixth.institutionID))
	requireListed(banks...)
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_LIMIT_REACHED)

	// So does one removed at Plaid, once it is noticed.
	e.removeAtPlaid(banks[0].item)
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_LIMIT_REACHED)
	e.clock.Advance(time.Minute)
	requireListed(banks[1:]...)
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
	for _, bank := range banks[1:] {
		e.requireAtPlaid(bank.item)
	}
}

// testSandbox_LimitOnHowOften links one bank over and over.
func testSandbox_LimitOnHowOften(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	items := e.createAll(slices.Repeat([]string{sandboxBank}, bankplaid.MaxRecentLinks+1)...)
	var last sandboxLink
	for i, item := range items[:bankplaid.MaxRecentLinks] {
		e.requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
		last = e.linkItem(u, item)
		if i > 0 {
			e.requireGone(items[i-1])
		}
	}
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_RATE_LIMITED)

	// Nor is one completed that has been through Link already, and its public
	// token is not used. An update is not affected, and removing the bank does
	// not help.
	exchanged := e.count("ExchangePublicToken")
	left := items[bankplaid.MaxRecentLinks]
	e.mustComplete(u, newKey(), left.publicToken, completeRateLimited)
	require.Equal(t, exchanged, e.count("ExchangePublicToken"))
	e.requireAtPlaid(left, last.item)
	update, err := e.startUpdate(u, last.link.Id)
	require.NoError(t, err)
	require.Equal(t, bankplaidpb.StartBankUpdateResponse_OK, update.Result)
	e.mustRemove(u, last.link.Id)
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_RATE_LIMITED)

	e.clock.Advance(bankplaid.RecentLinkWindow)
	e.requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
	e.requireGone(items[:bankplaid.MaxRecentLinks]...)
}

func testSandbox_ListFreshness(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	read := e.count("GetAccounts")
	listed := func(reads int) {
		t.Helper()
		requireProtoEqual(t, bank.link, e.mustListOne(u))
		read += reads
		require.Equal(t, read, e.count("GetAccounts"))
	}
	listed(0)
	e.clock.Advance(time.Minute - 1)
	listed(0)
	e.clock.Advance(1)
	listed(1)
	listed(0)
	e.clock.Advance(time.Hour)
	listed(1)

	// An update is followed by a read however fresh the link is.
	for range 2 {
		requireProtoEqual(t, bank.link, e.requireUpdated(u, bank.link.Id))
		read++
	}
	listed(0)
}

// testSandbox_GetLink checks that a link is got as it is listed: as Flipcash
// last learned it while that is fresh, and read from Plaid after.
func testSandbox_GetLink(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	read := e.count("GetAccounts")
	got := func(reads int) *bankplaidpb.BankLink {
		t.Helper()
		link := e.mustGetLink(u, bank.link.Id)
		read += reads
		require.Equal(t, read, e.count("GetAccounts"))
		return link
	}

	requireProtoEqual(t, bank.link, got(0))
	e.clock.Advance(time.Minute)
	requireProtoEqual(t, bank.link, got(1))
	e.requireAsAtPlaid(bank.item, got(0))

	e.resetLogin(bank.item)
	broken := withAction(bank.link, bankplaidpb.BankLink_RECONNECT)
	requireProtoEqual(t, bank.link, got(0))
	e.clock.Advance(time.Minute)
	requireProtoEqual(t, broken, got(1))
	requireProtoEqual(t, broken, got(0))
	requireProtoEqual(t, broken, e.mustListOne(u))

	unknown := bankplaid.NewLinkID()
	e.requireLinkNotFound(u, &bankplaidpb.BankLinkId{Value: unknown[:]})
	e.requireLinkNotFound(e.newUser(), bank.link.Id)
	require.Equal(t, read, e.count("GetAccounts"))
}

// testSandbox_ReadLink checks that Links.ReadLink reads a link from Plaid
// however fresh it is, and records what Plaid says: the link as it is, and
// then that the bank asks the user to sign in again.
func testSandbox_ReadLink(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	read := e.count("GetAccounts")
	readLink := func() *bankplaid.BankLink {
		t.Helper()
		link, err := e.readLink(u, bank.link.Id)
		require.NoError(t, err)
		read++
		require.Equal(t, read, e.count("GetAccounts"), "read from Plaid, fresh or not")
		requireLinkEqual(t, e.storedLink(u), link)
		return link
	}

	// Just linked, so fresh, and read all the same.
	link := readLink()
	require.Nil(t, link.ItemError)
	require.False(t, link.Unreachable)
	requireTime(t, e.clock.Now(), link.ReadAt)
	requireProtoEqual(t, bank.link, e.mustListOne(u))
	e.requireAsAtPlaid(bank.item, e.mustListOne(u))

	// What Plaid says is recorded, and shown without another read.
	e.resetLogin(bank.item)
	link = readLink()
	require.NotNil(t, link.ItemError)
	require.Equal(t, plaid.CodeItemLoginRequired, link.ItemError.ErrorCode)
	requireProtoEqual(t, withAction(bank.link, bankplaidpb.BankLink_RECONNECT), e.mustListOne(u))
	require.Equal(t, read, e.count("GetAccounts"))

	// No such link, or not the user's: not found, and Plaid is not asked.
	unknown := bankplaid.NewLinkID()
	for _, tc := range []struct {
		user testUser
		id   *bankplaidpb.BankLinkId
	}{
		{u, &bankplaidpb.BankLinkId{Value: unknown[:]}},
		{e.newUser(), bank.link.Id},
	} {
		link, err := e.readLink(tc.user, tc.id)
		require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
		require.Nil(t, link)
	}
	require.Equal(t, read, e.count("GetAccounts"))
}

func testSandbox_LoginRequired(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank, other := e.link(u, sandboxBank), e.link(u, sandboxTANBank)
	e.resetLogin(bank.item)
	broken := func(link *bankplaidpb.BankLink) {
		t.Helper()
		requireAction(t, bankplaidpb.BankLink_RECONNECT, link)
		link.NextAction = bank.link.NextAction
		requireProtoEqual(t, bank.link, link)
	}

	e.clock.Advance(time.Minute)
	read := e.count("GetAccounts")
	for range 2 {
		for _, link := range e.mustList(u) {
			if slices.Equal(link.Id.Value, bank.link.Id.Value) {
				broken(link)
			} else {
				requireProtoEqual(t, other.link, link)
			}
		}
	}
	require.Equal(t, read+2, e.count("GetAccounts"), "each link once: it is no reason to keep asking")

	// Nor does coming back from an update that changed nothing repair it.
	resp, err := e.startUpdate(u, bank.link.Id)
	require.NoError(t, err)
	require.Equal(t, bankplaidpb.StartBankUpdateResponse_OK, resp.Result)
	broken(e.requireUpdated(u, bank.link.Id))
	e.requireAtPlaid(bank.item)
}

// testSandbox_GoneAtPlaid checks that a link whose Item was removed at Plaid is
// removed by whichever RPC, or Links.ReadLink, finds out, and by no other.
func testSandbox_GoneAtPlaid(t *testing.T, s *sandboxSuite) {
	for name, find := range map[string]func(e *sandboxEnv, u testUser, id *bankplaidpb.BankLinkId){
		"ListBankLinks": func(e *sandboxEnv, u testUser, _ *bankplaidpb.BankLinkId) {
			e.clock.Advance(time.Minute)
			require.Len(e.t, e.mustList(u), 1)
		},
		"GetBankLink": func(e *sandboxEnv, u testUser, id *bankplaidpb.BankLinkId) {
			e.clock.Advance(time.Minute)
			e.requireLinkNotFound(u, id)
		},
		"StartBankUpdate": func(e *sandboxEnv, u testUser, id *bankplaidpb.BankLinkId) {
			resp, err := e.startUpdate(u, id)
			require.NoError(e.t, err)
			require.Equal(e.t, bankplaidpb.StartBankUpdateResponse_NOT_FOUND, resp.Result)
			require.Empty(e.t, resp.LinkToken)
		},
		"CompleteBankUpdate": func(e *sandboxEnv, u testUser, id *bankplaidpb.BankLinkId) {
			resp, err := e.completeUpdate(u, id)
			require.NoError(e.t, err)
			require.Equal(e.t, bankplaidpb.CompleteBankUpdateResponse_NOT_FOUND, resp.Result)
			require.Nil(e.t, resp.BankLink)
		},
		"RemoveBankLink": func(e *sandboxEnv, u testUser, id *bankplaidpb.BankLinkId) { e.mustRemove(u, id) },
		"ReadLink": func(e *sandboxEnv, u testUser, id *bankplaidpb.BankLinkId) {
			link, err := e.readLink(u, id)
			require.ErrorIs(e.t, err, bankplaid.ErrLinkNotFound)
			require.Nil(e.t, link)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			u := e.newUser()
			gone, stays := e.link(u, sandboxBank), e.link(u, sandboxTANBank)
			e.removeAtPlaid(gone.item)
			require.Len(t, e.mustList(u), 2, "nothing knows yet")

			for range 2 {
				find(e, u, gone.link.Id)
				requireProtoEqual(t, stays.link, e.mustListOne(u))
			}
			e.requireAtPlaid(stays.item)

			// It can be linked anew.
			again := e.link(u, sandboxBank)
			require.NotEqual(t, gone.link.Id.Value, again.link.Id.Value)
			require.Len(t, e.mustList(u), 2)
		})
	}
}

// testSandbox_Consent follows a consent that ends at two banks, whose end is
// Plaid's and only the clock is the test's.
func testSandbox_Consent(t *testing.T, s *sandboxSuite) {
	for _, institutionID := range sandboxConsentBanks {
		t.Run(institutionID, func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			u := e.newUser()
			bank := e.link(u, institutionID)
			require.NotNil(t, bank.link.RelinkBy)
			ends := bank.link.RelinkBy.AsTime()
			t.Logf("the consent ends %s after the bank was linked", ends.Sub(e.clock.Now()).Round(time.Minute))
			e.requireAsAtPlaid(bank.item, bank.link)

			for _, tc := range []struct {
				at   time.Time
				want bankplaidpb.BankLink_NextAction
			}{
				{ends.Add(-14*24*time.Hour - time.Second), bankplaidpb.BankLink_NONE},
				{ends.Add(-14 * 24 * time.Hour), bankplaidpb.BankLink_RENEW},
				{ends.Add(-time.Second), bankplaidpb.BankLink_RENEW},
				{ends, bankplaidpb.BankLink_RECONNECT},
				{ends.Add(24 * time.Hour), bankplaidpb.BankLink_RECONNECT},
			} {
				e.clock.Advance(tc.at.Sub(e.clock.Now()))
				for _, link := range []*bankplaidpb.BankLink{e.mustListOne(u), e.requireUpdated(u, bank.link.Id)} {
					requireAction(t, tc.want, link)
					requireTime(t, ends, link.RelinkBy.AsTime())
					require.Len(t, link.Accounts, 2)
				}
			}

			// Linking the bank again starts another.
			again := e.link(u, institutionID)
			require.Equal(t, bank.link.Id.Value, again.link.Id.Value)
			requireTime(t, *e.accountsAtPlaid(again.item).Item.ConsentExpirationTime, again.link.RelinkBy.AsTime())
		})
	}
}

// testSandbox_ReadLimit has Plaid refuse to have a link read any more for now,
// which says nothing about the link.
func testSandbox_ReadLimit(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	e.exhaustReads(bank.item)

	_, err := e.completeUpdate(u, bank.link.Id)
	requireInternal(t, err)
	want := bank.link
	for range 2 {
		read := e.count("GetAccounts")
		link := e.mustListOne(u)
		require.Equal(t, read+1, e.count("GetAccounts"), "read each time it is listed")
		requireAction(t, bankplaidpb.BankLink_TRY_LATER, link)
		link.NextAction = want.NextAction
		requireProtoEqual(t, want, link)
	}
	require.NotEmpty(t, e.logs.FilterMessageSnippet("Got no answer from plaid").FilterLevelExact(zapcore.WarnLevel).All())

	// An update can be opened all the same.
	resp, err := e.startUpdate(u, bank.link.Id)
	require.NoError(t, err)
	require.Equal(t, bankplaidpb.StartBankUpdateResponse_OK, resp.Result)

	// It passes by itself.
	began := time.Now()
	for e.mustListOne(u).NextAction == bankplaidpb.BankLink_TRY_LATER {
		require.Less(t, time.Since(began), 90*time.Second, "still limited")
		time.Sleep(3 * time.Second)
	}
	t.Logf("read again after %s", time.Since(began).Round(time.Second))
	requireProtoEqual(t, want, e.mustListOne(u))
}

// testSandbox_ProcessorToken has a processor token made for each account of a
// link, as a payout service does, and then once the bank asks the user to sign
// in again, and once the link is gone at Plaid.
func testSandbox_ProcessorToken(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	require.Len(t, bank.link.Accounts, 2)
	bank.item.mu.Lock()
	itemID := bank.item.exchange.ItemID
	bank.item.mu.Unlock()
	atPlaid := e.accountsAtPlaid(bank.item).Accounts
	read := e.count("GetAccounts")

	// No check prints a token, even when it fails: they are compared, never
	// shown.
	tokens := make(map[string]bool)
	for _, account := range bank.link.Accounts {
		token, err := e.processorToken(u, account.Id)
		require.NoError(t, err, "is %s enabled under Integrations in Plaid's Dashboard?", sandboxProcessor)
		require.True(t, strings.HasPrefix(token.Token, tokenPrefixes[3]), "a processor token of another shape than the log check looks for")
		i := slices.IndexFunc(atPlaid, func(a plaid.Account) bool {
			return a.Type == plaid.AccountTypeDepository && a.Mask == account.Mask &&
				(a.Subtype == plaid.AccountSubtypeChecking || a.Subtype == plaid.AccountSubtypeSavings)
		})
		require.GreaterOrEqual(t, i, 0, "no account at Plaid with mask %s", account.Mask)
		require.Equal(t, bankplaid.LinkID(bank.link.Id.Value), token.LinkID)
		require.Equal(t, itemID, token.ItemID)
		require.Equal(t, atPlaid[i].AccountID, token.PlaidAccountID)
		tokens[token.Token] = true

		again, err := e.processorToken(u, account.Id)
		require.NoError(t, err)
		require.True(t, *token == *again, "asking again gives the same token")
	}
	require.Equal(t, 2, len(tokens), "each account has a token of its own")
	require.Equal(t, read, e.count("GetAccounts"))
	requireProtoEqual(t, bank.link, e.mustListOne(u))

	// Plaid's answer to the next one is what makes the link RECONNECT, with no
	// read of it.
	e.resetLogin(bank.item)
	token, err := e.processorToken(u, bank.link.Accounts[0].Id)
	require.ErrorIs(t, err, bankplaid.ErrLinkNeedsAction)
	require.True(t, token == nil)
	requireProtoEqual(t, withAction(bank.link, bankplaidpb.BankLink_RECONNECT), e.mustListOne(u))
	require.Equal(t, read, e.count("GetAccounts"))

	// And this one's removes it.
	e.removeAtPlaid(bank.item)
	_, err = e.processorToken(u, bank.link.Accounts[0].Id)
	require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
	require.Empty(t, e.mustList(u))
}

// testSandbox_LinkChanged checks that a LinkObserver is told once of each
// change what Plaid says makes to a link, and of nothing else: the bank linked,
// then asking the user to sign in again, then gone at Plaid, and another bank
// linked and removed by the user.
func testSandbox_LinkChanged(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	told := e.observe()
	u := e.newUser()

	bank := e.link(u, sandboxBank)
	told.requireOnce(t, u, bank.link.Id)

	// Reads that find nothing new, forced or once it is no longer fresh.
	_, err := e.readLink(u, bank.link.Id)
	require.NoError(t, err)
	e.clock.Advance(time.Minute)
	requireProtoEqual(t, bank.link, e.mustListOne(u))
	told.requireNone(t)

	// The bank asks the user to sign in again: told once, by the read that
	// found it.
	e.resetLogin(bank.item)
	link, err := e.readLink(u, bank.link.Id)
	require.NoError(t, err)
	require.NotNil(t, link.ItemError)
	told.requireOnce(t, u, bank.link.Id)
	_, err = e.readLink(u, bank.link.Id)
	require.NoError(t, err)
	told.requireNone(t)

	// A processor token Plaid refuses for the problem already recorded
	// changes nothing.
	_, err = e.processorToken(u, bank.link.Accounts[0].Id)
	require.ErrorIs(t, err, bankplaid.ErrLinkNeedsAction)
	told.requireNone(t)

	// Gone at Plaid: removed, and told once.
	e.removeAtPlaid(bank.item)
	for range 2 {
		_, err = e.readLink(u, bank.link.Id)
		require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
	}
	told.requireOnce(t, u, bank.link.Id)

	// Removed by the user: told once.
	other := e.link(u, sandboxTANBank)
	told.requireOnce(t, u, other.link.Id)
	e.mustRemove(u, other.link.Id)
	e.mustRemove(u, other.link.Id)
	told.requireOnce(t, u, other.link.Id)
	e.requireGone(other.item)
}

func testSandbox_Remove(t *testing.T, s *sandboxSuite) {
	for name, change := range map[string]func(e *sandboxEnv, item *sandboxItem){
		"healthy": func(*sandboxEnv, *sandboxItem) {},
		"broken":  (*sandboxEnv).resetLogin,
		"gone":    (*sandboxEnv).removeAtPlaid,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			u := e.newUser()
			bank, other := e.link(u, sandboxBank), e.link(u, sandboxTANBank)
			change(e, bank.item)
			for range 2 {
				e.mustRemove(u, bank.link.Id)
				e.requireGone(bank.item)
				requireProtoEqual(t, other.link, e.mustListOne(u))
			}
			require.Equal(t, 1, e.count("RemoveItem"))
			e.requireAtPlaid(other.item)

			e.clock.Advance(time.Second)
			again := e.link(u, sandboxBank)
			require.NotEqual(t, bank.link.Id.Value, again.link.Id.Value)
			requireTime(t, e.clock.Now(), again.link.LinkedAt.AsTime())
			require.Len(t, e.mustList(u), 2)
		})
	}
}

func testSandbox_RemoveReadLimited(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	e.exhaustReads(bank.item)
	_, err := e.completeUpdate(u, bank.link.Id)
	requireInternal(t, err)
	e.mustRemove(u, bank.link.Id)
	e.requireGone(bank.item)
	require.Empty(t, e.mustList(u))
}

// testSandbox_RemoveAtOnce removes a bank several times at once. However Plaid
// answers the ones that come second, each is answered OK or can be sent again.
func testSandbox_RemoveAtOnce(t *testing.T, s *sandboxSuite) {
	const n = 4
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	e.meetBefore("RemoveItem", n)
	errs := make([]error, n)
	var fs []func()
	for i := range n {
		fs = append(fs, func() { _, errs[i] = e.remove(u, bank.link.Id) })
	}
	together(fs...)
	e.requireHooksUsed()
	for _, err := range errs {
		require.NoError(t, err)
	}
	e.requireGone(bank.item)
	require.Empty(t, e.mustList(u))
}

// testSandbox_RemoveWhileListed removes a bank while it is being read, and
// checks that the list never shows a removal as something to repair.
func testSandbox_RemoveWhileListed(t *testing.T, s *sandboxSuite) {
	const lists = 8
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	e.clock.Advance(time.Minute)

	// Plaid is asked for all of it at once.
	allAsk := meet(lists + 1)
	e.beforeNext("RemoveItem", allAsk)
	for range lists {
		e.beforeNext("GetAccounts", allAsk)
	}

	links := make([][]*bankplaidpb.BankLink, lists)
	errs := make([]error, lists+1)
	fs := []func(){func() { _, errs[lists] = e.remove(u, bank.link.Id) }}
	for i := range lists {
		fs = append(fs, func() {
			resp, err := e.listIn(e.ctx, u)
			links[i], errs[i] = resp.GetBankLinks(), err
		})
	}
	together(fs...)
	e.requireHooksUsed()
	for _, err := range errs {
		require.NoError(t, err)
	}
	for _, listed := range links {
		for _, link := range listed {
			t.Logf("listed with %s", link.NextAction)
			require.Contains(t, []bankplaidpb.BankLink_NextAction{bankplaidpb.BankLink_NONE, bankplaidpb.BankLink_TRY_LATER}, link.NextAction)
		}
	}
	e.requireGone(bank.item)
	require.Empty(t, e.mustList(u))
}

// testSandbox_WrongSecret runs a second server over the same stores with the
// wrong API secret, and checks that a mistake of Flipcash's is never the user's
// to repair, and costs them nothing.
func testSandbox_WrongSecret(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	bank := e.link(u, sandboxBank)
	unfinished := e.create(sandboxTANBank)
	unfinishedKey := newKey()
	e.failNext("GetAccounts")
	_, err := e.complete(u, unfinishedKey, unfinished.publicToken)
	requireInternal(t, err)
	item, key := e.create("ins_109509"), newKey()

	cfg := s.cfg
	cfg.Secret = "0123456789abcdef0123456789abcd"
	wrong := s.newEnvWith(t, e.clock, cfg)
	wrong.accounts.setStaff(u.id, true)
	wrong.startKyc(u)
	require.True(t, wrong.coinbase.Approve(wrong.customerID(u)))

	_, err = wrong.startLink(u)
	requireInternal(t, err)
	_, err = wrong.complete(u, key, item.publicToken)
	requireInternal(t, err)
	_, err = wrong.complete(u, unfinishedKey, unfinished.publicToken)
	requireInternal(t, err)
	_, err = wrong.startUpdate(u, bank.link.Id)
	requireInternal(t, err)
	_, err = wrong.remove(u, bank.link.Id)
	requireInternal(t, err)
	requireProtoEqual(t, bank.link, wrong.mustListOne(u))
	_, err = wrong.completeUpdate(u, bank.link.Id)
	requireInternal(t, err)
	e.clock.Advance(time.Hour)
	link := wrong.mustListOne(u)
	requireAction(t, bankplaidpb.BankLink_TRY_LATER, link)
	link.NextAction = bank.link.NextAction
	requireProtoEqual(t, bank.link, link)
	require.NotEmpty(t, wrong.logs.FilterMessageSnippet("Failed to").FilterLevelExact(zapcore.WarnLevel).All())
	e.requireAtPlaid(bank.item, unfinished, item)

	// Put right, all of it goes on from where it was.
	requireProtoEqual(t, bank.link, e.mustListOne(u))
	e.clock.Advance(time.Second)
	e.requireAsAtPlaid(item, e.mustComplete(u, key, item.publicToken, completeOK))
	e.requireAsAtPlaid(unfinished, e.mustComplete(u, unfinishedKey, unfinished.publicToken, completeOK))
	require.Len(t, e.mustList(u), 3)
	e.mustRemove(u, bank.link.Id)
	e.requireGone(bank.item)
}

// testSandbox_TokensNotLogged checks the check every env ends with: that it
// knows this env's tokens by their values, and would find them.
func testSandbox_TokensNotLogged(t *testing.T, s *sandboxSuite) {
	e := s.newEnv(t)
	u := e.newUser()
	linkToken := e.requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
	bank := e.link(u, sandboxBank)
	_, err := e.complete(u, newKey(), bank.item.publicToken+strings.Repeat("0", 128))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.NotEmpty(t, e.logs.FilterMessageSnippet("plaid request succeeded").All())

	for i, token := range []string{bank.item.publicToken, e.mustAccessToken(bank.item), linkToken} {
		require.True(t, strings.HasPrefix(token, tokenPrefixes[i]), "a token of another shape than %s", tokenPrefixes[i])
		require.True(t, e.secrets.in("somewhere in "+token+" here"))
		require.True(t, e.secrets.in(strings.TrimPrefix(token, tokenPrefixes[i])))
	}
	require.False(t, e.secrets.in("nothing of the kind"))
}
