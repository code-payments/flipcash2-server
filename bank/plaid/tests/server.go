package tests

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/account"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
	"github.com/code-payments/flipcash2-server/plaid/plaidtest"
)

// RunServerTests runs the shared Bank server test suite over accounts, store
// and tokens, each test against fresh fakes of Plaid and Coinbase. teardown
// resets the store, and is called after each test that has used it.
func RunServerTests(t *testing.T, accounts account.Store, store bankplaid.Store, tokens bankplaid.TokenCipher, teardown func()) {
	deps := serverDeps{accounts: accounts, store: store, tokens: tokens, teardown: teardown}
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, deps serverDeps)
	}{
		{"Auth", testServer_Auth},
		{"StaffGate", testServer_StaffGate},
		{"KycGate", testServer_KycGate},
		{"StoreFailures", testServer_StoreFailures},

		{"StartLink", testServer_StartLink},
		{"StartLinkLimits", testServer_StartLinkLimits},

		{"CompleteNew", testServer_CompleteNew},
		{"CompleteReplays", testServer_CompleteReplays},
		{"CompleteReplaysLinkAsItIs", testServer_CompleteReplaysLinkAsItIs},
		{"CompleteResumes", testServer_CompleteResumes},
		{"CompleteResumesRefusal", testServer_CompleteResumesRefusal},
		{"CompleteGateLostBeforeResume", testServer_CompleteGateLostBeforeResume},
		{"CompleteSameKeyAtOnce", testServer_CompleteSameKeyAtOnce},
		{"CompleteConflict", testServer_CompleteConflict},
		{"CompleteKeyAnsweredMeanwhile", testServer_CompleteKeyAnsweredMeanwhile},
		{"CompleteClaimedMeanwhile", testServer_CompleteClaimedMeanwhile},
		{"CompletePublicTokenAgain", testServer_CompletePublicTokenAgain},
		{"CompletePublicTokenOfUpdate", testServer_CompletePublicTokenOfUpdate},
		{"CompleteCarryOver", testServer_CompleteCarryOver},
		{"CompleteSuperseded", testServer_CompleteSuperseded},
		{"CompleteSupersededNotDated", testServer_CompleteSupersededNotDated},
		{"CompleteLimitReached", testServer_CompleteLimitReached},
		{"CompleteRateLimited", testServer_CompleteRateLimited},
		{"CompleteEligibility", testServer_CompleteEligibility},
		{"CompleteNoEligibleReadsLinkAgain", testServer_CompleteNoEligibleReadsLinkAgain},
		{"CompleteText", testServer_CompleteText},
		{"CompleteSlowRead", testServer_CompleteSlowRead},
		{"CompleteClientGone", testServer_CompleteClientGone},
		{"CompleteLostConnectionLogged", testServer_CompleteLostConnectionLogged},
		{"CompleteDisconnectFails", testServer_CompleteDisconnectFails},

		{"ErrorCodes", testServer_ErrorCodes},

		{"ListOrder", testServer_ListOrder},
		{"ListFreshness", testServer_ListFreshness},
		{"ListSlowPlaid", testServer_ListSlowPlaid},
		{"ListClientGone", testServer_ListClientGone},
		{"GetLink", testServer_GetLink},
		{"NextActions", testServer_NextActions},
		{"AccountsInLine", testServer_AccountsInLine},

		{"StartUpdate", testServer_StartUpdate},
		{"CompleteUpdateReadsAtOnce", testServer_CompleteUpdateReadsAtOnce},

		{"Remove", testServer_Remove},
		{"RemoveFails", testServer_RemoveFails},
		{"RemoveClientGone", testServer_RemoveClientGone},

		{"GoneAtPlaid", testServer_GoneAtPlaid},
		{"LinkedAgainMeanwhile", testServer_LinkedAgainMeanwhile},
		{"LinkedAgainReadFails", testServer_LinkedAgainReadFails},
		{"ReadOvertaken", testServer_ReadOvertaken},
		{"RemovedMeanwhile", testServer_RemovedMeanwhile},
		{"GivesUp", testServer_GivesUp},
		{"NotTheirs", testServer_NotTheirs},

		{"WebhookRefused", testServer_WebhookRefused},
		{"WebhookUnsigned", testServer_WebhookUnsigned},
		{"WebhookBodyCutOff", testServer_WebhookBodyCutOff},
		{"WebhookNotVerifiedYet", testServer_WebhookNotVerifiedYet},
		{"WebhookIgnored", testServer_WebhookIgnored},
		{"WebhookReadsLink", testServer_WebhookReadsLink},
		{"WebhookAccountRevoked", testServer_WebhookAccountRevoked},
		{"WebhookNumbersChanged", testServer_WebhookNumbersChanged},
		{"WebhookFails", testServer_WebhookFails},
		{"WebhookSlowPlaid", testServer_WebhookSlowPlaid},
		{"WebhookDisconnect", testServer_WebhookDisconnect},
		{"WebhookDisconnectOfConsent", testServer_WebhookDisconnectOfConsent},
		{"WebhookDisconnectUpdated", testServer_WebhookDisconnectUpdated},
		{"WebhookDisconnectPassed", testServer_WebhookDisconnectPassed},
		{"WebhookMeanwhile", testServer_WebhookMeanwhile},
		{"WebhooksAtOnce", testServer_WebhooksAtOnce},
		{"WebhookNotLogged", testServer_WebhookNotLogged},

		{"TokensNotLogged", testServer_TokensNotLogged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.run(t, deps)
		})
	}
}

const (
	completeOK                 = bankplaidpb.CompleteBankLinkResponse_OK
	completeDenied             = bankplaidpb.CompleteBankLinkResponse_DENIED
	completeLimitReached       = bankplaidpb.CompleteBankLinkResponse_LIMIT_REACHED
	completeInvalidPublicToken = bankplaidpb.CompleteBankLinkResponse_INVALID_PUBLIC_TOKEN
	completeNoEligibleAccounts = bankplaidpb.CompleteBankLinkResponse_NO_ELIGIBLE_ACCOUNTS
	completeKycRequired        = bankplaidpb.CompleteBankLinkResponse_KYC_REQUIRED
	completeRateLimited        = bankplaidpb.CompleteBankLinkResponse_RATE_LIMITED
)

// Paths of Plaid's the fake is told to fail.
const (
	linkTokenCreate = "/link/token/create"
	exchange        = "/item/public_token/exchange"
	accountsGet     = "/accounts/get"
	itemGet         = "/item/get"
	itemRemove      = "/item/remove"
	institutionsGet = "/institutions/get_by_id"
	processorCreate = "/processor/token/create"
	webhookKeyGet   = "/webhook_verification_key/get"
)

// creditOnly is an Item with nothing on it Flipcash links.
func creditOnly(institutionID string) plaidtest.ItemSpec {
	return plaidtest.ItemSpec{
		InstitutionID: institutionID,
		Accounts:      []plaidtest.AccountSpec{{Type: plaid.AccountTypeCredit, Subtype: "credit card"}},
	}
}

func requireAction(t *testing.T, want bankplaidpb.BankLink_NextAction, link *bankplaidpb.BankLink) {
	t.Helper()
	require.Equal(t, want.String(), link.NextAction.String())
}

func requireProtoEqual(t *testing.T, want, got proto.Message) {
	t.Helper()
	require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
}

// rpcs is every RPC, as the user would make it about the link.
func (e *serverEnv) rpcs(u testUser, id *bankplaidpb.BankLinkId) map[string]func() error {
	publicToken, _ := e.plaid.CreatePublicToken(plaidtest.ItemSpec{})
	return map[string]func() error{
		"StartBankLink":      func() error { _, err := e.startLink(u); return err },
		"CompleteBankLink":   func() error { _, err := e.complete(u, newKey(), publicToken); return err },
		"ListBankLinks":      func() error { _, err := e.listIn(e.ctx, u); return err },
		"GetBankLink":        func() error { _, err := e.getLink(u, id); return err },
		"StartBankUpdate":    func() error { _, err := e.startUpdate(u, id); return err },
		"CompleteBankUpdate": func() error { _, err := e.completeUpdate(u, id); return err },
		"RemoveBankLink":     func() error { _, err := e.remove(u, id); return err },
	}
}

func testServer_Auth(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})

	stranger := testUser{id: model.MustGenerateUserID(), keyPair: model.MustGenerateKeyPair()}
	for name, call := range env.rpcs(stranger, bank.link.Id) {
		require.Equal(t, codes.PermissionDenied, status.Code(call()), name)
	}

	// Signed for something else, or not by the key it names.
	auth := func() *commonpb.Auth {
		req := &bankplaidpb.ListBankLinksRequest{Auth: &commonpb.Auth{}}
		require.NoError(t, model.MustGenerateKeyPair().Auth(req, &req.Auth))
		req.Auth.GetKeyPair().PubKey = u.keyPair.Proto()
		return req.Auth
	}
	key := newKey()
	_, err := env.bank.StartBankLink(env.ctx, &bankplaidpb.StartBankLinkRequest{Platform: commonpb.Platform_APPLE, Auth: auth()})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = env.bank.CompleteBankLink(env.ctx, &bankplaidpb.CompleteBankLinkRequest{PublicToken: bank.publicToken, IdempotencyKey: &bankplaidpb.IdempotencyKey{Value: key[:]}, Auth: auth()})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = env.bank.ListBankLinks(env.ctx, &bankplaidpb.ListBankLinksRequest{Auth: auth()})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = env.bank.GetBankLink(env.ctx, &bankplaidpb.GetBankLinkRequest{BankLinkId: bank.link.Id, Auth: auth()})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = env.bank.StartBankUpdate(env.ctx, &bankplaidpb.StartBankUpdateRequest{BankLinkId: bank.link.Id, Platform: commonpb.Platform_APPLE, Auth: auth()})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = env.bank.CompleteBankUpdate(env.ctx, &bankplaidpb.CompleteBankUpdateRequest{BankLinkId: bank.link.Id, Auth: auth()})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = env.bank.RemoveBankLink(env.ctx, &bankplaidpb.RemoveBankLinkRequest{BankLinkId: bank.link.Id, Auth: auth()})
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	require.Equal(t, 1, env.count("ExchangePublicToken"))
	require.Zero(t, env.count("CreateLinkToken"))
	require.Equal(t, 1, env.count("GetUsage"))
	env.requireLive(bank.itemID)
}

// testServer_StaffGate checks that the gate is on the RPCs that link or update
// a bank and on no other.
func testServer_StaffGate(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{InstitutionID: env.newBank()})
	key := newKey()

	// A flag that cannot be read is not an answer, and is not remembered.
	env.accounts.setFailStaff(true)
	_, err := env.startLink(u)
	requireInternal(t, err)
	_, err = env.complete(u, key, publicToken)
	requireInternal(t, err)
	_, err = env.startUpdate(u, bank.link.Id)
	requireInternal(t, err)
	requireProtoEqual(t, bank.link, env.mustListOne(u))
	env.requireUpdated(u, bank.link.Id)
	_, err = env.store.GetAttempt(env.ctx, u.id, key)
	require.ErrorIs(t, err, bankplaid.ErrAttemptNotFound)
	env.accounts.setFailStaff(false)

	env.accounts.setStaff(u.id, false)
	start, err := env.startLink(u)
	require.NoError(t, err)
	require.Equal(t, bankplaidpb.StartBankLinkResponse_DENIED, start.Result)
	require.Empty(t, start.LinkToken)
	env.requireCompletes(u, key, publicToken, completeDenied)
	update, err := env.startUpdate(u, bank.link.Id)
	require.NoError(t, err)
	require.Equal(t, bankplaidpb.StartBankUpdateResponse_DENIED, update.Result)
	require.Empty(t, update.LinkToken)
	require.Empty(t, env.plaid.LinkTokenRequests())
	require.Equal(t, 1, env.count("ExchangePublicToken"))
	require.False(t, env.plaid.IsItemRemoved(itemID), "nothing from link is used")

	env.clock.Advance(time.Hour)
	requireProtoEqual(t, bank.link, env.mustListOne(u))
	requireProtoEqual(t, bank.link, env.mustGetLink(u, bank.link.Id))
	requireProtoEqual(t, bank.link, env.requireUpdated(u, bank.link.Id))
	env.mustRemove(u, bank.link.Id)
	env.requireDisconnected(bank.itemID)
}

// testServer_KycGate checks that verification is asked for a new bank and for
// nothing else.
func testServer_KycGate(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	requireGate := func(u testUser, start bankplaidpb.StartBankLinkResponse_Result, complete bankplaidpb.CompleteBankLinkResponse_Result) {
		t.Helper()
		resp, err := env.startLink(u)
		require.NoError(t, err)
		require.Equal(t, start.String(), resp.Result.String())
		require.Equal(t, start == bankplaidpb.StartBankLinkResponse_OK, resp.LinkToken != "")

		exchanged := env.count("ExchangePublicToken")
		key := newKey()
		publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
		env.requireCompletes(u, key, publicToken, complete)
		if complete != completeOK {
			require.Equal(t, exchanged, env.count("ExchangePublicToken"), "the public token is not used")
			require.False(t, env.plaid.IsItemRemoved(itemID))
			attempt, err := env.store.GetAttempt(env.ctx, u.id, key)
			require.NoError(t, err)
			require.Empty(t, attempt.ItemID)
			requireLinked(t, env.store, u.id, 0)
		}
	}

	u := env.newUnverifiedUser()
	requireGate(u, bankplaidpb.StartBankLinkResponse_KYC_REQUIRED, completeKycRequired)
	env.startKyc(u)
	requireGate(u, bankplaidpb.StartBankLinkResponse_KYC_REQUIRED, completeKycRequired)

	blocked := env.newUnverifiedUser()
	env.startKyc(blocked)
	env.block(blocked)
	requireGate(blocked, bankplaidpb.StartBankLinkResponse_DENIED, completeDenied)

	// Not staff comes before not verified.
	outsider := env.newUnverifiedUser()
	env.accounts.setStaff(outsider.id, false)
	requireGate(outsider, bankplaidpb.StartBankLinkResponse_DENIED, completeDenied)

	require.True(t, env.coinbase.Approve(env.customerID(u)))
	requireGate(u, bankplaidpb.StartBankLinkResponse_OK, completeOK)

	// A status that cannot be read is not an answer, and is not remembered.
	env.coinbase.FailNext(1, 503)
	_, err := env.startLink(u)
	requireInternal(t, err)
	key := newKey()
	publicToken, _ := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
	env.coinbase.FailNext(1, 503)
	_, err = env.complete(u, key, publicToken)
	requireInternal(t, err)
	env.requireCompletes(u, key, publicToken, completeOK)

	// Once blocked, the user still sees, repairs and removes their bank.
	env.block(u)
	link := env.mustListOne(u)
	requireProtoEqual(t, link, env.mustGetLink(u, link.Id))
	update, err := env.startUpdate(u, link.Id)
	require.NoError(t, err)
	require.Equal(t, bankplaidpb.StartBankUpdateResponse_OK, update.Result)
	env.requireUpdated(u, link.Id)
	env.mustRemove(u, link.Id)
	requireLinked(t, env.store, u.id, 0)
}

// testServer_StoreFailures checks that a store or a cipher that fails is never
// taken for an answer, and is logged as a warning that names the user.
func testServer_StoreFailures(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	for _, tc := range []struct {
		rpc    string
		method string
		gone   bool // the link is gone at Plaid
	}{
		{rpc: "StartBankLink", method: "GetUsage"},
		{rpc: "CompleteBankLink", method: "GetAttempt"},
		{rpc: "CompleteBankLink", method: "GetUsage"},
		{rpc: "CompleteBankLink", method: "CompleteLink"},
		{rpc: "ListBankLinks", method: "GetLinks"},
		{rpc: "ListBankLinks", method: "GetConnection"},
		{rpc: "ListBankLinks", method: "RecordRead"},
		{rpc: "ListBankLinks", method: "RemoveLink", gone: true},
		{rpc: "GetBankLink", method: "GetLink"},
		{rpc: "GetBankLink", method: "GetConnection"},
		{rpc: "GetBankLink", method: "RecordRead"},
		{rpc: "GetBankLink", method: "RemoveLink", gone: true},
		{rpc: "StartBankUpdate", method: "GetLink"},
		{rpc: "StartBankUpdate", method: "GetConnection"},
		{rpc: "StartBankUpdate", method: "Decrypt"},
		{rpc: "StartBankUpdate", method: "RemoveLink", gone: true},
		{rpc: "CompleteBankUpdate", method: "GetLink"},
		{rpc: "CompleteBankUpdate", method: "GetConnection"},
		{rpc: "CompleteBankUpdate", method: "RecordRead"},
		{rpc: "CompleteBankUpdate", method: "RemoveLink", gone: true},
		{rpc: "RemoveBankLink", method: "GetLink"},
		{rpc: "RemoveBankLink", method: "GetConnection"},
	} {
		t.Run(tc.rpc+" "+tc.method, func(t *testing.T) {
			env := shared.in(t)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
			env.clock.Advance(time.Hour)
			if tc.gone {
				env.plaid.RemoveItem(bank.itemID)
			}

			failures := func() []observer.LoggedEntry { return env.logs.FilterMessageSnippet("Failed to").All() }
			before := len(failures())
			env.failNext(tc.method)
			requireInternal(t, env.rpcs(u, bank.link.Id)[tc.rpc]())
			env.requireHooksUsed()
			requireLinked(t, env.store, u.id, 1)

			failed := failures()[before:]
			require.Len(t, failed, 1)
			require.Equal(t, zapcore.WarnLevel, failed[0].Level)
			require.Equal(t, model.UserIDString(u.id), failed[0].ContextMap()["user_id"])
			require.Empty(t, env.logs.FilterLevelExact(zapcore.ErrorLevel).All())
		})
	}
}

func testServer_StartLink(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()

	for platform, want := range map[commonpb.Platform]plaidtest.LinkTokenRequest{
		commonpb.Platform_APPLE:  {RedirectURI: env.plaid.Config().Link.RedirectURI},
		commonpb.Platform_GOOGLE: {AndroidPackageName: env.plaid.Config().Link.AndroidPackageName},
	} {
		resp, err := env.startLinkOn(u, platform)
		require.NoError(t, err)
		require.Equal(t, bankplaidpb.StartBankLinkResponse_OK, resp.Result)
		requests := env.plaid.LinkTokenRequests()
		got := requests[len(requests)-1]
		require.Equal(t, got.LinkToken, resp.LinkToken)
		require.Equal(t, model.UserIDString(u.id), got.ClientUserID)
		require.Equal(t, want.RedirectURI, got.RedirectURI)
		require.Equal(t, want.AndroidPackageName, got.AndroidPackageName)
		require.Empty(t, got.AccessToken)
	}

	env.plaid.LoseNextAnswer(linkTokenCreate)
	_, err := env.startLink(u)
	requireInternal(t, err)
}

// testServer_StartLinkLimits checks each limit, and which refusal a caller gets
// when more than one applies.
func testServer_StartLinkLimits(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	requireStarts := func(u testUser, want bankplaidpb.StartBankLinkResponse_Result) {
		t.Helper()
		resp, err := env.startLink(u)
		require.NoError(t, err)
		require.Equal(t, want.String(), resp.Result.String())
		require.Equal(t, want == bankplaidpb.StartBankLinkResponse_OK, resp.LinkToken != "")
	}
	u := env.newUser()
	banks := env.linkBanks(u, bankplaid.MaxBankLinks-1)
	requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
	banks = append(banks, env.linkBanks(u, 1)...)
	requireStarts(u, bankplaidpb.StartBankLinkResponse_LIMIT_REACHED)

	// Linking banks again takes no place, but counts as often as it is done.
	// So does linking one to no effect.
	for range bankplaid.MaxRecentLinks - bankplaid.MaxBankLinks - 2 {
		env.linkBank(u, plaidtest.ItemSpec{InstitutionID: banks[0].link.Institution.Id})
	}
	env.mustRemove(u, banks[1].link.Id)
	requireStarts(u, bankplaidpb.StartBankLinkResponse_OK)
	for range 2 {
		publicToken, _ := env.plaid.CreatePublicToken(creditOnly(env.newBank()))
		env.requireCompletes(u, newKey(), publicToken, completeNoEligibleAccounts)
	}
	requireStarts(u, bankplaidpb.StartBankLinkResponse_RATE_LIMITED)

	full := env.newUser()
	env.linkBanks(full, bankplaid.MaxBankLinks-1)
	env.linkOften(full, bankplaid.MaxRecentLinks-bankplaid.MaxBankLinks+1)
	requireStarts(full, bankplaidpb.StartBankLinkResponse_LIMIT_REACHED)

	created := len(env.plaid.LinkTokenRequests())
	env.block(u)
	requireStarts(u, bankplaidpb.StartBankLinkResponse_DENIED)
	require.Len(t, env.plaid.LinkTokenRequests(), created)

	// Neither is reached by a user who links as many banks over days, and the
	// rate limit passes.
	other := env.newUser()
	for range bankplaid.MaxRecentLinks {
		bank := env.linkBank(other, plaidtest.ItemSpec{})
		env.mustRemove(other, bank.link.Id)
	}
	requireStarts(other, bankplaidpb.StartBankLinkResponse_RATE_LIMITED)
	env.clock.Advance(bankplaid.RecentLinkWindow)
	requireStarts(other, bankplaidpb.StartBankLinkResponse_OK)
}

func testServer_CompleteNew(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	require.Empty(t, env.mustList(u))

	ends := env.clock.Now().Add(365 * 24 * time.Hour).Truncate(time.Second)
	key := newKey()
	publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{
		InstitutionID: plaidtest.TANInstitutionID,
		Accounts: []plaidtest.AccountSpec{
			{Name: "Everyday Checking", Mask: "1234"},
			{Name: "Rainy Day", Mask: "98", Subtype: plaid.AccountSubtypeSavings},
		},
	})
	env.plaid.SetConsentExpirationTime(itemID, &ends)
	link := env.requireCompletes(u, key, publicToken, completeOK)

	linkedAt := env.clock.Now()
	require.Equal(t, plaidtest.TANInstitutionID, link.Institution.Id)
	require.Equal(t, plaidtest.TANInstitutionName, link.Institution.Name)
	requireTime(t, linkedAt, link.LinkedAt.AsTime())
	requireTime(t, ends, link.RelinkBy.AsTime())
	requireAction(t, bankplaidpb.BankLink_NONE, link)
	require.Len(t, link.Accounts, 2)
	checking, savings := link.Accounts[0], link.Accounts[1]
	require.Equal(t, []string{"Everyday Checking", "1234", "ACCOUNT_TYPE_CHECKING"}, []string{checking.Name, checking.Mask, checking.AccountType.String()})
	require.Equal(t, []string{"Rainy Day", "98", "ACCOUNT_TYPE_SAVINGS"}, []string{savings.Name, savings.Mask, savings.AccountType.String()})
	require.NotEqual(t, checking.Id.Value, savings.Id.Value)
	requireTime(t, linkedAt, checking.LinkedAt.AsTime())

	requireProtoEqual(t, link, env.mustListOne(u))

	// What is kept: the link, its connection with a token that reads it, and
	// the attempt.
	stored := requireLinked(t, env.store, u.id, 1)[0]
	require.Equal(t, itemID, stored.ItemID)
	requireTime(t, linkedAt, stored.ReadAt)
	connection, err := env.store.GetConnection(env.ctx, itemID)
	require.NoError(t, err)
	requireTime(t, linkedAt, connection.ClaimedAt)
	requireTimePtr(t, ptr(linkedAt.Truncate(time.Second)), connection.ItemCreatedAt)
	require.NotContains(t, string(connection.AccessToken), "access-sandbox")
	accessToken, err := env.tokens.Decrypt(env.ctx, connection.Owner(), connection.AccessToken)
	require.NoError(t, err)
	_, err = env.plaid.NewClient(zap.NewNop()).GetAccounts(env.ctx, accessToken)
	require.NoError(t, err)
	attempt, err := env.store.GetAttempt(env.ctx, u.id, key)
	require.NoError(t, err)
	require.Equal(t, bankplaid.AnswerOK, attempt.Answer)
	require.Equal(t, link.Id.Value, attempt.LinkID[:])
	requireRecentLinks(t, env.store, u.id, linkedAt)
	env.requireLive(itemID)
}

// testServer_CompleteReplays checks that each refusal is remembered: the same
// key is answered the same once nothing would refuse it any more, whatever it
// is sent with, and nothing is asked of anyone.
func testServer_CompleteReplays(t *testing.T, deps serverDeps) {
	for want, arrange := range map[bankplaidpb.CompleteBankLinkResponse_Result]func(env *serverEnv) (testUser, plaidtest.ItemSpec, func()){
		completeDenied: func(env *serverEnv) (testUser, plaidtest.ItemSpec, func()) {
			u := env.newUser()
			env.accounts.setStaff(u.id, false)
			return u, plaidtest.ItemSpec{}, func() { env.accounts.setStaff(u.id, true) }
		},
		completeKycRequired: func(env *serverEnv) (testUser, plaidtest.ItemSpec, func()) {
			u := env.newUnverifiedUser()
			env.startKyc(u)
			return u, plaidtest.ItemSpec{}, func() { require.True(env.t, env.coinbase.Approve(env.customerID(u))) }
		},
		completeLimitReached: func(env *serverEnv) (testUser, plaidtest.ItemSpec, func()) {
			u := env.newUser()
			banks := env.linkBanks(u, bankplaid.MaxBankLinks)
			return u, plaidtest.ItemSpec{InstitutionID: env.newBank()}, func() { env.mustRemove(u, banks[0].link.Id) }
		},
		completeNoEligibleAccounts: func(env *serverEnv) (testUser, plaidtest.ItemSpec, func()) {
			return env.newUser(), creditOnly(""), func() {}
		},
		completeRateLimited: func(env *serverEnv) (testUser, plaidtest.ItemSpec, func()) {
			u := env.newUser()
			env.linkOften(u, bankplaid.MaxRecentLinks)
			return u, plaidtest.ItemSpec{}, func() { env.clock.Advance(bankplaid.RecentLinkWindow) }
		},
		completeInvalidPublicToken: func(env *serverEnv) (testUser, plaidtest.ItemSpec, func()) {
			env.plaid.FailNextOn(exchange, plaid.CodeInvalidPublicToken)
			return env.newUser(), plaidtest.ItemSpec{}, func() {}
		},
	} {
		t.Run(want.String(), func(t *testing.T) {
			env := newServerEnv(t, deps)
			u, spec, lift := arrange(env)
			publicToken, _ := env.plaid.CreatePublicToken(spec)
			key := newKey()
			env.requireCompletes(u, key, publicToken, want)

			lift()
			links, err := env.store.GetLinks(env.ctx, u.id)
			require.NoError(t, err)
			usage, err := env.store.GetUsage(env.ctx, u.id)
			require.NoError(t, err)
			exchanged, asked := env.count("ExchangePublicToken"), env.coinbase.Requests()
			env.clock.Advance(23 * time.Hour)
			other, _ := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
			for _, token := range []string{publicToken, other} {
				env.requireCompletes(u, key, token, want)
			}
			require.Equal(t, exchanged, env.count("ExchangePublicToken"))
			require.Equal(t, asked, env.coinbase.Requests())
			after, err := env.store.GetUsage(env.ctx, u.id)
			require.NoError(t, err)
			require.Equal(t, usage, after)
			requireLinked(t, env.store, u.id, len(links))

			// The key is the caller's own: another user's attempt with it is
			// another attempt. So is one with another key.
			env.requireCompletes(env.newUser(), key, other, completeOK)
			again, _ := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
			env.requireCompletes(u, newKey(), again, completeOK)
		})
	}
}

func testServer_CompleteReplaysLinkAsItIs(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	replay := func(want bankplaidpb.CompleteBankLinkResponse_Result) *bankplaidpb.BankLink {
		t.Helper()
		exchanged, read := env.count("ExchangePublicToken"), env.count("GetAccounts")
		link := env.requireCompletes(u, bank.key, bank.publicToken, want)
		require.Equal(t, exchanged, env.count("ExchangePublicToken"))
		require.Equal(t, read, env.count("GetAccounts"))
		return link
	}
	requireProtoEqual(t, bank.link, replay(completeOK))

	// As it is now, and not only as it was linked, with nothing checked.
	env.plaid.AddAccount(bank.itemID, plaidtest.AccountSpec{Name: "Another"})
	env.block(u)
	env.accounts.setStaff(u.id, false)
	now := env.requireUpdated(u, bank.link.Id)
	require.Len(t, now.Accounts, 2)
	requireProtoEqual(t, now, replay(completeOK))

	env.mustRemove(u, bank.link.Id)
	require.Nil(t, replay(completeInvalidPublicToken))
}

// testServer_CompleteResumes fails a first try at each step, and checks that
// the retry with the same key links the bank, that nothing was disconnected in
// between, and that once the connection is claimed the retry may come after
// the public token has expired.
func testServer_CompleteResumes(t *testing.T, deps serverDeps) {
	plaidFails := func(endpoint, code string) func(*serverEnv) {
		return func(env *serverEnv) { env.plaid.FailNextOn(endpoint, code) }
	}
	plaidLoses := func(endpoint string) func(*serverEnv) {
		return func(env *serverEnv) { env.plaid.LoseNextAnswer(endpoint) }
	}
	fails := func(method string) func(*serverEnv) { return func(env *serverEnv) { env.failNext(method) } }
	loses := func(method string) func(*serverEnv) { return func(env *serverEnv) { env.loseNext(method) } }

	shared := newServerEnv(t, deps)
	for _, tc := range []struct {
		name    string
		fail    func(*serverEnv)
		claimed bool // the connection is the attempt's by then
	}{
		{"attempt not read", fails("GetAttempt"), false},
		{"usage not read", fails("GetUsage"), false},
		{"exchange failed", plaidFails(exchange, plaid.CodeInternalServerError), false},
		{"exchange answer lost", plaidLoses(exchange), false},
		{"not encrypted", fails("Encrypt"), false},
		{"claim failed", fails("ClaimConnection"), false},
		{"claim answer lost", loses("ClaimConnection"), true},
		{"not decrypted", fails("Decrypt"), true},
		{"accounts failed", plaidFails(accountsGet, plaid.CodeInternalServerError), true},
		{"accounts answer lost", plaidLoses(accountsGet), true},
		{"accounts limited", plaidFails(accountsGet, "ACCOUNTS_LIMIT"), true},
		{"bank down", plaidFails(accountsGet, plaid.CodeInstitutionDown), true},
		{"setup wrong", plaidFails(accountsGet, plaid.CodeInvalidAPIKeys), true},
		{"institution failed", plaidFails(institutionsGet, plaid.CodePlannedMaintenance), true},
		{"institution unknown", plaidFails(institutionsGet, plaid.CodeInvalidInstitution), true},
		{"item failed", plaidFails(itemGet, plaid.CodeInternalServerError), true},
		{"item answer lost", plaidLoses(itemGet), true},
		{"item limited", plaidFails(itemGet, "ITEM_GET_LIMIT"), true},
		{"link failed", fails("CompleteLink"), true},
		{"link answer lost", loses("CompleteLink"), true},
	} {
		for _, late := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, late=%t", tc.name, late), func(t *testing.T) {
				env := shared.in(t)
				u := env.newUser()
				publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
				key := newKey()

				tc.fail(env)
				_, err := env.complete(u, key, publicToken)
				requireInternal(t, err)
				env.requireHooksUsed()
				require.False(t, env.plaid.IsItemRemoved(itemID))
				require.Zero(t, env.count("RemoveItem"))
				if late {
					env.clock.Advance(plaidtest.PublicTokenLifetime)
				}

				if late && !tc.claimed {
					env.requireCompletes(u, key, publicToken, completeInvalidPublicToken)
					requireLinked(t, env.store, u.id, 0)
					require.Zero(t, env.count("RemoveItem"))
					return
				}
				link := env.requireCompletes(u, key, publicToken, completeOK)
				requireProtoEqual(t, link, env.mustListOne(u))
				requireLinked(t, env.store, u.id, 1)
				env.requireLive(itemID)
				usage, err := env.store.GetUsage(env.ctx, u.id)
				require.NoError(t, err)
				require.Len(t, usage.RecentLinks, 1)
			})
		}
	}
}

// testServer_CompleteResumesRefusal checks a refusal that was not recorded, or
// was and its answer lost.
func testServer_CompleteResumesRefusal(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()

	publicToken, itemID := env.plaid.CreatePublicToken(creditOnly(""))
	key := newKey()
	env.failNext("RefuseAttempt")
	_, err := env.complete(u, key, publicToken)
	requireInternal(t, err)
	require.False(t, env.plaid.IsItemRemoved(itemID), "the attempt still has the connection")
	requireState(t, env.store, itemID, bankplaid.ConnectionPending)
	env.requireCompletes(u, key, publicToken, completeNoEligibleAccounts)
	env.requireDisconnected(itemID)

	publicToken, itemID = env.plaid.CreatePublicToken(creditOnly(""))
	key = newKey()
	env.loseNext("RefuseAttempt")
	_, err = env.complete(u, key, publicToken)
	requireInternal(t, err)
	env.requireCompletes(u, key, publicToken, completeNoEligibleAccounts)
	env.requireLeftOver(itemID)
	requireRecentLinks(t, env.store, u.id, env.clock.Now(), env.clock.Now())
}

// testServer_CompleteGateLostBeforeResume checks that an attempt is checked
// again when it is resumed, and gives up the connection it had claimed when the
// caller may no longer link a bank. One it had exchanged for and not claimed is
// out of reach by then, and stays at Plaid.
func testServer_CompleteGateLostBeforeResume(t *testing.T, deps serverDeps) {
	for name, tc := range map[string]struct {
		lose func(env *serverEnv, u testUser)
		want bankplaidpb.CompleteBankLinkResponse_Result
	}{
		"blocked":      {func(env *serverEnv, u testUser) { env.block(u) }, completeDenied},
		"not verified": {func(env *serverEnv, u testUser) { env.unverify(u) }, completeKycRequired},
		"not staff":    {func(env *serverEnv, u testUser) { env.accounts.setStaff(u.id, false) }, completeDenied},
	} {
		t.Run(name, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
			key := newKey()
			env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
			_, err := env.complete(u, key, publicToken)
			requireInternal(t, err)
			requireState(t, env.store, itemID, bankplaid.ConnectionPending)

			tc.lose(env, u)
			read := env.count("GetAccounts")
			for range 2 {
				env.requireCompletes(u, key, publicToken, tc.want)
			}
			require.Equal(t, read, env.count("GetAccounts"))
			env.requireDisconnected(itemID)
			requireLinked(t, env.store, u.id, 0)
			requireRecentLinks(t, env.store, u.id, env.clock.Now())
		})

		t.Run(name+", not claimed", func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
			key := newKey()
			env.failNext("ClaimConnection")
			_, err := env.complete(u, key, publicToken)
			requireInternal(t, err)

			tc.lose(env, u)
			env.requireCompletes(u, key, publicToken, tc.want)
			require.Equal(t, 1, env.count("ExchangePublicToken"))
			require.False(t, env.plaid.IsItemRemoved(itemID))
			requireNoConnection(t, env.store, itemID)
		})
	}
}

type completed struct {
	resp *bankplaidpb.CompleteBankLinkResponse
	err  error
}

// completeTogether makes the requests at once, each for its own user, key and
// public token.
func (e *serverEnv) completeTogether(requests ...func() (*bankplaidpb.CompleteBankLinkResponse, error)) []completed {
	out := make([]completed, len(requests))
	var fs []func()
	for i, request := range requests {
		fs = append(fs, func() { out[i].resp, out[i].err = request() })
	}
	together(fs...)
	return out
}

// testServer_CompleteSameKeyAtOnce has two requests with one key and one public
// token meet at each step they share, and checks that both get the one answer.
func testServer_CompleteSameKeyAtOnce(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	for want, spec := range map[bankplaidpb.CompleteBankLinkResponse_Result]plaidtest.ItemSpec{
		completeOK:                 {},
		completeNoEligibleAccounts: creditOnly(""),
	} {
		last := "CompleteLink"
		if want != completeOK {
			last = "RefuseAttempt"
		}
		for _, method := range []string{"ExchangePublicToken", "ClaimConnection", "GetAccounts", last} {
			t.Run(want.String()+" "+method, func(t *testing.T) {
				env := shared.in(t)
				u := env.newUser()
				publicToken, itemID := env.plaid.CreatePublicToken(spec)
				key := newKey()
				request := func() (*bankplaidpb.CompleteBankLinkResponse, error) { return env.complete(u, key, publicToken) }

				env.meetBefore(method, 2)
				var links []*bankplaidpb.BankLink
				for _, got := range env.completeTogether(request, request) {
					links = append(links, requireCompleted(t, got.resp, got.err, want))
				}
				env.requireHooksUsed()
				requireProtoEqual(t, links[0], links[1])
				requireRecentLinks(t, env.store, u.id, env.clock.Now())
				if want == completeOK {
					requireLinked(t, env.store, u.id, 1)
					env.requireLive(itemID)
				} else {
					requireLinked(t, env.store, u.id, 0)
					env.requireDisconnected(itemID)
				}
			})
		}
	}
}

// testServer_CompleteConflict checks a key sent at once with two public
// tokens: one connection is linked, and the other disconnected.
func testServer_CompleteConflict(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	key := newKey()
	tokenA, itemA := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
	tokenB, itemB := env.plaid.CreatePublicToken(plaidtest.ItemSpec{InstitutionID: env.newBank()})

	// The first has exchanged its token when the second runs from start to
	// end.
	env.beforeNext("ClaimConnection", func(context.Context) error {
		env.requireCompletes(u, key, tokenB, completeOK)
		return nil
	})
	link := env.requireCompletes(u, key, tokenA, completeOK)
	env.requireHooksUsed()
	requireProtoEqual(t, link, env.mustListOne(u))
	require.Equal(t, itemB, requireLinked(t, env.store, u.id, 1)[0].ItemID)
	env.requireLive(itemB)
	env.requireDisconnected(itemA)

	// The second fails with the key's connection claimed and unfinished, and
	// the first goes on with that one. Its own cannot be disconnected.
	key = newKey()
	tokenA, itemA = env.plaid.CreatePublicToken(plaidtest.ItemSpec{InstitutionID: env.newBank()})
	tokenB, itemB = env.plaid.CreatePublicToken(plaidtest.ItemSpec{InstitutionID: env.newBank()})
	env.beforeNext("ClaimConnection", func(context.Context) error {
		env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
		_, err := env.complete(u, key, tokenB)
		requireInternal(t, err)
		env.plaid.FailNextOn(itemRemove, plaid.CodeInternalServerError)
		return nil
	})
	env.requireCompletes(u, key, tokenA, completeOK)
	env.requireHooksUsed()
	requireLinked(t, env.store, u.id, 2)
	env.requireLive(itemB)
	require.False(t, env.plaid.IsItemRemoved(itemA))
	env.requireLeftOver(itemA)
}

// testServer_CompleteKeyAnsweredMeanwhile checks a request that finds its
// attempt answered by another one: it answers the same, whatever it had found
// itself.
func testServer_CompleteKeyAnsweredMeanwhile(t *testing.T, deps serverDeps) {
	// refuse has the user refused for the attempt, and then not.
	refuse := func(env *serverEnv, u testUser, key bankplaid.IdempotencyKey, publicToken string) hook {
		return func(context.Context) error {
			env.accounts.setStaff(u.id, false)
			defer env.accounts.setStaff(u.id, true)
			env.requireCompletes(u, key, publicToken, completeDenied)
			return nil
		}
	}
	for _, method := range []string{"ExchangePublicToken", "ClaimConnection", "GetAccounts", "GetInstitution", "GetItem", "CompleteLink"} {
		t.Run("refused before "+method, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			key := newKey()
			publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
			env.beforeNext(method, refuse(env, u, key, publicToken))
			env.requireCompletes(u, key, publicToken, completeDenied)
			env.requireHooksUsed()
			env.requireDisconnected(itemID)
			requireLinked(t, env.store, u.id, 0)
		})
	}

	// Answered by a request with the same public token, which is done with the
	// connection, and has deleted it, when this one claims it. It is the one
	// connection, so it counts once.
	t.Run("same connection refused before ClaimConnection", func(t *testing.T) {
		env := newServerEnv(t, deps)
		u := env.newUser()
		key := newKey()
		publicToken, itemID := env.plaid.CreatePublicToken(creditOnly(env.newBank()))
		env.beforeNext("ClaimConnection", func(context.Context) error {
			env.requireCompletes(u, key, publicToken, completeNoEligibleAccounts)
			env.requireDisconnected(itemID)
			return nil
		})
		env.requireCompletes(u, key, publicToken, completeNoEligibleAccounts)
		env.requireHooksUsed()
		env.requireDisconnected(itemID)
		requireLinked(t, env.store, u.id, 0)
		requireRecentLinks(t, env.store, u.id, env.clock.Now())
	})

	// A resumed attempt, answered just before it looks at the connection it had
	// claimed, which is then gone, being removed, or a link's. It is not read.
	for name, tc := range map[string]struct {
		meanwhile func(env *serverEnv, u testUser, key bankplaid.IdempotencyKey, publicToken string) hook
		want      bankplaidpb.CompleteBankLinkResponse_Result
		reads     int
	}{
		"refused": {refuse, completeDenied, 0},
		"refused, not disconnected": {func(env *serverEnv, u testUser, key bankplaid.IdempotencyKey, publicToken string) hook {
			env.plaid.FailNextOn(itemRemove, plaid.CodeInternalServerError)
			return refuse(env, u, key, publicToken)
		}, completeDenied, 0},
		"linked": {func(env *serverEnv, u testUser, key bankplaid.IdempotencyKey, publicToken string) hook {
			return func(context.Context) error {
				env.requireCompletes(u, key, publicToken, completeOK)
				return nil
			}
		}, completeOK, 1},
	} {
		t.Run("resumed, "+name, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			key := newKey()
			publicToken, _ := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
			env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
			_, err := env.complete(u, key, publicToken)
			requireInternal(t, err)

			read := env.count("GetAccounts")
			env.beforeNext("GetConnection", tc.meanwhile(env, u, key, publicToken))
			env.requireCompletes(u, key, publicToken, tc.want)
			env.requireHooksUsed()
			require.Equal(t, read+tc.reads, env.count("GetAccounts"))
		})
	}

	t.Run("linked before it is refused", func(t *testing.T) {
		env := newServerEnv(t, deps)
		u := env.newUser()
		key := newKey()
		publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
		env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
		_, err := env.complete(u, key, publicToken)
		requireInternal(t, err)

		// The caller is not staff when it is checked, and is when another
		// request links the bank.
		env.beforeNext("RefuseAttempt", func(context.Context) error {
			env.accounts.setStaff(u.id, true)
			env.requireCompletes(u, key, publicToken, completeOK)
			return nil
		})
		env.accounts.setStaff(u.id, false)
		link := env.requireCompletes(u, key, publicToken, completeOK)
		env.requireHooksUsed()
		requireProtoEqual(t, env.mustListOne(u), link)
		env.requireLive(itemID)
	})
}

// testServer_CompleteClaimedMeanwhile checks a request whose own public token is
// of no use, or may not be used any more, while another request with its key has
// claimed a connection: it goes on with that one, and does not give it up.
func testServer_CompleteClaimedMeanwhile(t *testing.T, deps serverDeps) {
	for name, tc := range map[string]struct {
		// late is what makes the public token of the request no good.
		late func(env *serverEnv)
		// other has the request send a public token another attempt has used.
		other bool
		// limited has the other's claim be the last the user may make.
		limited bool
	}{
		"public token expired":    {late: func(env *serverEnv) { env.clock.Advance(plaidtest.PublicTokenLifetime) }},
		"public token of another": {late: func(*serverEnv) {}, other: true},
		"rate limit used up":      {late: func(*serverEnv) {}, limited: true},
	} {
		// setup returns a request that claims a connection in the middle of the
		// other, and fails.
		setup := func(t *testing.T) (env *serverEnv, u testUser, key bankplaid.IdempotencyKey, sent, itemID string) {
			env = newServerEnv(t, deps)
			u = env.newUser()
			key = newKey()
			publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
			sent = publicToken
			if tc.other {
				sent = env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()}).publicToken
			}
			before := "ExchangePublicToken"
			if tc.limited {
				env.linkOften(u, bankplaid.MaxRecentLinks-1)
				before = "GetUsage"
			}
			env.beforeNext(before, func(context.Context) error {
				env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
				_, err := env.complete(u, key, publicToken)
				requireInternal(t, err)
				requireState(t, env.store, itemID, bankplaid.ConnectionPending)
				tc.late(env)
				return nil
			})
			return env, u, key, sent, itemID
		}

		t.Run(name, func(t *testing.T) {
			env, u, key, sent, itemID := setup(t)
			removed := env.count("RemoveItem")
			env.requireCompletes(u, key, sent, completeOK)
			env.requireHooksUsed()
			require.Equal(t, removed, env.count("RemoveItem"))
			env.requireLive(itemID)
		})

		// Not being able to tell is no reason to refuse.
		t.Run(name+", attempt not read again", func(t *testing.T) {
			env, u, key, sent, itemID := setup(t)
			for range 2 { // this request's first, and the other's
				env.beforeNext("GetAttempt", func(context.Context) error { return nil })
			}
			env.failNext("GetAttempt")
			_, err := env.complete(u, key, sent)
			requireInternal(t, err)
			env.requireHooksUsed()
			requireState(t, env.store, itemID, bankplaid.ConnectionPending)
			env.requireCompletes(u, key, sent, completeOK)
			env.requireLive(itemID)
		})
	}
}

// testServer_CompletePublicTokenAgain checks a public token sent under two
// keys, by the one user or by two: whichever request claims the connection
// keeps it, and the other never disconnects it.
func testServer_CompletePublicTokenAgain(t *testing.T, deps serverDeps) {
	for _, sameUser := range []bool{true, false} {
		setup := func(t *testing.T) (env *serverEnv, u, other testUser, publicToken, itemID string) {
			env = newServerEnv(t, deps)
			u = env.newUser()
			other = u
			if !sameUser {
				other = env.newUser()
			}
			publicToken, itemID = env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
			return env, u, other, publicToken, itemID
		}

		t.Run(fmt.Sprintf("after, same user=%t", sameUser), func(t *testing.T) {
			env, u, other, publicToken, itemID := setup(t)
			link := env.requireCompletes(u, newKey(), publicToken, completeOK)
			env.requireCompletes(other, newKey(), publicToken, completeInvalidPublicToken)
			require.Zero(t, env.count("RemoveItem"))
			env.requireLive(itemID)
			requireProtoEqual(t, link, env.mustListOne(u))
			requireRecentLinks(t, env.store, u.id, env.clock.Now())
		})

		t.Run(fmt.Sprintf("while unfinished, same user=%t", sameUser), func(t *testing.T) {
			env, u, other, publicToken, itemID := setup(t)
			key := newKey()
			env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
			_, err := env.complete(u, key, publicToken)
			requireInternal(t, err)
			env.requireCompletes(other, newKey(), publicToken, completeInvalidPublicToken)
			require.Zero(t, env.count("RemoveItem"))
			requireState(t, env.store, itemID, bankplaid.ConnectionPending)
			env.requireCompletes(u, key, publicToken, completeOK)
			env.requireLive(itemID)
		})

		t.Run(fmt.Sprintf("at once, same user=%t", sameUser), func(t *testing.T) {
			env, u, other, publicToken, itemID := setup(t)
			env.meetBefore("ClaimConnection", 2)
			var results []bankplaidpb.CompleteBankLinkResponse_Result
			for _, got := range env.completeTogether(
				func() (*bankplaidpb.CompleteBankLinkResponse, error) {
					return env.complete(u, newKey(), publicToken)
				},
				func() (*bankplaidpb.CompleteBankLinkResponse, error) {
					return env.complete(other, newKey(), publicToken)
				},
			) {
				require.NoError(t, got.err)
				results = append(results, got.resp.Result)
			}
			env.requireHooksUsed()
			require.ElementsMatch(t, []bankplaidpb.CompleteBankLinkResponse_Result{completeOK, completeInvalidPublicToken}, results)
			require.Zero(t, env.count("RemoveItem"))
			env.requireLive(itemID)
		})
	}
}

// testServer_CompletePublicTokenOfUpdate checks that the public token Link
// returns from an update, sent as if a bank had been linked, leaves the link
// and its connection alone.
func testServer_CompletePublicTokenOfUpdate(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	for _, sender := range []testUser{u, env.newUser()} {
		publicToken := env.plaid.CreateUpdatePublicToken(bank.itemID)
		env.requireCompletes(sender, newKey(), publicToken, completeInvalidPublicToken)
	}
	require.Zero(t, env.count("RemoveItem"))
	env.requireLive(bank.itemID)
	requireProtoEqual(t, bank.link, env.mustListOne(u))
}

// testServer_CompleteCarryOver checks a bank linked again: the link stays, on
// the new connection, and the old one is disconnected.
func testServer_CompleteCarryOver(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)

	t.Run("accounts", func(t *testing.T) {
		env := env.in(t)
		for institutionID, kept := range map[string]bool{
			plaidtest.DefaultInstitutionID: false,
			plaidtest.TANInstitutionID:     true,
		} {
			u := env.newUser()
			first := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: institutionID, Accounts: []plaidtest.AccountSpec{{Mask: "0000"}, {Mask: "1111"}}})
			env.clock.Advance(time.Hour)
			second := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: institutionID, Accounts: []plaidtest.AccountSpec{{Mask: "0000"}, {Mask: "2222"}}})

			require.Equal(t, first.link.Id.Value, second.link.Id.Value)
			requireTime(t, first.link.LinkedAt.AsTime(), second.link.LinkedAt.AsTime())
			require.Len(t, second.link.Accounts, 2)
			was, is := first.link.Accounts[0], second.link.Accounts[0]
			require.Equal(t, kept, slices.Equal(was.Id.Value, is.Id.Value))
			require.Equal(t, kept, was.LinkedAt.AsTime().Equal(is.LinkedAt.AsTime()))
			require.Equal(t, "2222", second.link.Accounts[1].Mask)

			requireProtoEqual(t, second.link, env.mustListOne(u))
			requireLinked(t, env.store, u.id, 1)
			env.requireLive(second.itemID)
			env.requireDisconnected(first.itemID)

			// The first request, sent again, is answered with the link too.
			requireProtoEqual(t, second.link, env.requireCompletes(u, first.key, first.publicToken, completeOK))
		}
	})

	t.Run("at the limit", func(t *testing.T) {
		env := env.in(t)
		u := env.newUser()
		banks := env.linkBanks(u, bankplaid.MaxBankLinks)
		again := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: banks[2].link.Institution.Id})
		require.Equal(t, banks[2].link.Id.Value, again.link.Id.Value)
		requireLinked(t, env.store, u.id, bankplaid.MaxBankLinks)
		env.requireDisconnected(banks[2].itemID)
	})

	t.Run("whatever the link needs", func(t *testing.T) {
		env := env.in(t)
		for name, breakLink := range map[string]func(itemID string){
			"broken": func(itemID string) { env.plaid.SetItemError(itemID, plaid.CodeItemLoginRequired) },
			"gone":   env.plaid.RemoveItem,
		} {
			u := env.newUser()
			first := env.linkBank(u, plaidtest.ItemSpec{})
			breakLink(first.itemID)
			if name == "broken" {
				requireAction(t, bankplaidpb.BankLink_RECONNECT, env.requireUpdated(u, first.link.Id))
			}
			second := env.linkBank(u, plaidtest.ItemSpec{})
			require.Equal(t, first.link.Id.Value, second.link.Id.Value)
			requireAction(t, bankplaidpb.BankLink_NONE, second.link)
			env.requireLive(second.itemID)
			env.requireDisconnected(first.itemID)
		}
	})
}

// testServer_CompleteSuperseded checks an attempt finished only after the user
// linked the bank again: the link stays with what they picked last, wherever the
// attempt had stopped, and so whenever it claims its connection.
func testServer_CompleteSuperseded(t *testing.T, deps serverDeps) {
	for name, fail := range map[string]func(env *serverEnv){
		"kyc status not read":  func(env *serverEnv) { env.coinbase.FailNext(1, 503) },
		"exchange failed":      func(env *serverEnv) { env.plaid.FailNextOn(exchange, plaid.CodeInternalServerError) },
		"exchange answer lost": func(env *serverEnv) { env.plaid.LoseNextAnswer(exchange) },
		"not encrypted":        func(env *serverEnv) { env.failNext("Encrypt") },
		"claim failed":         func(env *serverEnv) { env.failNext("ClaimConnection") },
		"claim answer lost":    func(env *serverEnv) { env.loseNext("ClaimConnection") },
		"accounts failed":      func(env *serverEnv) { env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError) },
		"item failed":          func(env *serverEnv) { env.plaid.FailNextOn(itemGet, plaid.CodeInternalServerError) },
		"link failed":          func(env *serverEnv) { env.failNext("CompleteLink") },
		"never arrived":        nil,
	} {
		t.Run(name, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			key := newKey()
			publicToken, late := env.plaid.CreatePublicToken(plaidtest.ItemSpec{Accounts: []plaidtest.AccountSpec{{Name: "Picked first"}}})
			if fail != nil {
				fail(env)
				_, err := env.complete(u, key, publicToken)
				requireInternal(t, err)
				env.requireHooksUsed()
			}

			env.clock.Advance(time.Minute)
			bank := env.linkBank(u, plaidtest.ItemSpec{Accounts: []plaidtest.AccountSpec{{Name: "Picked last"}}})
			env.clock.Advance(time.Minute)
			for range 2 {
				env.requireCompletes(u, key, publicToken, completeInvalidPublicToken)
			}
			env.requireDisconnected(late)
			env.requireLive(bank.itemID)
			requireProtoEqual(t, bank.link, env.mustListOne(u))

			// Linked once more, and so made last, it is carried over.
			last := env.linkBank(u, plaidtest.ItemSpec{})
			require.Equal(t, bank.link.Id.Value, last.link.Id.Value)
			env.requireLive(last.itemID)
			env.requireDisconnected(bank.itemID)
			require.Empty(t, env.logs.FilterMessageSnippet("did not say when").All())
		})
	}

	env := newServerEnv(t, deps)
	u := env.newUser()
	var bank linked

	// The same with no retry, when the other request gets in between.
	key := newKey()
	publicToken, late := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
	env.beforeNext("CompleteLink", func(context.Context) error {
		env.clock.Advance(time.Second)
		bank = env.linkBank(u, plaidtest.ItemSpec{})
		return nil
	})
	env.requireCompletes(u, key, publicToken, completeInvalidPublicToken)
	env.requireHooksUsed()
	env.requireDisconnected(late)
	env.requireLive(bank.itemID)
	requireProtoEqual(t, bank.link, env.mustListOne(u))
}

// testServer_CompleteSupersededNotDated checks connections Plaid does not date:
// where it leaves out when either was made, when they were claimed decides. That
// is right for an attempt that stopped once it had claimed its connection, and
// cannot be for one that had not.
func testServer_CompleteSupersededNotDated(t *testing.T, deps serverDeps) {
	for _, tc := range []struct {
		lateNotDated, lastNotDated bool
	}{{true, true}, {true, false}, {false, true}} {
		for _, claimed := range []bool{true, false} {
			t.Run(fmt.Sprintf("late not dated=%t, last not dated=%t, claimed=%t", tc.lateNotDated, tc.lastNotDated, claimed), func(t *testing.T) {
				env := newServerEnv(t, deps)
				u := env.newUser()
				key := newKey()
				publicToken, late := env.plaid.CreatePublicToken(plaidtest.ItemSpec{NoCreatedAt: tc.lateNotDated})
				if claimed {
					env.loseNext("ClaimConnection")
				} else {
					env.failNext("ClaimConnection")
				}
				_, err := env.complete(u, key, publicToken)
				requireInternal(t, err)
				env.clock.Advance(time.Minute)
				bank := env.linkBank(u, plaidtest.ItemSpec{NoCreatedAt: tc.lastNotDated})
				env.clock.Advance(time.Minute)

				if claimed {
					env.requireCompletes(u, key, publicToken, completeInvalidPublicToken)
					env.requireLive(bank.itemID)
					env.requireDisconnected(late)
				} else {
					env.requireCompletes(u, key, publicToken, completeOK)
					env.requireLive(late)
					env.requireDisconnected(bank.itemID)
				}

				// Each is logged once, when it was to be linked.
				want := []string{}
				if tc.lastNotDated {
					want = append(want, bank.itemID)
				}
				if tc.lateNotDated {
					want = append(want, late)
				}
				got := []string{}
				for _, entry := range env.logs.FilterMessageSnippet("did not say when").FilterLevelExact(zapcore.WarnLevel).All() {
					got = append(got, entry.ContextMap()["item_id"].(string))
				}
				require.Equal(t, want, got)
			})
		}
	}
}

// testServer_CompleteLimitReached checks links completed when others, started
// with it, have left no room.
func testServer_CompleteLimitReached(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	env.linkBanks(u, bankplaid.MaxBankLinks-1)

	tokenA, itemA := env.plaid.CreatePublicToken(plaidtest.ItemSpec{InstitutionID: env.newBank()})
	tokenB, itemB := env.plaid.CreatePublicToken(plaidtest.ItemSpec{InstitutionID: env.newBank()})
	env.meetBefore("CompleteLink", 2)
	got := env.completeTogether(
		func() (*bankplaidpb.CompleteBankLinkResponse, error) { return env.complete(u, newKey(), tokenA) },
		func() (*bankplaidpb.CompleteBankLinkResponse, error) { return env.complete(u, newKey(), tokenB) },
	)
	env.requireHooksUsed()
	require.NoError(t, got[0].err)
	require.NoError(t, got[1].err)
	if got[0].resp.Result != completeOK {
		got[0], got[1] = got[1], got[0]
		itemA, itemB = itemB, itemA
	}
	requireCompleted(t, got[0].resp, nil, completeOK)
	requireCompleted(t, got[1].resp, nil, completeLimitReached)
	env.requireLive(itemA)
	env.requireDisconnected(itemB)
	requireLinked(t, env.store, u.id, bankplaid.MaxBankLinks)

	// What the user shared is judged before how many banks they have.
	publicToken, itemID := env.plaid.CreatePublicToken(creditOnly(env.newBank()))
	env.requireCompletes(u, newKey(), publicToken, completeNoEligibleAccounts)
	env.requireDisconnected(itemID)
	requireLinked(t, env.store, u.id, bankplaid.MaxBankLinks)
}

// testServer_CompleteRateLimited checks that no public token is exchanged, which
// is what Plaid charges for, once the user has made as many connections as
// allowed, whatever came of them and however many times Link was opened before.
func testServer_CompleteRateLimited(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	banks := env.linkBanks(u, bankplaid.MaxBankLinks)

	// All of these are through Link before any is completed, and none can be
	// linked: there is no room.
	refuse := func(want bankplaidpb.CompleteBankLinkResponse_Result) (bankplaid.IdempotencyKey, string) {
		t.Helper()
		publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{InstitutionID: env.newBank()})
		key := newKey()
		env.requireCompletes(u, key, publicToken, want)
		if want == completeLimitReached {
			env.requireDisconnected(itemID)
		} else {
			require.False(t, env.plaid.IsItemRemoved(itemID), "nothing is known of it here")
			requireNoConnection(t, env.store, itemID)
		}
		return key, publicToken
	}
	for range bankplaid.MaxRecentLinks - bankplaid.MaxBankLinks {
		refuse(completeLimitReached)
	}
	require.Equal(t, bankplaid.MaxRecentLinks, env.count("ExchangePublicToken"))
	for range 3 {
		refuse(completeRateLimited)
	}
	require.Equal(t, bankplaid.MaxRecentLinks, env.count("ExchangePublicToken"))
	for _, bank := range banks {
		env.requireLive(bank.itemID)
	}

	// It is one more than allowed, and not the last allowed, that is refused,
	// and not a retry of the last, whose connection has been counted.
	other := env.newUser()
	env.linkOften(other, bankplaid.MaxRecentLinks-1)
	publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{InstitutionID: env.newBank()})
	key := newKey()
	env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
	_, err := env.complete(other, key, publicToken)
	requireInternal(t, err)
	env.requireCompletes(other, newKey(), banks[0].publicToken, completeRateLimited)
	env.requireCompletes(other, key, publicToken, completeOK)
	env.requireLive(itemID)

	// A caller who may not link a bank at all is told that instead.
	env.block(other)
	publicToken, _ = env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
	env.requireCompletes(other, newKey(), publicToken, completeDenied)

	// It passes, for a new attempt.
	env.clock.Advance(bankplaid.RecentLinkWindow)
	env.mustRemove(u, banks[0].link.Id)
	env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
}

func testServer_CompleteEligibility(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	env.plaid.AddForeignInstitution("ins_gb", "British Bank", "GB")
	env.plaid.AddForeignInstitution("ins_ca", "Canadian Bank", "CA")
	checking := plaidtest.AccountSpec{Name: "Checking"}

	for name, tc := range map[string]struct {
		spec      plaidtest.ItemSpec
		itemError string
		want      []string // the names of the accounts linked
	}{
		"british bank":         {spec: plaidtest.ItemSpec{InstitutionID: "ins_gb"}},
		"canadian bank":        {spec: plaidtest.ItemSpec{InstitutionID: "ins_ca"}},
		"no bank":              {spec: plaidtest.ItemSpec{NoInstitution: true}},
		"euros":                {spec: plaidtest.ItemSpec{Accounts: []plaidtest.AccountSpec{{Currency: "EUR"}}}},
		"canadian dollars":     {spec: plaidtest.ItemSpec{Accounts: []plaidtest.AccountSpec{{Currency: "CAD"}}}},
		"credit card only":     {spec: creditOnly("")},
		"money market only":    {spec: plaidtest.ItemSpec{Accounts: []plaidtest.AccountSpec{{Subtype: "money market"}}}},
		"typed numbers":        {spec: plaidtest.ItemSpec{AuthMethod: "INSTANT_MATCH"}},
		"small deposits":       {spec: plaidtest.ItemSpec{AuthMethod: "AUTOMATED_MICRODEPOSITS"}},
		"unknown verification": {spec: plaidtest.ItemSpec{AuthMethod: "SOMETHING_NEW"}},
		"typed numbers, not named": {spec: plaidtest.ItemSpec{NoAuthMethod: true, Accounts: []plaidtest.AccountSpec{
			{VerificationStatus: "database_insights_pass"},
		}}},
		"no accounts":      {itemError: plaid.CodeNoAccounts},
		"no auth accounts": {itemError: plaid.CodeNoAuthAccounts},

		"mixed": {
			spec: plaidtest.ItemSpec{Accounts: []plaidtest.AccountSpec{
				{Name: "Credit", Type: plaid.AccountTypeCredit, Subtype: "credit card"},
				{Name: "Savings", Subtype: plaid.AccountSubtypeSavings},
				{Name: "Euros", Currency: "EUR"},
				checking,
				{Name: "CD", Subtype: "cd"},
				{Name: "Typed", VerificationStatus: "pending_automatic_verification"},
			}},
			want: []string{"Savings", "Checking"},
		},
		"no auth method": {spec: plaidtest.ItemSpec{NoAuthMethod: true, Accounts: []plaidtest.AccountSpec{checking}}, want: []string{"Checking"}},
	} {
		t.Run(name, func(t *testing.T) {
			env := env.in(t)
			u := env.newUser()
			publicToken, itemID := env.plaid.CreatePublicToken(tc.spec)
			if tc.itemError != "" {
				env.plaid.SetItemError(itemID, tc.itemError)
			}
			if tc.want == nil {
				env.requireCompletes(u, newKey(), publicToken, completeNoEligibleAccounts)
				env.requireDisconnected(itemID)
				requireLinked(t, env.store, u.id, 0)
			} else {
				link := env.requireCompletes(u, newKey(), publicToken, completeOK)
				var got []string
				for _, a := range link.Accounts {
					got = append(got, a.Name)
				}
				require.Equal(t, tc.want, got)
			}
			requireRecentLinks(t, env.store, u.id, env.clock.Now())
		})
	}
	logged := env.logs.FilterMessageSnippet("no auth method").All()
	require.Len(t, logged, 1, "an item with none is taken, and logged")
	require.Equal(t, zapcore.WarnLevel, logged[0].Level)
}

// testServer_CompleteNoEligibleReadsLinkAgain checks that when a bank was
// linked again to no effect, the link there shows at once that it broke.
func testServer_CompleteNoEligibleReadsLinkAgain(t *testing.T, deps serverDeps) {
	setup := func(t *testing.T) (*serverEnv, testUser, linked, linked) {
		env := newServerEnv(t, deps)
		u := env.newUser()
		bank := env.linkBank(u, plaidtest.ItemSpec{})
		env.clock.Advance(time.Second)
		other := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
		env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
		env.plaid.SetItemError(other.itemID, plaid.CodeItemLoginRequired)
		return env, u, bank, other
	}

	t.Run("at the bank", func(t *testing.T) {
		env, u, bank, _ := setup(t)
		publicToken, _ := env.plaid.CreatePublicToken(creditOnly(""))
		env.requireCompletes(u, newKey(), publicToken, completeNoEligibleAccounts)
		links := env.mustList(u)
		requireAction(t, bankplaidpb.BankLink_RECONNECT, links[0])
		requireProtoEqual(t, bank.link.Accounts[0], links[0].Accounts[0])
		requireAction(t, bankplaidpb.BankLink_NONE, links[1])
		env.requireLive(bank.itemID)
	})

	t.Run("bank not known", func(t *testing.T) {
		env, u, _, _ := setup(t)
		publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
		env.plaid.SetItemError(itemID, plaid.CodeNoAccounts)
		env.requireCompletes(u, newKey(), publicToken, completeNoEligibleAccounts)
		for _, link := range env.mustList(u) {
			requireAction(t, bankplaidpb.BankLink_RECONNECT, link)
		}
	})

	for _, method := range []string{"GetLinks", "RecordRead"} {
		t.Run("best effort, failing "+method, func(t *testing.T) {
			env, u, bank, _ := setup(t)
			publicToken, _ := env.plaid.CreatePublicToken(creditOnly(""))
			env.failNext(method)
			env.requireCompletes(u, newKey(), publicToken, completeNoEligibleAccounts)
			env.requireHooksUsed()
			env.requireLive(bank.itemID)
		})
	}

	t.Run("gone", func(t *testing.T) {
		env, u, bank, other := setup(t)
		env.plaid.RemoveItem(bank.itemID)
		publicToken, _ := env.plaid.CreatePublicToken(creditOnly(""))
		env.requireCompletes(u, newKey(), publicToken, completeNoEligibleAccounts)
		require.Equal(t, other.link.Id.Value, env.mustListOne(u).Id.Value)
		requireNoConnection(t, env.store, bank.itemID)
	})
}

// testServer_CompleteText checks that what Plaid gives is made to fit: as many
// accounts as a link holds, and names and masks of any length.
func testServer_CompleteText(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()

	accounts := []plaidtest.AccountSpec{
		{Name: strings.Repeat("銀", 257), Mask: "0012345"},
		{Name: strings.Repeat("é", 256), Mask: "é銀行é"},
		{Name: "Short", OfficialName: "Official", Mask: "é銀行éX"},
	}
	for len(accounts) < bankplaid.MaxAccountsPerLink+4 {
		accounts = append(accounts, plaidtest.AccountSpec{Name: fmt.Sprintf("Account %d", len(accounts))})
	}
	env.plaid.AddInstitution("ins_long", strings.Repeat("é", 300), false)
	bank := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: "ins_long", Accounts: accounts})

	require.Equal(t, strings.Repeat("é", 256), bank.link.Institution.Name)
	require.Len(t, bank.link.Accounts, bankplaid.MaxAccountsPerLink)
	require.Equal(t, strings.Repeat("銀", 256), bank.link.Accounts[0].Name)
	require.Equal(t, "2345", bank.link.Accounts[0].Mask)
	require.Equal(t, strings.Repeat("é", 256), bank.link.Accounts[1].Name)
	require.Equal(t, "é銀行é", bank.link.Accounts[1].Mask)
	require.Equal(t, "Short", bank.link.Accounts[2].Name)
	require.Equal(t, "銀行éX", bank.link.Accounts[2].Mask)
	require.Equal(t, "Account 15", bank.link.Accounts[15].Name)

	// A later read makes it fit the same way.
	requireProtoEqual(t, bank.link, env.requireUpdated(u, bank.link.Id))

	env.plaid.AddInstitution("ins_unnamed", "", false)
	unnamed := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: "ins_unnamed"})
	require.Equal(t, "ins_unnamed", unnamed.link.Institution.Name)
}

// testServer_CompleteSlowRead checks that a link is as old as the read it was
// made from was when it started: what the user changed while it was under way
// is not taken for seen.
func testServer_CompleteSlowRead(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
	started := env.clock.Now()
	env.afterNext("GetAccounts", func(context.Context) error {
		env.clock.Advance(time.Minute)
		env.plaid.AddAccount(itemID, plaidtest.AccountSpec{Name: "Added"})
		return nil
	})
	link := env.requireCompletes(u, newKey(), publicToken, completeOK)
	env.requireHooksUsed()
	require.Len(t, link.Accounts, 1)
	requireTime(t, started, requireLinked(t, env.store, u.id, 1)[0].ReadAt)
	require.Len(t, env.mustListOne(u).Accounts, 2, "a minute old already, so it is read again")
}

// goneAway returns a context and a hook that ends it, and then waits for the
// server to know: from then on the request's context is over on its side too.
func (e *serverEnv) goneAway() (context.Context, hook) {
	ctx, cancel := context.WithCancel(e.ctx)
	e.t.Cleanup(cancel)
	return ctx, func(context.Context) error {
		call := e.calls.current()
		cancel()
		select {
		case <-call.ctx.Done():
			return nil
		case <-time.After(10 * time.Second):
			return errors.New("the server did not notice the client going away")
		}
	}
}

// requireServerDone waits for the server to be done with the last call, and
// returns what it answered the client that had gone.
func (e *serverEnv) requireServerDone() error {
	e.t.Helper()
	return e.requireDone(e.calls.current())
}

// requireDone is requireServerDone for a call that may not be the last.
func (e *serverEnv) requireDone(call *recordedCall) error {
	e.t.Helper()
	select {
	case <-call.done:
		return call.err
	case <-time.After(10 * time.Second):
		require.FailNow(e.t, "the server is still at it")
		return nil
	}
}

// withinNext is whether a context ends by itself in d or less, and not at once.
func withinNext(ctx context.Context, d time.Duration) bool {
	deadline, ok := ctx.Deadline()
	left := time.Until(deadline)
	return ok && left > d/2 && left <= d
}

// testServer_CompleteClientGone has the client go away at each step from the
// exchange on, and checks that the bank is linked all the same, and the
// connection it replaces disconnected.
func testServer_CompleteClientGone(t *testing.T, deps serverDeps) {
	for _, method := range []string{"ExchangePublicToken", "Encrypt", "ClaimConnection", "GetAccounts", "GetInstitution", "GetItem", "CompleteLink"} {
		t.Run(method, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			first := env.linkBank(u, plaidtest.ItemSpec{})
			publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
			key := newKey()

			ctx, leave := env.goneAway()
			env.beforeNext(method, leave)
			_, err := env.completeIn(ctx, u, key, publicToken)
			require.Equal(t, codes.Canceled, status.Code(err))
			require.NoError(t, env.requireServerDone())
			env.requireHooksUsed()

			requireLinked(t, env.store, u.id, 1)
			env.requireLive(itemID)
			env.requireDisconnected(first.itemID)
			env.requireCompletes(u, key, publicToken, completeOK)
		})
	}

	// So is a connection given up.
	t.Run("refused", func(t *testing.T) {
		env := newServerEnv(t, deps)
		u := env.newUser()
		publicToken, itemID := env.plaid.CreatePublicToken(creditOnly(""))
		ctx, leave := env.goneAway()
		env.beforeNext("RefuseAttempt", leave)
		_, err := env.completeIn(ctx, u, newKey(), publicToken)
		require.Equal(t, codes.Canceled, status.Code(err))
		require.NoError(t, env.requireServerDone())
		env.requireDisconnected(itemID)
	})

	// It does not go on for good, and what failed meanwhile is logged, with
	// nobody there to retry it.
	t.Run("bounded", func(t *testing.T) {
		env := newServerEnv(t, deps)
		u := env.newUser()
		publicToken, _ := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
		ctx, leave := env.goneAway()
		env.beforeNext("ExchangePublicToken", leave)
		var bounded bool
		env.beforeNext("GetAccounts", func(ctx context.Context) error {
			bounded = withinNext(ctx, time.Minute)
			return context.DeadlineExceeded
		})
		_, err := env.completeIn(ctx, u, newKey(), publicToken)
		require.Equal(t, codes.Canceled, status.Code(err))
		require.Equal(t, codes.Canceled, status.Code(env.requireServerDone()))
		env.requireHooksUsed()
		require.True(t, bounded)
		require.Len(t, env.logs.FilterMessageSnippet("Failed to link bank").All(), 1)
	})

	// Before the exchange there is nothing to lose.
	t.Run("before the exchange", func(t *testing.T) {
		env := newServerEnv(t, deps)
		u := env.newUser()
		publicToken, _ := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
		ctx, leave := env.goneAway()
		env.beforeNext("GetAttempt", func(ctx context.Context) error {
			if err := leave(ctx); err != nil {
				return err
			}
			return ctx.Err()
		})
		_, err := env.completeIn(ctx, u, newKey(), publicToken)
		require.Equal(t, codes.Canceled, status.Code(err))
		require.Equal(t, codes.Canceled, status.Code(env.requireServerDone()))
		require.Zero(t, env.count("ExchangePublicToken"))
		require.Empty(t, env.logs.FilterMessageSnippet("Failed to").All(), "a caller who left is no failure")
	})
}

// testServer_CompleteLostConnectionLogged checks that a connection exchanged for
// and not claimed leaves its Item ID in the log, whatever became of the caller:
// nothing else tells of it.
func testServer_CompleteLostConnectionLogged(t *testing.T, deps serverDeps) {
	for _, method := range []string{"Encrypt", "ClaimConnection"} {
		for name, tc := range map[string]struct {
			// ended is how the request's context ended before the call failed
			// with err, nil for not at all.
			ended error
			err   error
			code  codes.Code
		}{
			"waiting":                {nil, errInjected, codes.Internal},
			"gone":                   {context.Canceled, errInjected, codes.Canceled},
			"gone, and timed out":    {context.Canceled, context.DeadlineExceeded, codes.Canceled},
			"out of time":            {context.DeadlineExceeded, errInjected, codes.DeadlineExceeded},
			"out of time, both ways": {context.DeadlineExceeded, context.DeadlineExceeded, codes.DeadlineExceeded},
		} {
			t.Run(method+" "+name, func(t *testing.T) {
				env := newServerEnv(t, deps)
				u := env.newUser()
				publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})

				ctx, leave := env.goneAway()
				pass := func() {}
				if tc.ended == context.DeadlineExceeded {
					pass = env.calls.deadlineOnDemand()
				}
				env.beforeNext(method, func(hookCtx context.Context) error {
					pass()
					if tc.ended == context.Canceled {
						if err := leave(hookCtx); err != nil {
							return err
						}
					}
					return fmt.Errorf("the call: %w", tc.err)
				})
				_, err := env.completeIn(ctx, u, newKey(), publicToken)
				require.Equal(t, tc.code, status.Code(err))
				require.Equal(t, tc.code, status.Code(env.requireServerDone()))
				env.requireHooksUsed()
				if tc.ended != nil {
					require.Equal(t, tc.ended, env.calls.current().ctx.Err())
				}

				requireNoConnection(t, env.store, itemID)
				logged := env.logs.FilterMessageSnippet("Failed to link bank").FilterLevelExact(zapcore.WarnLevel).All()
				require.Len(t, logged, 1)
				require.Contains(t, logged[0].ContextMap()["error"], itemID)
				require.Equal(t, model.UserIDString(u.id), logged[0].ContextMap()["user_id"])
			})
		}
	}
}

// testServer_CompleteDisconnectFails fails the disconnecting of a connection
// replaced, or given up, at each step, and checks that the answer stands and
// the connection is left to be cleaned up.
func testServer_CompleteDisconnectFails(t *testing.T, deps serverDeps) {
	for name, tc := range map[string]struct {
		fail    func(*serverEnv)
		removed bool // at Plaid
	}{
		"plaid fails":       {func(env *serverEnv) { env.plaid.FailNextOn(itemRemove, plaid.CodeInternalServerError) }, false},
		"plaid limits":      {func(env *serverEnv) { env.plaid.FailNextOn(itemRemove, "RATE_LIMIT") }, false},
		"plaid answer lost": {func(env *serverEnv) { env.plaid.LoseNextAnswer(itemRemove) }, true},
		"not deleted here":  {func(env *serverEnv) { env.failNext("DeleteConnection") }, true},
		"not decrypted": {func(env *serverEnv) {
			env.beforeNext("RemoveItem", func(context.Context) error { return bankplaid.ErrTokenUnreadable })
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			first := env.linkBank(u, plaidtest.ItemSpec{})

			tc.fail(env)
			second := env.linkBank(u, plaidtest.ItemSpec{})
			env.requireHooksUsed()
			env.requireLive(second.itemID)
			require.Equal(t, tc.removed, env.plaid.IsItemRemoved(first.itemID))
			env.requireLeftOver(first.itemID)

			tc.fail(env)
			publicToken, itemID := env.plaid.CreatePublicToken(creditOnly(env.newBank()))
			env.requireCompletes(u, newKey(), publicToken, completeNoEligibleAccounts)
			env.requireHooksUsed()
			require.Equal(t, tc.removed, env.plaid.IsItemRemoved(itemID))
			env.requireLeftOver(itemID)

			require.Len(t, env.logs.FilterMessageSnippet("left to be cleaned up").FilterLevelExact(zapcore.WarnLevel).All(), 2)
			requireLinked(t, env.store, u.id, 1)
		})
	}
}

// codeKind is what the server makes of one of Plaid's error codes.
type codeKind int

const (
	codeSaysNothing codeKind = iota // about the link
	codeGone
	codeNoAccounts
	codeBankDown
	codeReconnect
	codeFixAtBank
	codeRemove
)

// codeKinds is every code the fake knows, the ones that say nothing about a link
// included, so that a code added to the fake has to be given one.
var codeKinds = map[string]codeKind{
	plaid.CodeItemNotFound:                 codeGone,
	plaid.CodeItemConcurrentlyDeleted:      codeGone,
	plaid.CodeNoAccounts:                   codeNoAccounts,
	plaid.CodeNoAuthAccounts:               codeNoAccounts,
	plaid.CodeInstitutionDown:              codeBankDown,
	plaid.CodeInstitutionNotResponding:     codeBankDown,
	plaid.CodeInstitutionNotAvailable:      codeBankDown,
	plaid.CodeItemLoginRequired:            codeReconnect,
	plaid.CodeUserPermissionRevoked:        codeReconnect,
	plaid.CodeAccessNotGranted:             codeReconnect,
	"MFA_NOT_SUPPORTED":                    codeReconnect, // an ITEM_ERROR the server does not name
	plaid.CodeItemLocked:                   codeFixAtBank,
	plaid.CodePasswordResetRequired:        codeFixAtBank,
	plaid.CodeUserSetupRequired:            codeFixAtBank,
	plaid.CodeItemNotSupported:             codeRemove,
	plaid.CodeInstitutionNoLongerSupported: codeRemove,

	plaid.CodeInvalidPublicToken:              codeSaysNothing,
	plaid.CodeInvalidAccessToken:              codeSaysNothing,
	plaid.CodeInvalidAccountID:                codeSaysNothing,
	plaid.CodeInvalidInstitution:              codeSaysNothing,
	plaid.CodeInvalidWebhookVerificationKeyID: codeSaysNothing,
	plaid.CodeProductNotReady:                 codeSaysNothing,
	plaid.CodeProductNotEnabled:               codeSaysNothing,
	plaid.CodeProductsNotSupported:            codeSaysNothing,
	plaid.CodeInvalidAPIKeys:                  codeSaysNothing,
	plaid.CodeInvalidProduct:                  codeSaysNothing,
	plaid.CodeInvalidLinkCustomization:        codeSaysNothing,
	plaid.CodeUnauthorizedEnvironment:         codeSaysNothing,
	plaid.CodeUnauthorizedRouteAccess:         codeSaysNothing,
	plaid.CodeInstitutionRegistrationRequired: codeSaysNothing,
	"UNSUPPORTED_RESPONSE":                    codeSaysNothing,
	plaid.CodeCreditsExhausted:                codeSaysNothing,
	plaid.CodeTrialConnectionLimit:            codeSaysNothing,
	"RATE_LIMIT":                              codeSaysNothing,
	"ITEM_GET_LIMIT":                          codeSaysNothing,
	"ACCOUNTS_LIMIT":                          codeSaysNothing,
	plaid.CodeInvalidField:                    codeSaysNothing,
	plaid.CodeInvalidConfiguration:            codeSaysNothing,
	plaid.CodeIncompatibleAPIVersion:          codeSaysNothing,
	"MISSING_FIELDS":                          codeSaysNothing,
	"UNKNOWN_FIELDS":                          codeSaysNothing,
	"NOT_FOUND":                               codeSaysNothing,
	plaid.CodeInternalServerError:             codeSaysNothing,
	plaid.CodePlannedMaintenance:              codeSaysNothing,
}

// testServer_ErrorCodes answers each RPC with each of Plaid's error codes the
// fake knows, and checks what the user is told. Above all, a mistake in
// Flipcash's setup is never theirs to repair.
func testServer_ErrorCodes(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	client := env.plaid.NewClient(zap.NewNop())

	for _, code := range plaidtest.ErrorCodes() {
		kind, ok := codeKinds[code]
		require.True(t, ok, "no expectation for %s", code)
		env.plaid.FailNext(code)
		if _, err := client.GetItem(env.ctx, "access-sandbox-0"); plaid.IsConfigError(err) || plaid.IsRateLimited(err) {
			require.Equal(t, codeSaysNothing, kind, "%s is not the user's", code)
		}

		t.Run(code, func(t *testing.T) {
			env := env.in(t)
			u := env.newUser()
			ends := env.clock.Now().Add(365 * 24 * time.Hour).Truncate(time.Second)
			key := newKey()
			publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
			env.plaid.SetConsentExpirationTime(itemID, &ends)

			// CompleteBankLink, whose public token is exchanged and whose
			// connection is read twice: what stops it for good is an answer,
			// and what may pass is not.
			if code != plaid.CodeInvalidPublicToken {
				env.plaid.FailNextOn(exchange, code)
				_, err := env.complete(u, key, publicToken)
				requireInternal(t, err)
			}
			for _, read := range []string{accountsGet, itemGet} {
				env.plaid.FailNextOn(read, code)
				resp, err := env.complete(u, key, publicToken)
				switch kind {
				case codeNoAccounts:
					requireCompleted(t, resp, err, completeNoEligibleAccounts)
				case codeGone, codeReconnect, codeFixAtBank, codeRemove:
					requireCompleted(t, resp, err, completeInvalidPublicToken)
				default:
					requireInternal(t, err)
					requireState(t, env.store, itemID, bankplaid.ConnectionPending)
					continue
				}
				env.requireDisconnected(itemID)
				key = newKey()
				publicToken, itemID = env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
				env.plaid.SetConsentExpirationTime(itemID, &ends)
			}
			link := env.requireCompletes(u, key, publicToken, completeOK)

			// StartBankLink, where nothing is the user's.
			env.plaid.FailNextOn(linkTokenCreate, code)
			_, err := env.startLink(u)
			requireInternal(t, err)

			// StartBankUpdate.
			if kind != codeGone {
				env.plaid.FailNextOn(linkTokenCreate, code)
				update, err := env.startUpdate(u, link.Id)
				switch kind {
				case codeSaysNothing, codeBankDown:
					requireInternal(t, err)
				default:
					require.NoError(t, err)
					require.Equal(t, bankplaidpb.StartBankUpdateResponse_UPDATE_UNAVAILABLE, update.Result)
					require.Empty(t, update.LinkToken)
				}
				requireProtoEqual(t, link, env.mustListOne(u))
			}

			// ListBankLinks, and CompleteBankUpdate, which differs only in
			// having to have an answer.
			env.clock.Advance(time.Minute)
			env.plaid.FailNextOn(accountsGet, code)
			listed := env.mustList(u)
			if kind == codeGone {
				require.Empty(t, listed)
				requireNoConnection(t, env.store, itemID)
				return
			}
			require.Len(t, listed, 1)
			want := proto.Clone(link).(*bankplaidpb.BankLink)
			switch kind {
			case codeSaysNothing, codeBankDown:
				want.NextAction = bankplaidpb.BankLink_TRY_LATER
			case codeNoAccounts:
				want.NextAction = bankplaidpb.BankLink_CHOOSE_ACCOUNT
				want.Accounts = nil
			case codeReconnect:
				want.NextAction = bankplaidpb.BankLink_RECONNECT
			case codeFixAtBank:
				want.NextAction = bankplaidpb.BankLink_FIX_AT_BANK
			case codeRemove:
				want.NextAction = bankplaidpb.BankLink_REMOVE
			}
			requireProtoEqual(t, want, listed[0])

			// GetBankLink, which reads as ListBankLinks does.
			env.clock.Advance(time.Minute)
			env.plaid.FailNextOn(accountsGet, code)
			requireProtoEqual(t, want, env.mustGetLink(u, link.Id))

			env.plaid.FailNextOn(accountsGet, code)
			if kind == codeSaysNothing {
				_, err := env.completeUpdate(u, link.Id)
				requireInternal(t, err)
			} else {
				requireProtoEqual(t, want, env.requireUpdated(u, link.Id))
			}

			// RemoveBankLink, which nothing but a link gone excuses.
			env.plaid.FailNextOn(itemRemove, code)
			_, err = env.remove(u, link.Id)
			requireInternal(t, err)
			env.requireLive(itemID)
			healthy := env.requireUpdated(u, link.Id)
			requireAction(t, bankplaidpb.BankLink_NONE, healthy)
			env.mustRemove(u, link.Id)
		})
	}
}

func testServer_ListOrder(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	banks := env.linkBanks(u, bankplaid.MaxBankLinks)
	// Linking a bank again does not move it.
	env.linkBank(u, plaidtest.ItemSpec{InstitutionID: banks[0].link.Institution.Id})

	// Every one is read at once: none goes on before the rest have started.
	env.clock.Advance(time.Minute)
	env.meetBefore("GetAccounts", len(banks))
	listed := env.mustList(u)
	env.requireHooksUsed()
	require.Len(t, listed, len(banks))
	for i, bank := range banks {
		require.Equal(t, bank.link.Id.Value, listed[i].Id.Value)
		requireAction(t, bankplaidpb.BankLink_NONE, listed[i])
	}
}

func testServer_ListFreshness(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	// listed lists the link and checks whether it was read for it.
	listed := func(read bool) *bankplaidpb.BankLink {
		t.Helper()
		before := env.count("GetAccounts")
		link := env.mustListOne(u)
		require.Equal(t, read, env.count("GetAccounts") == before+1)
		require.LessOrEqual(t, env.count("GetAccounts"), before+1)
		return link
	}

	listed(false)
	env.clock.Advance(time.Minute - 1)
	listed(false)
	env.clock.Advance(1)
	listed(true)
	listed(false)

	// A link to try later is read again however recently it was tried, until
	// there is an answer, and one Plaid reported a problem with is not.
	for _, code := range []string{"ACCOUNTS_LIMIT", plaid.CodeInstitutionDown} {
		env.clock.Advance(time.Minute)
		for range 2 {
			env.plaid.FailNextOn(accountsGet, code)
			link := listed(true)
			requireAction(t, bankplaidpb.BankLink_TRY_LATER, link)
			require.Len(t, link.Accounts, 1)
		}
		requireAction(t, bankplaidpb.BankLink_NONE, listed(true))
		listed(false)
	}
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	env.clock.Advance(time.Minute)
	requireAction(t, bankplaidpb.BankLink_RECONNECT, listed(true))
	requireAction(t, bankplaidpb.BankLink_RECONNECT, listed(false))

	// An update reads it at once, and that counts.
	env.plaid.ClearItemError(bank.itemID)
	requireAction(t, bankplaidpb.BankLink_NONE, env.requireUpdated(u, bank.link.Id))
	requireAction(t, bankplaidpb.BankLink_NONE, listed(false))
}

// testServer_ListSlowPlaid checks that a link Plaid does not answer about in
// time is listed to be tried later, and holds up no other.
func testServer_ListSlowPlaid(t *testing.T, deps serverDeps) {
	t.Run("times out", func(t *testing.T) {
		env := newServerEnv(t, deps, bankplaid.WithReadTimeout(50*time.Millisecond))
		u := env.newUser()
		slow := env.linkBank(u, plaidtest.ItemSpec{})
		env.clock.Advance(time.Minute)
		other := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})

		for _, method := range []string{"GetAccounts", "Decrypt"} {
			env.beforeNext(method, func(ctx context.Context) error {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(10 * time.Second):
					return nil
				}
			})
			links := env.mustList(u)
			env.requireHooksUsed()
			require.Len(t, links, 2)
			requireAction(t, bankplaidpb.BankLink_TRY_LATER, links[0])
			require.Len(t, links[0].Accounts, 1)
			requireProtoEqual(t, other.link, links[1])
		}
		stored, err := env.store.GetLink(env.ctx, u.id, bankplaid.LinkID(slow.link.Id.Value))
		require.NoError(t, err)
		require.True(t, stored.Unreachable)
		require.Len(t, env.logs.FilterMessageSnippet("Got no answer from plaid").FilterLevelExact(zapcore.WarnLevel).All(), 2)
	})

	t.Run("after ten seconds", func(t *testing.T) {
		env := newServerEnv(t, deps)
		u := env.newUser()
		env.linkBank(u, plaidtest.ItemSpec{})
		env.clock.Advance(time.Minute)
		env.beforeNext("GetAccounts", func(ctx context.Context) error {
			if !withinNext(ctx, 10*time.Second) {
				return errInjected
			}
			return nil
		})
		requireAction(t, bankplaidpb.BankLink_NONE, env.mustListOne(u))
		env.requireHooksUsed()
	})
}

// testServer_ListClientGone checks that a caller who stops waiting is not taken
// for Plaid giving no answer.
func testServer_ListClientGone(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	env.clock.Advance(time.Minute)

	ctx, leave := env.goneAway()
	env.beforeNext("GetAccounts", leave)
	_, err := env.listIn(ctx, u)
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Equal(t, codes.Canceled, status.Code(env.requireServerDone()))
	env.requireHooksUsed()

	stored, err := env.store.GetLink(env.ctx, u.id, bankplaid.LinkID(bank.link.Id.Value))
	require.NoError(t, err)
	require.False(t, stored.Unreachable)
	require.EqualValues(t, 1, stored.Version)
	require.Empty(t, env.logs.FilterMessageSnippet("Failed to").All())
	require.Empty(t, env.logs.FilterMessageSnippet("Got no answer").All())
}

// testServer_GetLink checks that a link is got as it is listed: read from
// Plaid when it would be for a list, and answered OK when Plaid gives no answer
// about it. What a link gone or not the caller's is answered is in
// testServer_GoneAtPlaid and testServer_NotTheirs.
func testServer_GetLink(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
	env.clock.Advance(time.Second)
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	// got gets the link and checks whether it was read for it, and no other:
	// each read decrypts the token once, whatever comes of it.
	got := func(read bool) *bankplaidpb.BankLink {
		t.Helper()
		before := env.count("Decrypt")
		link := env.mustGetLink(u, bank.link.Id)
		reads := 0
		if read {
			reads = 1
		}
		require.Equal(t, before+reads, env.count("Decrypt"))
		return link
	}

	// What Flipcash last learned while it is fresh, and read again after.
	requireProtoEqual(t, bank.link, got(false))
	env.clock.Advance(time.Minute - 1)
	requireProtoEqual(t, bank.link, got(false))
	env.plaid.AddAccount(bank.itemID, plaidtest.AccountSpec{Name: "Added"})
	env.clock.Advance(1)
	link := got(true)
	require.Len(t, link.Accounts, 2)
	requireProtoEqual(t, link, got(false))
	requireProtoEqual(t, link, env.mustList(u)[1])

	// One with no answer from Plaid, or a bank that is down, is TRY_LATER, with
	// what it held; it is read again however recently it was, until there is
	// one.
	env.clock.Advance(time.Minute)
	for _, fail := range []func(){
		func() { env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError) },
		func() { env.failNext("Decrypt") },
		func() { env.plaid.FailNextOn(accountsGet, plaid.CodeInstitutionDown) },
	} {
		fail()
		unreadable := got(true)
		requireAction(t, bankplaidpb.BankLink_TRY_LATER, unreadable)
		unreadable.NextAction = link.NextAction
		requireProtoEqual(t, link, unreadable)
	}
	requireProtoEqual(t, link, got(true))
	requireProtoEqual(t, link, got(false))
	require.Len(t, env.logs.FilterMessageSnippet("Got no answer from plaid").FilterLevelExact(zapcore.WarnLevel).All(), 2)
}

// testServer_NextActions follows a link through what time and the user do to
// it. What Plaid's errors do is testServer_ErrorCodes'.
func testServer_NextActions(t *testing.T, deps serverDeps) {
	const day = 24 * time.Hour
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	require.Nil(t, bank.link.RelinkBy)
	requireAction(t, bankplaidpb.BankLink_NONE, bank.link)

	ends := env.clock.Now().Add(15 * day).Truncate(time.Second)
	env.plaid.SetConsentExpirationTime(bank.itemID, &ends)
	link := env.requireUpdated(u, bank.link.Id)
	requireAction(t, bankplaidpb.BankLink_NONE, link)
	requireTime(t, ends, link.RelinkBy.AsTime())

	env.clock.Advance(day)
	link = env.mustListOne(u)
	requireAction(t, bankplaidpb.BankLink_RENEW, link)
	requireTime(t, ends, link.RelinkBy.AsTime())

	// Renewed.
	renewed := ends.Add(365 * day)
	env.plaid.SetConsentExpirationTime(bank.itemID, &renewed)
	link = env.requireUpdated(u, bank.link.Id)
	requireAction(t, bankplaidpb.BankLink_NONE, link)
	requireTime(t, renewed, link.RelinkBy.AsTime())

	// Not renewed, this time.
	env.clock.Advance(365*day + 14*day)
	link = env.mustListOne(u)
	requireAction(t, bankplaidpb.BankLink_RECONNECT, link)
	requireTime(t, renewed, link.RelinkBy.AsTime())
	require.Len(t, link.Accounts, 1)

	// A failed read does not forget when it ends.
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	link = env.requireUpdated(u, bank.link.Id)
	requireAction(t, bankplaidpb.BankLink_RECONNECT, link)
	requireTime(t, renewed, link.RelinkBy.AsTime())
}

// testServer_AccountsInLine checks that a link's accounts follow what the user
// shares, by an update or a later list, and keep their IDs when they can.
func testServer_AccountsInLine(t *testing.T, deps serverDeps) {
	for name, read := range map[string]func(env *serverEnv, u testUser, id *bankplaidpb.BankLinkId) *bankplaidpb.BankLink{
		"update": func(env *serverEnv, u testUser, id *bankplaidpb.BankLinkId) *bankplaidpb.BankLink {
			return env.requireUpdated(u, id)
		},
		"list": func(env *serverEnv, u testUser, _ *bankplaidpb.BankLinkId) *bankplaidpb.BankLink {
			return env.mustListOne(u)
		},
	} {
		t.Run(name, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{
				InstitutionID: plaidtest.TANInstitutionID,
				Accounts:      []plaidtest.AccountSpec{{Name: "A"}, {Name: "B", NoPersistentID: true}},
			})
			a, b := bank.link.Accounts[0], bank.link.Accounts[1]
			ids := env.plaid.AccountIDs(bank.itemID)

			// One more shared, with others Flipcash does not link, and the
			// first under an ID Plaid changed.
			env.clock.Advance(time.Hour)
			env.plaid.AddAccount(bank.itemID, plaidtest.AccountSpec{Name: "C"})
			env.plaid.AddAccount(bank.itemID, plaidtest.AccountSpec{Name: "Euros", Currency: "EUR"})
			env.plaid.AddAccount(bank.itemID, plaidtest.AccountSpec{Name: "CD", Subtype: "cd"})
			ids[0] = env.plaid.ChangeAccountID(bank.itemID, ids[0])
			link := read(env, u, bank.link.Id)
			require.Len(t, link.Accounts, 3)
			requireProtoEqual(t, a, link.Accounts[0])
			requireProtoEqual(t, b, link.Accounts[1])
			require.Equal(t, "C", link.Accounts[2].Name)
			requireTime(t, env.clock.Now(), link.Accounts[2].LinkedAt.AsTime())

			// One no longer shared, and one Plaid gives no way to know again.
			env.clock.Advance(time.Hour)
			env.plaid.RemoveAccount(bank.itemID, ids[0])
			env.plaid.ChangeAccountID(bank.itemID, ids[1])
			c := link.Accounts[2]
			link = read(env, u, bank.link.Id)
			require.Len(t, link.Accounts, 2)
			requireProtoEqual(t, c, link.Accounts[0])
			require.Equal(t, "B", link.Accounts[1].Name)
			require.NotEqual(t, b.Id.Value, link.Accounts[1].Id.Value)

			// None left that Flipcash links, then none at all: the link stays.
			env.clock.Advance(time.Hour)
			shared := env.plaid.AccountIDs(bank.itemID)
			for _, id := range shared[:2] {
				env.plaid.RemoveAccount(bank.itemID, id)
			}
			for _, id := range append(shared[2:], "") {
				link = read(env, u, bank.link.Id)
				require.Equal(t, bank.link.Id.Value, link.Id.Value)
				require.Empty(t, link.Accounts)
				requireAction(t, bankplaidpb.BankLink_CHOOSE_ACCOUNT, link)
				env.clock.Advance(time.Hour)
				if id != "" {
					env.plaid.RemoveAccount(bank.itemID, id)
				}
			}

			env.plaid.AddAccount(bank.itemID, plaidtest.AccountSpec{Name: "D"})
			link = read(env, u, bank.link.Id)
			require.Len(t, link.Accounts, 1)
			requireAction(t, bankplaidpb.BankLink_NONE, link)
			requireTime(t, bank.link.LinkedAt.AsTime(), link.LinkedAt.AsTime())
			env.requireLive(bank.itemID)
		})
	}
}

func testServer_StartUpdate(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})

	// Whatever the link needs, and neither limit matters.
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	for platform, want := range map[commonpb.Platform]plaidtest.LinkTokenRequest{
		commonpb.Platform_APPLE:  {RedirectURI: env.plaid.Config().Link.RedirectURI},
		commonpb.Platform_GOOGLE: {AndroidPackageName: env.plaid.Config().Link.AndroidPackageName},
	} {
		resp, err := env.startUpdateOn(u, bank.link.Id, platform)
		require.NoError(t, err)
		require.Equal(t, bankplaidpb.StartBankUpdateResponse_OK, resp.Result)
		requests := env.plaid.LinkTokenRequests()
		got := requests[len(requests)-1]
		require.Equal(t, got.LinkToken, resp.LinkToken)
		require.Equal(t, bank.itemID, got.ItemID)
		require.Equal(t, model.UserIDString(u.id), got.ClientUserID)
		require.Equal(t, want.RedirectURI, got.RedirectURI)
		require.Equal(t, want.AndroidPackageName, got.AndroidPackageName)
	}

	env.plaid.LoseNextAnswer(linkTokenCreate)
	_, err := env.startUpdate(u, bank.link.Id)
	requireInternal(t, err)
	env.requireLive(bank.itemID)
}

// testServer_CompleteUpdateReadsAtOnce checks that an update is always
// followed by a read, and that one without an answer is an error the next list
// shows.
func testServer_CompleteUpdateReadsAtOnce(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	read := env.count("GetAccounts")
	for i := range 3 {
		env.requireUpdated(u, bank.link.Id)
		require.Equal(t, read+i+1, env.count("GetAccounts"))
	}

	for name, fail := range map[string]func(){
		"answer lost":   func() { env.plaid.LoseNextAnswer(accountsGet) },
		"limited":       func() { env.plaid.FailNextOn(accountsGet, "ACCOUNTS_LIMIT") },
		"not decrypted": func() { env.failNext("Decrypt") },
		"unreadable":    func() { env.beforeNext("Decrypt", func(context.Context) error { return bankplaid.ErrTokenUnreadable }) },
	} {
		fail()
		_, err := env.completeUpdate(u, bank.link.Id)
		requireInternal(t, err)
		stored, err := env.store.GetLink(env.ctx, u.id, bankplaid.LinkID(bank.link.Id.Value))
		require.NoError(t, err)
		require.True(t, stored.Unreachable, name)
		require.Nil(t, stored.ItemError, name)
		require.Len(t, stored.Accounts, 1, name)
		env.requireLive(bank.itemID)
		requireAction(t, bankplaidpb.BankLink_NONE, env.mustListOne(u))
	}
}

func testServer_Remove(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	banks := env.linkBanks(u, 2)

	env.mustRemove(u, banks[0].link.Id)
	env.requireDisconnected(banks[0].itemID)
	env.requireLive(banks[1].itemID)
	requireLinked(t, env.store, u.id, 1)
	requireProtoEqual(t, banks[1].link, env.mustListOne(u))

	// Again, and for one there never was.
	removed := env.count("RemoveItem")
	env.mustRemove(u, banks[0].link.Id)
	id := bankplaid.NewLinkID()
	env.mustRemove(u, &bankplaidpb.BankLinkId{Value: id[:]})
	require.Equal(t, removed, env.count("RemoveItem"))

	// Linked again, it is another link.
	again := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: banks[0].link.Institution.Id})
	require.NotEqual(t, banks[0].link.Id.Value, again.link.Id.Value)
	env.mustRemove(u, banks[0].link.Id)
	env.requireLive(again.itemID)

	// Twice at once.
	env.meetBefore("RemoveItem", 2)
	var errs [2]error
	remove := func(i int) func() { return func() { _, errs[i] = env.remove(u, again.link.Id) } }
	together(remove(0), remove(1))
	require.NoError(t, errors.Join(errs[:]...))
	env.requireHooksUsed()
	env.requireDisconnected(again.itemID)
	requireLinked(t, env.store, u.id, 1)
}

// testServer_RemoveFails checks that a bank that may still be connected at
// Plaid stays linked, and that removing it again works.
func testServer_RemoveFails(t *testing.T, deps serverDeps) {
	for name, tc := range map[string]struct {
		fail    func(*serverEnv)
		removed bool // at Plaid
	}{
		"plaid fails":       {func(env *serverEnv) { env.plaid.FailNextOn(itemRemove, plaid.CodeInternalServerError) }, false},
		"plaid answer lost": {func(env *serverEnv) { env.plaid.LoseNextAnswer(itemRemove) }, true},
		"not decrypted":     {func(env *serverEnv) { env.failNext("Decrypt") }, false},
		"not removed here":  {func(env *serverEnv) { env.failNext("RemoveLink") }, true},
	} {
		t.Run(name, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{})

			tc.fail(env)
			_, err := env.remove(u, bank.link.Id)
			requireInternal(t, err)
			env.requireHooksUsed()
			require.Equal(t, tc.removed, env.plaid.IsItemRemoved(bank.itemID))
			requireState(t, env.store, bank.itemID, bankplaid.ConnectionLinked)
			requireProtoEqual(t, bank.link, env.mustListOne(u))
			requireLinked(t, env.store, u.id, 1)

			env.mustRemove(u, bank.link.Id)
			env.requireDisconnected(bank.itemID)
			require.Empty(t, env.mustList(u))
		})
	}
}

func testServer_RemoveClientGone(t *testing.T, deps serverDeps) {
	// A caller gone before the link is found may have linked the bank again
	// already, so whatever is found then stays.
	for _, again := range []bool{false, true} {
		t.Run(fmt.Sprintf("GetLink linked again=%t", again), func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			kept := env.linkBank(u, plaidtest.ItemSpec{})
			id := kept.link.Id

			ctx, leave := env.goneAway()
			removing := make(chan *recordedCall, 1)
			env.beforeNext("GetLink", func(hookCtx context.Context) error {
				removing <- env.calls.current()
				if err := leave(hookCtx); err != nil || !again {
					return err
				}
				env.clock.Advance(time.Minute)
				kept = env.linkBank(u, plaidtest.ItemSpec{})
				return nil
			})
			_, err := env.removeIn(ctx, u, id)
			require.Equal(t, codes.Canceled, status.Code(err))
			require.Equal(t, codes.Canceled, status.Code(env.requireDone(<-removing)))
			env.requireHooksUsed()
			env.requireLive(kept.itemID)
			requireProtoEqual(t, kept.link, env.mustListOne(u))
		})
	}

	for _, method := range []string{"GetConnection", "RemoveItem", "RemoveLink"} {
		t.Run(method, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{})
			ctx, leave := env.goneAway()
			env.beforeNext(method, leave)
			_, err := env.removeIn(ctx, u, bank.link.Id)
			require.Equal(t, codes.Canceled, status.Code(err))
			require.NoError(t, env.requireServerDone())
			env.requireHooksUsed()
			env.requireDisconnected(bank.itemID)
			requireLinked(t, env.store, u.id, 0)
		})
	}

	// With the bank linked again since they left, only the connection they asked
	// about goes. A caller still waiting is testServer_LinkedAgainMeanwhile's.
	for _, tc := range []struct {
		at    string
		after bool // the call is let through first
	}{
		{"GetConnection", false},
		{"GetConnection", true},
		{"RemoveItem", false},
		{"RemoveItem", true},
		{"RemoveLink", false},
	} {
		t.Run(fmt.Sprintf("linked again at %s after=%t", tc.at, tc.after), func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			first := env.linkBank(u, plaidtest.ItemSpec{})

			ctx, leave := env.goneAway()
			removing := make(chan *recordedCall, 1)
			var second linked
			linkAgain := func(hookCtx context.Context) error {
				removing <- env.calls.current()
				if err := leave(hookCtx); err != nil {
					return err
				}
				env.clock.Advance(time.Minute)
				second = env.linkBank(u, plaidtest.ItemSpec{Accounts: []plaidtest.AccountSpec{{Name: "Picked last"}}})
				return nil
			}
			if tc.after {
				env.afterNext(tc.at, linkAgain)
			} else {
				env.beforeNext(tc.at, linkAgain)
			}
			_, err := env.removeIn(ctx, u, first.link.Id)
			require.Equal(t, codes.Canceled, status.Code(err))
			require.Equal(t, codes.Canceled, status.Code(env.requireDone(<-removing)))
			env.requireHooksUsed()

			require.Equal(t, first.link.Id.Value, second.link.Id.Value)
			env.requireDisconnected(first.itemID)
			env.requireLive(second.itemID)
			requireProtoEqual(t, second.link, env.mustListOne(u))

			// Asked for again, it goes.
			env.mustRemove(u, first.link.Id)
			env.requireDisconnected(second.itemID)
		})
	}
}

// testServer_GoneAtPlaid checks that a link found gone at Plaid is removed,
// whichever RPC finds it, and that no other is.
func testServer_GoneAtPlaid(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	for name, find := range map[string]func(env *serverEnv, u testUser, id *bankplaidpb.BankLinkId){
		"ListBankLinks": func(env *serverEnv, u testUser, id *bankplaidpb.BankLinkId) {
			require.NotEqual(env.t, id.Value, env.mustListOne(u).Id.Value)
		},
		"GetBankLink": func(env *serverEnv, u testUser, id *bankplaidpb.BankLinkId) {
			env.requireLinkNotFound(u, id)
		},
		"StartBankUpdate": func(env *serverEnv, u testUser, id *bankplaidpb.BankLinkId) {
			resp, err := env.startUpdate(u, id)
			require.NoError(env.t, err)
			require.Equal(env.t, bankplaidpb.StartBankUpdateResponse_NOT_FOUND, resp.Result)
			require.Empty(env.t, resp.LinkToken)
		},
		"CompleteBankUpdate": func(env *serverEnv, u testUser, id *bankplaidpb.BankLinkId) {
			resp, err := env.completeUpdate(u, id)
			require.NoError(env.t, err)
			require.Equal(env.t, bankplaidpb.CompleteBankUpdateResponse_NOT_FOUND, resp.Result)
			require.Nil(env.t, resp.BankLink)
		},
		"RemoveBankLink": func(env *serverEnv, u testUser, id *bankplaidpb.BankLinkId) { env.mustRemove(u, id) },
	} {
		t.Run(name, func(t *testing.T) {
			env := shared.in(t)
			u := env.newUser()
			banks := env.linkBanks(u, 2)
			gone, stays := banks[0], banks[1]
			env.plaid.RemoveItem(gone.itemID)
			require.Len(t, env.mustList(u), 2, "nothing knows yet")

			env.clock.Advance(time.Minute)
			find(env, u, gone.link.Id)
			requireNoConnection(t, env.store, gone.itemID)
			requireLinked(t, env.store, u.id, 1)
			requireProtoEqual(t, stays.link, env.mustListOne(u))
			find(env, u, gone.link.Id)
		})
	}
}

// testServer_LinkedAgainMeanwhile has the user link a bank again in the middle
// of each RPC about its link, so that the connection in hand is no longer the
// one the link runs on, and checks that the RPC ends up with the one it is.
func testServer_LinkedAgainMeanwhile(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	for _, tc := range []struct {
		rpc, at string
		after   bool // the call is let through first
	}{
		{"ListBankLinks", "GetConnection", false},
		{"ListBankLinks", "GetConnection", true},
		{"ListBankLinks", "GetAccounts", true},
		{"GetBankLink", "GetConnection", false},
		{"GetBankLink", "GetConnection", true},
		{"GetBankLink", "GetAccounts", true},
		{"CompleteBankUpdate", "GetConnection", false},
		{"CompleteBankUpdate", "GetConnection", true},
		{"CompleteBankUpdate", "GetAccounts", true},
		{"StartBankUpdate", "GetConnection", false},
		{"StartBankUpdate", "GetConnection", true},
		{"RemoveBankLink", "GetConnection", false},
		{"RemoveBankLink", "GetConnection", true},
		{"RemoveBankLink", "RemoveItem", true},
	} {
		for _, disconnected := range []bool{true, false} {
			name := fmt.Sprintf("%s %s after=%t disconnected=%t", tc.rpc, tc.at, tc.after, disconnected)
			t.Run(name, func(t *testing.T) {
				env := shared.in(t)
				u := env.newUser()
				first := env.linkBank(u, plaidtest.ItemSpec{})
				env.clock.Advance(time.Hour)

				var second linked
				linkAgain := func(context.Context) error {
					if !disconnected {
						env.plaid.FailNextOn(itemRemove, plaid.CodeInternalServerError)
					}
					env.clock.Advance(time.Second)
					second = env.linkBank(u, plaidtest.ItemSpec{Accounts: []plaidtest.AccountSpec{{Name: "Picked last"}}})
					return nil
				}
				if tc.after {
					env.afterNext(tc.at, linkAgain)
				} else {
					env.beforeNext(tc.at, linkAgain)
				}

				switch tc.rpc {
				case "ListBankLinks":
					requireProtoEqual(t, env.mustListOne(u), second.link)
				case "GetBankLink":
					requireProtoEqual(t, env.mustGetLink(u, first.link.Id), second.link)
				case "CompleteBankUpdate":
					requireProtoEqual(t, env.requireUpdated(u, first.link.Id), second.link)
				case "StartBankUpdate":
					resp, err := env.startUpdate(u, first.link.Id)
					require.NoError(t, err)
					require.Equal(t, bankplaidpb.StartBankUpdateResponse_OK, resp.Result)
					requests := env.plaid.LinkTokenRequests()
					got := requests[len(requests)-1]
					require.Equal(t, resp.LinkToken, got.LinkToken)
					// A connection already in hand that Plaid still has may be
					// the one updated. It does no harm: nothing runs on it.
					if !tc.after || disconnected {
						require.Equal(t, second.itemID, got.ItemID)
					}
				case "RemoveBankLink":
					env.mustRemove(u, first.link.Id)
				}
				env.requireHooksUsed()

				require.Equal(t, first.link.Id.Value, second.link.Id.Value)
				if tc.rpc == "RemoveBankLink" {
					env.requireDisconnected(second.itemID)
					requireLinked(t, env.store, u.id, 0)
					return
				}
				env.requireLive(second.itemID)
				requireProtoEqual(t, second.link, env.mustListOne(u))
			})
		}
	}
}

// testServer_LinkedAgainReadFails checks that what went wrong reading the
// connection a link ran on until a moment ago is not held against the link.
func testServer_LinkedAgainReadFails(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	for name, fail := range map[string]func(env *serverEnv, itemID string) error{
		"no answer": func(*serverEnv, string) error { return errInjected },
		"broken": func(env *serverEnv, _ string) error {
			env.plaid.FailNextOn(accountsGet, plaid.CodeItemLoginRequired)
			return nil
		},
		"gone": func(env *serverEnv, itemID string) error {
			env.plaid.RemoveItem(itemID)
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			env := shared.in(t)
			u := env.newUser()
			first := env.linkBank(u, plaidtest.ItemSpec{})
			var second linked
			env.beforeNext("GetAccounts", func(context.Context) error {
				env.clock.Advance(time.Second)
				second = env.linkBank(u, plaidtest.ItemSpec{})
				return fail(env, first.itemID)
			})
			requireProtoEqual(t, env.requireUpdated(u, first.link.Id), second.link)
			env.requireHooksUsed()
			requireProtoEqual(t, second.link, env.mustListOne(u))
			env.requireLive(second.itemID)
		})
	}
}

// testServer_ReadOvertaken has the user share another account, and the update
// that follows read the link, while an earlier read has its answer and has not
// recorded it: the earlier one says less, and does not undo the later.
func testServer_ReadOvertaken(t *testing.T, deps serverDeps) {
	for name, read := range map[string]func(env *serverEnv, u testUser, id *bankplaidpb.BankLinkId) *bankplaidpb.BankLink{
		"ListBankLinks": func(env *serverEnv, u testUser, _ *bankplaidpb.BankLinkId) *bankplaidpb.BankLink {
			return env.mustListOne(u)
		},
		"CompleteBankUpdate": func(env *serverEnv, u testUser, id *bankplaidpb.BankLinkId) *bankplaidpb.BankLink {
			return env.requireUpdated(u, id)
		},
	} {
		t.Run(name, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{})
			env.clock.Advance(time.Minute)
			var updated *bankplaidpb.BankLink
			env.afterNext("GetAccounts", func(context.Context) error {
				env.clock.Advance(time.Second)
				env.plaid.AddAccount(bank.itemID, plaidtest.AccountSpec{Name: "Added"})
				updated = env.requireUpdated(u, bank.link.Id)
				env.clock.Advance(time.Second)
				return nil
			})
			got := read(env, u, bank.link.Id)
			env.requireHooksUsed()
			require.Len(t, updated.Accounts, 2)
			requireProtoEqual(t, updated, got)
			requireProtoEqual(t, updated, env.mustListOne(u))
		})
	}
}

// testServer_RemovedMeanwhile has the user remove the bank in the middle of
// each read of it.
func testServer_RemovedMeanwhile(t *testing.T, deps serverDeps) {
	for _, at := range []string{"GetConnection", "GetAccounts", "RecordRead"} {
		t.Run(at, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			removeAt := func(bank linked) {
				env.beforeNext(at, func(context.Context) error {
					_, err := env.remove(u, bank.link.Id)
					return err
				})
			}

			bank := env.linkBank(u, plaidtest.ItemSpec{})
			removeAt(bank)
			resp, err := env.completeUpdate(u, bank.link.Id)
			require.NoError(t, err)
			require.Equal(t, bankplaidpb.CompleteBankUpdateResponse_NOT_FOUND, resp.Result)
			env.requireHooksUsed()

			// Listed with another, which is too fresh to be read.
			bank = env.linkBank(u, plaidtest.ItemSpec{})
			env.clock.Advance(time.Minute)
			stays := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
			removeAt(bank)
			requireProtoEqual(t, stays.link, env.mustListOne(u))
			env.requireHooksUsed()
			requireLinked(t, env.store, u.id, 1)
		})
	}
}

// testServer_GivesUp checks that what keeps changing under an RPC ends in an
// error and not in going round for good, and that the next try works.
func testServer_GivesUp(t *testing.T, deps serverDeps) {
	const tries = 5
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	env.clock.Advance(time.Minute)
	keepFinding := func(method string, err error) {
		for range tries {
			env.beforeNext(method, func(context.Context) error { return err })
		}
	}

	rpcs := env.rpcs(u, bank.link.Id)
	for _, name := range []string{"ListBankLinks", "GetBankLink", "StartBankUpdate", "CompleteBankUpdate", "RemoveBankLink"} {
		keepFinding("GetConnection", bankplaid.ErrConnectionNotFound)
		requireInternal(t, rpcs[name]())
		env.requireHooksUsed()
		env.requireLive(bank.itemID)
	}
	requireProtoEqual(t, bank.link, env.mustListOne(u))

	key := newKey()
	publicToken, itemID := env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
	keepFinding("CompleteLink", bankplaid.ErrAttemptAnswered)
	_, err := env.complete(u, key, publicToken)
	requireInternal(t, err)
	env.requireHooksUsed()
	env.requireCompletes(u, key, publicToken, completeOK)
	env.requireLive(itemID)
}

// testServer_NotTheirs checks that a link is no one's but its user's.
func testServer_NotTheirs(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u, other := env.newUser(), env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	called := env.count("GetAccounts")

	require.Empty(t, env.mustList(other))
	env.requireLinkNotFound(other, bank.link.Id)
	unknown := bankplaid.NewLinkID()
	env.requireLinkNotFound(u, &bankplaidpb.BankLinkId{Value: unknown[:]})
	start, err := env.startUpdate(other, bank.link.Id)
	require.NoError(t, err)
	require.Equal(t, bankplaidpb.StartBankUpdateResponse_NOT_FOUND, start.Result)
	complete, err := env.completeUpdate(other, bank.link.Id)
	require.NoError(t, err)
	require.Equal(t, bankplaidpb.CompleteBankUpdateResponse_NOT_FOUND, complete.Result)
	env.mustRemove(other, bank.link.Id)

	require.Equal(t, called, env.count("GetAccounts"))
	require.Zero(t, env.count("RemoveItem"))
	require.Empty(t, env.plaid.LinkTokenRequests())
	env.requireLive(bank.itemID)

	// The same bank, for the same credentials even, is another link of theirs.
	theirs := env.linkBank(other, plaidtest.ItemSpec{})
	require.NotEqual(t, bank.link.Id.Value, theirs.link.Id.Value)
	env.requireLive(bank.itemID)
}

// testServer_TokensNotLogged checks the check every env ends with, on requests
// refused before a handler runs, and that it finds what it looks for.
func testServer_TokensNotLogged(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{})
	_, err := env.startLink(u)
	require.NoError(t, err)
	_, err = env.startUpdate(u, bank.link.Id)
	require.NoError(t, err)

	// What breaks the proto's rules is the validation interceptor's to refuse,
	// and what is not signed right the authenticator's. Both hold it whole.
	_, err = env.complete(u, newKey(), bank.publicToken+strings.Repeat("0", 128))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	key := newKey()
	req := &bankplaidpb.CompleteBankLinkRequest{PublicToken: "something", IdempotencyKey: &bankplaidpb.IdempotencyKey{Value: key[:]}}
	require.NoError(t, u.keyPair.Auth(req, &req.Auth))
	req.PublicToken = bank.publicToken // changed after signing
	_, err = env.bank.CompleteBankLink(env.ctx, req)
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	require.NotEmpty(t, env.logs.FilterMessageSnippet("dropping invalid request").All())
	require.NotEmpty(t, env.logs.FilterMessageSnippet("plaid request succeeded").All(), "the plaid client's logs are searched too")
	requireNoTokensLogged(t, env.logs)

	core, logs := observer.New(zapcore.DebugLevel)
	canary := zap.New(core)
	canary.Info("as a message", zap.Any("req", req))
	canary.Info("as a string", zap.String("token", bank.publicToken))
	canary.Info("as an error", zap.Error(fmt.Errorf("failed: %s", bank.publicToken)))
	marshalled, err := proto.Marshal(req)
	require.NoError(t, err)
	canary.Info("as bytes", zap.String("proto_message", base64.StdEncoding.EncodeToString(marshalled)))
	canary.Info("in the message: " + bank.publicToken)
	for _, entry := range logs.All() {
		require.Contains(t, renderEntry(t, entry), tokenPrefixes[0], entry.Message)
	}
}
