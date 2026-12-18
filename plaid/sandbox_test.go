//go:build plaidsandbox

// The plaidsandbox tag runs the client against Plaid's real Sandbox, and
// checks there the behaviours the fake (plaidtest) assumes. It needs Sandbox
// API keys, and never runs against Production (NewSandbox refuses it):
//
//	PLAID_CLIENT_ID=... PLAID_SECRET=... go test -tags plaidsandbox -count=1 -run Sandbox ./plaid/
//
// PLAID_REDIRECT_URI and PLAID_ANDROID_PACKAGE_NAME are optional; when set
// they must be registered in Plaid's Dashboard, and link tokens carry them.
//
// PLAID_PROCESSOR names the processor TestSandbox_ProcessorTokens asks for
// tokens for, Coinbase when unset. It must be enabled for the keys' team,
// under Developers > Integrations in Plaid's Dashboard; while Coinbase cannot
// be (as of 2026-12), any other stands in for it.
//
// It creates Items with Plaid's Sandbox test user at Sandbox institutions
// only, and removes every Item it creates (in cleanup too, should a step
// fail). Nothing it logs carries a token.
package plaid_test

import (
	"context"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/code-payments/flipcash2-server/plaid"
)

const (
	// sandboxInstitutionID is First Platypus Bank, Plaid's non-OAuth
	// Sandbox institution.
	sandboxInstitutionID = "ins_109508"
	// sandboxTANInstitutionID is Sandbox's Chase, whose accounts carry
	// persistent account IDs.
	sandboxTANInstitutionID = "ins_56"
	// sandboxNoIdentityInstitutionID is a Sandbox bank without Identity.
	sandboxNoIdentityInstitutionID = "ins_109510"
	// sandboxProcessor is Coinbase, as /processor/token/create names it.
	sandboxProcessor = "coinbase"
)

func sandboxClient(t *testing.T) (*plaid.Client, *plaid.Sandbox) {
	clientID, secret := os.Getenv("PLAID_CLIENT_ID"), os.Getenv("PLAID_SECRET")
	if clientID == "" || secret == "" {
		t.Fatal("PLAID_CLIENT_ID and PLAID_SECRET must be set to Plaid Sandbox API keys")
	}
	c, err := plaid.NewClient(zap.NewNop(), plaid.Config{
		BaseURL:    plaid.SandboxBaseURL,
		ClientID:   clientID,
		Secret:     secret,
		HTTPClient: &http.Client{Timeout: 30 * time.Second},
		Link: plaid.LinkConfig{
			ClientName:         "Flipcash",
			RedirectURI:        os.Getenv("PLAID_REDIRECT_URI"),
			AndroidPackageName: os.Getenv("PLAID_ANDROID_PACKAGE_NAME"),
		},
	})
	require.NoError(t, err)
	sandbox, err := plaid.NewSandbox(c)
	require.NoError(t, err)
	return c, sandbox
}

// sandboxItem creates and exchanges a Sandbox Item, removing it at cleanup
// unless the test already did. It returns the public token too.
func sandboxItem(t *testing.T, c *plaid.Client, sandbox *plaid.Sandbox, institutionID string) (string, *plaid.PublicTokenExchange) {
	ctx := context.Background()
	publicToken, err := sandbox.CreatePublicToken(ctx, institutionID)
	require.NoError(t, err)
	exchange, err := c.ExchangePublicToken(ctx, publicToken)
	require.NoError(t, err)
	t.Logf("created sandbox item %s", exchange.ItemID)
	t.Cleanup(func() {
		err := c.RemoveItem(context.Background(), exchange.AccessToken)
		if err != nil && !plaid.IsItemNotFound(err) {
			t.Errorf("removing sandbox item %s: %v", exchange.ItemID, err)
		}
	})
	return publicToken, exchange
}

func TestSandbox_ItemLifecycle(t *testing.T) {
	c, sandbox := sandboxClient(t)
	ctx := context.Background()

	// Both link token shapes are accepted, auth options included.
	for _, platform := range []plaid.Platform{plaid.PlatformIOS, plaid.PlatformAndroid} {
		token, err := c.CreateLinkToken(ctx, "plaid-sandbox-test-user", platform)
		require.NoError(t, err)
		assert.NotEmpty(t, token.Token)
		assert.WithinDuration(t, time.Now().Add(4*time.Hour), token.Expiration, 5*time.Minute)
	}

	before := time.Now()
	publicToken, exchange := sandboxItem(t, c, sandbox, sandboxInstitutionID)

	// A public token exchanged again answers with the same Item.
	again, err := c.ExchangePublicToken(ctx, publicToken)
	require.NoError(t, err)
	assert.Equal(t, exchange.ItemID, again.ItemID)
	assert.True(t, exchange.AccessToken == again.AccessToken, "exchanging again returns the same access token")

	item, err := c.GetItem(ctx, exchange.AccessToken)
	require.NoError(t, err)
	assert.Equal(t, exchange.ItemID, item.ItemID)
	assert.Equal(t, sandboxInstitutionID, item.InstitutionID)
	assert.Nil(t, item.Error)
	// How the accounts were verified is known as soon as they are linked.
	assert.Equal(t, plaid.AuthMethodInstantAuth, item.AuthMethod)
	// Coinbase finds what it needs on the Item. Balance is never listed.
	assert.ElementsMatch(t, []string{plaid.ProductAuth, plaid.ProductIdentity}, item.Products)
	// So is when it was made, in whole seconds.
	require.NotNil(t, item.CreatedAt)
	assert.WithinRange(t, *item.CreatedAt, before.Add(-5*time.Second), time.Now().Add(5*time.Second))
	assert.Zero(t, item.CreatedAt.Nanosecond())
	createdAt := *item.CreatedAt

	inst, err := c.GetInstitution(ctx, item.InstitutionID)
	require.NoError(t, err)
	assert.NotEmpty(t, inst.Name)

	accounts, err := c.GetAccounts(ctx, exchange.AccessToken)
	require.NoError(t, err)
	assert.Equal(t, exchange.ItemID, accounts.Item.ItemID)
	assert.Nil(t, accounts.Item.CreatedAt, "only /item/get gives it")
	require.NotEmpty(t, accounts.Accounts)
	for _, a := range accounts.Accounts {
		assert.NotEmpty(t, a.AccountID)
		assert.Equal(t, plaid.CurrencyUSD, a.Balances.ISOCurrencyCode)
		assert.Empty(t, a.VerificationStatus, "shared by signing in")
	}

	update, err := c.CreateUpdateLinkToken(ctx, "plaid-sandbox-test-user", exchange.AccessToken, plaid.PlatformIOS)
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now().Add(30*time.Minute), update.Expiration, 5*time.Minute)

	// ITEM_LOGIN_REQUIRED is on /item/get's item, and fails /accounts/get.
	require.NoError(t, sandbox.ResetLogin(ctx, exchange.AccessToken))
	item, err = c.GetItem(ctx, exchange.AccessToken)
	require.NoError(t, err)
	require.NotNil(t, item.Error)
	assert.True(t, plaid.IsItemLoginRequired(item.Error.Err()), "item error %s", item.Error.ErrorCode)
	require.NotNil(t, item.CreatedAt)
	assert.True(t, createdAt.Equal(*item.CreatedAt), "an error does not move when it was made")
	_, err = c.GetAccounts(ctx, exchange.AccessToken)
	assert.True(t, plaid.IsItemLoginRequired(err), "/accounts/get on an Item needing login: %v", err)

	// Update mode still opens for it.
	_, err = c.CreateUpdateLinkToken(ctx, "plaid-sandbox-test-user", exchange.AccessToken, plaid.PlatformAndroid)
	require.NoError(t, err)

	// Removed: ITEM_NOT_FOUND everywhere, removal included.
	require.NoError(t, c.RemoveItem(ctx, exchange.AccessToken))
	_, err = c.GetItem(ctx, exchange.AccessToken)
	assert.True(t, plaid.IsItemNotFound(err), "/item/get after removal: %v", err)
	_, err = c.GetAccounts(ctx, exchange.AccessToken)
	assert.True(t, plaid.IsItemNotFound(err), "/accounts/get after removal: %v", err)
	err = c.RemoveItem(ctx, exchange.AccessToken)
	assert.True(t, plaid.IsItemNotFound(err), "/item/remove after removal: %v", err)
	_, err = c.CreateUpdateLinkToken(ctx, "plaid-sandbox-test-user", exchange.AccessToken, plaid.PlatformIOS)
	assert.True(t, plaid.IsItemNotFound(err), "update link token after removal: %v", err)
	_, err = c.ExchangePublicToken(ctx, publicToken)
	assert.True(t, plaid.IsInvalidPublicToken(err), "exchanging a removed item's public token: %v", err)

	_, err = c.GetInstitution(ctx, "ins_does_not_exist")
	assert.True(t, plaid.IsCode(err, plaid.CodeInvalidInstitution), "unknown institution: %v", err)
}

// TestSandbox_BankWithoutIdentity checks that such a bank can be linked all the
// same, with Auth alone.
func TestSandbox_BankWithoutIdentity(t *testing.T) {
	c, sandbox := sandboxClient(t)
	ctx := context.Background()
	_, exchange := sandboxItem(t, c, sandbox, sandboxNoIdentityInstitutionID)

	item, err := c.GetItem(ctx, exchange.AccessToken)
	require.NoError(t, err)
	assert.Equal(t, []string{plaid.ProductAuth}, item.Products)
	assert.Equal(t, plaid.AuthMethodInstantAuth, item.AuthMethod)
	depositoryAccount(t, c, exchange.AccessToken, plaid.AccountSubtypeChecking)
}

// TestSandbox_UnknownWebhookKey checks the answer that has a webhook refused for
// good. The keys Plaid does have are checked in bank/plaid's Sandbox test, which
// Plaid sends webhooks to.
func TestSandbox_UnknownWebhookKey(t *testing.T) {
	c, _ := sandboxClient(t)
	_, err := c.GetWebhookVerificationKey(context.Background(), "11111111-1111-4111-8111-111111111111")
	assert.True(t, plaid.IsCode(err, plaid.CodeInvalidWebhookVerificationKeyID), "%v", err)
}

// TestSandbox_ProcessorTokens checks that each account on one Item gets a
// processor token of its own. It needs the processor enabled for the keys'
// team (see PLAID_PROCESSOR above).
func TestSandbox_ProcessorTokens(t *testing.T) {
	c, sandbox := sandboxClient(t)
	ctx := context.Background()
	processor := os.Getenv("PLAID_PROCESSOR")
	if processor == "" {
		processor = sandboxProcessor
	}
	_, exchange := sandboxItem(t, c, sandbox, sandboxInstitutionID)

	checking := depositoryAccount(t, c, exchange.AccessToken, plaid.AccountSubtypeChecking)
	savings := depositoryAccount(t, c, exchange.AccessToken, plaid.AccountSubtypeSavings)

	tokens := make(map[string]struct{})
	for _, a := range []plaid.Account{checking, savings} {
		token, err := c.CreateProcessorToken(ctx, exchange.AccessToken, a.AccountID, processor)
		require.NoError(t, err, "is %s enabled under Integrations in Plaid's Dashboard?", processor)
		assert.NotEmpty(t, token)
		tokens[token] = struct{}{}
	}
	assert.Equal(t, 2, len(tokens), "each account has a token of its own")

	again, err := c.CreateProcessorToken(ctx, exchange.AccessToken, checking.AccountID, processor)
	require.NoError(t, err)
	assert.Contains(t, tokens, again, "asking again returns the same token")

	// Plaid gives one for accounts Flipcash does not link, too.
	moneyMarket := depositoryAccount(t, c, exchange.AccessToken, "money market")
	_, err = c.CreateProcessorToken(ctx, exchange.AccessToken, moneyMarket.AccountID, processor)
	assert.NoError(t, err, "money market")

	// An account on another Item, and one that cannot move money.
	_, other := sandboxItem(t, c, sandbox, sandboxInstitutionID)
	elsewhere := depositoryAccount(t, c, other.AccessToken, plaid.AccountSubtypeChecking)
	cd := depositoryAccount(t, c, exchange.AccessToken, "cd")
	for _, a := range []plaid.Account{elsewhere, cd} {
		_, err = c.CreateProcessorToken(ctx, exchange.AccessToken, a.AccountID, processor)
		assert.True(t, plaid.IsCode(err, plaid.CodeInvalidAccountID), "ineligible account: %v", err)
	}

	require.NoError(t, sandbox.ResetLogin(ctx, exchange.AccessToken))
	_, err = c.CreateProcessorToken(ctx, exchange.AccessToken, checking.AccountID, processor)
	assert.True(t, plaid.IsItemLoginRequired(err), "item needing login: %v", err)
}

// TestSandbox_RelinkedBank checks what a bank linked twice shares with
// itself: the Item and account IDs are new, and at a TAN institution the
// persistent account IDs are the same.
func TestSandbox_RelinkedBank(t *testing.T) {
	for _, tc := range []struct {
		name          string
		institutionID string
		persistent    bool
	}{
		{"persistent account ids", sandboxTANInstitutionID, true},
		{"none", sandboxInstitutionID, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, sandbox := sandboxClient(t)
			_, first := sandboxItem(t, c, sandbox, tc.institutionID)
			_, second := sandboxItem(t, c, sandbox, tc.institutionID)
			assert.NotEqual(t, first.ItemID, second.ItemID)

			before := depositoryAccount(t, c, first.AccessToken, plaid.AccountSubtypeChecking)
			after := depositoryAccount(t, c, second.AccessToken, plaid.AccountSubtypeChecking)
			assert.Equal(t, before.Mask, after.Mask)
			assert.NotEqual(t, before.AccountID, after.AccountID)
			assert.Equal(t, tc.persistent, before.PersistentAccountID != "")
			assert.Equal(t, before.PersistentAccountID, after.PersistentAccountID)
		})
	}
}

// depositoryAccount returns an Item's first depository account of subtype.
func depositoryAccount(t *testing.T, c *plaid.Client, accessToken, subtype string) plaid.Account {
	accounts, err := c.GetAccounts(context.Background(), accessToken)
	require.NoError(t, err)
	for _, a := range accounts.Accounts {
		if a.Type == plaid.AccountTypeDepository && a.Subtype == subtype {
			return a
		}
	}
	require.FailNow(t, "the Sandbox user has no such account", subtype)
	return plaid.Account{}
}
