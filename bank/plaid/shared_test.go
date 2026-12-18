package plaid

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/code-payments/flipcash2-server/plaid"
)

// plaidAccount is an account Flipcash links, changed by change.
func plaidAccount(id string, change func(*plaid.Account)) plaid.Account {
	a := plaid.Account{
		AccountID:           id,
		PersistentAccountID: "persistent-" + id,
		Name:                "Everyday Checking",
		OfficialName:        "Official Checking",
		Mask:                "0000",
		Type:                plaid.AccountTypeDepository,
		Subtype:             plaid.AccountSubtypeChecking,
		Balances:            plaid.AccountBalances{ISOCurrencyCode: plaid.CurrencyUSD},
	}
	if change != nil {
		change(&a)
	}
	return a
}

func TestLinkableAccounts(t *testing.T) {
	require.Empty(t, linkableAccounts(nil))

	got := linkableAccounts([]plaid.Account{
		plaidAccount("cd", func(a *plaid.Account) { a.Subtype = "cd" }),
		plaidAccount("savings", func(a *plaid.Account) { a.Subtype = plaid.AccountSubtypeSavings }),
		plaidAccount("money market", func(a *plaid.Account) { a.Subtype = "money market" }),
		plaidAccount("hsa", func(a *plaid.Account) { a.Subtype = "hsa" }),
		plaidAccount("no subtype", func(a *plaid.Account) { a.Subtype = "" }),
		plaidAccount("credit", func(a *plaid.Account) { a.Type, a.Subtype = plaid.AccountTypeCredit, "credit card" }),
		plaidAccount("odd", func(a *plaid.Account) { a.Type = plaid.AccountTypeOther }),
		plaidAccount("euros", func(a *plaid.Account) { a.Balances.ISOCurrencyCode = "EUR" }),
		plaidAccount("no currency", func(a *plaid.Account) { a.Balances.ISOCurrencyCode = "" }),
		plaidAccount("typed", func(a *plaid.Account) { a.VerificationStatus = "database_insights_pass" }),
		plaidAccount("small deposits", func(a *plaid.Account) { a.VerificationStatus = "manually_verified" }),
		plaidAccount("checking", nil),
	})
	require.Equal(t, []SharedAccount{
		{PlaidAccountID: "savings", PersistentAccountID: "persistent-savings", Name: "Everyday Checking", Mask: "0000", Type: AccountTypeSavings},
		{PlaidAccountID: "checking", PersistentAccountID: "persistent-checking", Name: "Everyday Checking", Mask: "0000", Type: AccountTypeChecking},
	}, got)
}

// TestLinkableAccounts_Text checks what becomes of a name or a mask, and that
// whatever Plaid gives can be stored.
func TestLinkableAccounts_Text(t *testing.T) {
	long := strings.Repeat("é", MaxAccountNameLength)
	for name, tc := range map[string]struct {
		name, officialName, mask string
		wantName, wantMask       string
	}{
		"as it is":           {"Checking", "Official", "1234", "Checking", "1234"},
		"official name":      {"", "Official", "1234", "Official", "1234"},
		"neither":            {"", "", "", "", ""},
		"short mask":         {"Checking", "", "12", "Checking", "12"},
		"long mask":          {"Checking", "", "0012345", "Checking", "2345"},
		"longest name":       {long, "", "", long, ""},
		"long name":          {long + "X", "", "", long, ""},
		"long official name": {"", long + "X", "", long, ""},
		"many-byte mask":     {"Checking", "", "x日本銀行", "Checking", "日本銀行"},
	} {
		t.Run(name, func(t *testing.T) {
			got := linkableAccounts([]plaid.Account{plaidAccount("a", func(a *plaid.Account) {
				a.Name, a.OfficialName, a.Mask = tc.name, tc.officialName, tc.mask
			})})
			require.Len(t, got, 1)
			require.Equal(t, tc.wantName, got[0].Name)
			require.Equal(t, tc.wantMask, got[0].Mask)
			require.NoError(t, got[0].validate())
		})
	}
}

func TestInstitutionName(t *testing.T) {
	item := &plaid.Item{InstitutionID: "ins_1", InstitutionName: "Item's Bank"}
	require.Equal(t, "Bank", institutionName(&plaid.Institution{Name: "Bank"}, item))
	require.Equal(t, "Item's Bank", institutionName(&plaid.Institution{}, item))
	require.Equal(t, "ins_1", institutionName(&plaid.Institution{}, &plaid.Item{InstitutionID: "ins_1"}))
	long := strings.Repeat("銀", MaxInstitutionNameLength)
	require.Equal(t, long, institutionName(&plaid.Institution{Name: long}, item))
	require.Equal(t, long, institutionName(&plaid.Institution{Name: long + "行"}, item))
}

func TestIsVerifiedBySignIn(t *testing.T) {
	for method, want := range map[string]bool{
		plaid.AuthMethodInstantAuth: true,
		"":                          true,
		"INSTANT_MATCH":             false,
		"AUTOMATED_MICRODEPOSITS":   false,
		"SAME_DAY_MICRODEPOSITS":    false,
		"INSTANT_MICRODEPOSITS":     false,
		"DATABASE_MATCH":            false,
		"DATABASE_INSIGHTS":         false,
		"TRANSFER_MIGRATED":         false,
		"INVESTMENTS_FALLBACK":      false,
		"a method not known":        false,
	} {
		require.Equal(t, want, isVerifiedBySignIn(&plaid.Item{AuthMethod: method}), method)
	}
}
