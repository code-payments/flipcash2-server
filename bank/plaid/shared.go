package plaid

import (
	"cmp"

	"github.com/code-payments/flipcash2-server/plaid"
)

// Which of the accounts on a connection Flipcash links, and how what Plaid
// says of them and their bank is made to fit what a link holds.

// linkableAccounts returns the accounts Flipcash links, in the order given:
// checking and savings accounts in US dollars, not verified by anything but
// signing in. Every other one the user shares is left out, since neither Link
// nor Plaid keeps them out (see plaid.Account).
func linkableAccounts(accounts []plaid.Account) []SharedAccount {
	var out []SharedAccount
	for _, a := range accounts {
		accountType := AccountType(a.Subtype)
		switch {
		case a.Type != plaid.AccountTypeDepository:
		case accountType != AccountTypeChecking && accountType != AccountTypeSavings:
		case a.Balances.ISOCurrencyCode != plaid.CurrencyUSD:
		case a.VerificationStatus != "": // see isVerifiedBySignIn
		default:
			out = append(out, SharedAccount{
				PlaidAccountID:      a.AccountID,
				PersistentAccountID: a.PersistentAccountID,
				Name:                firstCharacters(cmp.Or(a.Name, a.OfficialName), MaxAccountNameLength),
				Mask:                lastCharacters(a.Mask, MaxAccountMaskLength),
				Type:                accountType,
			})
		}
	}
	return out
}

// isVerifiedBySignIn reports whether the accounts on an Item just linked were
// verified by the user signing in to their bank, the one way Flipcash takes.
//
// An Item with no auth method is taken for one that was: Link's policy turns
// every other way off (see package plaid), so one is only here if a setting
// changed. Micro-deposits then name themselves from the start, even while the
// account is still to be verified (observed in the Sandbox), and whatever did
// not would still leave a verification status on the account, by which
// linkableAccounts leaves it out. The caller logs it.
//
// It says nothing later on, since an update can change an Item's auth method
// with no account being verified (see plaid.Item).
func isVerifiedBySignIn(item *plaid.Item) bool {
	return item.AuthMethod == plaid.AuthMethodInstantAuth || item.AuthMethod == ""
}

// institutionName is the bank's name as a link holds it, never empty: as the
// bank is listed, otherwise as the Item has it, otherwise its ID.
func institutionName(institution *plaid.Institution, item *plaid.Item) string {
	return firstCharacters(cmp.Or(institution.Name, item.InstitutionName, item.InstitutionID), MaxInstitutionNameLength)
}

// firstCharacters returns the first n characters of s, all of it when it has
// no more. It cuts by character as the API's limits count them, so never
// through one.
func firstCharacters(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}

// lastCharacters is firstCharacters from the other end.
func lastCharacters(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[len(r)-n:])
	}
	return s
}
