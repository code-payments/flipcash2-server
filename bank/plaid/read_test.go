package plaid

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/code-payments/flipcash2-server/plaid"
)

func TestFindingOf(t *testing.T) {
	mk := func(status int, errorType plaid.ErrorType, code string) error {
		return &plaid.Error{StatusCode: status, Type: errorType, Code: code}
	}
	for _, tc := range []struct {
		err  error
		want finding
	}{
		{mk(400, plaid.ErrorTypeItemError, "ITEM_NOT_FOUND"), findingGone},
		{mk(400, plaid.ErrorTypeItemError, "ITEM_CONCURRENTLY_DELETED"), findingGone},

		{mk(400, plaid.ErrorTypeItemError, "NO_ACCOUNTS"), findingNoAccounts},
		{mk(400, plaid.ErrorTypeItemError, "NO_AUTH_ACCOUNTS"), findingNoAccounts},

		{mk(400, plaid.ErrorTypeInstitutionError, "INSTITUTION_DOWN"), findingBankDown},
		{mk(400, plaid.ErrorTypeInstitutionError, "INSTITUTION_NOT_RESPONDING"), findingBankDown},
		{mk(400, plaid.ErrorTypeInstitutionError, "INSTITUTION_NOT_AVAILABLE"), findingBankDown},

		{mk(400, plaid.ErrorTypeItemError, "ITEM_LOGIN_REQUIRED"), findingProblem},
		{mk(400, plaid.ErrorTypeItemError, "ACCESS_NOT_GRANTED"), findingProblem},
		{mk(400, plaid.ErrorTypeItemError, "ITEM_NOT_SUPPORTED"), findingProblem},
		{mk(400, plaid.ErrorTypeInstitutionError, "INSTITUTION_NO_LONGER_SUPPORTED"), findingProblem},
		{mk(400, plaid.ErrorTypeInvalidInput, "USER_PERMISSION_REVOKED"), findingProblem},
		{mk(400, plaid.ErrorTypeItemError, "USER_PERMISSION_REVOKED"), findingProblem},
		{mk(400, plaid.ErrorTypeItemError, "SOMETHING_NEW"), findingProblem},
		{fmt.Errorf("wrapped: %w", mk(400, plaid.ErrorTypeItemError, "ITEM_LOCKED")), findingProblem},

		// An ITEM_ERROR that is not about the connection.
		{mk(400, plaid.ErrorTypeItemError, "PRODUCT_NOT_READY"), findingNothing},
		{mk(400, plaid.ErrorTypeItemError, "PRODUCT_NOT_ENABLED"), findingNothing},
		{mk(400, plaid.ErrorTypeItemError, "PRODUCTS_NOT_SUPPORTED"), findingNothing},
		// Nor is Flipcash's setup, whatever type Plaid gives it.
		{mk(400, plaid.ErrorTypeItemError, "INVALID_PRODUCT"), findingNothing},
		{mk(400, plaid.ErrorTypeInstitutionError, "INSTITUTION_REGISTRATION_REQUIRED"), findingNothing},
		{mk(400, plaid.ErrorTypeInvalidInput, "INVALID_API_KEYS"), findingNothing},
		{mk(400, plaid.ErrorTypeInvalidRequest, "INVALID_FIELD"), findingNothing},
		{mk(400, plaid.ErrorTypeInvalidRequest, "SOMETHING_NEW"), findingNothing},
		{mk(429, plaid.ErrorTypeRateLimitExceeded, "CREDITS_EXHAUSTED"), findingNothing},

		{mk(400, plaid.ErrorTypeInvalidInput, "INVALID_ACCESS_TOKEN"), findingNothing},
		{mk(429, plaid.ErrorTypeRateLimitExceeded, "ACCOUNTS_LIMIT"), findingNothing},
		{mk(500, plaid.ErrorTypeAPIError, "INTERNAL_SERVER_ERROR"), findingNothing},
		{mk(502, "", ""), findingNothing},
		{mk(400, plaid.ErrorTypeInstitutionError, "SOMETHING_NEW"), findingNothing},
		{mk(400, plaid.ErrorTypeOAuthError, "SOMETHING_NEW"), findingNothing},
		{mk(400, "SOMETHING_NEW", "SOMETHING_NEW"), findingNothing},
		{context.DeadlineExceeded, findingNothing},
		{errors.New("connection refused"), findingNothing},
		{plaid.ErrMalformedResponse, findingNothing},
		{ErrTokenUnreadable, findingNothing},
		{nil, findingNothing},
	} {
		require.Equal(t, tc.want, findingOf(tc.err), "%v", tc.err)
	}
}

func TestNewLinkRead(t *testing.T) {
	ends, moved := now.Add(time.Hour), now.Add(365*24*time.Hour)
	link := &BankLink{ItemID: "item-1", ConsentExpiresAt: &ends}
	itemError := &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLoginRequired, ErrorCodeReason: "OAUTH_CONSENT_EXPIRED"}
	accounts := &plaid.Accounts{
		Accounts: []plaid.Account{
			plaidAccount("a", nil),
			plaidAccount("credit", func(a *plaid.Account) { a.Type = plaid.AccountTypeCredit }),
		},
		Item: plaid.Item{ItemID: "item-1", ConsentExpirationTime: &moved, AuthMethod: "INSTANT_MATCH"},
	}
	inError, none := *accounts, *accounts
	inError.Item.Error = itemError
	none.Accounts = accounts.Accounts[1:]
	a := []SharedAccount{{PlaidAccountID: "a", PersistentAccountID: "persistent-a", Name: "Everyday Checking", Mask: "0000", Type: AccountTypeChecking}}

	for name, tc := range map[string]struct {
		accounts *plaid.Accounts
		err      error
		want     LinkRead
	}{
		// However the accounts were verified, since an update can change it.
		"accounts":                 {accounts, nil, LinkRead{ConsentExpiresAt: &moved, AccountsKnown: true, Accounts: a}},
		"accounts and an error":    {&inError, nil, LinkRead{ConsentExpiresAt: &moved, AccountsKnown: true, Accounts: a, ItemError: itemError}},
		"no account to link":       {&none, nil, LinkRead{ConsentExpiresAt: &moved, AccountsKnown: true}},
		"no accounts":              {nil, &plaid.Error{StatusCode: 400, Type: plaid.ErrorTypeItemError, Code: plaid.CodeNoAccounts}, LinkRead{ConsentExpiresAt: &ends, AccountsKnown: true}},
		"a problem, accounts kept": {nil, &plaid.Error{StatusCode: 400, Type: plaid.ErrorTypeItemError, Code: plaid.CodeItemLocked}, LinkRead{ConsentExpiresAt: &ends, ItemError: &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLocked}}},
		"bank down, accounts kept": {nil, &plaid.Error{StatusCode: 400, Type: plaid.ErrorTypeInstitutionError, Code: plaid.CodeInstitutionDown}, LinkRead{ConsentExpiresAt: &ends, ItemError: &plaid.ItemError{ErrorType: plaid.ErrorTypeInstitutionError, ErrorCode: plaid.CodeInstitutionDown}}},
		"no answer":                {nil, context.DeadlineExceeded, LinkRead{ConsentExpiresAt: &ends, Unreachable: true}},
		"unreadable token":         {nil, fmt.Errorf("%w: x", ErrTokenUnreadable), LinkRead{ConsentExpiresAt: &ends, Unreachable: true}},
	} {
		t.Run(name, func(t *testing.T) {
			got := newLinkRead(link, now, tc.accounts, tc.err)
			tc.want.ItemID, tc.want.StartedAt = "item-1", now
			require.Equal(t, &tc.want, got)
			require.NoError(t, got.Validate())
		})
	}
}

func TestNeedsRead(t *testing.T) {
	link := func(age time.Duration) *BankLink {
		return &BankLink{Accounts: []*BankAccount{held("a", "")}, ReadAt: now.Add(-age)}
	}
	require.False(t, needsRead(link(0), now))
	require.False(t, needsRead(link(freshFor-1), now))
	require.True(t, needsRead(link(freshFor), now))

	// One to try later is read however recent it is, and no other is.
	later, broken := link(0), link(0)
	later.Unreachable = true
	broken.ItemError = &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLoginRequired}
	require.True(t, needsRead(later, now))
	require.False(t, needsRead(broken, now))
}
