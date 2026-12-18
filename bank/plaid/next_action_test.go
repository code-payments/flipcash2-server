package plaid

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"

	"github.com/code-payments/flipcash2-server/plaid"
)

func TestNextAction(t *testing.T) {
	itemError := func(code string) *plaid.ItemError {
		return &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: code}
	}
	bankError := func(code string) *plaid.ItemError {
		return &plaid.ItemError{ErrorType: plaid.ErrorTypeInstitutionError, ErrorCode: code}
	}
	in := func(d time.Duration) *time.Time {
		at := now.Add(d)
		return &at
	}
	some := []*BankAccount{held("a", "")}

	for name, tc := range map[string]struct {
		link BankLink
		want bankplaidpb.BankLink_NextAction
	}{
		"healthy": {BankLink{Accounts: some}, bankplaidpb.BankLink_NONE},

		"sign in again":      {BankLink{Accounts: some, ItemError: itemError(plaid.CodeItemLoginRequired)}, bankplaidpb.BankLink_RECONNECT},
		"permission revoked": {BankLink{Accounts: some, ItemError: &plaid.ItemError{ErrorType: plaid.ErrorTypeInvalidInput, ErrorCode: plaid.CodeUserPermissionRevoked}}, bankplaidpb.BankLink_RECONNECT},
		"unknown item error": {BankLink{Accounts: some, ItemError: itemError("SOMETHING_NEW")}, bankplaidpb.BankLink_RECONNECT},
		"locked":             {BankLink{Accounts: some, ItemError: itemError(plaid.CodeItemLocked)}, bankplaidpb.BankLink_FIX_AT_BANK},
		"password reset":     {BankLink{Accounts: some, ItemError: itemError(plaid.CodePasswordResetRequired)}, bankplaidpb.BankLink_FIX_AT_BANK},
		"setup":              {BankLink{Accounts: some, ItemError: itemError(plaid.CodeUserSetupRequired)}, bankplaidpb.BankLink_FIX_AT_BANK},
		"not supported":      {BankLink{Accounts: some, ItemError: itemError(plaid.CodeItemNotSupported)}, bankplaidpb.BankLink_REMOVE},
		"bank dropped":       {BankLink{Accounts: some, ItemError: bankError(plaid.CodeInstitutionNoLongerSupported)}, bankplaidpb.BankLink_REMOVE},
		"bank down":          {BankLink{Accounts: some, ItemError: bankError(plaid.CodeInstitutionDown)}, bankplaidpb.BankLink_TRY_LATER},

		// An Item's error that is not about the connection says nothing.
		"item error about a product": {BankLink{Accounts: some, ItemError: itemError(plaid.CodeProductNotReady)}, bankplaidpb.BankLink_NONE},
		"item error about the setup": {BankLink{Accounts: some, ItemError: &plaid.ItemError{ErrorType: plaid.ErrorTypeInvalidRequest, ErrorCode: plaid.CodeInvalidField}}, bankplaidpb.BankLink_NONE},
		"item error of no accounts":  {BankLink{ItemError: itemError(plaid.CodeNoAccounts)}, bankplaidpb.BankLink_CHOOSE_ACCOUNT},

		"no accounts": {BankLink{}, bankplaidpb.BankLink_CHOOSE_ACCOUNT},

		"consent long":          {BankLink{Accounts: some, ConsentExpiresAt: in(renewWindow + 1)}, bankplaidpb.BankLink_NONE},
		"consent ends in 14d":   {BankLink{Accounts: some, ConsentExpiresAt: in(renewWindow)}, bankplaidpb.BankLink_RENEW},
		"consent ends in 1ns":   {BankLink{Accounts: some, ConsentExpiresAt: in(1)}, bankplaidpb.BankLink_RENEW},
		"consent ends now":      {BankLink{Accounts: some, ConsentExpiresAt: in(0)}, bankplaidpb.BankLink_RECONNECT},
		"consent ended":         {BankLink{Accounts: some, ConsentExpiresAt: in(-time.Hour)}, bankplaidpb.BankLink_RECONNECT},
		"consent centuries out": {BankLink{Accounts: some, ConsentExpiresAt: ptr(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC))}, bankplaidpb.BankLink_NONE},

		// An announced disconnect is as the end of a consent, and the sooner of
		// the two counts.
		"disconnect far off":               {BankLink{Accounts: some, DisconnectsAt: in(renewWindow + 1)}, bankplaidpb.BankLink_NONE},
		"disconnect in 7d":                 {BankLink{Accounts: some, DisconnectsAt: in(disconnectNotice)}, bankplaidpb.BankLink_RENEW},
		"disconnect now":                   {BankLink{Accounts: some, DisconnectsAt: in(0)}, bankplaidpb.BankLink_RECONNECT},
		"disconnect before consent":        {BankLink{Accounts: some, DisconnectsAt: in(time.Hour), ConsentExpiresAt: in(renewWindow + 1)}, bankplaidpb.BankLink_RENEW},
		"disconnect after consent":         {BankLink{Accounts: some, DisconnectsAt: in(time.Hour), ConsentExpiresAt: in(-1)}, bankplaidpb.BankLink_RECONNECT},
		"disconnect passed before consent": {BankLink{Accounts: some, DisconnectsAt: in(-1), ConsentExpiresAt: in(time.Hour)}, bankplaidpb.BankLink_RECONNECT},

		// What comes before what.
		"unreachable over all":            {BankLink{Unreachable: true, ItemError: itemError(plaid.CodeItemNotSupported), ConsentExpiresAt: in(-1)}, bankplaidpb.BankLink_TRY_LATER},
		"bank down over no accounts":      {BankLink{ItemError: bankError(plaid.CodeInstitutionDown)}, bankplaidpb.BankLink_TRY_LATER},
		"error over no accounts":          {BankLink{ItemError: itemError(plaid.CodeItemLoginRequired)}, bankplaidpb.BankLink_RECONNECT},
		"fix at bank over ended consent":  {BankLink{Accounts: some, ItemError: itemError(plaid.CodeItemLocked), ConsentExpiresAt: in(-1)}, bankplaidpb.BankLink_FIX_AT_BANK},
		"remove over no accounts":         {BankLink{ItemError: itemError(plaid.CodeItemNotSupported)}, bankplaidpb.BankLink_REMOVE},
		"ended consent over no accounts":  {BankLink{ConsentExpiresAt: in(-1)}, bankplaidpb.BankLink_RECONNECT},
		"no accounts over ending consent": {BankLink{ConsentExpiresAt: in(time.Hour)}, bankplaidpb.BankLink_CHOOSE_ACCOUNT},
		"error over ending consent":       {BankLink{Accounts: some, ItemError: itemError(plaid.CodeItemLoginRequired), ConsentExpiresAt: in(time.Hour)}, bankplaidpb.BankLink_RECONNECT},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want.String(), nextAction(&tc.link, now).String())
		})
	}
}

// TestBankLink_HasProblem checks that a link has a problem exactly when Plaid
// reported one with its connection or its bank, as a processor token's
// ErrLinkNeedsAction is judged, and not for what else its next action says.
func TestBankLink_HasProblem(t *testing.T) {
	itemError := func(code string) *plaid.ItemError {
		return &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: code}
	}
	bankError := func(code string) *plaid.ItemError {
		return &plaid.ItemError{ErrorType: plaid.ErrorTypeInstitutionError, ErrorCode: code}
	}
	ended := now.Add(-time.Hour)
	for name, tc := range map[string]struct {
		link BankLink
		want bool
	}{
		"healthy":            {BankLink{}, false},
		"sign in again":      {BankLink{ItemError: itemError(plaid.CodeItemLoginRequired)}, true},
		"permission revoked": {BankLink{ItemError: &plaid.ItemError{ErrorType: plaid.ErrorTypeInvalidInput, ErrorCode: plaid.CodeUserPermissionRevoked}}, true},
		"unknown item error": {BankLink{ItemError: itemError("SOMETHING_NEW")}, true},
		"not supported":      {BankLink{ItemError: itemError(plaid.CodeItemNotSupported)}, true},
		"bank down":          {BankLink{ItemError: bankError(plaid.CodeInstitutionDown)}, true},
		"bank dropped":       {BankLink{ItemError: bankError(plaid.CodeInstitutionNoLongerSupported)}, true},

		"item error about a product": {BankLink{ItemError: itemError(plaid.CodeProductNotReady)}, false},
		"item error of no accounts":  {BankLink{ItemError: itemError(plaid.CodeNoAccounts)}, false},
		"unreachable":                {BankLink{Unreachable: true}, false},
		"consent ended":              {BankLink{ConsentExpiresAt: &ended}, false},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.link.HasProblem())
		})
	}
}

func TestRelinkBy(t *testing.T) {
	sooner, later := now.Add(time.Hour), now.Add(2*time.Hour)
	for _, tc := range []struct{ consent, disconnect, want *time.Time }{
		{nil, nil, nil},
		{&sooner, nil, &sooner},
		{nil, &sooner, &sooner},
		{&sooner, &later, &sooner},
		{&later, &sooner, &sooner},
		{&sooner, &sooner, &sooner},
	} {
		require.Equal(t, tc.want, (&BankLink{ConsentExpiresAt: tc.consent, DisconnectsAt: tc.disconnect}).relinkBy())
	}
}

func ptr[T any](v T) *T { return &v }
