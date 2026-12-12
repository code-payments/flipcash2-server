package plaid

import "time"

// Product names, as Plaid spells them.
const (
	ProductAuth     = "auth"
	ProductIdentity = "identity"
)

// AccountType is Plaid's account type. Only depository accounts are linked.
type AccountType string

const (
	AccountTypeDepository AccountType = "depository"
	AccountTypeCredit     AccountType = "credit"
	AccountTypeLoan       AccountType = "loan"
	AccountTypeInvestment AccountType = "investment"
	AccountTypeOther      AccountType = "other"
)

// Depository subtypes Flipcash links.
const (
	AccountSubtypeChecking = "checking"
	AccountSubtypeSavings  = "savings"
)

// LinkToken is a token for opening Link, from /link/token/create. Token is a
// credential (see the package doc).
type LinkToken struct {
	Token      string
	Expiration time.Time
	RequestID  string
}

// PublicTokenExchange is the result of /item/public_token/exchange.
// AccessToken is a credential for the Item's lifetime (see the package doc).
type PublicTokenExchange struct {
	AccessToken string `json:"access_token"`
	ItemID      string `json:"item_id"`
	RequestID   string `json:"request_id"`
}

// Item is Plaid's Item: one user's connection to one bank. Fields Plaid
// sends as null decode to their zero value.
type Item struct {
	ItemID string `json:"item_id"`
	// CreatedAt is when Plaid made the Item, in whole seconds: when the public
	// token was made, not when it was exchanged, and an error on the Item does
	// not move it. It is nil on an Item from /accounts/get, which never carries
	// it. All of that was observed in the Sandbox, with public tokens made
	// without Link. Plaid's docs say /item/get leaves it out as well for an API
	// client not enabled for consented_use_cases and consented_data_scopes.
	CreatedAt *time.Time `json:"created_at"`
	// InstitutionID is the bank, as Plaid identifies it.
	InstitutionID   string `json:"institution_id"`
	InstitutionName string `json:"institution_name"`
	Webhook         string `json:"webhook"`
	// AuthMethod is how the Item's Auth data was obtained, e.g.
	// AuthMethodInstantAuth. It is the Item's, not each account's, so it is
	// only worth checking right after linking: at an Instant Match bank an
	// update can clear or change it without any account being verified
	// (observed in the Sandbox).
	AuthMethod string `json:"auth_method"`
	// Error is set when the Item needs attention (see Item.Error.Err).
	Error             *ItemError `json:"error"`
	AvailableProducts []string   `json:"available_products"`
	BilledProducts    []string   `json:"billed_products"`
	Products          []string   `json:"products"`
	ConsentedProducts []string   `json:"consented_products"`
	// ConsentExpirationTime is when the user's consent at the bank
	// expires; nil when it does not.
	ConsentExpirationTime *time.Time `json:"consent_expiration_time"`
	// UpdateType is "background" or "user_present_required".
	UpdateType string `json:"update_type"`
}

// ItemError is the error an Item is in, as /item/get reports it. Plaid's
// free-text messages are not kept.
type ItemError struct {
	ErrorType ErrorType `json:"error_type"`
	ErrorCode string    `json:"error_code"`
	// ErrorCodeReason refines some OAuth errors (OAUTH_CONSENT_EXPIRED,
	// OAUTH_USER_REVOKED, ...); usually empty.
	ErrorCodeReason string `json:"error_code_reason"`
}

// Err returns e as an *Error (StatusCode 0), so the predicates in errors.go
// apply to it; nil when e is nil.
func (e *ItemError) Err() error {
	if e == nil {
		return nil
	}
	return &Error{Type: e.ErrorType, Code: e.ErrorCode}
}

// AuthMethodInstantAuth is Item.AuthMethod for accounts verified by the user
// signing in to their bank, the one way Flipcash's Link policy allows.
const AuthMethodInstantAuth = "INSTANT_AUTH"

// Account is one of an Item's accounts, as /accounts/get reports it. Only
// identifying fields and the currency are decoded; amounts are not.
//
// Plaid does not narrow the accounts to the ones Flipcash links: an Item can
// carry other types and other currencies, and Plaid issues processor tokens
// for some of them (money market, HSA and cash management accounts, and
// accounts in euros, all observed in the Sandbox). A caller checks Type,
// Subtype and Balances.ISOCurrencyCode itself.
type Account struct {
	// AccountID changes when Plaid cannot reconcile the account with the
	// bank, and differs on every Item (see the package doc).
	AccountID string `json:"account_id"`
	// PersistentAccountID identifies the account across Items, at banks
	// with tokenized account numbers only; empty elsewhere.
	PersistentAccountID string      `json:"persistent_account_id"`
	Name                string      `json:"name"`
	OfficialName        string      `json:"official_name"`
	Mask                string      `json:"mask"`
	Type                AccountType `json:"type"`
	Subtype             string      `json:"subtype"`
	// VerificationStatus is how far the account is verified by micro-deposits
	// or against Plaid's database, of numbers the user typed, e.g.
	// "pending_automatic_verification" or "database_insights_pass". It is
	// empty for an account the user shared by signing in, which is neither.
	VerificationStatus string `json:"verification_status"`
	// Balances carries the account's currency, and no amount.
	Balances AccountBalances `json:"balances"`
}

// AccountBalances is what is decoded of an account's balances.
type AccountBalances struct {
	// ISOCurrencyCode is the account's currency, e.g. CurrencyUSD; empty
	// when Plaid has no ISO 4217 code for it.
	ISOCurrencyCode string `json:"iso_currency_code"`
}

// CurrencyUSD is US dollars, the one currency Flipcash links.
const CurrencyUSD = "USD"

// Accounts is the result of /accounts/get: the accounts the user shares,
// and the Item.
type Accounts struct {
	Accounts  []Account `json:"accounts"`
	Item      Item      `json:"item"`
	RequestID string    `json:"request_id"`
}

// Institution is a bank, from /institutions/get_by_id.
type Institution struct {
	InstitutionID string `json:"institution_id"`
	Name          string `json:"name"`
	// CountryCodes are the countries the bank is in, as ISO 3166 codes.
	CountryCodes []string `json:"country_codes"`
	// OAuth reports whether the bank signs users in through its own app or
	// website.
	OAuth bool `json:"oauth"`
}
