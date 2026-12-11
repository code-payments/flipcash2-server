// Package plaidtest is an in-process fake of Plaid's API for tests: an
// httptest server speaking the same JSON API as Plaid for the endpoints
// package plaid calls, so tests drive the real plaid.Client against it (it
// satisfies plaid.API) rather than a mock.
//
// The fake is stateful. A test creates an Item as Link would
// (CreatePublicToken), the code under test exchanges the public token and
// reads, updates and removes the Item through the API, and the test changes
// the Item underneath it as the bank, the user or Plaid would: SetItemError,
// ClearItemError, SetConsentExpirationTime, ChangeAccountID, AddAccount,
// RemoveAccount and RemoveItem. CreateUpdatePublicToken gives the public
// token Link returns from an update. FailNext, FailNextOn and FailNextStatus
// make a request fail before it does anything; LoseNextAnswer lets it take
// effect and drops the answer. LinkTokenRequests and ProcessorTokens show
// what was asked for. It is deterministic: IDs, tokens and request IDs come
// from counters, time from an injectable clock.
//
// It sends no webhook by itself, whatever happens to an Item, so that a test
// decides which come, when, and how often. NewWebhook makes one, signed as
// Plaid signs, for the test to send, or one spoiled by a WebhookFault.
//
// What follows Plaid's docs:
//
//   - Every request is a POST whose JSON body carries client_id and secret
//     (ClientID, Secret); wrong ones are INVALID_API_KEYS. A field the fake
//     does not know is UNKNOWN_FIELDS, a missing required one
//     MISSING_FIELDS, an unknown endpoint 404 NOT_FOUND.
//   - A public token expires PublicTokenLifetime after it was made. An
//     unknown or expired one is INVALID_PUBLIC_TOKEN.
//   - A link token expires after 4 hours for a new link and 30 minutes in
//     update mode. A link token names products for a new link only; in
//     update mode account_filters needs update.account_selection_enabled.
//     redirect_uri and android_package_name are never both set.
//   - /item/get answers 200 with item.error set when the Item is in error;
//     /accounts/get fails with that error.
//   - A removed Item (by /item/remove or RemoveItem) answers ITEM_NOT_FOUND
//     on every endpoint that takes its access token, /item/remove included;
//     an access token Plaid never issued is INVALID_ACCESS_TOKEN.
//   - /processor/token/create for an account not on the Item is
//     INVALID_ACCOUNT_ID; /institutions/get_by_id for an unknown
//     institution is INVALID_INSTITUTION.
//   - A webhook carries a Plaid-Verification header, an ES256 JWT with the time
//     and the SHA-256 of the body. /webhook_verification_key/get gives the key
//     for its key ID, with expired_at set once Plaid stopped using it, and is
//     INVALID_WEBHOOK_VERIFICATION_KEY_ID for a key ID Plaid never used.
//   - persistent_account_id is sent only for accounts that have one. By
//     default it is made from the bank and the mask, so linking a bank again
//     finds the same accounts under new account IDs, as at Sandbox's Chase.
//
// What was observed in Plaid's Sandbox and its docs do not say:
//
//   - A new link's auth.reroute_to_credentials may be anything but OFF only
//     with same-day micro-deposits on, and auth.database_insights_enabled
//     may not be true at all; otherwise it is INVALID_FIELD.
//   - Exchanging a public token again before it expires returns the same
//     access token and Item; once the Item is removed, it is
//     INVALID_PUBLIC_TOKEN. The public token of an update exchanges to the
//     Item updated and its access token.
//   - /item/get gives the Item's created_at, in whole seconds: the time its
//     public token was made, which nothing done to the Item later moves.
//     /accounts/get leaves it out of its item. Plaid's docs say /item/get may
//     leave it out too (ItemSpec.NoCreatedAt).
//   - /institutions/get_by_id asked for US institutions answers with a
//     Canadian one, whose country_codes say so, and refuses one elsewhere as
//     INVALID_FIELD.
//   - /processor/token/create returns the same token for the same account
//     and processor, fails with the Item's error when it is in one, and is
//     INVALID_ACCOUNT_ID for an account that cannot move money: a CD or a
//     credit card, say, or one Plaid could not verify (AccountSpec.
//     NotPayable). Money market, HSA and cash management accounts, and
//     accounts in other currencies, do get one, so code that must not use
//     them has to refuse them itself.
//
// Where the fake decides what Plaid's docs leave open:
//
//   - /accounts/get on an Item with no accounts left, and no error set, is
//     NO_ACCOUNTS.
//   - In update mode, products or an auth object are refused
//     INVALID_FIELD (Plaid's docs say not to send them).
//   - /link/token/create in update mode does not care whether the Item is
//     in error; it refuses only a removed or unknown Item.
//   - Link itself is not modelled: CreatePublicToken stands for a user
//     finishing Link, and the account hooks stand for an update. So a test
//     can leave an Item with no accounts, which Link does not let a user do.
//   - Concurrent first calls to /processor/token/create for one account all
//     get the same token, where Plaid may give each its own.
package plaidtest

import (
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/code-payments/flipcash2-server/plaid"
)

const (
	// ClientID and Secret are the fake's API keys.
	ClientID = "plaidtest-client-id"
	Secret   = "plaidtest-secret"

	// DefaultInstitutionID is a known institution with no persistent
	// account IDs, Sandbox's First Platypus Bank.
	DefaultInstitutionID   = "ins_109508"
	DefaultInstitutionName = "First Platypus Bank"
	// TANInstitutionID is a known institution whose accounts get
	// persistent account IDs by default, as Sandbox's Chase does.
	TANInstitutionID   = "ins_56"
	TANInstitutionName = "Chase"

	PublicTokenLifetime     = 30 * time.Minute
	NewLinkTokenLifetime    = 4 * time.Hour
	UpdateLinkTokenLifetime = 30 * time.Minute
)

// Server is a fake Plaid API. All methods are safe for concurrent use,
// including alongside requests in flight.
type Server struct {
	httpServer *httptest.Server
	now        func() time.Time

	mu              sync.Mutex
	counter         int
	institutions    map[string]institution
	items           map[string]*item
	accessTokens    map[string]string // access token -> item ID
	publicTokens    map[string]*publicToken
	processorTokens map[string]ProcessorToken
	linkTokens      []LinkTokenRequest
	webhookKeys     []*webhookKey // the last signs
	failures        []failure
}

type institution struct {
	name string
	// country is its ISO 3166 code.
	country string
	tan     bool
}

type item struct {
	id                string
	institutionID     string
	noInstitution     bool
	createdAt         time.Time
	noCreatedAt       bool
	webhook           string
	accounts          []*account
	authMethod        string
	err               *errorSpec
	consentExpiration *time.Time
	removed           bool
	accessToken       string
}

type account struct {
	id, persistentID         string
	name, officialName, mask string
	accountType              plaid.AccountType
	subtype                  string
	currency                 string
	notPayable               bool
	verificationStatus       string
}

type publicToken struct {
	itemID  string
	expires time.Time
}

// errorSpec is a Plaid error as the fake answers it.
type errorSpec struct {
	status    int
	errorType plaid.ErrorType
	code      string
}

// failure is what a request meets instead of, or after, being handled.
type failure struct {
	// endpoint is the path it is for; empty for any.
	endpoint string
	spec     *errorSpec
	rawBody  bool
	// loseAnswer handles the request and then drops the connection.
	loseAnswer bool
}

// Option configures a Server.
type Option func(*Server)

// WithClock sets the fake's clock, which judges token expiry and signs webhooks.
func WithClock(now func() time.Time) Option {
	return func(s *Server) { s.now = now }
}

// NewServer starts a fake knowing DefaultInstitutionID and TANInstitutionID.
// Close it when done.
func NewServer(opts ...Option) *Server {
	s := &Server{
		now: time.Now,
		institutions: map[string]institution{
			DefaultInstitutionID: {name: DefaultInstitutionName, country: "US"},
			TANInstitutionID:     {name: TANInstitutionName, country: "US", tan: true},
		},
		items:           make(map[string]*item),
		accessTokens:    make(map[string]string),
		publicTokens:    make(map[string]*publicToken),
		processorTokens: make(map[string]ProcessorToken),
	}
	for _, opt := range opts {
		opt(s)
	}
	s.RotateWebhookKey()
	s.httpServer = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	return s
}

// Close shuts the server down.
func (s *Server) Close() {
	s.httpServer.Close()
}

// BaseURL is the base URL to give plaid.NewClient, the equivalent of
// plaid.SandboxBaseURL.
func (s *Server) BaseURL() string {
	return s.httpServer.URL
}

// Config is a plaid.Config for the fake, with a Link config suitable for
// tests; change what a test needs before calling plaid.NewClient.
func (s *Server) Config() plaid.Config {
	return plaid.Config{
		BaseURL:    s.BaseURL(),
		ClientID:   ClientID,
		Secret:     Secret,
		HTTPClient: s.httpServer.Client(),
		Link: plaid.LinkConfig{
			ClientName:         "Flipcash",
			RedirectURI:        "https://app.example.com/plaid/oauth",
			AndroidPackageName: "com.example.app",
		},
	}
}

// NewClient returns a plaid.Client for the fake, with Config.
func (s *Server) NewClient(log *zap.Logger) *plaid.Client {
	c, err := plaid.NewClient(log, s.Config())
	if err != nil {
		panic(err)
	}
	return c
}

// AccountSpec describes an account on an Item.
type AccountSpec struct {
	// Name defaults to "Plaid Checking" or "Plaid Saving".
	Name         string
	OfficialName string
	// Mask defaults to the first of 0000, 1111, 2222, ... no other account
	// on the Item has, as Sandbox's test user's accounts are numbered.
	Mask string
	// Type defaults to depository.
	Type plaid.AccountType
	// Subtype defaults to checking.
	Subtype string
	// Currency is the account's ISO currency code. It defaults to USD.
	Currency string
	// NotPayable makes it an account Plaid gives no processor token for,
	// with nothing in /accounts/get to tell, as the accounts a user shares
	// but does not verify at an Instant Match bank are.
	NotPayable bool
	// VerificationStatus is the account's verification_status, which Plaid
	// gives one verified by micro-deposits or against its database. It
	// defaults to none, as for one shared by signing in.
	VerificationStatus string
	// PersistentAccountID is the account's persistent ID; empty for one
	// made from the bank and the mask at a TAN institution, and none
	// elsewhere. NoPersistentID gives none at a TAN institution too.
	PersistentAccountID string
	NoPersistentID      bool
}

// ItemSpec describes an Item a user links.
type ItemSpec struct {
	// InstitutionID defaults to DefaultInstitutionID. It must be known
	// (see AddInstitution).
	InstitutionID string
	// Accounts default to one checking account.
	Accounts []AccountSpec
	// AuthMethod is the Item's auth_method. It defaults to INSTANT_AUTH.
	// NoAuthMethod gives it none, which Plaid sends as null.
	AuthMethod   string
	NoAuthMethod bool
	// NoInstitution leaves the bank out of what the Item tells, as Plaid does
	// for an Item with no connection to one.
	NoInstitution bool
	// NoCreatedAt leaves out when the Item was made, as Plaid's docs say it
	// may. Otherwise it is the fake's time when the public token was created.
	NoCreatedAt bool
	// Webhook is the Item's webhook URL.
	Webhook string
}

// AddInstitution makes a US institution known. tan gives its accounts
// persistent account IDs by default.
func (s *Server) AddInstitution(institutionID, name string, tan bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.institutions[institutionID] = institution{name: name, country: "US", tan: tan}
}

// AddForeignInstitution makes an institution in another country known, by its
// ISO 3166 code.
func (s *Server) AddForeignInstitution(institutionID, name, country string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.institutions[institutionID] = institution{name: name, country: country}
}

// CreatePublicToken creates an Item as a user finishing Link would, and
// returns its public token (valid for PublicTokenLifetime) and Item ID.
func (s *Server) CreatePublicToken(spec ItemSpec) (publicTokenValue string, itemID string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if spec.InstitutionID == "" {
		spec.InstitutionID = DefaultInstitutionID
	}
	if _, ok := s.institutions[spec.InstitutionID]; !ok {
		panic(fmt.Sprintf("plaidtest: unknown institution %q", spec.InstitutionID))
	}
	if len(spec.Accounts) == 0 {
		spec.Accounts = []AccountSpec{{}}
	}
	switch {
	case spec.NoAuthMethod:
		spec.AuthMethod = ""
	case spec.AuthMethod == "":
		spec.AuthMethod = plaid.AuthMethodInstantAuth
	}

	it := &item{
		id:            s.nextID("item"),
		institutionID: spec.InstitutionID,
		authMethod:    spec.AuthMethod,
		webhook:       spec.Webhook,
		noInstitution: spec.NoInstitution,
		createdAt:     s.now().UTC().Truncate(time.Second),
		noCreatedAt:   spec.NoCreatedAt,
	}
	for _, a := range spec.Accounts {
		it.accounts = append(it.accounts, s.newAccount(it, a))
	}
	s.items[it.id] = it
	return s.newPublicToken(it.id), it.id
}

// CreateUpdatePublicToken returns the public token Link returns when a user
// finishes an update of an Item. Nothing needs it: it exchanges to the same
// Item and access token. It is here to test that sending it as if a new bank
// had been linked does no harm.
func (s *Server) CreateUpdatePublicToken(itemID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.newPublicToken(s.mustItem(itemID).id)
}

func (s *Server) newPublicToken(itemID string) string {
	token := s.nextID("public-sandbox")
	s.publicTokens[token] = &publicToken{itemID: itemID, expires: s.now().Add(PublicTokenLifetime)}
	return token
}

// newAccount makes an account to be added to it.
func (s *Server) newAccount(it *item, spec AccountSpec) *account {
	a := &account{
		id:           s.nextID("acct"),
		persistentID: spec.PersistentAccountID,
		name:         spec.Name,
		officialName: spec.OfficialName,
		mask:         spec.Mask,
		accountType:  spec.Type,
		subtype:      spec.Subtype,
		currency:     spec.Currency,
		notPayable:   spec.NotPayable,

		verificationStatus: spec.VerificationStatus,
	}
	if a.currency == "" {
		a.currency = plaid.CurrencyUSD
	}
	if a.accountType == "" {
		a.accountType = plaid.AccountTypeDepository
	}
	if a.subtype == "" {
		a.subtype = plaid.AccountSubtypeChecking
	}
	if a.name == "" {
		a.name = "Plaid Checking"
		if a.subtype == plaid.AccountSubtypeSavings {
			a.name = "Plaid Saving"
		}
	}
	if a.mask == "" {
		a.mask = it.unusedMask()
	}
	if a.persistentID == "" && s.institutions[it.institutionID].tan {
		a.persistentID = fmt.Sprintf("persistent-%s-%s", it.institutionID, a.mask)
	}
	if spec.NoPersistentID {
		a.persistentID = ""
	}
	return a
}

// unusedMask returns the first of 0000, 1111, 2222, ... that no account on
// the Item has.
func (it *item) unusedMask() string {
	used := make(map[string]bool, len(it.accounts))
	for _, a := range it.accounts {
		used[a.mask] = true
	}
	for n := 0; ; n++ {
		if mask := fmt.Sprintf("%04d", n*1111); !used[mask] {
			return mask
		}
	}
}

// SetItemError puts an Item into the error code (ITEM_LOGIN_REQUIRED,
// NO_ACCOUNTS, INSTITUTION_DOWN, ...): /item/get reports it and
// /accounts/get fails with it. It panics on a code the fake does not know
// (see FailNext).
func (s *Server) SetItemError(itemID, code string) {
	spec := mustErrorSpec(code)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mustItem(itemID).err = spec
}

// ClearItemError puts an Item back in good health, as an update in Link
// would.
func (s *Server) ClearItemError(itemID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mustItem(itemID).err = nil
}

// SetConsentExpirationTime sets when the user's consent expires; nil for
// never.
func (s *Server) SetConsentExpirationTime(itemID string, t *time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t != nil {
		v := t.UTC()
		t = &v
	}
	s.mustItem(itemID).consentExpiration = t
}

// ChangeAccountID gives an account a new account_id, as Plaid does when it
// cannot reconcile the account with the bank, and returns it. The persistent
// account ID, if any, is kept; processor tokens for the old ID stop
// working.
func (s *Server) ChangeAccountID(itemID, accountID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.mustAccount(s.mustItem(itemID), accountID)
	a.id = s.nextID("acct")
	s.dropProcessorTokens(func(p ProcessorToken) bool { return p.ItemID == itemID && p.AccountID == accountID })
	return a.id
}

// AddAccount adds an account the user now shares (or the bank opened), and
// returns its account ID.
func (s *Server) AddAccount(itemID string, spec AccountSpec) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	it := s.mustItem(itemID)
	a := s.newAccount(it, spec)
	it.accounts = append(it.accounts, a)
	return a.id
}

// RemoveAccount removes an account the user no longer shares (or closed).
// Processor tokens for it stop working.
func (s *Server) RemoveAccount(itemID, accountID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it := s.mustItem(itemID)
	s.mustAccount(it, accountID)
	kept := it.accounts[:0]
	for _, a := range it.accounts {
		if a.id != accountID {
			kept = append(kept, a)
		}
	}
	it.accounts = kept
	s.dropProcessorTokens(func(p ProcessorToken) bool { return p.ItemID == itemID && p.AccountID == accountID })
}

// RemoveItem removes an Item as the user deleting it at my.plaid.com would:
// it is gone, and answers ITEM_NOT_FOUND from then on.
func (s *Server) RemoveItem(itemID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeItem(s.mustItem(itemID))
}

// IsItemRemoved reports whether an Item was removed, through the API or
// RemoveItem.
func (s *Server) IsItemRemoved(itemID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mustItem(itemID).removed
}

// AccountIDs lists an Item's account IDs, in order.
func (s *Server) AccountIDs(itemID string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ids []string
	for _, a := range s.mustItem(itemID).accounts {
		ids = append(ids, a.id)
	}
	return ids
}

// FailNext makes the next request, whatever its endpoint, fail with the
// Plaid error code, with the error_type and HTTP status Plaid documents for
// it. Calls queue. It panics on a code the fake does not know.
func (s *Server) FailNext(code string) {
	spec := mustErrorSpec(code)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failures = append(s.failures, failure{spec: spec})
}

// FailNextOn is FailNext for the next request to endpoint, a path such as
// "/accounts/get", whatever other requests come before it. It panics on an
// endpoint the fake does not serve.
func (s *Server) FailNextOn(endpoint, code string) {
	spec := mustErrorSpec(code)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mustEndpoint(endpoint)
	s.failures = append(s.failures, failure{endpoint: endpoint, spec: spec})
}

// LoseNextAnswer lets the next request to endpoint take effect and then
// drops its connection, so the caller gets a transport error for a write
// that landed. It panics on an endpoint the fake does not serve.
func (s *Server) LoseNextAnswer(endpoint string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mustEndpoint(endpoint)
	s.failures = append(s.failures, failure{endpoint: endpoint, loseAnswer: true})
}

func (s *Server) mustEndpoint(endpoint string) {
	if _, ok := s.handlers()[endpoint]; !ok {
		panic(fmt.Sprintf("plaidtest: unknown endpoint %q", endpoint))
	}
}

// FailNextStatus makes the next request fail with HTTP status and a body
// that is not Plaid's, as a proxy in front of Plaid would. Calls queue
// with FailNext's.
func (s *Server) FailNextStatus(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failures = append(s.failures, failure{spec: &errorSpec{status: status}, rawBody: true})
}

// LinkTokenRequest is what a /link/token/create asked for.
type LinkTokenRequest struct {
	LinkToken  string
	Expiration time.Time

	ClientName                  string
	Language                    string
	CountryCodes                []string
	ClientUserID                string
	Products                    []string
	AdditionalConsentedProducts []string
	Webhook                     string
	RedirectURI                 string
	AndroidPackageName          string
	// AccountSubtypes is account_filters.depository.account_subtypes.
	AccountSubtypes []string
	// AccessToken and ItemID are set in update mode.
	AccessToken             string
	ItemID                  string
	AccountSelectionEnabled bool
	// Auth is the auth object as sent, nil when absent.
	Auth map[string]any
}

// LinkTokenRequests lists the link tokens created, oldest first.
func (s *Server) LinkTokenRequests() []LinkTokenRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]LinkTokenRequest(nil), s.linkTokens...)
}

// ProcessorToken is a processor token the fake issued and still honours.
type ProcessorToken struct {
	Token     string
	ItemID    string
	AccountID string
	Processor string
}

// ProcessorTokens lists the live processor tokens for an Item, by token.
func (s *Server) ProcessorTokens(itemID string) []ProcessorToken {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []ProcessorToken
	for _, p := range s.processorTokens {
		if p.ItemID == itemID {
			out = append(out, p)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Token < out[j].Token })
	return out
}

func (s *Server) removeItem(it *item) {
	it.removed = true
	s.dropProcessorTokens(func(p ProcessorToken) bool { return p.ItemID == it.id })
}

func (s *Server) dropProcessorTokens(match func(ProcessorToken) bool) {
	for token, p := range s.processorTokens {
		if match(p) {
			delete(s.processorTokens, token)
		}
	}
}

func (s *Server) mustItem(itemID string) *item {
	it, ok := s.items[itemID]
	if !ok {
		panic(fmt.Sprintf("plaidtest: unknown item %q", itemID))
	}
	return it
}

func (s *Server) mustAccount(it *item, accountID string) *account {
	for _, a := range it.accounts {
		if a.id == accountID {
			return a
		}
	}
	panic(fmt.Sprintf("plaidtest: item %q has no account %q", it.id, accountID))
}

// nextID returns prefix-NNNN, unique for the fake's lifetime. Callers hold
// mu.
func (s *Server) nextID(prefix string) string {
	s.counter++
	return fmt.Sprintf("%s-%04d", prefix, s.counter)
}

// knownErrors are the codes FailNext and SetItemError take, with the
// error_type and HTTP status Plaid's error reference gives each.
var knownErrors = map[string]errorSpec{
	plaid.CodeItemNotFound:                    {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeItemLoginRequired:               {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeItemLocked:                      {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodePasswordResetRequired:           {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeUserSetupRequired:               {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeItemNotSupported:                {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeItemConcurrentlyDeleted:         {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeUserPermissionRevoked:           {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeNoAccounts:                      {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeAccessNotGranted:                {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeNoAuthAccounts:                  {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeProductNotReady:                 {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeProductNotEnabled:               {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeProductsNotSupported:            {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	"MFA_NOT_SUPPORTED":                       {http.StatusBadRequest, plaid.ErrorTypeItemError, ""},
	plaid.CodeInvalidPublicToken:              {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeInvalidAccessToken:              {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeInvalidAccountID:                {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeInvalidInstitution:              {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeInvalidAPIKeys:                  {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeInvalidWebhookVerificationKeyID: {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeInvalidProduct:                  {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeInvalidLinkCustomization:        {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeUnauthorizedEnvironment:         {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeUnauthorizedRouteAccess:         {http.StatusBadRequest, plaid.ErrorTypeInvalidInput, ""},
	plaid.CodeInstitutionDown:                 {http.StatusBadRequest, plaid.ErrorTypeInstitutionError, ""},
	plaid.CodeInstitutionNotResponding:        {http.StatusBadRequest, plaid.ErrorTypeInstitutionError, ""},
	plaid.CodeInstitutionNotAvailable:         {http.StatusBadRequest, plaid.ErrorTypeInstitutionError, ""},
	plaid.CodeInstitutionNoLongerSupported:    {http.StatusBadRequest, plaid.ErrorTypeInstitutionError, ""},
	plaid.CodeInstitutionRegistrationRequired: {http.StatusBadRequest, plaid.ErrorTypeInstitutionError, ""},
	"UNSUPPORTED_RESPONSE":                    {http.StatusBadRequest, plaid.ErrorTypeInstitutionError, ""},
	plaid.CodeCreditsExhausted:                {http.StatusTooManyRequests, plaid.ErrorTypeRateLimitExceeded, ""},
	plaid.CodeTrialConnectionLimit:            {http.StatusTooManyRequests, plaid.ErrorTypeRateLimitExceeded, ""},
	"RATE_LIMIT":                              {http.StatusTooManyRequests, plaid.ErrorTypeRateLimitExceeded, ""},
	"ITEM_GET_LIMIT":                          {http.StatusTooManyRequests, plaid.ErrorTypeRateLimitExceeded, ""},
	"ACCOUNTS_LIMIT":                          {http.StatusTooManyRequests, plaid.ErrorTypeRateLimitExceeded, ""},
	plaid.CodeInvalidField:                    {http.StatusBadRequest, plaid.ErrorTypeInvalidRequest, ""},
	plaid.CodeInvalidConfiguration:            {http.StatusBadRequest, plaid.ErrorTypeInvalidRequest, ""},
	plaid.CodeIncompatibleAPIVersion:          {http.StatusBadRequest, plaid.ErrorTypeInvalidRequest, ""},
	"MISSING_FIELDS":                          {http.StatusBadRequest, plaid.ErrorTypeInvalidRequest, ""},
	"UNKNOWN_FIELDS":                          {http.StatusBadRequest, plaid.ErrorTypeInvalidRequest, ""},
	"NOT_FOUND":                               {http.StatusNotFound, plaid.ErrorTypeInvalidRequest, ""},
	plaid.CodeInternalServerError:             {http.StatusInternalServerError, plaid.ErrorTypeAPIError, ""},
	plaid.CodePlannedMaintenance:              {http.StatusServiceUnavailable, plaid.ErrorTypeAPIError, ""},
}

// ErrorCodes lists the codes FailNext and SetItemError take, so a test can
// check that it has an answer for each.
func ErrorCodes() []string {
	return slices.Sorted(maps.Keys(knownErrors))
}

func mustErrorSpec(code string) *errorSpec {
	spec, ok := knownErrors[code]
	if !ok {
		panic(fmt.Sprintf("plaidtest: unknown error code %q", code))
	}
	spec.code = code
	return &spec
}
