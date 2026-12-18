package paymentstest

import (
	"crypto/sha256"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/mr-tron/base58"

	"github.com/code-payments/flipcash2-server/cdp/payments"
)

// accountNamePattern is Coinbase's AccountName.
var accountNamePattern = regexp.MustCompile(`^[a-zA-Z0-9 -]{1,64}$`)

// asset is an asset an account can hold, as Coinbase describes it.
type asset struct {
	symbol   payments.Asset
	wireName string
	kind     string
	name     string
	decimals int
}

var assets = []asset{
	{payments.AssetUSD, "USD", "fiat", "United States Dollar", 2},
	{payments.AssetUSDC, "USDC", "crypto", "USD Coin", 6},
}

func findAsset(symbol payments.Asset) (asset, bool) {
	for _, a := range assets {
		if a.symbol == symbol {
			return a, true
		}
	}
	return asset{}, false
}

type account struct {
	id         string
	customerID string
	name       string
	createdAt  time.Time
	// balances is nil until the account has held something.
	balances map[payments.Asset]int64
	// notReady is set while the account refuses deposit addresses.
	notReady bool
}

func (a *account) add(asset payments.Asset, micros int64) {
	if a.balances == nil {
		a.balances = make(map[payments.Asset]int64)
	}
	a.balances[asset] += micros
}

type depositAddress struct {
	id        string
	accountID string
	address   string
	status    payments.DepositAddressStatus
	createdAt time.Time
	updatedAt time.Time
}

// SetNewAccountsReady sets whether accounts made from now on are ready for
// deposit addresses at once, as they are unless a test says otherwise. One
// that is not refuses them with 409 account_not_ready until SetAccountReady.
func (s *Server) SetNewAccountsReady(ready bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.newAccountsNotReady = !ready
}

// SetAccountReady sets whether an account is ready for deposit addresses, as
// Coinbase sets one up, and reports whether there is such an account.
func (s *Server) SetAccountReady(accountID string, ready bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.findAccount(accountID)
	if a == nil {
		return false
	}
	a.notReady = !ready
	return true
}

// SetNewDepositAddressStatus sets the status deposit addresses made from now
// on start in, active unless a test says otherwise.
func (s *Server) SetNewDepositAddressStatus(status payments.DepositAddressStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.newDepositAddressStatus = status
}

// SetDepositAddressStatus moves a deposit address to status, as Coinbase
// would, and reports whether there is such an address.
func (s *Server) SetDepositAddressStatus(id string, status payments.DepositAddressStatus) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.depositAddresses {
		if d.id == id {
			d.status, d.updatedAt = status, s.now()
			return true
		}
	}
	return false
}

// SetBalance sets what an account holds of an asset. It panics if there is no
// such account, as Balance does.
func (s *Server) SetBalance(accountID string, asset payments.Asset, balance string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.findAccount(accountID)
	a.add(asset, mustParseMicros(balance)-a.balances[asset])
}

// Balance is what an account holds of an asset, without trailing zeros.
func (s *Server) Balance(accountID string, asset payments.Asset) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return formatMicros(s.findAccount(accountID).balances[asset])
}

// Deposit sends USDC to a deposit address from a wallet outside Coinbase,
// which credits its account at once. It returns the ID of the deposit's
// transfer, and reports whether the address was there.
func (s *Server) Deposit(address, amount string) (transferID string, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.depositAddresses {
		if d.address != address {
			continue
		}
		micros := mustParseMicros(amount)
		t := s.newTransfer(
			party{address: fakeBase58("depositor"), asset: payments.AssetUSDC},
			party{accountID: d.accountID, asset: payments.AssetUSDC},
			micros, micros,
		)
		t.depositAddressID = d.id
		s.transfers = append(s.transfers, t)
		s.findAccount(d.accountID).add(payments.AssetUSDC, micros)
		s.complete(t)
		return t.id, true
	}
	return "", false
}

func (s *Server) findAccount(id string) *account {
	for _, a := range s.accounts {
		if a.id == id {
			return a
		}
	}
	return nil
}

// fakeBase58 is 32 bytes of their own for each name, in base58: an address or
// a transaction that is nobody's.
func fakeBase58(name string) string {
	hash := sha256.Sum256([]byte("paymentstest " + name))
	return base58.Encode(hash[:])
}

type wireCreateAccount struct {
	Owner      *string         `json:"owner"`
	Name       *string         `json:"name"`
	Compliance *wireCompliance `json:"compliance"`
}

func (s *Server) createAccount(body []byte) response {
	var req wireCreateAccount
	if !decodeStrict(body, &req) || absent(req.Owner, req.Name) || !accountNamePattern.MatchString(*req.Name) {
		return s.invalidRequest("Invalid account creation request.")
	}
	if problem := req.Compliance.problem(); problem != "" {
		return s.invalidRequest(problem)
	}
	capable, ok := s.customers[*req.Owner]
	if !ok {
		return s.invalidRequest("The owner does not exist.")
	}
	if !capable {
		return s.api.Error(http.StatusForbidden, "customer_not_authorized", "Customer is not authorized for one or more capabilities required by this action.")
	}
	for _, a := range s.accounts {
		if a.name == *req.Name {
			return s.api.Error(http.StatusConflict, "already_exists", "An account with this name already exists.")
		}
	}
	a := &account{
		id:         numberedID("account", len(s.accounts)+1),
		customerID: *req.Owner,
		name:       *req.Name,
		createdAt:  s.now(),
		notReady:   s.newAccountsNotReady,
	}
	s.accounts = append(s.accounts, a)
	return jsonResponse(http.StatusOK, a.toWire())
}

func (s *Server) getAccount(id string) response {
	a := s.findAccount(id)
	if a == nil {
		return s.notFound("Account")
	}
	return jsonResponse(http.StatusOK, a.toWire())
}

func (s *Server) listAccounts(query url.Values) response {
	pageSize, after, problem := parseList(query, "owner")
	if problem != "" {
		return s.invalidRequest(problem)
	}
	owner := query.Get("owner")
	var matching []*account
	for _, a := range s.accounts {
		if owner == "" || a.customerID == owner {
			matching = append(matching, a)
		}
	}
	accounts, next := page(matching, func(a *account) string { return a.id }, pageSize, after)
	out := wireAccountPage{Accounts: []map[string]string{}, NextPageToken: next}
	for _, a := range accounts {
		out.Accounts = append(out.Accounts, a.toWire())
	}
	return jsonResponse(http.StatusOK, out)
}

type wireAccountPage struct {
	Accounts      []map[string]string `json:"accounts"`
	NextPageToken string              `json:"nextPageToken,omitempty"`
}

func (a *account) toWire() map[string]string {
	return map[string]string{
		"accountId": a.id,
		"type":      "cdp",
		"owner":     a.customerID,
		"name":      a.name,
		"createdAt": stamp(a.createdAt),
		"updatedAt": stamp(a.createdAt),
	}
}

func (s *Server) listBalances(id string, query url.Values) response {
	pageSize, after, problem := parseList(query)
	if problem != "" {
		return s.invalidRequest(problem)
	}
	a := s.findAccount(id)
	if a == nil {
		return s.notFound("Account")
	}
	held := assets
	if a.balances == nil {
		held = nil
	}
	held, next := page(held, func(a asset) string { return a.wireName }, pageSize, after)
	out := wireBalancePage{Balances: []wireBalance{}, NextPageToken: next}
	for _, held := range held {
		amount := formatMicros(a.balances[held.symbol])
		out.Balances = append(out.Balances, wireBalance{
			Asset:  map[string]any{"symbol": held.wireName, "type": held.kind, "name": held.name, "decimals": held.decimals},
			Amount: map[string]map[string]string{held.wireName: {"available": amount, "total": amount}},
		})
	}
	return jsonResponse(http.StatusOK, out)
}

type wireBalancePage struct {
	Balances      []wireBalance `json:"balances"`
	NextPageToken string        `json:"nextPageToken,omitempty"`
}

type wireBalance struct {
	Asset  map[string]any               `json:"asset"`
	Amount map[string]map[string]string `json:"amount"`
}

type wireCreateDepositAddress struct {
	AccountID *string `json:"accountId"`
	Type      *string `json:"type"`
	Crypto    *struct {
		Network *string `json:"network"`
	} `json:"crypto"`
	Compliance *wireCompliance `json:"compliance"`
}

func (s *Server) createDepositAddress(body []byte) response {
	var req wireCreateDepositAddress
	if !decodeStrict(body, &req) || req.Crypto == nil || absent(req.AccountID, req.Type, req.Crypto.Network) ||
		*req.Type != "crypto" || *req.Crypto.Network != "solana" {
		return s.invalidRequest("Invalid network specified or missing required fields.")
	}
	if problem := req.Compliance.problem(); problem != "" {
		return s.invalidRequest(problem)
	}
	a := s.findAccount(*req.AccountID)
	if a == nil {
		return s.invalidRequest("The account does not exist.")
	}
	if a.notReady {
		return s.api.Error(http.StatusConflict, "account_not_ready", "The account is not ready yet.")
	}
	id := numberedID("depositDestination", len(s.depositAddresses)+1)
	d := &depositAddress{
		id:        id,
		accountID: *req.AccountID,
		address:   fakeBase58(id),
		status:    s.newDepositAddressStatus,
		createdAt: s.now(),
		updatedAt: s.now(),
	}
	s.depositAddresses = append(s.depositAddresses, d)
	return jsonResponse(http.StatusCreated, d.toWire())
}

func (s *Server) getDepositAddress(id string) response {
	for _, d := range s.depositAddresses {
		if d.id == id {
			return jsonResponse(http.StatusOK, d.toWire())
		}
	}
	return s.notFound("Deposit address")
}

func (s *Server) listDepositAddresses(query url.Values) response {
	pageSize, after, problem := parseList(query, "accountId", "type", "network")
	if problem != "" {
		return s.invalidRequest(problem)
	}
	matches := func(filter, value string) bool { return !query.Has(filter) || query.Get(filter) == value }
	var matching []*depositAddress
	for _, d := range s.depositAddresses {
		if matches("accountId", d.accountID) && matches("type", "crypto") && matches("network", "solana") {
			matching = append(matching, d)
		}
	}
	addresses, next := page(matching, func(d *depositAddress) string { return d.id }, pageSize, after)
	out := wireDepositAddressPage{DepositDestinations: []wireDepositAddress{}, NextPageToken: next}
	for _, d := range addresses {
		out.DepositDestinations = append(out.DepositDestinations, d.toWire())
	}
	return jsonResponse(http.StatusOK, out)
}

type wireDepositAddressPage struct {
	DepositDestinations []wireDepositAddress `json:"depositDestinations"`
	NextPageToken       string               `json:"nextPageToken,omitempty"`
}

type wireDepositAddress struct {
	ID        string            `json:"depositDestinationId"`
	AccountID string            `json:"accountId"`
	Type      string            `json:"type"`
	Crypto    map[string]string `json:"crypto"`
	Status    string            `json:"status"`
	CreatedAt string            `json:"createdAt"`
	UpdatedAt string            `json:"updatedAt"`
}

func (d *depositAddress) toWire() wireDepositAddress {
	return wireDepositAddress{
		ID:        d.id,
		AccountID: d.accountID,
		Type:      "crypto",
		Crypto:    map[string]string{"network": "solana", "address": d.address},
		Status:    string(d.status),
		CreatedAt: stamp(d.createdAt),
		UpdatedAt: stamp(d.updatedAt),
	}
}
