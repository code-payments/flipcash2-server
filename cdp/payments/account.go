package payments

import (
	"context"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/customers"
)

const accountsPath = "/v2/accounts"

// Coinbase's AccountId and AccountName, and a balance as it writes one, which
// may be zero. Checking an ID keeps a caller's value from ever changing the
// request's path.
var (
	accountIDPattern   = regexp.MustCompile(`^account_[a-f0-9\-]{36}$`)
	accountNamePattern = regexp.MustCompile(`^[a-zA-Z0-9 -]{1,64}$`)
	balancePattern     = regexp.MustCompile(`^-?(?:\d+\.?\d*|\.\d+)$`)
)

// Account is a customer's account at Coinbase, which holds their money on its
// way to their bank. It is for good: no account can be closed. Deleting the
// customer leaves the account readable and refuses every transfer out of it,
// so money still in it then is stuck, and a customer is deleted only once
// their account is empty (GetBalances).
type Account struct {
	ID string `json:"accountId"`
	// CustomerID is whose account it is. GetAccount also finds Flipcash's
	// own, on which it is the ID of a Coinbase entity and not a customer, so
	// a caller given an account's ID checks it.
	CustomerID string `json:"owner"`
	// Name is empty on an account made without one, which CreateAccount does
	// not do.
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// AccountInput is what CreateAccount submits. Every field is required.
type AccountInput struct {
	// CustomerID is whose account it will be. They must hold the capabilities
	// customers.CapabilityCustodyCrypto, CapabilityCustodyFiat and
	// CapabilityCustodyStablecoin.
	CustomerID string
	// Name is 1 to 64 letters, digits, spaces and hyphens, and no other of
	// Flipcash's accounts may have it: see CreateAccount.
	Name string
	// RequesterIPAddress is the IPv4 or IPv6 address the user asked for the
	// account from, never the server's.
	RequesterIPAddress string
}

type createAccountRequest struct {
	Owner      string               `json:"owner"`
	Name       string               `json:"name"`
	Compliance customers.Compliance `json:"compliance"`
}

// CreateAccount opens an account for a customer.
//
// Names are unique across all of Flipcash's accounts, and a caller builds on
// that: with a name derived from the user, a second account for them cannot
// be made, whatever is lost or raced. It is refused as
// cdp.ErrorTypeAlreadyExists, and ListAccounts then finds the first.
//
// A customer without the capabilities is ErrorTypeCustomerNotAuthorized. One
// Coinbase does not know is cdp.ErrorTypeInvalidRequest, not
// cdp.ErrorTypeNotFound.
//
// idempotencyKey is required, a UUID v4: the same request sent again under
// the same key returns the account the first one made. A refusal is remembered
// under its key too, so once its cause is gone, the customer verified, it
// takes a new key.
func (c *Client) CreateAccount(ctx context.Context, idempotencyKey string, input *AccountInput) (*Account, error) {
	return trace(ctx, "CreateAccount", func() (*Account, error) {
		if err := c.rest.ValidateIdempotencyKey(idempotencyKey); err != nil {
			return nil, err
		}
		if input == nil {
			return nil, c.rest.InvalidArgument("nil account input")
		}
		if err := c.validateCustomerID(input.CustomerID); err != nil {
			return nil, err
		}
		if !accountNamePattern.MatchString(input.Name) {
			return nil, c.rest.InvalidArgument("malformed account name")
		}
		if err := c.validateIPAddress("requester", input.RequesterIPAddress); err != nil {
			return nil, err
		}
		account, err := c.account(ctx, cdp.Request{
			Method:         http.MethodPost,
			Path:           accountsPath,
			IdempotencyKey: idempotencyKey,
			Body: createAccountRequest{
				Owner:      input.CustomerID,
				Name:       input.Name,
				Compliance: customers.Compliance{RequesterIPAddress: input.RequesterIPAddress},
			},
		})
		if err != nil {
			return nil, err
		}
		if account.CustomerID != input.CustomerID {
			return nil, c.rest.MalformedResponse("account is not the customer's")
		}
		return account, nil
	})
}

// GetAccount reads an account, whoever's it is: see Account.CustomerID.
func (c *Client) GetAccount(ctx context.Context, id string) (*Account, error) {
	return trace(ctx, "GetAccount", func() (*Account, error) {
		if err := c.validateAccountID(id); err != nil {
			return nil, err
		}
		return c.account(ctx, cdp.Request{
			Method: http.MethodGet,
			Path:   accountsPath + "/" + id,
		})
	})
}

func (c *Client) account(ctx context.Context, r cdp.Request) (*Account, error) {
	r.WantStatus = http.StatusOK
	r.Want = "an account"
	var account Account
	if err := c.rest.Do(ctx, r, &account); err != nil {
		return nil, err
	}
	if account.ID == "" {
		return nil, c.rest.MalformedResponse("account has no id")
	}
	return &account, nil
}

// ListAccounts reads all of a customer's accounts, newest first. It returns
// every one or an error, never part of the list, since a caller reads it to
// learn that there is no account yet.
//
// The customer ID is required because the same request without one answers
// with every account Flipcash can see. Money sent to another's is lost to the
// user, so a list holding an account of anyone but the customer is refused
// whole (cdp.ErrMalformedResponse).
func (c *Client) ListAccounts(ctx context.Context, customerID string) ([]Account, error) {
	return trace(ctx, "ListAccounts", func() ([]Account, error) {
		if err := c.validateCustomerID(customerID); err != nil {
			return nil, err
		}
		accounts, err := readAll[Account](ctx, c, listRequest{
			path:  accountsPath,
			query: url.Values{"owner": {customerID}},
			items: "accounts",
		})
		if err != nil {
			return nil, err
		}
		for _, account := range accounts {
			if account.ID == "" {
				return nil, c.rest.MalformedResponse("account has no id")
			}
			if account.CustomerID != customerID {
				return nil, c.rest.MalformedResponse("account is not the customer's")
			}
		}
		return accounts, nil
	})
}

// Balance is what an account holds of one asset, as Coinbase's decimal
// strings in whole units of it (see Transfer).
type Balance struct {
	// Asset is in lower case, however Coinbase wrote it.
	Asset Asset
	// Available is what a transfer can take.
	Available string
	// Total is Available and what Coinbase has on hold.
	Total string
}

type accountBalance struct {
	Asset struct {
		Symbol string `json:"symbol"`
	} `json:"asset"`
	// Amount is the balance in the asset itself, and possibly its worth in
	// others, by symbol.
	Amount map[string]struct {
		Available string `json:"available"`
		Total     string `json:"total"`
	} `json:"amount"`
}

// GetBalances reads what an account holds, every asset or an error. An asset
// not in it is one the account has none of: a new account lists nothing, and
// one that has held money lists assets it has none of too.
//
// An account still being set up is ErrorTypeAccountNotReady. A balance that
// cannot be read is cdp.ErrMalformedResponse, never zero.
func (c *Client) GetBalances(ctx context.Context, accountID string) ([]Balance, error) {
	return trace(ctx, "GetBalances", func() ([]Balance, error) {
		if err := c.validateAccountID(accountID); err != nil {
			return nil, err
		}
		listed, err := readAll[accountBalance](ctx, c, listRequest{
			path:  accountsPath + "/" + accountID + "/balances",
			query: url.Values{},
			items: "balances",
		})
		if err != nil {
			return nil, err
		}
		var balances []Balance
		for _, b := range listed {
			balance := Balance{Asset: Asset(strings.ToLower(b.Asset.Symbol))}
			// Coinbase's Sandbox writes symbols in upper case, and its API
			// reference in lower case.
			for symbol, amount := range b.Amount {
				if strings.EqualFold(symbol, b.Asset.Symbol) {
					balance.Available, balance.Total = amount.Available, amount.Total
				}
			}
			if balance.Asset == "" || !balancePattern.MatchString(balance.Available) || !balancePattern.MatchString(balance.Total) {
				return nil, c.rest.MalformedResponse("balance has no asset, or no amount of it")
			}
			balances = append(balances, balance)
		}
		return balances, nil
	})
}

func (c *Client) validateAccountID(id string) error {
	if !accountIDPattern.MatchString(id) {
		return c.rest.InvalidArgument("malformed account id")
	}
	return nil
}

func (c *Client) validateCustomerID(id string) error {
	if !customers.IsCustomerID(id) {
		return c.rest.InvalidArgument("malformed customer id")
	}
	return nil
}
