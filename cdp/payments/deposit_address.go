package payments

import (
	"context"
	"crypto/ed25519"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/mr-tron/base58"

	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/customers"
)

const (
	// Coinbase calls a deposit address a deposit destination.
	depositAddressesPath = "/v2/deposit-destinations"

	depositTypeCrypto = "crypto"
	networkSolana     = "solana"
)

var depositAddressIDPattern = regexp.MustCompile(`^depositDestination_[a-f0-9\-]{36}$`)

// DepositAddressStatus is where a deposit address stands. A read keeps any
// status Coinbase returns.
type DepositAddressStatus string

const (
	// DepositAddressStatusActive: money sent to it is credited. It is the one
	// status in which an address is given to a user.
	DepositAddressStatusActive DepositAddressStatus = "active"
	// DepositAddressStatusPending: not ready yet.
	DepositAddressStatusPending DepositAddressStatus = "pending"
	// DepositAddressStatusInactive: not in use. What becomes of money sent to
	// it is not known.
	DepositAddressStatusInactive DepositAddressStatus = "inactive"
)

// DepositAddress is a Solana address that credits an account with the USDC
// sent to it, as USDC. A deposit is a completed Transfer whose Target is the
// account.
//
// A wrong one loses a user's money, so the client returns only an address
// that is the account's, on Solana, well formed, and with no conversion set
// on it. Anything else is cdp.ErrMalformedResponse.
type DepositAddress struct {
	ID        string
	AccountID string
	// Address is base58, of 32 bytes.
	Address   string
	Status    DepositAddressStatus
	CreatedAt time.Time
	UpdatedAt time.Time
}

// depositDestination is a deposit address as Coinbase returns it.
type depositDestination struct {
	ID        string `json:"depositDestinationId"`
	AccountID string `json:"accountId"`
	Crypto    struct {
		Network string `json:"network"`
		Address string `json:"address"`
	} `json:"crypto"`
	// Target is set when deposits are converted, or sent on elsewhere.
	Target    *struct{}            `json:"target"`
	Status    DepositAddressStatus `json:"status"`
	CreatedAt time.Time            `json:"createdAt"`
	UpdatedAt time.Time            `json:"updatedAt"`
}

// DepositAddressInput is what CreateDepositAddress submits. Every field is
// required.
type DepositAddressInput struct {
	// AccountID is the account deposits are credited to.
	AccountID string
	// RequesterIPAddress is the IPv4 or IPv6 address the user asked for the
	// deposit address from, never the server's.
	RequesterIPAddress string
}

type createDepositAddressRequest struct {
	AccountID  string               `json:"accountId"`
	Type       string               `json:"type"`
	Crypto     depositNetwork       `json:"crypto"`
	Compliance customers.Compliance `json:"compliance"`
}

type depositNetwork struct {
	Network string `json:"network"`
}

// CreateDepositAddress makes a new deposit address for an account.
//
// An account can have any number of them. Each new idempotency key makes
// another, and the earlier ones keep working. So a caller that wants one
// lists before it creates (ListDepositAddresses), and keeps the one it made.
//
// idempotencyKey is required, a UUID v4: the same request sent again under
// the same key returns the address the first one made. An account still being
// set up is ErrorTypeAccountNotReady, and one Coinbase does not know
// cdp.ErrorTypeInvalidRequest, not cdp.ErrorTypeNotFound.
func (c *Client) CreateDepositAddress(ctx context.Context, idempotencyKey string, input *DepositAddressInput) (*DepositAddress, error) {
	return trace(ctx, "CreateDepositAddress", func() (*DepositAddress, error) {
		if err := c.rest.ValidateIdempotencyKey(idempotencyKey); err != nil {
			return nil, err
		}
		if input == nil {
			return nil, c.rest.InvalidArgument("nil deposit address input")
		}
		if err := c.validateAccountID(input.AccountID); err != nil {
			return nil, err
		}
		if err := c.validateIPAddress("requester", input.RequesterIPAddress); err != nil {
			return nil, err
		}
		return c.depositAddress(ctx, input.AccountID, cdp.Request{
			Method:         http.MethodPost,
			Path:           depositAddressesPath,
			IdempotencyKey: idempotencyKey,
			Body: createDepositAddressRequest{
				AccountID:  input.AccountID,
				Type:       depositTypeCrypto,
				Crypto:     depositNetwork{Network: networkSolana},
				Compliance: customers.Compliance{RequesterIPAddress: input.RequesterIPAddress},
			},
			WantStatus: http.StatusCreated,
		})
	})
}

// GetDepositAddress reads a deposit address of an account. Coinbase answers
// for any of Flipcash's accounts, so the account is named to be checked: an
// address of another is refused.
func (c *Client) GetDepositAddress(ctx context.Context, accountID, id string) (*DepositAddress, error) {
	return trace(ctx, "GetDepositAddress", func() (*DepositAddress, error) {
		if err := c.validateAccountID(accountID); err != nil {
			return nil, err
		}
		if !depositAddressIDPattern.MatchString(id) {
			return nil, c.rest.InvalidArgument("malformed deposit address id")
		}
		return c.depositAddress(ctx, accountID, cdp.Request{
			Method:     http.MethodGet,
			Path:       depositAddressesPath + "/" + id,
			WantStatus: http.StatusOK,
		})
	})
}

func (c *Client) depositAddress(ctx context.Context, accountID string, r cdp.Request) (*DepositAddress, error) {
	r.Want = "a deposit address"
	var destination depositDestination
	if err := c.rest.Do(ctx, r, &destination); err != nil {
		return nil, err
	}
	if destination.Target != nil {
		return nil, c.rest.MalformedResponse("deposit address converts or forwards deposits")
	}
	return c.checkDepositAddress(accountID, destination)
}

// ListDepositAddresses reads all of an account's deposit addresses on Solana,
// newest first. It returns every one or an error, never part of the list,
// since a caller reads it to learn that there is none yet.
//
// One with a conversion set on it is left out. This client makes none, but
// Coinbase lets one be made by other means, and none can be deleted: refusing
// the list for it would leave the account without an address for good, and a
// caller that does not see it makes one that will do.
func (c *Client) ListDepositAddresses(ctx context.Context, accountID string) ([]DepositAddress, error) {
	return trace(ctx, "ListDepositAddresses", func() ([]DepositAddress, error) {
		if err := c.validateAccountID(accountID); err != nil {
			return nil, err
		}
		destinations, err := readAll[depositDestination](ctx, c, listRequest{
			path:  depositAddressesPath,
			query: url.Values{"accountId": {accountID}, "type": {depositTypeCrypto}, "network": {networkSolana}},
			items: "depositDestinations",
		})
		if err != nil {
			return nil, err
		}
		var addresses []DepositAddress
		for _, destination := range destinations {
			if destination.Target != nil {
				continue
			}
			address, err := c.checkDepositAddress(accountID, destination)
			if err != nil {
				return nil, err
			}
			addresses = append(addresses, *address)
		}
		return addresses, nil
	})
}

// checkDepositAddress refuses a deposit destination that is not a Solana
// address of the account.
func (c *Client) checkDepositAddress(accountID string, d depositDestination) (*DepositAddress, error) {
	if d.ID == "" {
		return nil, c.rest.MalformedResponse("deposit address has no id")
	}
	if d.AccountID != accountID {
		return nil, c.rest.MalformedResponse("deposit address is not the account's")
	}
	if d.Crypto.Network != networkSolana || !isSolanaAddress(d.Crypto.Address) {
		return nil, c.rest.MalformedResponse("deposit address is not a solana address")
	}
	return &DepositAddress{
		ID:        d.ID,
		AccountID: d.AccountID,
		Address:   d.Crypto.Address,
		Status:    d.Status,
		CreatedAt: d.CreatedAt,
		UpdatedAt: d.UpdatedAt,
	}, nil
}

// isSolanaAddress reports whether address is the base58 of 32 bytes. Whether
// anyone holds its key is not something an address shows.
func isSolanaAddress(address string) bool {
	decoded, err := base58.Decode(address)
	return err == nil && len(decoded) == ed25519.PublicKeySize
}
