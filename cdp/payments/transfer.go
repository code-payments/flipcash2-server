package payments

import (
	"context"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"

	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/customers"
)

const transfersPath = "/v2/transfers"

// Coinbase's AccountId, transfer ID and PositiveDecimal. Checking an ID keeps
// a caller's value from ever changing the request's path.
var (
	accountIDPattern  = regexp.MustCompile(`^account_[a-f0-9\-]{36}$`)
	transferIDPattern = regexp.MustCompile(`^transfer_[a-f0-9\-]{36}$`)
	amountPattern     = regexp.MustCompile(`^\+?(?:(?:0*[1-9]\d*)(?:\.\d*)?|0*\.\d*[1-9]\d*)$`)
)

// Asset is an asset's symbol. The constants are the ones a withdrawal uses; a
// read keeps any symbol Coinbase returns.
type Asset string

const (
	AssetUSD  Asset = "usd"
	AssetUSDC Asset = "usdc"
)

// AmountType says which end of a withdrawal its amount is, and so who the
// fees come out of.
type AmountType string

const (
	// AmountTypeSource: the amount, in the source asset, leaves the Coinbase
	// account, and the bank receives it less the fees. It is the way to
	// withdraw a whole balance.
	AmountTypeSource AmountType = "source"
	// AmountTypeTarget: the bank receives exactly the amount, in US dollars,
	// and the fees leave the Coinbase account on top of it.
	AmountTypeTarget AmountType = "target"
)

// TransferStatus is where a transfer stands. A read keeps any status Coinbase
// returns.
type TransferStatus string

const (
	// TransferStatusQuoted: priced, with no money moved. It waits to be
	// executed until Transfer.ExpiresAt and fails then. A transfer created to
	// execute at once passes through it too, so on one of those it does not
	// mean the transfer waits for the caller.
	TransferStatusQuoted TransferStatus = "quoted"
	// TransferStatusProcessing: executing. A transfer can reach a final
	// status without ever being seen here.
	TransferStatusProcessing TransferStatus = "processing"
	// TransferStatusCompleted: done.
	TransferStatusCompleted TransferStatus = "completed"
	// TransferStatusFailed: failed for good, for Transfer.FailureDetails. It
	// cannot be executed again; the money needs a new transfer.
	TransferStatusFailed TransferStatus = "failed"
)

// FailureCode is why a transfer failed. Coinbase adds codes, so a caller
// must handle one it does not know; a read keeps it.
type FailureCode string

const (
	// FailureCodeRiskReviewRejected: a risk or compliance review refused it.
	FailureCodeRiskReviewRejected FailureCode = "risk_review_rejected"
	// FailureCodeInsufficientBalance: the account no longer held the money
	// when the transfer ran.
	FailureCodeInsufficientBalance FailureCode = "insufficient_balance"
	// FailureCodeQuoteValidationFailed: the quote no longer held when the
	// transfer ran.
	FailureCodeQuoteValidationFailed FailureCode = "quote_validation_failed"
	// FailureCodeValidationFailed: a rule not otherwise named refused it.
	FailureCodeValidationFailed FailureCode = "validation_failed"
	// FailureCodeTimeout: it did not finish in the time Coinbase allows.
	FailureCodeTimeout FailureCode = "timeout"
	// FailureCodeReversed: the deposit the money came from was reversed.
	FailureCodeReversed FailureCode = "reversed"
	// FailureCodeProviderError: a bank or payment provider refused it.
	FailureCodeProviderError FailureCode = "provider_error"
	// FailureCodeInternalError: Coinbase's own error.
	FailureCodeInternalError FailureCode = "internal_error"
	// FailureCodeCapabilityRejected: the customer may not move money this
	// way until a restriction on them is lifted.
	FailureCodeCapabilityRejected FailureCode = "capability_rejected"
	// FailureCodeGenericFailure: none of the others.
	FailureCodeGenericFailure FailureCode = "generic_failure"
)

// Transfer is a movement of money as Coinbase returns it. Amounts are
// Coinbase's decimal strings in whole units of their asset, "103.50" being
// dollars and cents; Coinbase may write one differently from how it was
// submitted ("50" for "50.00"), so they are compared as numbers.
//
// Coinbase leaves TargetAmount, ExchangeRate and Fees off a quote whose
// values it cannot guarantee. Estimate then holds what it expects, and the
// final values are on the transfer once it completes.
type Transfer struct {
	ID     string         `json:"transferId"`
	Status TransferStatus `json:"status"`
	Source TransferParty  `json:"source"`
	Target TransferParty  `json:"target"`

	// SourceAmount is what leaves the source.
	SourceAmount string `json:"sourceAmount"`
	SourceAsset  Asset  `json:"sourceAsset"`
	// TargetAmount is what the target receives; empty when not final.
	TargetAmount string `json:"targetAmount"`
	TargetAsset  Asset  `json:"targetAsset"`
	// ExchangeRate is nil when not final, or when nothing is converted.
	ExchangeRate *ExchangeRate `json:"exchangeRate"`
	// Fees is nil when not given, which is not the same as no fees: see
	// Estimate.
	Fees []Fee `json:"fees"`
	// Estimate is what Coinbase expected before the transfer ran. It is set
	// when that could not be guaranteed, and does not change afterwards.
	Estimate *Estimate `json:"estimate"`

	// ExpiresAt is when a quote can no longer be executed; nil once it is no
	// longer a quote.
	ExpiresAt *time.Time `json:"expiresAt"`
	// ExecutedAt is when the transfer left TransferStatusQuoted.
	ExecutedAt *time.Time `json:"executedAt"`
	// CompletedAt is set on TransferStatusCompleted.
	CompletedAt *time.Time `json:"completedAt"`
	CreatedAt   time.Time  `json:"createdAt"`
	UpdatedAt   time.Time  `json:"updatedAt"`

	// FailureDetails is set on TransferStatusFailed.
	FailureDetails *FailureDetails `json:"failureDetails"`
}

// TransferParty is one end of a transfer. A withdrawal's source has AccountID
// and its target PaymentMethodID. An end of any other kind (an onchain
// address, an email address, a bank's deposit) has neither: its details name
// people and accounts outside Flipcash and are not decoded.
type TransferParty struct {
	AccountID       string `json:"accountId"`
	PaymentMethodID string `json:"paymentMethodId"`
	Asset           Asset  `json:"asset"`
}

// ExchangeRate is the price of a conversion: Rate units of TargetAsset for
// one of SourceAsset.
type ExchangeRate struct {
	SourceAsset Asset  `json:"sourceAsset"`
	TargetAsset Asset  `json:"targetAsset"`
	Rate        string `json:"rate"`
}

// FeeType is what a fee is for. A read keeps any type Coinbase returns.
type FeeType string

const (
	FeeTypeBank       FeeType = "bank"
	FeeTypeConversion FeeType = "conversion"
	FeeTypeNetwork    FeeType = "network"
	FeeTypeOther      FeeType = "other"
)

// Fee is one fee of a transfer. A transfer's fees need not share an asset.
type Fee struct {
	Type   FeeType `json:"type"`
	Amount string  `json:"amount"`
	Asset  Asset   `json:"asset"`
}

// Estimate is what Coinbase expects of a transfer it cannot price exactly, as
// of EstimatedAt. Any of the others may be unset.
type Estimate struct {
	TargetAmount string        `json:"targetAmount"`
	TargetAsset  Asset         `json:"targetAsset"`
	ExchangeRate *ExchangeRate `json:"exchangeRate"`
	Fees         []Fee         `json:"fees"`
	EstimatedAt  time.Time     `json:"estimatedAt"`
}

// FailureDetails is why a transfer failed. Message is Coinbase's free text,
// for support; it may be empty.
type FailureDetails struct {
	Code    FailureCode `json:"failureCode"`
	Message string      `json:"failureMessage"`
}

// WithdrawalInput is what CreateWithdrawal submits. Every field but Execute
// is required.
type WithdrawalInput struct {
	// SourceAccountID is the customer's Coinbase account.
	SourceAccountID string
	// SourceAsset is what is withdrawn, AssetUSD or AssetUSDC. USDC is
	// converted on the way: a bank account is always paid in US dollars.
	SourceAsset Asset
	// PaymentMethodID is the bank account. It must be the same customer's,
	// and active.
	PaymentMethodID string
	// Amount is a positive decimal in whole units, "100.00", of the asset
	// AmountType makes it.
	Amount     string
	AmountType AmountType
	// Execute runs the withdrawal at once. Left false, it is only quoted, and
	// moves no money until ExecuteTransfer.
	Execute bool
	// RequesterIPAddress is the IPv4 or IPv6 address the user asked for the
	// withdrawal from, never the server's.
	RequesterIPAddress string
}

type createTransferRequest struct {
	Source     transferAccount       `json:"source"`
	Target     transferPaymentMethod `json:"target"`
	Amount     string                `json:"amount"`
	Asset      Asset                 `json:"asset"`
	AmountType AmountType            `json:"amountType"`
	Execute    bool                  `json:"execute"`
	Compliance customers.Compliance  `json:"compliance"`
}

type transferAccount struct {
	AccountID string `json:"accountId"`
	Asset     Asset  `json:"asset"`
}

type transferPaymentMethod struct {
	PaymentMethodID string `json:"paymentMethodId"`
	Asset           Asset  `json:"asset"`
}

// CreateWithdrawal creates a transfer from a customer's Coinbase account to
// their bank account. With input.Execute false it is a quote, for the user to
// see the fees and agree to before ExecuteTransfer runs it.
//
// idempotencyKey is required, a UUID v4: the same request sent again under
// the same key returns the transfer the first one made, so a withdrawal whose
// response was lost is retried under its key and never under a new one. The
// same request means the same RequesterIPAddress too: a user whose address
// has changed since is retried with the first one, or Coinbase refuses the
// key as used for another request (cdp.ErrorTypeIdempotency).
//
// RequesterIPAddress is sent because Coinbase's guide to customers' accounts
// says a transfer out of one includes it
// (https://docs.cdp.coinbase.com/recipes/settle-customer-stablecoins-as-usd),
// though its API reference does not list the field.
func (c *Client) CreateWithdrawal(ctx context.Context, idempotencyKey string, input *WithdrawalInput) (*Transfer, error) {
	return trace(ctx, "CreateWithdrawal", func() (*Transfer, error) {
		if err := c.rest.ValidateIdempotencyKey(idempotencyKey); err != nil {
			return nil, err
		}
		if err := c.validateWithdrawalInput(input); err != nil {
			return nil, err
		}
		// Coinbase wants the amount's asset named as well, and refuses one
		// that is not the asset of the end the amount is of.
		amountAsset := input.SourceAsset
		if input.AmountType == AmountTypeTarget {
			amountAsset = AssetUSD
		}
		return c.transfer(ctx, cdp.Request{
			Method:         http.MethodPost,
			Path:           transfersPath,
			IdempotencyKey: idempotencyKey,
			Body: createTransferRequest{
				Source:     transferAccount{AccountID: input.SourceAccountID, Asset: input.SourceAsset},
				Target:     transferPaymentMethod{PaymentMethodID: input.PaymentMethodID, Asset: AssetUSD},
				Amount:     input.Amount,
				Asset:      amountAsset,
				AmountType: input.AmountType,
				Execute:    input.Execute,
				Compliance: customers.Compliance{RequesterIPAddress: input.RequesterIPAddress},
			},
		})
	})
}

// ExecuteTransfer runs a quote. One that has expired is
// ErrorTypeTransferQuoteExpired, and the caller makes a new one.
//
// idempotencyKey is required, a UUID v4 of its own, not the one the quote was
// created under. It is kept for a retry as CreateWithdrawal's is.
func (c *Client) ExecuteTransfer(ctx context.Context, idempotencyKey string, transferID string) (*Transfer, error) {
	return trace(ctx, "ExecuteTransfer", func() (*Transfer, error) {
		if err := c.rest.ValidateIdempotencyKey(idempotencyKey); err != nil {
			return nil, err
		}
		if err := c.validateTransferID(transferID); err != nil {
			return nil, err
		}
		return c.transfer(ctx, cdp.Request{
			Method:         http.MethodPost,
			Path:           transfersPath + "/" + transferID + "/execute",
			IdempotencyKey: idempotencyKey,
		})
	})
}

// GetTransfer reads a transfer, of any kind.
func (c *Client) GetTransfer(ctx context.Context, transferID string) (*Transfer, error) {
	return trace(ctx, "GetTransfer", func() (*Transfer, error) {
		if err := c.validateTransferID(transferID); err != nil {
			return nil, err
		}
		return c.transfer(ctx, cdp.Request{
			Method: http.MethodGet,
			Path:   transfersPath + "/" + transferID,
		})
	})
}

func (c *Client) transfer(ctx context.Context, r cdp.Request) (*Transfer, error) {
	r.WantStatus = http.StatusOK
	r.Want = "a transfer"
	var transfer Transfer
	if err := c.rest.Do(ctx, r, &transfer); err != nil {
		return nil, err
	}
	if transfer.ID == "" {
		return nil, c.rest.MalformedResponse("transfer has no id")
	}
	return &transfer, nil
}

// TransferFilter selects what ListTransfers returns.
type TransferFilter struct {
	// SourceAccountID is the account the transfers leave. It is required:
	// without it Coinbase lists every transfer Flipcash can see.
	SourceAccountID string
	// Status keeps one status alone; empty for all.
	Status TransferStatus
	// PageSize is how many to return at most; 0 for Coinbase's default of 20.
	PageSize int
	// PageToken is the NextPageToken of the page before; empty for the first.
	PageToken string
}

// TransferPage is one page of transfers, newest first.
type TransferPage struct {
	Transfers []Transfer
	// NextPageToken asks for the next page, under the same filter; empty on
	// the last.
	NextPageToken string
}

// ListTransfers reads one page of the transfers out of an account, of any
// kind and not only withdrawals to a bank.
func (c *Client) ListTransfers(ctx context.Context, filter TransferFilter) (*TransferPage, error) {
	return trace(ctx, "ListTransfers", func() (*TransferPage, error) {
		if !accountIDPattern.MatchString(filter.SourceAccountID) {
			return nil, c.rest.InvalidArgument("malformed source account id")
		}
		if filter.PageSize < 0 {
			return nil, c.rest.InvalidArgument("negative page size")
		}
		query := url.Values{"sourceAccountId": {filter.SourceAccountID}}
		if filter.Status != "" {
			query.Set("status", string(filter.Status))
		}
		if filter.PageSize > 0 {
			query.Set("pageSize", strconv.Itoa(filter.PageSize))
		}
		if filter.PageToken != "" {
			query.Set("pageToken", filter.PageToken)
		}

		// A pointer tells a page with no list from one whose list is empty.
		var page struct {
			Transfers     *[]Transfer `json:"transfers"`
			NextPageToken string      `json:"nextPageToken"`
		}
		if err := c.rest.Do(ctx, cdp.Request{
			Method:     http.MethodGet,
			Path:       transfersPath,
			Query:      query,
			WantStatus: http.StatusOK,
			Want:       "a page of transfers",
		}, &page); err != nil {
			return nil, err
		}
		if page.Transfers == nil {
			return nil, c.rest.MalformedResponse("page has no list of transfers")
		}
		for _, transfer := range *page.Transfers {
			if transfer.ID == "" {
				return nil, c.rest.MalformedResponse("transfer has no id")
			}
		}
		return &TransferPage{Transfers: *page.Transfers, NextPageToken: page.NextPageToken}, nil
	})
}

func (c *Client) validateTransferID(id string) error {
	if !transferIDPattern.MatchString(id) {
		return c.rest.InvalidArgument("malformed transfer id")
	}
	return nil
}

func (c *Client) validateWithdrawalInput(input *WithdrawalInput) error {
	if input == nil {
		return c.rest.InvalidArgument("nil withdrawal input")
	}
	if !accountIDPattern.MatchString(input.SourceAccountID) {
		return c.rest.InvalidArgument("malformed source account id")
	}
	if input.SourceAsset != AssetUSD && input.SourceAsset != AssetUSDC {
		return c.rest.InvalidArgument("source asset is not usd or usdc")
	}
	if err := c.validatePaymentMethodID(input.PaymentMethodID); err != nil {
		return err
	}
	if !amountPattern.MatchString(input.Amount) {
		return c.rest.InvalidArgument("amount is not a positive decimal")
	}
	if input.AmountType != AmountTypeSource && input.AmountType != AmountTypeTarget {
		return c.rest.InvalidArgument("amount type is not source or target")
	}
	return c.validateIPAddress("requester", input.RequesterIPAddress)
}
