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

// Coinbase's transfer ID and PositiveDecimal.
var (
	transferIDPattern = regexp.MustCompile(`^transfer_[a-f0-9\-]{36}$`)
	amountPattern     = regexp.MustCompile(`^\+?(?:(?:0*[1-9]\d*)(?:\.\d*)?|0*\.\d*[1-9]\d*)$`)
)

// Asset is an asset's symbol. The constants are the ones this client moves; a
// read keeps any symbol Coinbase returns.
type Asset string

const (
	AssetUSD  Asset = "usd"
	AssetUSDC Asset = "usdc"
)

// AmountType says which end of a transfer its amount is, and so who the fees
// come out of.
type AmountType string

const (
	// AmountTypeSource: the amount, in the source asset, leaves the Coinbase
	// account, and the target receives it less the fees. It is the way to
	// send a whole balance.
	AmountTypeSource AmountType = "source"
	// AmountTypeTarget: the target receives exactly the amount, in its own
	// asset, and the fees leave the Coinbase account on top of it.
	//
	// The Sandbox prices a withdrawal of USDC of this type only while the
	// account holds as many US dollars too, which it then leaves alone.
	// Otherwise the quote has no SourceAmount, so what will leave the account
	// is known only once the withdrawal completes, and Coinbase executes it
	// all the same. Until 17 December 2026 the Sandbox answered every attempt
	// to execute one with a 500 instead. What production does is not known.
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
	// TransferStatusCompleted: done, as far as the transfer itself goes. A
	// completed withdrawal may still come back, as a transfer of its own: see
	// the package doc.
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
	// when the transfer ran. A quote reserves nothing.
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
// Coinbase leaves what it cannot guarantee off a quote. Estimate then holds
// what it expects, and the final values are on the transfer once it
// completes. That is the usual quote of a withdrawal of USDC: in the Sandbox
// only one from an account that holds as many US dollars already is
// guaranteed. Its Sandbox never gives Fees at all, so a caller must do without
// them.
type Transfer struct {
	ID     string         `json:"transferId"`
	Status TransferStatus `json:"status"`
	Source TransferParty  `json:"source"`
	Target TransferParty  `json:"target"`

	// SourceAmount is what leaves the source. On an estimated quote of an
	// AmountTypeTarget it is empty, as is SourceAsset, until the transfer
	// completes.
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

	// ExpiresAt is when a quote can no longer be executed, in the Sandbox 24
	// hours after it is made; nil once it is no longer a quote.
	ExpiresAt *time.Time `json:"expiresAt"`
	// ExecutedAt is when the transfer left TransferStatusQuoted.
	ExecutedAt *time.Time `json:"executedAt"`
	// CompletedAt is set on TransferStatusCompleted.
	CompletedAt *time.Time `json:"completedAt"`
	CreatedAt   time.Time  `json:"createdAt"`
	UpdatedAt   time.Time  `json:"updatedAt"`

	// FailureDetails is set on TransferStatusFailed.
	FailureDetails *FailureDetails `json:"failureDetails"`
	// Details is what only some kinds of transfer have.
	Details TransferDetails `json:"details"`
}

// TransferDetails is what only some kinds of transfer have.
type TransferDetails struct {
	// AchReturn is set when the transfer is a withdrawal coming back from the
	// bank (see the package doc), and nil on every other, the withdrawal that
	// came back included.
	AchReturn *AchReturn `json:"achReturnOf"`
	// OnchainTransactions are the blockchain transactions of a transfer that
	// has any: a deposit, or money sent to a wallet, once it is sent.
	OnchainTransactions []OnchainTransaction `json:"onchainTransactions"`
}

// AchReturn says which withdrawal a transfer returns, and why the bank sent it
// back.
type AchReturn struct {
	// TransferID is the withdrawal's.
	TransferID string `json:"transferId"`
	// Code is the ACH return code, "R23".
	Code string `json:"returnCode"`
	// Reason is the code in words, "Credit Entry Refused by Receiver".
	Reason string `json:"returnReason"`
}

// OnchainTransaction is one blockchain transaction of a transfer.
type OnchainTransaction struct {
	// Network is Coinbase's name for the blockchain, "solana".
	Network string `json:"network"`
	// Hash identifies it there; on Solana it is the signature.
	Hash string `json:"transactionHash"`
}

// TransferParty is one end of a transfer. A Coinbase account has AccountID,
// and a bank account PaymentMethodID: a withdrawal's source and target, and
// the target and source of its return. An end of any other kind (an onchain
// address, an email address, a bank's deposit) has neither: its details name
// people and accounts outside Flipcash and are not decoded. That holds for
// the wallet of a CreateWalletTransfer too, which the caller named itself.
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
// of EstimatedAt. Any of the others may be unset: it holds what the transfer
// itself does not say.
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

// WalletTransferInput is what CreateWalletTransfer submits. Every field but
// Execute is required, and those WithdrawalInput has too are the same.
type WalletTransferInput struct {
	SourceAccountID string
	// SourceAsset is what leaves the account, AssetUSDC or AssetUSD. US
	// dollars are converted on the way: the wallet always receives USDC.
	SourceAsset Asset
	// WalletAddress is the Solana address that receives the money: a wallet's
	// own address, not that of a token account.
	WalletAddress string

	Amount             string
	AmountType         AmountType
	Execute            bool
	RequesterIPAddress string
}

type createTransferRequest struct {
	Source     transferAccount      `json:"source"`
	Target     transferTarget       `json:"target"`
	Amount     string               `json:"amount"`
	Asset      Asset                `json:"asset"`
	AmountType AmountType           `json:"amountType"`
	Execute    bool                 `json:"execute"`
	Compliance customers.Compliance `json:"compliance"`
}

type transferAccount struct {
	AccountID string `json:"accountId"`
	Asset     Asset  `json:"asset"`
}

// transferTarget is a payment method, or an address on a network.
type transferTarget struct {
	PaymentMethodID string `json:"paymentMethodId,omitempty"`
	Address         string `json:"address,omitempty"`
	Network         string `json:"network,omitempty"`
	Asset           Asset  `json:"asset"`
}

type executeTransferRequest struct {
	Compliance customers.Compliance `json:"compliance"`
}

// CreateWithdrawal creates a transfer from a customer's Coinbase account to
// their bank account. With input.Execute false it is a quote, for the user to
// agree to before ExecuteTransfer runs it.
//
// The account must hold the money already, for a quote as well, so what a
// withdrawal will cost cannot be shown before its deposit has arrived. A
// quote reserves nothing: the balance stays as it was until it is executed.
// The Sandbox refuses an account that holds too little, an amount with too
// many decimal places, and a payment method that is not active or not the
// customer's all as cdp.ErrorTypeInvalidRequest (see
// ErrorTypeInsufficientBalance), so a caller that has to tell them apart
// checks before it asks.
//
// The payment method is judged here and not again: in the Sandbox a quote to
// one that was deleted since, or whose bank connection has ended, still pays
// it when executed. A caller reads the payment method (GetPaymentMethod)
// before it executes a quote made earlier.
//
// idempotencyKey is required, a UUID v4: the same request sent again under
// the same key returns the transfer the first one made, so a withdrawal whose
// response was lost is retried under its key and never under a new one. The
// same request means the same RequesterIPAddress too: a user whose address
// has changed since is retried with the first one, or Coinbase refuses the
// key as used for another request (cdp.ErrorTypeIdempotency).
//
// A refusal is remembered under its key as well, and so is a 500, for which
// cdp.IsRetryable is true all the same. Sending either again gets the same
// answer for good, and going on takes a new key. With input.Execute true that
// risks paying the user twice, so a caller quotes first and executes after: a
// quote runs once, under however many keys it is executed.
//
// Coinbase requires RequesterIPAddress on this call and on ExecuteTransfer,
// though its API reference does not list the field on either.
func (c *Client) CreateWithdrawal(ctx context.Context, idempotencyKey string, input *WithdrawalInput) (*Transfer, error) {
	return trace(ctx, "CreateWithdrawal", func() (*Transfer, error) {
		if input == nil {
			return nil, c.rest.InvalidArgument("nil withdrawal input")
		}
		if err := c.validatePaymentMethodID(input.PaymentMethodID); err != nil {
			return nil, err
		}
		return c.createTransfer(ctx, idempotencyKey, createTransferRequest{
			Source:     transferAccount{AccountID: input.SourceAccountID, Asset: input.SourceAsset},
			Target:     transferTarget{PaymentMethodID: input.PaymentMethodID, Asset: AssetUSD},
			Amount:     input.Amount,
			AmountType: input.AmountType,
			Execute:    input.Execute,
			Compliance: customers.Compliance{RequesterIPAddress: input.RequesterIPAddress},
		})
	})
}

// CreateWalletTransfer creates a transfer from a customer's Coinbase account
// to a Solana wallet, which receives USDC. It is how money that cannot reach
// the user's bank, such as a returned withdrawal, gets back to them.
//
// It is quoted, executed and retried as a CreateWithdrawal is. The client
// checks the address itself, since Coinbase does not: its Sandbox takes an
// Ethereum address for one on Solana, and money sent to a wrong address is
// lost.
//
// Coinbase documents travel rule information (who sends to whom) as required
// for a transfer to an outside wallet above a regulatory threshold. None is
// sent: the Sandbox takes a transfer without it, and what production asks for
// is not known.
func (c *Client) CreateWalletTransfer(ctx context.Context, idempotencyKey string, input *WalletTransferInput) (*Transfer, error) {
	return trace(ctx, "CreateWalletTransfer", func() (*Transfer, error) {
		if input == nil {
			return nil, c.rest.InvalidArgument("nil wallet transfer input")
		}
		if !isSolanaAddress(input.WalletAddress) {
			return nil, c.rest.InvalidArgument("wallet address is not a solana address")
		}
		return c.createTransfer(ctx, idempotencyKey, createTransferRequest{
			Source:     transferAccount{AccountID: input.SourceAccountID, Asset: input.SourceAsset},
			Target:     transferTarget{Address: input.WalletAddress, Network: networkSolana, Asset: AssetUSDC},
			Amount:     input.Amount,
			AmountType: input.AmountType,
			Execute:    input.Execute,
			Compliance: customers.Compliance{RequesterIPAddress: input.RequesterIPAddress},
		})
	})
}

// createTransfer checks and sends everything of a request but its target,
// which the caller has checked, and names the asset of its amount.
func (c *Client) createTransfer(ctx context.Context, idempotencyKey string, request createTransferRequest) (*Transfer, error) {
	if err := c.rest.ValidateIdempotencyKey(idempotencyKey); err != nil {
		return nil, err
	}
	if err := c.validateAccountID(request.Source.AccountID); err != nil {
		return nil, err
	}
	if request.Source.Asset != AssetUSD && request.Source.Asset != AssetUSDC {
		return nil, c.rest.InvalidArgument("source asset is not usd or usdc")
	}
	if !amountPattern.MatchString(request.Amount) {
		return nil, c.rest.InvalidArgument("amount is not a positive decimal")
	}
	// Coinbase wants the amount's asset named as well, and refuses one that is
	// not the asset of the end the amount is of.
	switch request.AmountType {
	case AmountTypeSource:
		request.Asset = request.Source.Asset
	case AmountTypeTarget:
		request.Asset = request.Target.Asset
	default:
		return nil, c.rest.InvalidArgument("amount type is not source or target")
	}
	if err := c.validateIPAddress("requester", request.Compliance.RequesterIPAddress); err != nil {
		return nil, err
	}
	return c.transfer(ctx, cdp.Request{
		Method:         http.MethodPost,
		Path:           transfersPath,
		IdempotencyKey: idempotencyKey,
		Body:           request,
	})
}

// ExecuteTransfer runs a quote. One that has expired is
// ErrorTypeTransferQuoteExpired, and the caller makes a new one. A quote runs
// once: executing it again, under any key, answers with the same transfer as
// it stands by then.
//
// requesterIPAddress is the IPv4 or IPv6 address the user agreed to the quote
// from, never the server's.
//
// idempotencyKey is required, a UUID v4 of its own, not the one the quote was
// created under. It is kept for a retry as CreateWithdrawal's is, until
// Coinbase refuses the request: it remembers a refusal under the key and
// answers with it from then on, so trying again once the cause is gone takes
// a new key.
func (c *Client) ExecuteTransfer(ctx context.Context, idempotencyKey, transferID, requesterIPAddress string) (*Transfer, error) {
	return trace(ctx, "ExecuteTransfer", func() (*Transfer, error) {
		if err := c.rest.ValidateIdempotencyKey(idempotencyKey); err != nil {
			return nil, err
		}
		if err := c.validateTransferID(transferID); err != nil {
			return nil, err
		}
		if err := c.validateIPAddress("requester", requesterIPAddress); err != nil {
			return nil, err
		}
		return c.transfer(ctx, cdp.Request{
			Method:         http.MethodPost,
			Path:           transfersPath + "/" + transferID + "/execute",
			IdempotencyKey: idempotencyKey,
			Body:           executeTransferRequest{Compliance: customers.Compliance{RequesterIPAddress: requesterIPAddress}},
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
	// AccountID is the account the transfers leave or enter. It is required:
	// without it Coinbase lists every transfer Flipcash can see, which a
	// caller asks for by name (ListTransfersUpdatedSince).
	AccountID string
	// Status keeps one status alone; empty for all.
	Status TransferStatus
	// PageSize is how many to return at most; 0 for Coinbase's default of 20.
	PageSize int
	// PageToken is the NextPageToken of the page before; empty for the first.
	PageToken string
}

// TransferPage is one page of transfers, the last created first.
type TransferPage struct {
	Transfers []Transfer
	// NextPageToken asks for the next page, of the same list; empty on the
	// last.
	NextPageToken string
}

// ListTransfers reads one page of the transfers out of an account and into
// it, of any kind: withdrawals, deposits, and the returns of withdrawals,
// which are found here and not by reading the withdrawal (see the package
// doc).
func (c *Client) ListTransfers(ctx context.Context, filter TransferFilter) (*TransferPage, error) {
	return trace(ctx, "ListTransfers", func() (*TransferPage, error) {
		if err := c.validateAccountID(filter.AccountID); err != nil {
			return nil, err
		}
		query := url.Values{"accountId": {filter.AccountID}}
		if filter.Status != "" {
			query.Set("status", string(filter.Status))
		}
		return c.transferPage(ctx, query, filter.PageSize, filter.PageToken)
	})
}

// ListTransfersUpdatedSince reads one page of the transfers of every account
// Flipcash has at Coinbase that changed at or after since. It is for a sweep
// that finds what no webhook told of, a returned withdrawal above all,
// without a listing for each account. The transfers are many customers', so a
// caller matches each by its ID, or by the withdrawal its Details.AchReturn
// names, and never takes one for a given user's.
//
// Pages are in the order transfers were created, not changed, so a transfer
// that changes while they are read can be missed or come twice. A sweep
// therefore starts from before the last one's start, and tolerates a transfer
// it has seen.
//
// since is sent in whole seconds, rounded down, and the zero time is refused.
// pageSize and pageToken are as TransferFilter's.
func (c *Client) ListTransfersUpdatedSince(ctx context.Context, since time.Time, pageSize int, pageToken string) (*TransferPage, error) {
	return trace(ctx, "ListTransfersUpdatedSince", func() (*TransferPage, error) {
		if since.IsZero() {
			return nil, c.rest.InvalidArgument("no time to list transfers since")
		}
		query := url.Values{"updatedAfter": {since.UTC().Format(time.RFC3339)}}
		return c.transferPage(ctx, query, pageSize, pageToken)
	})
}

func (c *Client) transferPage(ctx context.Context, query url.Values, pageSize int, pageToken string) (*TransferPage, error) {
	if pageSize < 0 {
		return nil, c.rest.InvalidArgument("negative page size")
	}
	if pageSize > 0 {
		query.Set("pageSize", strconv.Itoa(pageSize))
	}
	if pageToken != "" {
		query.Set("pageToken", pageToken)
	}
	transfers, next, err := readPage[Transfer](ctx, c, listRequest{path: transfersPath, query: query, items: "transfers"})
	if err != nil {
		return nil, err
	}
	for _, transfer := range transfers {
		if transfer.ID == "" {
			return nil, c.rest.MalformedResponse("transfer has no id")
		}
	}
	return &TransferPage{Transfers: transfers, NextPageToken: next}, nil
}

func (c *Client) validateTransferID(id string) error {
	if !transferIDPattern.MatchString(id) {
		return c.rest.InvalidArgument("malformed transfer id")
	}
	return nil
}
