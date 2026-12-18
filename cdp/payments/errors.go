package payments

import (
	"errors"
	"net/http"

	"github.com/code-payments/flipcash2-server/cdp"
)

// The error types of CreatePaymentMethod, beyond the ones every CDP API has
// (cdp.ErrorTypeInvalidRequest, which a malformed processor token is too, and
// the rest). On each of them no payment method was created.
const (
	// ErrorTypeLinkProviderNotEnabled: Flipcash's Coinbase account is not set
	// up for Plaid processor tokens. Nothing the user does changes it.
	ErrorTypeLinkProviderNotEnabled cdp.ErrorType = "link_provider_not_enabled_for_entity"
	// ErrorTypeProcessorTokenRejected: Plaid refused the token, as invalid,
	// revoked or made for another processor. A new token is needed.
	ErrorTypeProcessorTokenRejected cdp.ErrorType = "processor_token_rejected"
	// ErrorTypeUnsupportedAccount: the account is not a US checking or
	// savings account, or Plaid did not verify it by the user signing in to
	// their bank. The user must link another.
	ErrorTypeUnsupportedAccount cdp.ErrorType = "unsupported_account"
	// ErrorTypeAccountVerificationFailed: the account did not pass Coinbase's
	// risk checks, its owner not being the customer among them. The user must
	// link another, one they own.
	ErrorTypeAccountVerificationFailed cdp.ErrorType = "account_verification_failed"
)

// The error types of accounts and transfers a caller branches on, beyond the
// ones every CDP API has. Coinbase documents more for other kinds of
// transfer, and for mistakes this client does not make.
const (
	// ErrorTypeCustomerNotAuthorized: the customer does not hold a capability
	// the account or the transfer needs. The customer says which and why
	// (customers.Client.Get).
	ErrorTypeCustomerNotAuthorized cdp.ErrorType = "customer_not_authorized"
	// ErrorTypeAccountNotReady: the account is still being set up. The caller
	// waits and tries again, which cdp.IsRetryable does not say, it being a
	// 409.
	ErrorTypeAccountNotReady cdp.ErrorType = "account_not_ready"
	// ErrorTypeInsufficientBalance: the source account does not hold the
	// amount and the fees.
	//
	// Coinbase documents this type, and its Sandbox answers
	// cdp.ErrorTypeInvalidRequest in its place. So a caller reads the balance
	// before it creates a transfer (GetBalances), and does not count on being
	// told by this that it was too low.
	ErrorTypeInsufficientBalance cdp.ErrorType = "insufficient_balance"
	// ErrorTypeTransferAmountInvalid: the amount has more decimal places than
	// its asset, or is below Coinbase's minimum, documented as about one US
	// dollar. The Sandbox has no minimum, and answers
	// cdp.ErrorTypeInvalidRequest in place of this type too.
	ErrorTypeTransferAmountInvalid cdp.ErrorType = "transfer_amount_invalid"
	// ErrorTypeTransferQuoteExpired: the quote was not executed in time. A
	// new transfer is needed.
	ErrorTypeTransferQuoteExpired cdp.ErrorType = "transfer_quote_expired"
)

// MayHaveCreatedPaymentMethod reports whether, after a CreatePaymentMethod
// that failed with err, the payment method may exist all the same. When it
// does, the caller sends the same request again under the same key, which
// gets the payment method if it was made (see CreatePaymentMethod).
//
// It is true unless Coinbase refused the request, or the client did before
// sending it. So it is true where cdp.IsRetryable is not, for a call the
// caller gave up on and for a 409 (cdp.ErrorTypeAlreadyExists), which says
// that the customer has a payment method from this token already; and false
// for a rate limit, which is retryable.
func MayHaveCreatedPaymentMethod(err error) bool {
	if err == nil || errors.Is(err, cdp.ErrInvalidArgument) {
		return false
	}
	if e, ok := cdp.AsError(err); ok {
		refused := e.StatusCode >= 400 && e.StatusCode < 500 && e.StatusCode != http.StatusConflict
		return !refused
	}
	return true
}
