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

// The error types of CreateWithdrawal and ExecuteTransfer a caller branches
// on, beyond the ones every CDP API has. Coinbase documents more for other
// kinds of transfer, and for mistakes this client does not make.
const (
	// ErrorTypeCustomerNotAuthorized: the customer does not hold a capability
	// the transfer needs. The customer says which and why
	// (customers.Client.Get).
	ErrorTypeCustomerNotAuthorized cdp.ErrorType = "customer_not_authorized"
	// ErrorTypeInsufficientBalance: the source account does not hold the
	// amount and the fees.
	ErrorTypeInsufficientBalance cdp.ErrorType = "insufficient_balance"
	// ErrorTypeTransferAmountInvalid: the amount has more decimal places than
	// its asset, or is below Coinbase's minimum, about one US dollar.
	ErrorTypeTransferAmountInvalid cdp.ErrorType = "transfer_amount_invalid"
	// ErrorTypeTransferQuoteExpired: the quote was not executed in time. A
	// new transfer is needed.
	ErrorTypeTransferQuoteExpired cdp.ErrorType = "transfer_quote_expired"
)

// MayHaveCreatedPaymentMethod reports whether a CreatePaymentMethod that
// failed with err may have created the payment method all the same. When it
// does, the caller reads the customer's payment methods (ListPaymentMethods)
// before it creates one again, or the user's bank account may end up there
// twice.
//
// It is true unless Coinbase refused the request, or the client did before
// sending it. So it is true where cdp.IsRetryable is not, for a call the
// caller gave up on and for a 409, which answers a request whose first
// attempt is still running; and false for a rate limit, which is retryable.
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
