package customers

import (
	"github.com/code-payments/flipcash2-server/cdp"
)

// ErrorType is Coinbase's machine-readable error code (`errorType`). The
// constants are the ones a customers caller branches on; any other value
// Coinbase returns is kept on Error.Type as is.
type ErrorType = cdp.ErrorType

const (
	// ErrorTypeInvalidRequest: the request failed validation (a field's
	// format, a Terms of Service version the customer is not required to
	// accept, a missing requester IP, ...). Error.Message says which, and
	// may quote what was submitted.
	ErrorTypeInvalidRequest = cdp.ErrorTypeInvalidRequest
	// ErrorTypeUnsupportedTosLanguage: an acceptance named a language its
	// Terms of Service version is not published in.
	ErrorTypeUnsupportedTosLanguage ErrorType = "unsupported_tos_language"
	// ErrorTypeNotFound: no such customer (or it was deleted).
	ErrorTypeNotFound = cdp.ErrorTypeNotFound
	// ErrorTypeRateLimitExceeded: slow down and retry.
	ErrorTypeRateLimitExceeded = cdp.ErrorTypeRateLimitExceeded
	// ErrorTypeIdempotency: the idempotency key was used before with a
	// different request.
	ErrorTypeIdempotency = cdp.ErrorTypeIdempotency
	// ErrorTypeUnauthorized: the bearer JWT was refused.
	ErrorTypeUnauthorized = cdp.ErrorTypeUnauthorized
)

// Error is a response from Coinbase other than success. Its Message can quote
// values that were submitted and is never part of Error(); see cdp.Error.
type Error = cdp.Error

// ErrInvalidArgument is wrapped by every error for a request the client
// refused to send (a malformed customer ID or idempotency key, a tax
// attestation with no form). Nothing reached Coinbase.
var ErrInvalidArgument = cdp.ErrInvalidArgument

// ErrMalformedResponse is wrapped by the error for a successful response
// whose body could not be read as a customer. Whether the write it answered
// landed is unknown; retrying it under the same idempotency key is safe.
var ErrMalformedResponse = cdp.ErrMalformedResponse

// AsError returns err's *Error, if it is (or wraps) one.
func AsError(err error) (*Error, bool) { return cdp.AsError(err) }

// HasType reports whether err is a Coinbase error of type t.
func HasType(err error, t ErrorType) bool { return cdp.HasType(err, t) }

// IsNotFound reports whether err says the customer does not exist.
func IsNotFound(err error) bool { return cdp.IsNotFound(err) }

// IsInvalidRequest reports whether err is Coinbase's generic validation
// failure. Error.Message says what failed.
func IsInvalidRequest(err error) bool { return cdp.IsInvalidRequest(err) }

// IsUnsupportedTosLanguage reports whether err refused a Terms of Service
// acceptance for its language.
func IsUnsupportedTosLanguage(err error) bool {
	return HasType(err, ErrorTypeUnsupportedTosLanguage)
}

// IsRateLimited reports whether err is Coinbase asking the caller to slow
// down. It is retryable.
func IsRateLimited(err error) bool { return cdp.IsRateLimited(err) }

// IsClientError reports whether err is a 4xx from Coinbase other than a
// rate limit, or a request the client refused to send: the request was
// wrong, and sending it again unchanged will fail the same way.
func IsClientError(err error) bool { return cdp.IsClientError(err) }

// IsRetryable reports whether err may succeed if the request is sent again
// (under the same idempotency key, for a create). See cdp.IsRetryable.
func IsRetryable(err error) bool { return cdp.IsRetryable(err) }
