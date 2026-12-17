package plaid

import (
	"context"
	"errors"
	"fmt"
	"net/http"
)

// ErrorType is Plaid's broad error category (`error_type`). Any value Plaid
// returns is kept on Error.Type as is; the constants are the ones callers
// branch on.
type ErrorType string

const (
	ErrorTypeInvalidRequest    ErrorType = "INVALID_REQUEST"
	ErrorTypeInvalidResult     ErrorType = "INVALID_RESULT"
	ErrorTypeInvalidInput      ErrorType = "INVALID_INPUT"
	ErrorTypeInstitutionError  ErrorType = "INSTITUTION_ERROR"
	ErrorTypeRateLimitExceeded ErrorType = "RATE_LIMIT_EXCEEDED"
	ErrorTypeAPIError          ErrorType = "API_ERROR"
	ErrorTypeItemError         ErrorType = "ITEM_ERROR"
	ErrorTypeOAuthError        ErrorType = "OAUTH_ERROR"
	ErrorTypeSandboxError      ErrorType = "SANDBOX_ERROR"
)

// Error codes (`error_code`) callers branch on. Plaid adds codes without
// notice, so a caller must handle codes it does not know.
const (
	// The Item no longer exists at Plaid: removed with /item/remove, by the
	// user at my.plaid.com, or on a data deletion request.
	CodeItemNotFound = "ITEM_NOT_FOUND"
	// The user must sign in again, through Link in update mode.
	CodeItemLoginRequired = "ITEM_LOGIN_REQUIRED"
	// The bank locked the user's login; they unlock it at the bank.
	CodeItemLocked = "ITEM_LOCKED"
	// The user must reset their password at the bank.
	CodePasswordResetRequired = "PASSWORD_RESET_REQUIRED"
	// The user must finish something at the bank, such as setting up online
	// access, before Plaid can reach their accounts.
	CodeUserSetupRequired = "USER_SETUP_REQUIRED"
	// Plaid cannot support the user's accounts at this bank.
	CodeItemNotSupported = "ITEM_NOT_SUPPORTED"
	// The user revoked access at my.plaid.com. Update mode may restore the
	// Item; Plaid says to remove it when a link token for that is refused.
	CodeUserPermissionRevoked = "USER_PERMISSION_REVOKED"
	// The Item was removed while the request was in progress.
	CodeItemConcurrentlyDeleted = "ITEM_CONCURRENTLY_DELETED"
	// No open account is left on the Item (closed, revoked, or churned).
	CodeNoAccounts = "NO_ACCOUNTS"
	// The Item has no checking or savings account Auth works with.
	CodeNoAuthAccounts = "NO_AUTH_ACCOUNTS"
	// The user did not grant an OAuth permission the request needs.
	CodeAccessNotGranted = "ACCESS_NOT_GRANTED"
	// The product asked for is still being prepared for the Item, is not one
	// the Item was linked for, or is not one the bank offers. Plaid types them
	// ITEM_ERROR, but nothing the user does in Link changes any of them.
	CodeProductNotReady      = "PRODUCT_NOT_READY"
	CodeProductNotEnabled    = "PRODUCT_NOT_ENABLED"
	CodeProductsNotSupported = "PRODUCTS_NOT_SUPPORTED"

	// The public token is unknown or expired, or its Item was removed.
	CodeInvalidPublicToken = "INVALID_PUBLIC_TOKEN"
	// The access token is unknown or from another environment.
	CodeInvalidAccessToken = "INVALID_ACCESS_TOKEN"
	// The account ID is not one of the Item's accounts (any more), or, for a
	// processor token, the account cannot move money.
	CodeInvalidAccountID = "INVALID_ACCOUNT_ID"
	// The institution ID does not exist.
	CodeInvalidInstitution = "INVALID_INSTITUTION"
	// No key Plaid signs webhooks with has the ID, in the environment asked.
	CodeInvalidWebhookVerificationKeyID = "INVALID_WEBHOOK_VERIFICATION_KEY_ID"
	// A field of the request is not one Plaid takes.
	CodeInvalidField = "INVALID_FIELD"

	CodeInstitutionDown          = "INSTITUTION_DOWN"
	CodeInstitutionNotResponding = "INSTITUTION_NOT_RESPONDING"
	CodeInstitutionNotAvailable  = "INSTITUTION_NOT_AVAILABLE"
	// Plaid no longer supports the bank, or not the way the Item connects
	// to it. It does not pass with time.
	CodeInstitutionNoLongerSupported = "INSTITUTION_NO_LONGER_SUPPORTED"

	CodeInvalidAPIKeys                  = "INVALID_API_KEYS"
	CodeUnauthorizedEnvironment         = "UNAUTHORIZED_ENVIRONMENT"
	CodeUnauthorizedRouteAccess         = "UNAUTHORIZED_ROUTE_ACCESS"
	CodeInvalidProduct                  = "INVALID_PRODUCT"
	CodeInvalidLinkCustomization        = "INVALID_LINK_CUSTOMIZATION"
	CodeIncompatibleAPIVersion          = "INCOMPATIBLE_API_VERSION"
	CodeInvalidConfiguration            = "INVALID_CONFIGURATION"
	CodeInstitutionRegistrationRequired = "INSTITUTION_REGISTRATION_REQUIRED"
	// Flipcash's Plaid plan has run out of calls or connections. Plaid types
	// them RATE_LIMIT_EXCEEDED, but they do not pass with time.
	CodeCreditsExhausted     = "CREDITS_EXHAUSTED"
	CodeTrialConnectionLimit = "TRIAL_CONNECTION_LIMIT"

	CodeInternalServerError = "INTERNAL_SERVER_ERROR"
	CodePlannedMaintenance  = "PLANNED_MAINTENANCE"
)

// Error is a response from Plaid other than success, or an Item's error
// (Item.Error.Err).
//
// Error() names the status, type, code and request ID and nothing else, and
// is safe to log. Message (error_message) and DisplayMessage are Plaid's
// free text, which may change and is not for programmatic use; they are
// kept apart and are never part of Error().
type Error struct {
	// StatusCode is the HTTP status; 0 for an Item's error read from
	// /item/get.
	StatusCode int
	// Type is Plaid's error_type, empty when the body was not a Plaid
	// error (a proxy's 502 page, say).
	Type ErrorType
	// Code is Plaid's error_code.
	Code string
	// Message is Plaid's developer-facing error_message.
	Message string
	// DisplayMessage is Plaid's user-facing display_message; empty when
	// Plaid sent null.
	DisplayMessage string
	// RequestID is Plaid's request_id, for their support.
	RequestID string
}

func (e *Error) Error() string {
	s := "plaid:"
	if e.StatusCode != 0 {
		s += fmt.Sprintf(" http %d", e.StatusCode)
	}
	if e.Type != "" {
		s += " " + string(e.Type)
	}
	if e.Code != "" {
		s += " " + e.Code
	}
	if e.RequestID != "" {
		s += " (request id " + e.RequestID + ")"
	}
	return s
}

// ErrInvalidArgument wraps every error for a request the client refused to
// send. Nothing reached Plaid.
var ErrInvalidArgument = errors.New("plaid: invalid argument")

// ErrMalformedResponse wraps the error for a 200 response whose body could
// not be decoded. Whether a write it answered landed is unknown.
var ErrMalformedResponse = errors.New("plaid: malformed response")

// ErrNotUSInstitution is returned by GetInstitution for a bank that is not in
// the United States.
var ErrNotUSInstitution = errors.New("plaid: institution is not in the united states")

// AsError returns err's *Error, if it is (or wraps) one.
func AsError(err error) (*Error, bool) {
	var e *Error
	if errors.As(err, &e) {
		return e, true
	}
	return nil, false
}

// ErrorCode returns err's Plaid error_code, or "" when err is not a Plaid
// error.
func ErrorCode(err error) string {
	if e, ok := AsError(err); ok {
		return e.Code
	}
	return ""
}

// IsCode reports whether err is a Plaid error with error_code code.
func IsCode(err error, code string) bool {
	e, ok := AsError(err)
	return ok && e.Code == code
}

// IsItemNotFound reports whether the Item is gone at Plaid, including one
// removed while the request was in progress.
func IsItemNotFound(err error) bool {
	return IsCode(err, CodeItemNotFound) || IsCode(err, CodeItemConcurrentlyDeleted)
}

// IsItemLoginRequired reports whether the user must sign in again in update
// mode.
func IsItemLoginRequired(err error) bool { return IsCode(err, CodeItemLoginRequired) }

// IsActionRequiredAtBank reports whether the user must do something with
// their bank directly before Plaid can reach their accounts: unlock their
// login, reset their password, or finish setting up online access.
func IsActionRequiredAtBank(err error) bool {
	switch ErrorCode(err) {
	case CodeItemLocked, CodePasswordResetRequired, CodeUserSetupRequired:
		return true
	}
	return false
}

// IsUnsupported reports whether the Item can no longer be used through
// Plaid, and neither the user nor time changes that: Plaid does not support
// the bank any more, or not the user's accounts there.
func IsUnsupported(err error) bool {
	switch ErrorCode(err) {
	case CodeItemNotSupported, CodeInstitutionNoLongerSupported:
		return true
	}
	return false
}

// IsUserPermissionRevoked reports whether the user revoked Flipcash's access
// through Plaid's own portal, with the Item still there to restore.
func IsUserPermissionRevoked(err error) bool { return IsCode(err, CodeUserPermissionRevoked) }

// IsNoAccounts reports whether the Item has no account to read: no open one
// left, or no checking or savings one.
func IsNoAccounts(err error) bool {
	return IsCode(err, CodeNoAccounts) || IsCode(err, CodeNoAuthAccounts)
}

// IsProductUnavailable reports whether Plaid has no data of the product asked
// for on the Item, though nothing is wrong with the user's connection to
// their bank (see the codes). For Auth, which every Item Flipcash makes is
// linked for, it is passing or a mistake in the setup.
func IsProductUnavailable(err error) bool {
	switch ErrorCode(err) {
	case CodeProductNotReady, CodeProductNotEnabled, CodeProductsNotSupported:
		return true
	}
	return false
}

// IsInvalidPublicToken reports whether a public token is unknown or expired,
// or its Item was removed. One already exchanged is not refused until then.
func IsInvalidPublicToken(err error) bool { return IsCode(err, CodeInvalidPublicToken) }

// IsInvalidAccountID reports whether Plaid refused an account ID: the account
// is not on the Item (any more, or under that ID), or, for a processor token,
// it cannot move money (see Client.CreateProcessorToken). It says nothing about
// the Item itself.
func IsInvalidAccountID(err error) bool { return IsCode(err, CodeInvalidAccountID) }

// IsInvalidAccessToken reports whether an access token is unknown to Plaid
// (or from another environment). It is not how Plaid reports a removed
// Item, which is IsItemNotFound.
func IsInvalidAccessToken(err error) bool { return IsCode(err, CodeInvalidAccessToken) }

// IsRateLimited reports whether Plaid asked the caller to slow down: any
// RATE_LIMIT_EXCEEDED error (per Item, per endpoint, or per client) that
// passes with time, or a 429 with no Plaid body. A plan that has run out is
// not one (see IsConfigError).
func IsRateLimited(err error) bool {
	e, ok := AsError(err)
	return ok && !isPlanExhausted(e.Code) &&
		(e.Type == ErrorTypeRateLimitExceeded || e.StatusCode == http.StatusTooManyRequests)
}

func isPlanExhausted(code string) bool {
	return code == CodeCreditsExhausted || code == CodeTrialConnectionLimit
}

// IsInstitutionDown reports whether the bank is temporarily unreachable
// through Plaid: INSTITUTION_DOWN, INSTITUTION_NOT_RESPONDING or
// INSTITUTION_NOT_AVAILABLE. Trying later may succeed.
func IsInstitutionDown(err error) bool {
	switch ErrorCode(err) {
	case CodeInstitutionDown, CodeInstitutionNotResponding, CodeInstitutionNotAvailable:
		return true
	}
	return false
}

// IsConfigError reports whether err says Flipcash's Plaid setup is wrong
// (keys, environment, products, Link customization, API version,
// registration with a bank, or a plan that has run out), not anything about
// the user: an operator must act, and no retry helps.
//
// Every INVALID_REQUEST is one, since the client builds the requests: a
// redirect URI or Android package name not registered in Plaid's Dashboard
// comes back as its INVALID_FIELD. So a caller must not read an error it
// does not know as something wrong with the user's link, or a mistake in the
// Dashboard would tell every user to repair theirs.
func IsConfigError(err error) bool {
	e, ok := AsError(err)
	if !ok {
		return false
	}
	if e.Type == ErrorTypeInvalidRequest || isPlanExhausted(e.Code) {
		return true
	}
	switch e.Code {
	case CodeInvalidAPIKeys, CodeUnauthorizedEnvironment, CodeUnauthorizedRouteAccess,
		CodeInvalidProduct, CodeInvalidLinkCustomization, CodeIncompatibleAPIVersion,
		CodeInvalidConfiguration, CodeInstitutionRegistrationRequired:
		return true
	}
	return false
}

// IsRetryable reports whether err may succeed if the request is sent again
// later unchanged: a 5xx, a rate limit, a bank temporarily unreachable, a
// transport failure or timeout, or a 200 whose body could not be read. A
// caller's own cancellation is not retryable, nor is a refused argument or
// any other Plaid 4xx.
func IsRetryable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, ErrInvalidArgument) {
		return false
	}
	if e, ok := AsError(err); ok {
		return e.StatusCode >= 500 || IsRateLimited(err) || IsInstitutionDown(err)
	}
	return true
}
