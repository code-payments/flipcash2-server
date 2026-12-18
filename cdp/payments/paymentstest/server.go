// Package paymentstest is an in-process fake of Coinbase's Accounts, Deposit
// Destinations, Payment Methods and Transfers APIs for tests: an httptest
// server speaking the same REST API as Coinbase, so tests drive the real
// payments.Client against it rather than a mock.
//
// A test sets up what lives outside these APIs (RegisterCustomer,
// RegisterProcessorToken), the code under test creates accounts, deposit
// addresses, payment methods and transfers, and the test moves them on as a
// depositor, Coinbase, the bank or the clock would: Deposit, SetBalance,
// SetAccountReady, SetDepositAddressStatus, Deactivate, Reactivate,
// Terminate, CompleteTransfer, FailTransfer, ReturnWithdrawal, ExpireQuote,
// DeleteCustomer. Nothing moves on its own.
// The fake is deterministic: IDs come from counters, time from an injectable
// clock.
//
// Every request must carry a valid CDP JWT signed by the fake's own key
// (KeyID, PrivateKey) whose uri claim names the request, so the client's
// signing is exercised too. A field or query parameter the fake does not know
// is refused, and so is a request body where there should be none. A request
// sent again under its idempotency key gets the first response again, and the
// key with a different body is a 422 idempotency_error.
//
// What follows Coinbase, its Sandbox where that differs from its API
// reference:
//
//   - An account, a deposit address, a transfer and the execution of one all
//     need the user's IP address, and are 400 invalid_request without it.
//   - An account's name is unique among all accounts: one that is taken is 409
//     already_exists. An unknown customer is 400, and one without the custody
//     capabilities (SetCustodyCapabilities) 403 customer_not_authorized.
//   - An account has no balances until it has held something, and lists every
//     asset from then on, zeros included, with the symbols in upper case.
//   - Once its customer is deleted, an account can be read, and no transfer
//     out of it works.
//   - Each idempotency key makes another deposit address, and all of them
//     work. A deposit is a completed transfer from outside.
//   - Listing accounts, transfers or payment methods without the filter that
//     makes the list one customer's gives everyone's, or for payment methods
//     Flipcash's own (OwnPaymentMethodID), which are of another rail and name
//     no customer. Listing the payment methods of an unknown customer is a
//     404, and listing their accounts gives none.
//   - An unknown account is 404 not_found when it is read, and 400
//     invalid_request when a deposit address or a transfer is made for it.
//   - A processor token makes one payment method for a customer. While that
//     exists the token is 409 already_exists, and once it was deleted 503
//     service_unavailable, every time. Another customer may use it too.
//   - A refused account, transfer or execute is remembered under its
//     idempotency key. A refused payment method is not, and the same request
//     is judged afresh.
//   - A payment method read with another customer's ID is a 404. A deleted one
//     is still read by its ID, inactive and with its link status as it was,
//     and is in no list. Deleting it again succeeds, and deleting one of
//     Flipcash's own is a 404.
//   - A transfer's `asset` must be the asset of the end its amountType names.
//     With source the target gets the amount less the fees; with target it
//     gets the amount and the fees are taken on top.
//   - A transfer is priced for certain, except a withdrawal of USDC from an
//     account that holds fewer US dollars than it comes to. That has an
//     estimate in place of the final values until it completes, and is
//     executed all the same, at once or later, even if its amount is the
//     target's. It takes USDC, and leaves any US dollars alone.
//   - No transfer says what its fees are (SetFees gives them).
//   - The money must be there for a quote too, which reserves none of it. Too
//     little of it, too many decimal places, and a payment method that is
//     inactive, deleted, unknown or not the account's customer's are all 400
//     invalid_request. The types Coinbase documents for some of those are
//     never answered.
//   - A quote lasts 24 hours. Executing it checks the balance again, and not
//     the payment method, which is paid although it is inactive or deleted by
//     then. Executing it once more, under any key, answers with the same
//     transfer.
//   - A returned withdrawal stays completed, and comes back as a transfer of
//     its own, in US dollars whatever was withdrawn.
//   - Transfers are listed last created first, 20 to a page by default.
//
// The fake's own choices, where Coinbase's answer is not known, or where a
// test is better served by another:
//
//   - A transfer that is executed is answered as processing, and waits for
//     CompleteTransfer or FailTransfer. The Sandbox completes it at once.
//     Production will not always, and code must not count on either.
//   - A wallet address that is not a Solana one is refused. The Sandbox takes
//     an Ethereum address for Solana, so the client must never send one.
//   - An account with no owner is refused, where Coinbase would make it
//     Flipcash's own. So is a deposit address with a conversion, or on a
//     network other than Solana.
//   - A refused deposit address is remembered under its idempotency key too.
//     Keys are scoped to the method and path and remembered for the fake's
//     lifetime. Injected failures are not recorded under one.
//   - An account is ready for deposit addresses at once, and an address is
//     active from the start, unless a test says otherwise
//     (SetNewAccountsReady, SetNewDepositAddressStatus). An account not ready
//     refuses one as 409 account_not_ready. A deposit is credited whatever the
//     address's status.
//   - A quote that expired has failed with generic_failure, and executing it
//     is transfer_quote_expired. Executing a transfer that failed otherwise is
//     400 invalid_request. Other refusals of a transfer are 400 with the type
//     Coinbase lists for them.
//   - An unregistered processor token is processor_token_rejected, and one
//     with outcome TokenMalformed is refused with a message that quotes it,
//     for tests that such a message goes nowhere. Any agreement version is
//     accepted.
//   - Payment methods are listed newest first.
//   - USDC and US dollars convert one to one, a withdrawn amount is cut to
//     whole cents, and there is no minimum. Amounts are written without
//     trailing zeros ("50" for "50.00"), so that code which compares them as
//     text fails.
//   - The money leaves the balance when a transfer is executed, and a failed
//     transfer puts it back.
//   - Every registered customer may make every transfer.
package paymentstest

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/code-payments/flipcash2-server/cdp/internal/cdptest"
	"github.com/code-payments/flipcash2-server/cdp/payments"
)

const (
	basePath = "/platform"

	// KeyID is the fake's CDP API key ID.
	KeyID = "organizations/fake-org/apiKeys/fake-key"

	defaultPageSize = 20

	timestampLayout = "2006-01-02T15:04:05.000Z"
)

// Server is a fake of these APIs. All methods are safe for concurrent use,
// including alongside requests in flight.
type Server struct {
	httpServer *httptest.Server
	now        func() time.Time

	mu  sync.Mutex
	api *cdptest.API
	// customers are the ones that exist, and whether each holds the
	// capabilities an account needs.
	customers map[string]bool
	tokens    map[string]ProcessorToken
	// The resources are in the order they were created. Deleted payment
	// methods are kept, as Coinbase keeps them.
	accounts         []*account
	depositAddresses []*depositAddress
	methods          []*paymentMethod
	transfers        []*transfer
	// fees is nil until SetFees: transfers then say nothing of fees.
	fees       []fee
	notEnabled bool
	failures   []failure
	requests   int
	// newAccountsNotReady and newDepositAddressStatus are what accounts and
	// deposit addresses start as.
	newAccountsNotReady     bool
	newDepositAddressStatus payments.DepositAddressStatus
}

// failure is one request answered statusCode, before or after it is applied.
type failure struct {
	statusCode int
	afterApply bool
}

// Option configures a Server.
type Option func(*Server)

// WithClock sets the fake's clock, which stamps everything and expires
// quotes. JWT lifetimes are always judged against the real clock, since the
// client signs with it.
func WithClock(now func() time.Time) Option {
	return func(s *Server) { s.now = now }
}

// NewServer starts a fake. Close it when done.
func NewServer(opts ...Option) *Server {
	s := &Server{
		now:                     time.Now,
		api:                     cdptest.NewAPI(KeyID, "paymentstest fake cdp api key"),
		customers:               make(map[string]bool),
		tokens:                  make(map[string]ProcessorToken),
		newDepositAddressStatus: payments.DepositAddressStatusActive,
	}
	for _, opt := range opts {
		opt(s)
	}
	s.methods = []*paymentMethod{{id: OwnPaymentMethodID, active: true, createdAt: s.now(), updatedAt: s.now()}}
	s.httpServer = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	return s
}

// Close shuts the server down.
func (s *Server) Close() {
	s.httpServer.Close()
}

// BaseURL is the base URL to give payments.NewClient, the equivalent of
// cdp.SandboxBaseURL.
func (s *Server) BaseURL() string {
	return s.httpServer.URL + basePath
}

// PrivateKey is the API key the fake accepts, whose ID is KeyID.
func (s *Server) PrivateKey() ed25519.PrivateKey {
	return s.api.PrivateKey()
}

// HTTPClient is an http.Client for the fake.
func (s *Server) HTTPClient() *http.Client {
	return s.httpServer.Client()
}

// Client returns a payments.Client for the fake.
func (s *Server) Client() *payments.Client {
	c, err := payments.NewClient(s.HTTPClient(), s.BaseURL(), KeyID, s.PrivateKey())
	if err != nil {
		panic(err)
	}
	return c
}

// FailNext makes the next n requests fail with statusCode before they are
// applied, as a proxy or an overloaded Coinbase would, with a Coinbase error
// body of the matching type (500 internal_server_error, 502 bad_gateway,
// 503 service_unavailable, 429 rate_limit_exceeded, otherwise none). It and
// FailNextAfterApply share one queue, in the order they were called.
func (s *Server) FailNext(n int, statusCode int) {
	s.inject(n, failure{statusCode: statusCode})
}

// FailNextAfterApply makes the next n requests take effect and then answer
// statusCode as FailNext would: with a 503, a payment method that was created
// although the call failed. The same request retried under its idempotency
// key gets the answer that was lost.
func (s *Server) FailNextAfterApply(n int, statusCode int) {
	s.inject(n, failure{statusCode: statusCode, afterApply: true})
}

func (s *Server) inject(n int, f failure) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for range n {
		s.failures = append(s.failures, f)
	}
}

// Requests is the number of requests the fake has received, failed ones
// included.
func (s *Server) Requests() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "read error", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.requests++

	var fail *failure
	if len(s.failures) > 0 {
		fail = &s.failures[0]
		s.failures = s.failures[1:]
	}
	if fail != nil && !fail.afterApply {
		s.api.Failure(fail.statusCode).Write(w)
		return
	}
	if !s.api.Authorized(r) {
		s.api.Error(http.StatusUnauthorized, "unauthorized", "The request is not properly authenticated.").Write(w)
		return
	}

	s.expireQuotes()
	resp := s.route(r, body)
	if fail != nil {
		resp = s.api.Failure(fail.statusCode)
	}
	resp.Write(w)
}

type response = cdptest.Response

func (s *Server) route(r *http.Request, body []byte) response {
	if r.Method != http.MethodPost && len(body) > 0 {
		return s.invalidRequest("This request takes no body.")
	}
	path, _ := strings.CutPrefix(r.URL.Path, basePath+"/v2/")
	parts := strings.Split(path, "/")
	idPattern, ok := idPatterns[parts[0]]
	if !ok {
		return response{Status: http.StatusNotFound, Body: []byte("404 page not found\n")}
	}
	var id string
	if len(parts) > 1 {
		if id = parts[1]; !idPattern.MatchString(id) {
			return s.invalidRequest("Invalid ID format.")
		}
		parts[1] = "{id}"
	}
	endpoint := r.Method + " " + strings.Join(parts, "/")

	query := r.URL.Query()
	switch endpoint {
	case "GET accounts":
		return s.listAccounts(query)
	case "GET accounts/{id}/balances":
		return s.listBalances(id, query)
	case "GET deposit-destinations":
		return s.listDepositAddresses(query)
	case "GET payment-methods":
		return s.listPaymentMethods(query)
	case "GET payment-methods/{id}":
		return s.getPaymentMethod(id, query)
	case "GET transfers":
		return s.listTransfers(query)
	}
	if len(query) > 0 {
		return s.invalidRequest("This request takes no query parameters.")
	}
	switch endpoint {
	case "POST accounts":
		return s.api.Idempotent(r, body, func() response { return s.createAccount(body) })
	case "GET accounts/{id}":
		return s.getAccount(id)
	case "POST deposit-destinations":
		return s.api.Idempotent(r, body, func() response { return s.createDepositAddress(body) })
	case "GET deposit-destinations/{id}":
		return s.getDepositAddress(id)
	case "POST payment-methods":
		return s.api.IdempotentSuccess(r, body, func() response { return s.createPaymentMethod(body) })
	case "DELETE payment-methods/{id}":
		return s.deletePaymentMethod(id)
	case "POST transfers":
		return s.api.Idempotent(r, body, func() response { return s.createTransfer(body) })
	case "GET transfers/{id}":
		return s.getTransfer(id)
	case "POST transfers/{id}/execute":
		return s.api.Idempotent(r, body, func() response { return s.executeTransfer(id, body) })
	}
	return s.api.Error(http.StatusMethodNotAllowed, "invalid_request", "Method not allowed.")
}

func (s *Server) invalidRequest(message string) response {
	return s.api.Error(http.StatusBadRequest, "invalid_request", message)
}

func (s *Server) notFound(what string) response {
	return s.api.Error(http.StatusNotFound, "not_found", what+" not found.")
}

func jsonResponse(status int, v any) response {
	body, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return response{Status: status, Body: body}
}

// idPatterns are Coinbase's ID patterns by collection, the fake's own copies
// rather than the client's.
var idPatterns = map[string]*regexp.Regexp{
	"accounts":             regexp.MustCompile(`^account_[a-f0-9\-]{36}$`),
	"deposit-destinations": regexp.MustCompile(`^depositDestination_[a-f0-9\-]{36}$`),
	"payment-methods":      regexp.MustCompile(`^paymentMethod_[a-f0-9\-]{36}$`),
	"transfers":            regexp.MustCompile(`^transfer_[a-f0-9\-]{36}$`),
}

func numberedID(prefix string, n int) string {
	return fmt.Sprintf("%s_00000000-0000-4000-8000-%012x", prefix, n)
}

func stamp(at time.Time) string {
	return at.UTC().Format(timestampLayout)
}

// The requests as they arrive on the wire are the fake's own types, not the
// client's, so that a client encoding mistake fails here rather than being
// mirrored. Pointers tell absent from empty.

func decodeStrict(body []byte, out any) bool {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	return dec.Decode(out) == nil && !dec.More()
}

func absent(values ...*string) bool {
	return slices.ContainsFunc(values, func(v *string) bool { return v == nil || *v == "" })
}

type wireCompliance struct {
	RequesterIPAddress *string `json:"requesterIpAddress"`
}

// problem says what is wrong with a request's compliance, empty when nothing
// is.
func (c *wireCompliance) problem() string {
	if c == nil || absent(c.RequesterIPAddress) {
		return "compliance.requesterIpAddress is required."
	}
	if _, err := netip.ParseAddr(*c.RequesterIPAddress); err != nil {
		return fmt.Sprintf("compliance.requesterIpAddress: %q is not a valid ip address", *c.RequesterIPAddress)
	}
	return ""
}

// parseList reads a list's query, refusing a parameter that is neither paging
// nor in filters.
func parseList(query url.Values, filters ...string) (pageSize int, after string, problem string) {
	pageSize = defaultPageSize
	for name, values := range query {
		if len(values) != 1 || values[0] == "" {
			return 0, "", fmt.Sprintf("%s: one value is required", name)
		}
		switch name {
		case "pageSize":
			n, err := strconv.Atoi(values[0])
			if err != nil || n < 1 {
				return 0, "", "pageSize: must be a positive integer"
			}
			pageSize = n
		case "pageToken":
			id, err := base64.StdEncoding.DecodeString(values[0])
			if err != nil {
				return 0, "", "Invalid page token format."
			}
			after = string(id)
		default:
			if !slices.Contains(filters, name) {
				return 0, "", fmt.Sprintf("unknown query parameter %q", name)
			}
		}
	}
	return pageSize, after, ""
}

// page returns the page of items, which are newest last, that follows the one
// ending with the item whose ID is after, newest first, and the token for the
// next. A token is the last item's ID in standard base64, so it has to be
// escaped in a query.
func page[T any](items []T, id func(T) string, pageSize int, after string) (out []T, nextPageToken string) {
	started := after == ""
	for i := len(items) - 1; i >= 0; i-- {
		if !started {
			started = id(items[i]) == after
			continue
		}
		if len(out) == pageSize {
			return out, base64.StdEncoding.EncodeToString([]byte(id(out[len(out)-1])))
		}
		out = append(out, items[i])
	}
	return out, ""
}
