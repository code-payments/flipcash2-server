// Package paymentstest is an in-process fake of Coinbase's Payment Methods
// and Transfers APIs for tests: an httptest server speaking the same REST API
// as Coinbase, so tests drive the real payments.Client against it rather than
// a mock.
//
// A test sets up what lives outside these APIs (RegisterCustomer,
// RegisterProcessorToken, RegisterAccount), the code under test creates
// payment methods and transfers, and the test moves them on as Coinbase, the
// bank or the clock would: Deactivate, Reactivate, Terminate,
// CompleteTransfer, FailTransfer, ExpireQuote. Nothing moves on its own. The
// fake is deterministic: IDs come from counters, time from an injectable
// clock.
//
// Every request must carry a valid CDP JWT signed by the fake's own key
// (KeyID, PrivateKey) whose uri claim names the request, so the client's
// signing is exercised too. A field or query parameter the fake does not know
// is refused, and so is a request body where there should be none. A request
// sent again under its idempotency key gets the first response again, and the
// key with a different body is a 422 idempotency_error.
//
// What follows Coinbase:
//
//   - Listing payment methods with a customer ID gives that customer's,
//     inactive ones included; without one it gives Flipcash's own
//     (OwnPaymentMethodID), which are of another rail and name no customer.
//   - A deleted payment method is gone from reads, deleting it again is a
//     404, and its processor token makes no other. A terminated one never
//     works again either.
//   - A withdrawal's `asset` must be the asset of the end its amountType
//     names. With source the bank gets the amount less the fees; with target
//     it gets the amount and the fees are taken on top.
//   - A quote expires at its expiresAt. It then fails, and executing it is
//     transfer_quote_expired. A failed transfer is final.
//   - Transfers are listed newest first, 20 to a page by default.
//
// The fake's own choices, where Coinbase's answer is not known:
//
//   - A withdrawal to a payment method that is inactive, deleted, unknown or
//     another customer's is 400 invalid_request, when it is created and again
//     when it is executed. Other refusals of a transfer are 400 with the
//     error type Coinbase lists for them.
//   - A withdrawal without compliance.requesterIpAddress is 400
//     invalid_request. Coinbase's guide says to include it, and not what
//     happens without it.
//   - A processor token makes a second payment method if it is sent again
//     under a new idempotency key while the first exists, so that code which
//     does not check for one after a failed create shows up as a duplicate.
//     An unregistered token is processor_token_rejected.
//   - A processor token with outcome TokenMalformed is refused with a message
//     that quotes it, for tests that such a message goes nowhere.
//   - Payment methods are listed newest first, paged as transfers are.
//     Listing those of an unknown customer is a 404, and deleting one of
//     Flipcash's own a 400.
//   - A quote lasts 15 minutes, and one that expired has failed with
//     generic_failure.
//   - A transfer created to execute at once is answered as processing. At
//     Coinbase it may be quoted, completed or failed by then.
//   - USDC and US dollars convert one to one, a converted amount is cut to
//     whole cents, and every transfer has the fees SetFees set, none until
//     then. The minimum withdrawal is one dollar. Amounts are written without
//     trailing zeros ("50" for "50.00"), so that code which compares them as
//     text fails.
//   - The balance is checked when a withdrawal is created, and checked and
//     taken when it is executed. A failed transfer puts it back.
//   - Every registered customer may make every transfer:
//     customer_not_authorized is never answered.
//   - Idempotency keys are scoped to the method and path and remembered for
//     the fake's lifetime. Injected failures are not recorded under one.
package paymentstest

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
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
	basePath           = "/platform"
	paymentMethodsPath = basePath + "/v2/payment-methods"
	transfersPath      = basePath + "/v2/transfers"

	// KeyID is the fake's CDP API key ID.
	KeyID = "organizations/fake-org/apiKeys/fake-key"

	defaultPageSize = 20

	timestampLayout = "2006-01-02T15:04:05.000Z"
)

// Server is a fake of both APIs. All methods are safe for concurrent use,
// including alongside requests in flight.
type Server struct {
	httpServer *httptest.Server
	now        func() time.Time

	mu        sync.Mutex
	api       *cdptest.API
	customers map[string]bool
	tokens    map[string]ProcessorToken
	accounts  map[string]*account
	// methods and transfers are in the order they were created. A deleted
	// payment method is taken out.
	methods        []*paymentMethod
	transfers      []*transfer
	nextMethod     int
	nextAccount    int
	fees           []fee
	estimateQuotes bool
	notEnabled     bool
	failures       []failure
	requests       int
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
		now:       time.Now,
		api:       cdptest.NewAPI(KeyID, "paymentstest fake cdp api key"),
		customers: make(map[string]bool),
		tokens:    make(map[string]ProcessorToken),
		accounts:  make(map[string]*account),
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
	query := r.URL.Query()
	list := r.Method == http.MethodGet && (r.URL.Path == paymentMethodsPath || r.URL.Path == transfersPath)
	if len(query) > 0 && !list {
		return s.invalidRequest("This request takes no query parameters.")
	}

	if id, ok := strings.CutPrefix(r.URL.Path, paymentMethodsPath+"/"); ok {
		if !paymentMethodIDPattern.MatchString(id) {
			return s.invalidRequest("Invalid payment method ID format.")
		}
		switch r.Method {
		case http.MethodGet:
			return s.getPaymentMethod(id)
		case http.MethodDelete:
			return s.deletePaymentMethod(id)
		}
		return s.methodNotAllowed()
	}
	if rest, ok := strings.CutPrefix(r.URL.Path, transfersPath+"/"); ok {
		id, action, hasAction := strings.Cut(rest, "/")
		if !transferIDPattern.MatchString(id) {
			return s.invalidRequest("Invalid transfer ID format.")
		}
		switch {
		case !hasAction && r.Method == http.MethodGet:
			return s.getTransfer(id)
		case action == "execute" && r.Method == http.MethodPost:
			return s.api.Idempotent(r, body, func() response { return s.executeTransfer(id, body) })
		}
		return s.methodNotAllowed()
	}

	switch {
	case r.URL.Path == paymentMethodsPath && r.Method == http.MethodPost:
		return s.api.Idempotent(r, body, func() response { return s.createPaymentMethod(body) })
	case r.URL.Path == paymentMethodsPath && r.Method == http.MethodGet:
		return s.listPaymentMethods(query)
	case r.URL.Path == transfersPath && r.Method == http.MethodPost:
		return s.api.Idempotent(r, body, func() response { return s.createTransfer(body) })
	case r.URL.Path == transfersPath && r.Method == http.MethodGet:
		return s.listTransfers(query)
	case r.URL.Path == paymentMethodsPath || r.URL.Path == transfersPath:
		return s.methodNotAllowed()
	}
	return response{Status: http.StatusNotFound, Body: []byte("404 page not found\n")}
}

func (s *Server) invalidRequest(message string) response {
	return s.api.Error(http.StatusBadRequest, "invalid_request", message)
}

func (s *Server) methodNotAllowed() response {
	return s.api.Error(http.StatusMethodNotAllowed, "invalid_request", "Method not allowed.")
}

func jsonResponse(status int, v any) response {
	body, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return response{Status: status, Body: body}
}

// Coinbase's ID patterns, the fake's own copies rather than the client's.
var (
	paymentMethodIDPattern = regexp.MustCompile(`^paymentMethod_[a-f0-9\-]{36}$`)
	transferIDPattern      = regexp.MustCompile(`^transfer_[a-f0-9\-]{36}$`)
	accountIDPattern       = regexp.MustCompile(`^account_[a-f0-9\-]{36}$`)
)

func numberedID(prefix string, n int) string {
	return fmt.Sprintf("%s_00000000-0000-4000-8000-%012x", prefix, n)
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
