// Package customers is a client for Coinbase Developer Platform's Customers
// API (https://docs.cdp.coinbase.com/customers-kyc/overview), through which
// Coinbase verifies the identity of a Flipcash user (KYC) so they can later
// cash out to a bank account. The server collects the user's information and
// passes it on server to server; Coinbase decides.
//
// The client covers create, get, update and delete, which is all the server
// uses: list and the requirements preview are not built. It speaks the REST
// API directly with typed requests and responses (model.go), through the
// signed REST client every CDP API shares (package cdp).
//
// The client never logs, and never puts a request body or any submitted
// value into an error: see Error for what an error carries. Timeouts and
// retries are the caller's, through the http.Client, the context and
// IsRetryable.
//
// customerstest is an in-process fake of the API for tests.
package customers

import (
	"context"
	"crypto/ed25519"
	"net/http"
	"regexp"

	"github.com/code-payments/flipcash2-server/cdp"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

const (
	// SandboxBaseURL is the CDP Sandbox, where Coinbase's magic values
	// force each verification outcome.
	SandboxBaseURL = cdp.SandboxBaseURL
	// ProductionBaseURL is live CDP.
	ProductionBaseURL = cdp.ProductionBaseURL

	// apiName starts every error this client makes.
	apiName = "cdp customers"

	customersPath = "/v2/customers"

	metricsStructName = "cdp.customers.client"
)

// customerIDPattern is Coinbase's CustomerId. Checking it keeps a caller's
// value from ever changing the request's path.
var customerIDPattern = regexp.MustCompile(`^customer_[a-f0-9\-]{36}$`)

// IsCustomerID reports whether id has the shape of a Coinbase customer ID,
// "customer_" followed by 36 lowercase hex digits and dashes. It judges the
// shape alone, not whether Coinbase knows the customer.
func IsCustomerID(id string) bool {
	return customerIDPattern.MatchString(id)
}

// Client calls the Customers API as one CDP API key. It is safe for
// concurrent use.
type Client struct {
	rest *cdp.Client
}

// NewClient returns a client for the API at baseURL (SandboxBaseURL,
// ProductionBaseURL, or a test server's), authenticating as the CDP API key
// keyID / privateKey. httpClient carries the caller's timeouts and
// transport.
//
// baseURL must be an absolute http(s) URL with no query, fragment or
// trailing slash; it is refused rather than cleaned up.
func NewClient(httpClient *http.Client, baseURL string, keyID string, privateKey ed25519.PrivateKey) (*Client, error) {
	rest, err := cdp.NewClient(apiName, httpClient, baseURL, keyID, privateKey)
	if err != nil {
		return nil, err
	}
	return &Client{rest: rest}, nil
}

// Create creates an individual customer from input, which may be empty (a
// customer with nothing requested), or request capabilities and submit
// identity in the same call.
//
// idempotencyKey is required, a UUID v4 (Coinbase's documented format): a
// create sent again under the same key returns the customer the first one
// made, so a create whose response was lost can be retried safely. The same
// key with a different input is a 422 ErrorTypeIdempotency.
func (c *Client) Create(ctx context.Context, idempotencyKey string, input *CustomerInput) (*Customer, error) {
	tracer := ocp_metrics.TraceMethodCall(ctx, metricsStructName, "Create")
	defer tracer.End()

	res, err := c.create(ctx, idempotencyKey, input)
	tracer.OnError(err)
	return res, err
}

func (c *Client) create(ctx context.Context, idempotencyKey string, input *CustomerInput) (*Customer, error) {
	if err := c.rest.ValidateIdempotencyKey(idempotencyKey); err != nil {
		return nil, err
	}
	if input == nil {
		input = &CustomerInput{}
	}
	if err := c.validateInput(input); err != nil {
		return nil, err
	}
	body := struct {
		Type CustomerType `json:"type"`
		*CustomerInput
	}{CustomerTypeIndividual, input}

	var customer Customer
	if err := c.do(ctx, http.MethodPost, customersPath, idempotencyKey, body, http.StatusCreated, &customer); err != nil {
		return nil, err
	}
	return &customer, nil
}

// Get reads a customer.
func (c *Client) Get(ctx context.Context, customerID string) (*Customer, error) {
	tracer := ocp_metrics.TraceMethodCall(ctx, metricsStructName, "Get")
	defer tracer.End()

	res, err := c.get(ctx, customerID)
	tracer.OnError(err)
	return res, err
}

func (c *Client) get(ctx context.Context, customerID string) (*Customer, error) {
	if err := c.validateCustomerID(customerID); err != nil {
		return nil, err
	}
	var customer Customer
	if err := c.do(ctx, http.MethodGet, customersPath+"/"+customerID, "", nil, http.StatusOK, &customer); err != nil {
		return nil, err
	}
	return &customer, nil
}

// Update applies input to a customer: what it sets is submitted, the rest is
// left as it was. It returns the customer after the update, whose
// requirements may already reflect it (a submitted field pending, the tos
// requirement appearing once the address is in).
//
// idempotencyKey is optional (empty for none); when set it must be a UUID v4.
func (c *Client) Update(ctx context.Context, customerID string, idempotencyKey string, input *CustomerInput) (*Customer, error) {
	tracer := ocp_metrics.TraceMethodCall(ctx, metricsStructName, "Update")
	defer tracer.End()

	res, err := c.update(ctx, customerID, idempotencyKey, input)
	tracer.OnError(err)
	return res, err
}

func (c *Client) update(ctx context.Context, customerID string, idempotencyKey string, input *CustomerInput) (*Customer, error) {
	if err := c.validateCustomerID(customerID); err != nil {
		return nil, err
	}
	if idempotencyKey != "" {
		if err := c.rest.ValidateIdempotencyKey(idempotencyKey); err != nil {
			return nil, err
		}
	}
	if input == nil {
		return nil, c.rest.InvalidArgument("nil update")
	}
	if err := c.validateInput(input); err != nil {
		return nil, err
	}
	var customer Customer
	if err := c.do(ctx, http.MethodPut, customersPath+"/"+customerID, idempotencyKey, input, http.StatusOK, &customer); err != nil {
		return nil, err
	}
	return &customer, nil
}

// Delete deletes a customer and everything Coinbase holds for it. Deleting
// one already deleted succeeds; a customer that never existed is
// IsNotFound.
func (c *Client) Delete(ctx context.Context, customerID string) error {
	tracer := ocp_metrics.TraceMethodCall(ctx, metricsStructName, "Delete")
	defer tracer.End()

	err := c.delete(ctx, customerID)
	tracer.OnError(err)
	return err
}

func (c *Client) delete(ctx context.Context, customerID string) error {
	if err := c.validateCustomerID(customerID); err != nil {
		return err
	}
	return c.do(ctx, http.MethodDelete, customersPath+"/"+customerID, "", nil, http.StatusNoContent, nil)
}

// do sends one request and decodes a wantStatus response into out (when out
// is not nil). Any other status is an *Error.
func (c *Client) do(ctx context.Context, method, path, idempotencyKey string, body any, wantStatus int, out any) error {
	return c.rest.Do(ctx, cdp.Request{
		Method:         method,
		Path:           path,
		IdempotencyKey: idempotencyKey,
		Body:           body,
		WantStatus:     wantStatus,
		Want:           "a customer",
	}, out)
}

func (c *Client) validateCustomerID(customerID string) error {
	if !IsCustomerID(customerID) {
		return c.rest.InvalidArgument("malformed customer id")
	}
	return nil
}

func (c *Client) validateInput(input *CustomerInput) error {
	for _, a := range input.TaxAttestations {
		if a.UsW9 == nil {
			return c.rest.InvalidArgument("tax attestation sets no form")
		}
	}
	return nil
}
