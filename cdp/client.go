package cdp

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"
)

const (
	// SandboxBaseURL is the CDP Sandbox, where Coinbase's magic values
	// force each outcome and no money moves.
	SandboxBaseURL = "https://sandbox.cdp.coinbase.com/platform"
	// ProductionBaseURL is live CDP.
	ProductionBaseURL = "https://api.cdp.coinbase.com/platform"

	idempotencyKeyHeader = "X-Idempotency-Key"

	// maxResponseBytes bounds how much of a response is read. A resource is
	// a few kilobytes, and a page of them well under this.
	maxResponseBytes = 1 << 20
)

// Client sends signed requests to one of CDP's REST APIs. It is what the
// typed clients under this package are built on, and knows nothing of any
// API but its name. It is safe for concurrent use.
//
// It never logs, and never puts a request body or any submitted value into
// an error: see Error for what an error carries. Timeouts and retries are
// the caller's, through the http.Client, the context and IsRetryable.
type Client struct {
	api        string
	httpClient *http.Client
	baseURL    *url.URL
	keyID      string
	privateKey ed25519.PrivateKey
}

// NewClient returns a client for the API at baseURL (SandboxBaseURL,
// ProductionBaseURL, or a test server's), authenticating as the CDP API key
// keyID / privateKey. httpClient carries the caller's timeouts and
// transport.
//
// api names the API in every error the client makes ("cdp customers").
// baseURL must be an absolute http(s) URL with no query, fragment or
// trailing slash; it is refused rather than cleaned up.
func NewClient(api string, httpClient *http.Client, baseURL string, keyID string, privateKey ed25519.PrivateKey) (*Client, error) {
	c := &Client{
		api:        api,
		httpClient: httpClient,
		keyID:      keyID,
		privateKey: privateKey,
	}
	if httpClient == nil {
		return nil, c.InvalidArgument("nil http client")
	}
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil ||
		u.RawQuery != "" || u.Fragment != "" || strings.HasSuffix(u.Path, "/") || u.Opaque != "" {
		return nil, c.InvalidArgument("base url must be an absolute http(s) url with no query, fragment or trailing slash")
	}
	if keyID == "" {
		return nil, c.InvalidArgument("empty api key id")
	}
	if len(privateKey) != ed25519.PrivateKeySize {
		return nil, c.InvalidArgument("private key is not an ed25519 private key")
	}
	c.baseURL = u
	return c, nil
}

// Request is one call to an API.
type Request struct {
	Method string
	// Path is the resource's path below the base URL, "/v2/customers". It is
	// used as given, so a caller's value goes into it only once checked.
	Path string
	// Query is sent but not signed: see NewJWT.
	Query url.Values
	// IdempotencyKey is sent when not empty. See ValidateIdempotencyKey.
	IdempotencyKey string
	// Body is sent as JSON; nil for none.
	Body any
	// WantStatus is the one status that is a success.
	WantStatus int
	// Want names what a success's body holds ("a customer"), for the error
	// when it holds something else.
	Want string
}

// Do sends one signed request and decodes a WantStatus response into out
// (when out is not nil). Any other status is an *Error.
func (c *Client) Do(ctx context.Context, r Request, out any) error {
	u := *c.baseURL
	u.Path = c.baseURL.Path + r.Path
	u.RawQuery = r.Query.Encode()

	var reader io.Reader
	if r.Body != nil {
		encoded, err := json.Marshal(r.Body)
		if err != nil {
			// Never wrap the marshal error: it can quote a value.
			return c.InvalidArgument("request could not be encoded")
		}
		reader = bytes.NewReader(encoded)
	}

	req, err := http.NewRequestWithContext(ctx, r.Method, u.String(), reader)
	if err != nil {
		return err
	}

	// The uri claim is "METHOD host/path", with no query string.
	token, err := NewJWT(r.Method, u.Host, u.Path, c.keyID, c.privateKey)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if r.Body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if r.IdempotencyKey != "" {
		req.Header.Set(idempotencyKeyHeader, r.IdempotencyKey)
	}

	// A transport error names the URL and its cause. The body is never part
	// of it, and nothing secret may be put in a path or a query.
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return err
	}

	if resp.StatusCode != r.WantStatus {
		return c.decodeError(resp.StatusCode, data)
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		// The decoder's message can quote the body; leave it out.
		return c.MalformedResponse(fmt.Sprintf("http %d body is not %s", resp.StatusCode, r.Want))
	}
	return nil
}

// decodeError reads Coinbase's error body if there is one. A body that is not
// one (a proxy's page) still yields an *Error carrying the status.
func (c *Client) decodeError(statusCode int, data []byte) *Error {
	var body struct {
		ErrorType     ErrorType `json:"errorType"`
		ErrorMessage  string    `json:"errorMessage"`
		CorrelationID string    `json:"correlationId"`
	}
	_ = json.Unmarshal(data, &body)
	return &Error{
		API:           c.api,
		StatusCode:    statusCode,
		Type:          body.ErrorType,
		Message:       body.ErrorMessage,
		CorrelationID: body.CorrelationID,
	}
}

// ValidateIdempotencyKey refuses a key that is not a lowercase UUID v4, the
// format Coinbase documents.
func (c *Client) ValidateIdempotencyKey(key string) error {
	parsed, err := uuid.Parse(key)
	if err != nil || parsed.Version() != 4 || parsed.String() != key {
		return c.InvalidArgument("idempotency key must be a lowercase uuid v4")
	}
	return nil
}

// InvalidArgument returns the ErrInvalidArgument for a request refused for
// problem, which names what is wrong and never quotes the value.
func (c *Client) InvalidArgument(problem string) error {
	return fmt.Errorf("%s: %w: %s", c.api, ErrInvalidArgument, problem)
}

// MalformedResponse returns the ErrMalformedResponse for a success refused
// for problem, which names what is wrong and never quotes the body.
func (c *Client) MalformedResponse(problem string) error {
	return fmt.Errorf("%s: %w: %s", c.api, ErrMalformedResponse, problem)
}
