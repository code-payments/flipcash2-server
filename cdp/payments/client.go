// Package payments is a client for the two Coinbase Developer Platform APIs
// that pay a Flipcash user's money out to their own bank: Payment Methods,
// the bank accounts Coinbase will pay, and Transfers
// (https://docs.cdp.coinbase.com/payments/transfers/overview), which move the
// money there. The user is a Coinbase customer (package customers), and the
// money leaves an account they hold at Coinbase.
//
//  1. CreatePaymentMethod hands Coinbase a Plaid processor token for one of
//     the user's bank accounts, with the record of the user authorizing ACH
//     payments. Coinbase checks the account and answers with a payment
//     method, or with why there is none.
//  2. CreateWithdrawal quotes a withdrawal to that payment method, fees
//     included, and ExecuteTransfer runs the quote once the user agrees to
//     it. CreateWithdrawal can also do both at once.
//  3. GetTransfer follows the withdrawal until it is completed or failed.
//
// The shapes of the ACH payment methods follow the specification Coinbase
// gave Flipcash and are not in its public API reference, so names may change.
//
// # Secrets
//
// A processor token is a credential: it lets its holder read an account's
// routing and account numbers. The client never logs, and never puts the
// token, the user's IP address or user agent, or any other submitted value
// into an error: see cdp.Error for what an error carries. Its Message is
// Coinbase's free text, which can quote what was submitted, so a caller
// neither logs it nor shows it.
//
// # Errors
//
// Errors are package cdp's, and its predicates apply (cdp.IsNotFound,
// cdp.HasType and the rest); errors.go adds the types of these two APIs.
// Nothing is retried here: the caller decides, through cdp.IsRetryable,
// except for CreatePaymentMethod, which has a rule of its own
// (MayHaveCreatedPaymentMethod).
//
// paymentstest is an in-process fake of both APIs for tests.
package payments

import (
	"context"
	"crypto/ed25519"
	"net/http"

	"github.com/code-payments/flipcash2-server/cdp"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

const (
	// apiName starts every error this client makes.
	apiName = "cdp payments"

	metricsStructName = "cdp.payments.client"
)

// Client calls the Payment Methods and Transfers APIs as one CDP API key. It
// is safe for concurrent use.
type Client struct {
	rest *cdp.Client
}

// NewClient returns a client for the APIs at baseURL (cdp.SandboxBaseURL,
// cdp.ProductionBaseURL, or a test server's), authenticating as the CDP API
// key keyID / privateKey. httpClient carries the caller's timeouts and
// transport. A bad argument is refused, not cleaned up: see cdp.NewClient.
func NewClient(httpClient *http.Client, baseURL string, keyID string, privateKey ed25519.PrivateKey) (*Client, error) {
	rest, err := cdp.NewClient(apiName, httpClient, baseURL, keyID, privateKey)
	if err != nil {
		return nil, err
	}
	return &Client{rest: rest}, nil
}

// trace wraps one API method in the repo's method tracing.
func trace[T any](ctx context.Context, method string, call func() (T, error)) (T, error) {
	tracer := ocp_metrics.TraceMethodCall(ctx, metricsStructName, method)
	defer tracer.End()

	res, err := call()
	tracer.OnError(err)
	return res, err
}
