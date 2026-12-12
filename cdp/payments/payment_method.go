package payments

import (
	"context"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/customers"
)

const (
	paymentMethodsPath = "/v2/payment-methods"

	// maxPaymentMethodPages bounds how many pages ListPaymentMethods follows.
	// A page is 20 payment methods unless Coinbase changes it, and a user has
	// a handful.
	maxPaymentMethodPages = 50
)

// paymentMethodIDPattern is Coinbase's PaymentMethodId. Checking it keeps a
// caller's value from ever changing the request's path.
var paymentMethodIDPattern = regexp.MustCompile(`^paymentMethod_[a-f0-9\-]{36}$`)

// PaymentRail is how money reaches a payment method. A read keeps any rail
// Coinbase returns.
type PaymentRail string

const (
	// PaymentRailAch is the one rail this client creates. Flipcash's own
	// payment methods use others, such as Fedwire.
	PaymentRailAch PaymentRail = "ach"
)

// LinkProvider is the company through which the user shared a bank account.
type LinkProvider string

const (
	LinkProviderPlaid LinkProvider = "plaid"
)

// LinkStatus is where Coinbase's connection to a bank account stands. A read
// keeps any status Coinbase returns; PaymentMethod.Active, not this, says
// whether the payment method can be paid.
type LinkStatus string

const (
	// LinkStatusLinked: working.
	LinkStatusLinked LinkStatus = "linked"
	// LinkStatusUnlinked: not working, but may again once the user repairs
	// their connection to the bank, which keeps the payment method.
	LinkStatusUnlinked LinkStatus = "unlinked"
	// LinkStatusTerminated: gone for good. The account needs a new payment
	// method, from a new processor token.
	LinkStatusTerminated LinkStatus = "terminated"
)

// AccountType is the kind of bank account. A read keeps any type Coinbase
// returns.
type AccountType string

const (
	AccountTypeChecking AccountType = "checking"
	AccountTypeSavings  AccountType = "savings"
)

// PaymentMethod is a bank account Coinbase can pay.
type PaymentMethod struct {
	ID string `json:"paymentMethodId"`
	// CustomerID is the customer whose bank account it is. It is empty on
	// Flipcash's own payment methods, which GetPaymentMethod also finds, so a
	// caller given an ID checks it.
	CustomerID  string      `json:"customerId"`
	PaymentRail PaymentRail `json:"paymentRail"`
	// Active reports whether it can be paid. Coinbase refuses a withdrawal to
	// one that is not.
	Active    bool      `json:"active"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
	// Ach is set on PaymentRailAch alone. Other rails' details are not
	// decoded.
	Ach *AchDetails `json:"ach"`
}

// AchDetails is the bank account behind an ACH payment method.
type AchDetails struct {
	Currency     Asset        `json:"currency"`
	BankName     string       `json:"bankName"`
	AccountType  AccountType  `json:"accountType"`
	LinkProvider LinkProvider `json:"linkProvider"`
	LinkStatus   LinkStatus   `json:"linkStatus"`
	// AccountMask is the end of the account number, "1234".
	AccountMask string `json:"accountMask"`
}

// PaymentMethodInput is what CreatePaymentMethod submits. Every field is
// required.
type PaymentMethodInput struct {
	CustomerID string
	// ProcessorToken is Plaid's processor token for one bank account, made
	// for Coinbase (plaid.Client.CreateProcessorToken). It is a credential
	// (see the package doc).
	ProcessorToken   string
	AchAuthorization AchAuthorization
}

// AchAuthorization is the record of the user agreeing to ACH payments. Its
// values are the user's, never the server's.
type AchAuthorization struct {
	// AgreementVersionID names the text the user agreed to.
	AgreementVersionID string `json:"agreementVersionId"`
	// AcceptedAt is when they agreed.
	AcceptedAt time.Time `json:"acceptedAt"`
	// IPAddress is the IPv4 or IPv6 address they agreed from.
	IPAddress string `json:"ipAddress"`
	// UserAgent is the app or browser they agreed in.
	UserAgent string `json:"userAgent"`
}

type createPaymentMethodRequest struct {
	CustomerID       string           `json:"customerId"`
	PaymentRail      PaymentRail      `json:"paymentRail"`
	LinkProvider     LinkProvider     `json:"linkProvider"`
	Plaid            plaidLink        `json:"plaid"`
	AchAuthorization AchAuthorization `json:"achAuthorization"`
}

type plaidLink struct {
	Type           string `json:"type"`
	ProcessorToken string `json:"processorToken"`
}

// CreatePaymentMethod creates an ACH payment method for a customer's bank
// account. Coinbase checks the account before it answers: either it returns a
// payment method that passed, or it refuses with why and creates nothing (see
// errors.go). A customer Coinbase does not know is cdp.IsNotFound.
//
// idempotencyKey is required, a UUID v4: the same request sent again under
// the same key gets the first one's answer, which is how to retry a call
// whose response was lost. cdp.IsRetryable alone is not the rule for this
// call, though. A failed one may have created the payment method, a 503
// (cdp.ErrorTypeServiceUnavailable) as much as a lost response, and after a
// 503 the caller must read the customer's payment methods before it creates
// one again. MayHaveCreatedPaymentMethod says which errors call for that.
func (c *Client) CreatePaymentMethod(ctx context.Context, idempotencyKey string, input *PaymentMethodInput) (*PaymentMethod, error) {
	return trace(ctx, "CreatePaymentMethod", func() (*PaymentMethod, error) {
		if err := c.rest.ValidateIdempotencyKey(idempotencyKey); err != nil {
			return nil, err
		}
		if err := c.validatePaymentMethodInput(input); err != nil {
			return nil, err
		}
		return c.paymentMethod(ctx, cdp.Request{
			Method:         http.MethodPost,
			Path:           paymentMethodsPath,
			IdempotencyKey: idempotencyKey,
			Body: createPaymentMethodRequest{
				CustomerID:       input.CustomerID,
				PaymentRail:      PaymentRailAch,
				LinkProvider:     LinkProviderPlaid,
				Plaid:            plaidLink{Type: "processor_token", ProcessorToken: input.ProcessorToken},
				AchAuthorization: input.AchAuthorization,
			},
			WantStatus: http.StatusCreated,
		})
	})
}

// GetPaymentMethod reads a payment method. One that was deleted is
// cdp.IsNotFound.
func (c *Client) GetPaymentMethod(ctx context.Context, id string) (*PaymentMethod, error) {
	return trace(ctx, "GetPaymentMethod", func() (*PaymentMethod, error) {
		if err := c.validatePaymentMethodID(id); err != nil {
			return nil, err
		}
		return c.paymentMethod(ctx, cdp.Request{
			Method:     http.MethodGet,
			Path:       paymentMethodsPath + "/" + id,
			WantStatus: http.StatusOK,
		})
	})
}

func (c *Client) paymentMethod(ctx context.Context, r cdp.Request) (*PaymentMethod, error) {
	r.Want = "a payment method"
	var method PaymentMethod
	if err := c.rest.Do(ctx, r, &method); err != nil {
		return nil, err
	}
	if method.ID == "" {
		return nil, c.rest.MalformedResponse("payment method has no id")
	}
	return &method, nil
}

// ListPaymentMethods reads all of a customer's payment methods, inactive ones
// included and deleted ones not. It returns every one or an error, never part
// of the list, since a caller reads it to learn that a payment method is not
// there.
//
// The customer ID is required because the same request without one answers
// with Flipcash's own payment methods. Those must never be taken for a
// user's, so a list holding a payment method of anyone but the customer is
// refused whole (cdp.ErrMalformedResponse).
func (c *Client) ListPaymentMethods(ctx context.Context, customerID string) ([]PaymentMethod, error) {
	return trace(ctx, "ListPaymentMethods", func() ([]PaymentMethod, error) {
		if !customers.IsCustomerID(customerID) {
			return nil, c.rest.InvalidArgument("malformed customer id")
		}

		var methods []PaymentMethod
		query := url.Values{"customerId": {customerID}}
		seen := make(map[string]bool)
		for range maxPaymentMethodPages {
			// A pointer tells a page with no list from one whose list is empty.
			var page struct {
				PaymentMethods *[]PaymentMethod `json:"paymentMethods"`
				NextPageToken  string           `json:"nextPageToken"`
			}
			if err := c.rest.Do(ctx, cdp.Request{
				Method:     http.MethodGet,
				Path:       paymentMethodsPath,
				Query:      query,
				WantStatus: http.StatusOK,
				Want:       "a page of payment methods",
			}, &page); err != nil {
				return nil, err
			}
			if page.PaymentMethods == nil {
				return nil, c.rest.MalformedResponse("page has no list of payment methods")
			}
			for _, method := range *page.PaymentMethods {
				if method.ID == "" {
					return nil, c.rest.MalformedResponse("payment method has no id")
				}
				if method.CustomerID != customerID {
					return nil, c.rest.MalformedResponse("payment method is not the customer's")
				}
				methods = append(methods, method)
			}

			if page.NextPageToken == "" {
				return methods, nil
			}
			if seen[page.NextPageToken] {
				return nil, c.rest.MalformedResponse("payment methods page token repeats")
			}
			seen[page.NextPageToken] = true
			query.Set("pageToken", page.NextPageToken)
		}
		return nil, c.rest.MalformedResponse(fmt.Sprintf("payment methods do not end after %d pages", maxPaymentMethodPages))
	})
}

// DeletePaymentMethod deletes a customer's payment method, for good: the same
// bank account can be added again only with a new processor token. One already
// deleted is cdp.IsNotFound, which a caller retrying a delete treats as done.
func (c *Client) DeletePaymentMethod(ctx context.Context, id string) error {
	_, err := trace(ctx, "DeletePaymentMethod", func() (struct{}, error) {
		if err := c.validatePaymentMethodID(id); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, c.rest.Do(ctx, cdp.Request{
			Method:     http.MethodDelete,
			Path:       paymentMethodsPath + "/" + id,
			WantStatus: http.StatusNoContent,
		}, nil)
	})
	return err
}

func (c *Client) validatePaymentMethodID(id string) error {
	if !paymentMethodIDPattern.MatchString(id) {
		return c.rest.InvalidArgument("malformed payment method id")
	}
	return nil
}

func (c *Client) validatePaymentMethodInput(input *PaymentMethodInput) error {
	if input == nil {
		return c.rest.InvalidArgument("nil payment method input")
	}
	if !customers.IsCustomerID(input.CustomerID) {
		return c.rest.InvalidArgument("malformed customer id")
	}
	authorization := input.AchAuthorization
	for _, text := range []struct{ name, value string }{
		{"processor token", input.ProcessorToken},
		{"ach agreement version id", authorization.AgreementVersionID},
		{"ach authorization user agent", authorization.UserAgent},
	} {
		if strings.TrimSpace(text.value) == "" {
			return c.rest.InvalidArgument("empty " + text.name)
		}
		// JSON cannot carry it: the encoder would send something else in its
		// place.
		if !utf8.ValidString(text.value) {
			return c.rest.InvalidArgument(text.name + " is not utf-8")
		}
	}
	if authorization.AcceptedAt.IsZero() {
		return c.rest.InvalidArgument("no ach authorization time")
	}
	return c.validateIPAddress("ach authorization", authorization.IPAddress)
}

// validateIPAddress checks a user's IP address, whose names in the error.
func (c *Client) validateIPAddress(whose, address string) error {
	// The parser's message quotes the address; leave it out.
	if ip, err := netip.ParseAddr(address); err != nil || ip.Zone() != "" {
		return c.rest.InvalidArgument("malformed " + whose + " ip address")
	}
	return nil
}
