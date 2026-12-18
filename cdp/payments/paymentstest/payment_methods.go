package paymentstest

import (
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"time"

	"github.com/code-payments/flipcash2-server/cdp/payments"
)

// OwnPaymentMethodID is Flipcash's own payment method, the one every fake
// starts with: a bank account reached over Fedwire, belonging to no customer.
const OwnPaymentMethodID = "paymentMethod_00000000-0000-4000-8000-000000000000"

// TokenOutcome is what Coinbase makes of a processor token.
type TokenOutcome int

const (
	// TokenAccepted: a payment method is created.
	TokenAccepted TokenOutcome = iota
	// TokenRejected: 422 processor_token_rejected.
	TokenRejected
	// TokenUnsupportedAccount: 422 unsupported_account.
	TokenUnsupportedAccount
	// TokenVerificationFailed: 422 account_verification_failed.
	TokenVerificationFailed
	// TokenMalformed: 400 invalid_request, with a message quoting the token.
	TokenMalformed
)

// ProcessorToken is what a processor token stands for: its outcome, and the
// bank account a payment method made from it shows. An account field left
// empty has a default.
type ProcessorToken struct {
	Outcome     TokenOutcome
	BankName    string
	AccountType payments.AccountType
	AccountMask string
}

type paymentMethod struct {
	id string
	// customerID is empty on Flipcash's own.
	customerID string
	active     bool
	deleted    bool
	linkStatus payments.LinkStatus
	account    ProcessorToken
	createdAt  time.Time
	updatedAt  time.Time

	processorToken string
	authorization  payments.AchAuthorization
}

// RegisterCustomer makes a customer exist, under an ID from the Customers API
// (or its fake), with the capabilities an account needs.
func (s *Server) RegisterCustomer(customerID string) {
	s.SetCustodyCapabilities(customerID, true)
}

// SetCustodyCapabilities sets whether a customer holds the capabilities an
// account needs.
func (s *Server) SetCustodyCapabilities(customerID string, held bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.customers[customerID] = held
}

// DeleteCustomer deletes a customer, whose accounts stay.
func (s *Server) DeleteCustomer(customerID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.customers, customerID)
}

// RegisterProcessorToken makes a processor token exist at Plaid.
func (s *Server) RegisterProcessorToken(processorToken string, t ProcessorToken) {
	if t.BankName == "" {
		t.BankName = "First Platypus Bank"
	}
	if t.AccountType == "" {
		t.AccountType = payments.AccountTypeChecking
	}
	if t.AccountMask == "" {
		t.AccountMask = "0000"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokens[processorToken] = t
}

// SetLinkProviderEnabled sets whether Flipcash may create payment methods
// from processor tokens, as it may from the start. Without it a create is 403
// link_provider_not_enabled_for_entity.
func (s *Server) SetLinkProviderEnabled(enabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.notEnabled = !enabled
}

// Deactivate makes a payment method's bank connection stop working in a way
// the user can repair. It reports whether a working one was there.
func (s *Server) Deactivate(paymentMethodID string) bool {
	return s.relink(paymentMethodID, payments.LinkStatusLinked, payments.LinkStatusUnlinked)
}

// Reactivate makes a deactivated payment method's bank connection work again.
// It reports whether a deactivated one was there.
func (s *Server) Reactivate(paymentMethodID string) bool {
	return s.relink(paymentMethodID, payments.LinkStatusUnlinked, payments.LinkStatusLinked)
}

// Terminate makes a payment method's bank connection stop working for good.
// It reports whether one not yet terminated was there.
func (s *Server) Terminate(paymentMethodID string) bool {
	return s.relink(paymentMethodID, payments.LinkStatusLinked, payments.LinkStatusTerminated) ||
		s.relink(paymentMethodID, payments.LinkStatusUnlinked, payments.LinkStatusTerminated)
}

func (s *Server) relink(id string, from, to payments.LinkStatus) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.findPaymentMethod(id)
	if m == nil || m.deleted || m.linkStatus != from {
		return false
	}
	m.linkStatus = to
	m.active = to == payments.LinkStatusLinked
	m.updatedAt = s.now()
	return true
}

// Submission is what a payment method was created from, which Coinbase never
// returns, for tests to assert what was submitted.
type Submission struct {
	CustomerID       string
	ProcessorToken   string
	AchAuthorization payments.AchAuthorization
}

// Submission returns what a customer's payment method was created from.
func (s *Server) Submission(paymentMethodID string) (Submission, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.findPaymentMethod(paymentMethodID)
	if m == nil || m.customerID == "" {
		return Submission{}, false
	}
	return Submission{CustomerID: m.customerID, ProcessorToken: m.processorToken, AchAuthorization: m.authorization}, true
}

func (s *Server) findPaymentMethod(id string) *paymentMethod {
	for _, m := range s.methods {
		if m.id == id {
			return m
		}
	}
	return nil
}

type wireCreatePaymentMethod struct {
	CustomerID   *string `json:"customerId"`
	PaymentRail  *string `json:"paymentRail"`
	LinkProvider *string `json:"linkProvider"`
	Plaid        *struct {
		Type           *string `json:"type"`
		ProcessorToken *string `json:"processorToken"`
	} `json:"plaid"`
	AchAuthorization *struct {
		AgreementVersionID *string `json:"agreementVersionId"`
		AcceptedAt         *string `json:"acceptedAt"`
		IPAddress          *string `json:"ipAddress"`
		UserAgent          *string `json:"userAgent"`
	} `json:"achAuthorization"`
}

func (s *Server) createPaymentMethod(body []byte) response {
	var req wireCreatePaymentMethod
	if !decodeStrict(body, &req) || req.Plaid == nil || req.AchAuthorization == nil ||
		absent(req.CustomerID, req.PaymentRail, req.LinkProvider, req.Plaid.Type, req.Plaid.ProcessorToken,
			req.AchAuthorization.AgreementVersionID, req.AchAuthorization.AcceptedAt,
			req.AchAuthorization.IPAddress, req.AchAuthorization.UserAgent) {
		return s.invalidRequest("Invalid request. Please check the request body and parameters.")
	}
	if *req.PaymentRail != "ach" || *req.LinkProvider != "plaid" || *req.Plaid.Type != "processor_token" {
		return s.invalidRequest("Only Plaid processor tokens for ACH are supported.")
	}
	acceptedAt, err := time.Parse(time.RFC3339Nano, *req.AchAuthorization.AcceptedAt)
	if err != nil {
		return s.invalidRequest(fmt.Sprintf("achAuthorization.acceptedAt: %q is not a date-time", *req.AchAuthorization.AcceptedAt))
	}
	if _, err := netip.ParseAddr(*req.AchAuthorization.IPAddress); err != nil {
		return s.invalidRequest(fmt.Sprintf("achAuthorization.ipAddress: %q is not a valid ip address", *req.AchAuthorization.IPAddress))
	}
	if s.notEnabled {
		return s.api.Error(http.StatusForbidden, "link_provider_not_enabled_for_entity", "The link provider is not enabled for this entity.")
	}
	if _, ok := s.customers[*req.CustomerID]; !ok {
		return s.notFound("Customer")
	}
	for _, m := range s.methods {
		if m.customerID != *req.CustomerID || m.processorToken != *req.Plaid.ProcessorToken {
			continue
		}
		if m.deleted {
			return s.api.Failure(http.StatusServiceUnavailable)
		}
		return s.api.Error(http.StatusConflict, "already_exists", "A payment method already exists.")
	}

	token, ok := s.tokens[*req.Plaid.ProcessorToken]
	if !ok {
		token.Outcome = TokenRejected
	}
	switch token.Outcome {
	case TokenMalformed:
		return s.invalidRequest(fmt.Sprintf("plaid.processorToken: %q is malformed", *req.Plaid.ProcessorToken))
	case TokenRejected:
		return s.api.Error(http.StatusUnprocessableEntity, "processor_token_rejected", "The processor token was rejected.")
	case TokenUnsupportedAccount:
		return s.api.Error(http.StatusUnprocessableEntity, "unsupported_account", "The account is not supported.")
	case TokenVerificationFailed:
		return s.api.Error(http.StatusUnprocessableEntity, "account_verification_failed", "The account could not be verified.")
	}

	now := s.now()
	m := &paymentMethod{
		// Flipcash's own is the first, numbered 0.
		id:             numberedID("paymentMethod", len(s.methods)),
		customerID:     *req.CustomerID,
		active:         true,
		linkStatus:     payments.LinkStatusLinked,
		account:        token,
		createdAt:      now,
		updatedAt:      now,
		processorToken: *req.Plaid.ProcessorToken,
		authorization: payments.AchAuthorization{
			AgreementVersionID: *req.AchAuthorization.AgreementVersionID,
			AcceptedAt:         acceptedAt,
			IPAddress:          *req.AchAuthorization.IPAddress,
			UserAgent:          *req.AchAuthorization.UserAgent,
		},
	}
	s.methods = append(s.methods, m)
	return jsonResponse(http.StatusCreated, m.toWire())
}

func (s *Server) getPaymentMethod(id string, query url.Values) response {
	for name := range query {
		if name != "customerId" {
			return s.invalidRequest(fmt.Sprintf("unknown query parameter %q", name))
		}
	}
	m := s.findPaymentMethod(id)
	if m == nil || (query.Has("customerId") && query.Get("customerId") != m.customerID) {
		return s.notFound("Payment method")
	}
	return jsonResponse(http.StatusOK, m.toWire())
}

func (s *Server) deletePaymentMethod(id string) response {
	m := s.findPaymentMethod(id)
	if m == nil || m.customerID == "" {
		return s.notFound("Payment method")
	}
	if !m.deleted {
		m.deleted, m.active, m.updatedAt = true, false, s.now()
	}
	return response{Status: http.StatusNoContent}
}

func (s *Server) listPaymentMethods(query url.Values) response {
	pageSize, after, problem := parseList(query, "customerId")
	if problem != "" {
		return s.invalidRequest(problem)
	}
	customerID := query.Get("customerId")
	if _, ok := s.customers[customerID]; !ok && customerID != "" {
		return s.notFound("Customer")
	}
	var theirs []*paymentMethod
	for _, m := range s.methods {
		if m.customerID == customerID && !m.deleted {
			theirs = append(theirs, m)
		}
	}

	methods, next := page(theirs, func(m *paymentMethod) string { return m.id }, pageSize, after)
	out := wirePaymentMethodPage{PaymentMethods: []wirePaymentMethod{}, NextPageToken: next}
	for _, m := range methods {
		out.PaymentMethods = append(out.PaymentMethods, m.toWire())
	}
	return jsonResponse(http.StatusOK, out)
}

type wirePaymentMethodPage struct {
	PaymentMethods []wirePaymentMethod `json:"paymentMethods"`
	NextPageToken  string              `json:"nextPageToken,omitempty"`
}

type wirePaymentMethod struct {
	PaymentMethodID string            `json:"paymentMethodId"`
	CustomerID      string            `json:"customerId,omitempty"`
	PaymentRail     string            `json:"paymentRail"`
	Active          bool              `json:"active"`
	CreatedAt       string            `json:"createdAt"`
	UpdatedAt       string            `json:"updatedAt"`
	Ach             map[string]string `json:"ach,omitempty"`
	Fedwire         map[string]string `json:"fedwire,omitempty"`
}

func (m *paymentMethod) toWire() wirePaymentMethod {
	w := wirePaymentMethod{
		PaymentMethodID: m.id,
		CustomerID:      m.customerID,
		Active:          m.active,
		CreatedAt:       stamp(m.createdAt),
		UpdatedAt:       stamp(m.updatedAt),
	}
	if m.customerID == "" {
		w.PaymentRail = "fedwire"
		w.Fedwire = map[string]string{
			"asset":         "usd",
			"bankName":      "First Platypus Bank",
			"accountLast4":  "9999",
			"routingNumber": "110000000",
		}
		return w
	}
	w.PaymentRail = "ach"
	w.Ach = map[string]string{
		"currency":     "usd",
		"bankName":     m.account.BankName,
		"accountType":  string(m.account.AccountType),
		"linkProvider": "plaid",
		"linkStatus":   string(m.linkStatus),
		"accountMask":  m.account.AccountMask,
	}
	return w
}
