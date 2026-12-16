//go:build cdpsandbox

// The cdpsandbox tag runs the client against Coinbase's CDP Sandbox, and
// checks that the fake (paymentstest) agrees with it step for step. It needs
// two files:
//
//   - CDP_SANDBOX_KEY_FILE names a CDP Sandbox secret API key file (the JSON
//     the CDP portal downloads, with `id` and `privateKey`).
//   - CDP_SANDBOX_PAYMENTS_FIXTURES names a JSON file of the values Coinbase
//     reserves to force outcomes in its Sandbox (sandboxFixtures). They are
//     in the documentation it gave Flipcash and not in its public one, so
//     they are not in this repository.
//
// Then:
//
//	go test -tags cdpsandbox -count=1 -v -run Sandbox ./cdp/payments/
//
// It submits only Coinbase's test values and obviously fake data, and moves
// no real money. Every customer it creates is deleted, pass or fail, and their
// payment methods with them. Coinbase has no way to delete an account, so each
// run leaves three behind, named "Test" and a UUID. It logs IDs and nothing it
// submitted.
package payments_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/customers"
	"github.com/code-payments/flipcash2-server/cdp/customers/customerstest"
	"github.com/code-payments/flipcash2-server/cdp/payments"
)

// sandboxWait is how long the Sandbox gets to finish what it does on its own.
const sandboxWait = 90 * time.Second

// sandboxFixtures are the values Coinbase reserves in its Sandbox.
type sandboxFixtures struct {
	// AgreementVersionID is the one agreement version it accepts.
	AgreementVersionID string `json:"agreementVersionId"`
	// ReturningPaymentMethodID is a payment method that any customer can
	// withdraw to, and that returns every withdrawal.
	ReturningPaymentMethodID string `json:"returningPaymentMethodId"`
	// The processor tokens that force an outcome.
	Tokens struct {
		VerificationFailed string `json:"verificationFailed"`
		Rejected           string `json:"rejected"`
		Unsupported        string `json:"unsupported"`
		Unavailable        string `json:"unavailable"`
		RateLimited        string `json:"rateLimited"`
		AlreadyExists      string `json:"alreadyExists"`
		InternalError      string `json:"internalError"`
		Invalid            string `json:"invalid"`
		// Terminated makes a payment method whose bank connection is
		// terminated seconds later.
		Terminated string `json:"terminated"`
	} `json:"processorTokens"`
}

// sandbox is everything the tests need of the Sandbox.
type sandbox struct {
	t         *testing.T
	client    *payments.Client
	customers *customers.Client
	// fake is the Sandbox's own endpoints, which move its play money.
	fake     *cdp.Client
	fixtures sandboxFixtures
}

func newSandbox(t *testing.T) *sandbox {
	read := func(variable string) []byte {
		path := os.Getenv(variable)
		if path == "" {
			t.Fatalf("%s is not set: see the top of this file", variable)
		}
		data, err := os.ReadFile(path)
		require.NoError(t, err, variable)
		return data
	}
	key, err := cdp.ParseAPIKeyJSON(read("CDP_SANDBOX_KEY_FILE"))
	require.NoError(t, err)

	s := &sandbox{t: t}
	require.NoError(t, json.Unmarshal(read("CDP_SANDBOX_PAYMENTS_FIXTURES"), &s.fixtures))
	require.NotEmpty(t, s.fixtures.AgreementVersionID)
	httpClient := &http.Client{Timeout: 40 * time.Second}
	s.client, err = payments.NewClient(httpClient, cdp.SandboxBaseURL, key.ID, key.PrivateKey)
	require.NoError(t, err)
	s.customers, err = customers.NewClient(httpClient, cdp.SandboxBaseURL, key.ID, key.PrivateKey)
	require.NoError(t, err)
	s.fake, err = cdp.NewClient("cdp sandbox", httpClient, strings.TrimSuffix(cdp.SandboxBaseURL, "/platform"), key.ID, key.PrivateKey)
	require.NoError(t, err)
	return s
}

// bareCustomer creates a customer Coinbase knows nothing of, and deletes them
// when the test ends.
func (s *sandbox) bareCustomer() string {
	s.t.Helper()
	customer, err := s.customers.Create(context.Background(), uuid.NewString(), nil)
	require.NoError(s.t, err)
	s.t.Logf("created customer %s", customer.ID)
	s.t.Cleanup(func() { s.deleteCustomer(customer.ID) })
	return customer.ID
}

func (s *sandbox) deleteCustomer(id string) {
	if err := s.customers.Delete(context.Background(), id); err != nil && !cdp.IsNotFound(err) {
		s.t.Errorf("deleting %s: %v", id, err)
	}
}

// verify takes a bare customer to holding every capability Flipcash asks for.
func (s *sandbox) verify(id string) {
	s.t.Helper()
	ctx := context.Background()
	compliance := &customers.Compliance{RequesterIPAddress: testIP}
	requested := map[customers.CapabilityName]customers.CapabilityRequest{}
	for _, capability := range []customers.CapabilityName{
		customers.CapabilityCustodyCrypto, customers.CapabilityCustodyFiat, customers.CapabilityCustodyStablecoin,
		customers.CapabilityTransferFiat, customers.CapabilityTransferStablecoin, customers.CapabilityTradeStablecoin,
	} {
		requested[capability] = customers.CapabilityRequest{Requested: true}
	}
	acceptedAt := time.Now().Add(-5 * time.Second)
	_, err := s.customers.Update(ctx, id, "", &customers.CustomerInput{
		Capabilities: requested,
		Individual: &customers.IndividualInput{
			FirstName: "Jane", LastName: "Doe",
			DateOfBirth: &customers.DateOfBirth{Day: "15", Month: "1", Year: "1990"},
			FullSsn:     customerstest.SsnApprove,
			Address:     &customers.AddressInput{Line1: "500 Main St", City: "Boston", State: "MA", PostCode: "02108", CountryCode: "US"},
			Email:       "jane.doe@example.com", PhoneNumber: "+15551234567",
			PurposeOfAccount: "payments_to_friends", SourceOfFunds: "salary",
		},
		TaxAttestations: []customers.TaxAttestation{{UsW9: &customers.UsW9Attestation{EdeliveryConsent: true, AcceptedAt: acceptedAt}}},
		Compliance:      compliance,
	})
	require.NoError(s.t, err)
	_, err = s.customers.Update(ctx, id, "", &customers.CustomerInput{
		TosAcceptances: []customers.TosAcceptance{{VersionID: customerstest.TosVersionID, Language: "en", AcceptedAt: acceptedAt}},
		Compliance:     compliance,
	})
	require.NoError(s.t, err)
	s.eventually("the customer is verified", func() bool {
		customer, err := s.customers.Get(ctx, id)
		require.NoError(s.t, err)
		for capability := range requested {
			if customer.Capabilities[capability].Status != customers.CapabilityActive {
				return false
			}
		}
		return true
	})
}

func (s *sandbox) eventually(what string, done func() bool) {
	s.t.Helper()
	for deadline := time.Now().Add(sandboxWait); !done(); time.Sleep(time.Second) {
		if time.Now().After(deadline) {
			s.t.Fatalf("not within %s: %s", sandboxWait, what)
		}
	}
}

func (s *sandbox) newToken() string { return "processor-sandbox-" + uuid.NewString() }

// deposit sends play USDC to a deposit address.
func (s *sandbox) deposit(address, amount string) string {
	s.t.Helper()
	var deposit struct {
		TransferID string `json:"transfer_id"`
	}
	require.NoError(s.t, s.fake.Do(context.Background(), cdp.Request{
		Method: http.MethodPost, Path: "/fake/deposit/crypto",
		Body:       map[string]string{"deposit_address": address, "amount": amount, "asset_symbol": "usdc", "network": "solana"},
		WantStatus: http.StatusOK, Want: "a deposit",
	}, &deposit))
	return deposit.TransferID
}

func (s *sandbox) settle(transferID string) *payments.Transfer {
	s.t.Helper()
	var transfer *payments.Transfer
	s.eventually("transfer "+transferID+" is completed", func() bool {
		var err error
		transfer, err = s.client.GetTransfer(context.Background(), transferID)
		require.NoError(s.t, err)
		require.NotEqual(s.t, payments.TransferStatusFailed, transfer.Status, "%+v", transfer.FailureDetails)
		return transfer.Status == payments.TransferStatusCompleted
	})
	return transfer
}

func (s *sandbox) paymentMethodInput(customerID, token string) *payments.PaymentMethodInput {
	input := fakeInput(customerID, token)
	input.AchAuthorization.AgreementVersionID = s.fixtures.AgreementVersionID
	input.AchAuthorization.AcceptedAt = time.Now().Add(-time.Minute)
	return input
}

func TestMainPath_SandboxAgreesWithFake(t *testing.T) {
	s := newSandbox(t)
	customerID, otherCustomerID := s.bareCustomer(), s.bareCustomer()
	s.verify(customerID)
	s.verify(otherCustomerID)

	seen := mainPath(t, world{
		client:             s.client,
		customerID:         customerID,
		otherCustomerID:    otherCustomerID,
		agreementVersionID: s.fixtures.AgreementVersionID,
		newToken:           s.newToken,
		deposit:            s.deposit,
		settle:             s.settle,
		withdrawReturned: func(input *payments.WithdrawalInput) string {
			returning := *input
			returning.PaymentMethodID = s.fixtures.ReturningPaymentMethodID
			transfer, err := s.client.CreateWithdrawal(context.Background(), uuid.NewString(), &returning)
			require.NoError(t, err)
			s.settle(transfer.ID)
			return transfer.ID
		},
		deleteCustomer: s.deleteCustomer,
	})

	fake := runMainPathOnFake(t)
	require.Len(t, seen, len(fake))
	for i, want := range fake {
		assert.Equal(t, want, seen[i], "%s: the fake's, and the Sandbox's", want.Step)
	}
}

// Every refusal Coinbase forces for a processor token, as the client reports
// it. None of them creates anything, or is remembered under its key.
func TestSandbox_PaymentMethodRefusals(t *testing.T) {
	s := newSandbox(t)
	ctx := context.Background()
	customerID := s.bareCustomer()

	_, err := s.client.CreatePaymentMethod(ctx, uuid.NewString(), s.paymentMethodInput(customerID, s.newToken()))
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest) // nothing is known of them yet
	s.verify(customerID)

	tokens := s.fixtures.Tokens
	for _, tc := range []struct {
		name, token       string
		status            int
		errorType         cdp.ErrorType
		retryable, unsure bool
	}{
		{"verification failed", tokens.VerificationFailed, 422, payments.ErrorTypeAccountVerificationFailed, false, false},
		{"rejected", tokens.Rejected, 422, payments.ErrorTypeProcessorTokenRejected, false, false},
		{"unsupported", tokens.Unsupported, 422, payments.ErrorTypeUnsupportedAccount, false, false},
		{"invalid", tokens.Invalid, 400, cdp.ErrorTypeInvalidRequest, false, false},
		{"rate limited", tokens.RateLimited, 429, cdp.ErrorTypeRateLimitExceeded, true, false},
		{"already exists", tokens.AlreadyExists, 409, cdp.ErrorTypeAlreadyExists, false, true},
		{"unavailable", tokens.Unavailable, 503, cdp.ErrorTypeServiceUnavailable, true, true},
		{"internal error", tokens.InternalError, 500, "internal_server_error", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NotEmpty(t, tc.token)
			key := uuid.NewString()
			var correlationIDs []string
			for range 2 {
				_, err := s.client.CreatePaymentMethod(ctx, key, s.paymentMethodInput(customerID, tc.token))
				requireType(t, err, tc.status, tc.errorType)
				assert.Equal(t, tc.retryable, cdp.IsRetryable(err))
				assert.Equal(t, tc.unsure, payments.MayHaveCreatedPaymentMethod(err))
				assert.NotContains(t, err.Error(), tc.token)
				e, _ := cdp.AsError(err)
				correlationIDs = append(correlationIDs, e.CorrelationID)
			}
			assert.NotEqual(t, correlationIDs[0], correlationIDs[1], "judged afresh")
		})
	}

	unapproved := s.paymentMethodInput(customerID, s.newToken())
	unapproved.AchAuthorization.AgreementVersionID = "not-an-agreement"
	_, err = s.client.CreatePaymentMethod(ctx, uuid.NewString(), unapproved)
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)

	methods, err := s.client.ListPaymentMethods(ctx, customerID)
	require.NoError(t, err)
	assert.Empty(t, methods)
}

// A payment method whose bank connection ends: it turns inactive on its own,
// is in the list still, and takes no new withdrawal. Its token makes no other.
func TestSandbox_TerminatedPaymentMethod(t *testing.T) {
	s := newSandbox(t)
	ctx := context.Background()
	customerID := s.bareCustomer()
	s.verify(customerID)
	account, err := s.client.CreateAccount(ctx, uuid.NewString(), newAccountInput(customerID))
	require.NoError(t, err)
	address, err := s.client.CreateDepositAddress(ctx, uuid.NewString(), &payments.DepositAddressInput{AccountID: account.ID, RequesterIPAddress: testIP})
	require.NoError(t, err)
	s.settle(s.deposit(address.Address, "5"))

	input := s.paymentMethodInput(customerID, s.fixtures.Tokens.Terminated)
	method, err := s.client.CreatePaymentMethod(ctx, uuid.NewString(), input)
	require.NoError(t, err)
	assert.True(t, method.Active)
	assert.Equal(t, payments.LinkStatusLinked, method.Ach.LinkStatus)
	open, err := s.client.CreateWithdrawal(ctx, uuid.NewString(), withdrawal(account.ID, payments.AssetUSDC, method.ID, "1"))
	require.NoError(t, err)

	s.eventually("the payment method is terminated", func() bool {
		method, err = s.client.GetPaymentMethod(ctx, customerID, method.ID)
		require.NoError(t, err)
		return !method.Active
	})
	assert.Equal(t, payments.LinkStatusTerminated, method.Ach.LinkStatus)
	methods, err := s.client.ListPaymentMethods(ctx, customerID)
	require.NoError(t, err)
	assert.Equal(t, []payments.PaymentMethod{*method}, methods)
	_, err = s.client.CreateWithdrawal(ctx, uuid.NewString(), withdrawal(account.ID, payments.AssetUSDC, method.ID, "1"))
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
	_, err = s.client.ExecuteTransfer(ctx, uuid.NewString(), open.ID, testIP)
	require.NoError(t, err, "one quoted before is still paid")
	s.settle(open.ID)

	_, err = s.client.CreatePaymentMethod(ctx, uuid.NewString(), input)
	requireType(t, err, 409, cdp.ErrorTypeAlreadyExists)
	require.NoError(t, s.client.DeletePaymentMethod(ctx, method.ID))
	_, err = s.client.CreatePaymentMethod(ctx, uuid.NewString(), input)
	requireType(t, err, 503, cdp.ErrorTypeServiceUnavailable)
}

// An account is refused until its customer may hold money, and the refusal is
// remembered under its key.
func TestSandbox_AccountBeforeVerification(t *testing.T) {
	s := newSandbox(t)
	ctx := context.Background()
	customerID := s.bareCustomer()
	input := newAccountInput(customerID)
	key := uuid.NewString()
	_, refused := s.client.CreateAccount(ctx, key, input)
	requireType(t, refused, 403, payments.ErrorTypeCustomerNotAuthorized)
	s.verify(customerID)
	_, err := s.client.CreateAccount(ctx, key, input)
	assert.Equal(t, refused, err, "the same answer, down to its correlation id")
	_, err = s.client.CreateAccount(ctx, uuid.NewString(), input)
	require.NoError(t, err)
}
