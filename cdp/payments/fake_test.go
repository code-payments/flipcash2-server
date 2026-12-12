package payments_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/payments"
	"github.com/code-payments/flipcash2-server/cdp/payments/paymentstest"
)

// These tests drive the real client against the fake, pinning the behaviour
// callers' tests will rely on (see the paymentstest package doc).

const (
	fakeToken       = "processor-sandbox-fake-1"
	otherCustomerID = "customer_11111111-1111-4111-8111-111111111111"
)

// clock is a settable clock for the fake, used only between requests.
type clock struct{ now time.Time }

func newFake(t *testing.T) (*paymentstest.Server, *payments.Client, *clock) {
	c := &clock{now: time.Date(2026, 12, 11, 18, 0, 0, 0, time.UTC)}
	fake := paymentstest.NewServer(paymentstest.WithClock(func() time.Time { return c.now }))
	t.Cleanup(fake.Close)
	fake.RegisterCustomer(testCustomerID)
	fake.RegisterCustomer(otherCustomerID)
	fake.RegisterProcessorToken(fakeToken, paymentstest.ProcessorToken{AccountMask: "1111"})
	return fake, fake.Client(), c
}

func fakeInput(customerID, token string) *payments.PaymentMethodInput {
	input := paymentMethodInput()
	input.CustomerID, input.ProcessorToken = customerID, token
	return input
}

func createMethod(t *testing.T, client *payments.Client, customerID, token string) *payments.PaymentMethod {
	t.Helper()
	method, err := client.CreatePaymentMethod(context.Background(), uuid.NewString(), fakeInput(customerID, token))
	require.NoError(t, err)
	return method
}

func requireType(t *testing.T, err error, status int, errorType cdp.ErrorType) {
	t.Helper()
	e, ok := cdp.AsError(err)
	require.True(t, ok, "%v", err)
	assert.Equal(t, status, e.StatusCode)
	assert.Equal(t, errorType, e.Type)
}

// A bank account is added, a withdrawal to it quoted, agreed to, executed and
// completed.
func TestFake_FullPath(t *testing.T) {
	fake, client, clock := newFake(t)
	ctx := context.Background()
	fake.SetFees(payments.Fee{Type: payments.FeeTypeBank, Amount: "0.25", Asset: payments.AssetUSD})
	accountID := fake.RegisterAccount(testCustomerID, map[payments.Asset]string{payments.AssetUSDC: "100"})
	start := clock.now

	input := fakeInput(testCustomerID, fakeToken)
	method, err := client.CreatePaymentMethod(ctx, uuid.NewString(), input)
	require.NoError(t, err)
	assert.Equal(t, &payments.PaymentMethod{
		ID: "paymentMethod_00000000-0000-4000-8000-000000000001", CustomerID: testCustomerID,
		PaymentRail: payments.PaymentRailAch, Active: true, CreatedAt: start, UpdatedAt: start,
		Ach: &payments.AchDetails{
			Currency: payments.AssetUSD, BankName: "First Platypus Bank", AccountType: payments.AccountTypeChecking,
			LinkProvider: payments.LinkProviderPlaid, LinkStatus: payments.LinkStatusLinked, AccountMask: "1111",
		},
	}, method)
	submission, ok := fake.Submission(method.ID)
	require.True(t, ok)
	assert.Equal(t, paymentstest.Submission{CustomerID: testCustomerID, ProcessorToken: fakeToken, AchAuthorization: input.AchAuthorization}, submission)

	quote, err := client.CreateWithdrawal(ctx, uuid.NewString(), &payments.WithdrawalInput{
		RequesterIPAddress: testIP,
		SourceAccountID:    accountID, SourceAsset: payments.AssetUSDC, PaymentMethodID: method.ID,
		Amount: "50.00", AmountType: payments.AmountTypeSource,
	})
	require.NoError(t, err)
	want := payments.Transfer{
		ID: "transfer_00000000-0000-4000-8000-000000000001", Status: payments.TransferStatusQuoted,
		Source:       payments.TransferParty{AccountID: accountID, Asset: payments.AssetUSDC},
		Target:       payments.TransferParty{PaymentMethodID: method.ID, Asset: payments.AssetUSD},
		SourceAmount: "50", SourceAsset: payments.AssetUSDC, TargetAmount: "49.75", TargetAsset: payments.AssetUSD,
		ExchangeRate: &payments.ExchangeRate{SourceAsset: payments.AssetUSDC, TargetAsset: payments.AssetUSD, Rate: "1"},
		Fees:         []payments.Fee{{Type: payments.FeeTypeBank, Amount: "0.25", Asset: payments.AssetUSD}},
		ExpiresAt:    ptr(start.Add(15 * time.Minute)), CreatedAt: start, UpdatedAt: start,
	}
	assert.Equal(t, &want, quote)
	assert.Equal(t, "100", fake.Balance(accountID, payments.AssetUSDC), "a quote moves nothing")

	clock.now = start.Add(time.Minute)
	executed, err := client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID)
	require.NoError(t, err)
	want.Status, want.ExpiresAt, want.ExecutedAt, want.UpdatedAt = payments.TransferStatusProcessing, nil, ptr(clock.now), clock.now
	assert.Equal(t, &want, executed)
	assert.Equal(t, "50", fake.Balance(accountID, payments.AssetUSDC))

	clock.now = start.Add(time.Hour)
	require.True(t, fake.CompleteTransfer(quote.ID))
	completed, err := client.GetTransfer(ctx, quote.ID)
	require.NoError(t, err)
	want.Status, want.CompletedAt, want.UpdatedAt = payments.TransferStatusCompleted, ptr(clock.now), clock.now
	assert.Equal(t, &want, completed)
	assert.False(t, fake.FailTransfer(quote.ID, payments.FailureCodeReversed), "a completed transfer is final")
}

func TestFake_PaymentMethodRefusals(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	for token, outcome := range map[string]paymentstest.TokenOutcome{
		"token-1": paymentstest.TokenRejected,
		"token-2": paymentstest.TokenUnsupportedAccount,
		"token-3": paymentstest.TokenVerificationFailed,
		"token-4": paymentstest.TokenMalformed,
	} {
		fake.RegisterProcessorToken(token, paymentstest.ProcessorToken{Outcome: outcome})
	}
	for _, tc := range []struct {
		name, customerID, token string
		status                  int
		errorType               cdp.ErrorType
	}{
		{"rejected", testCustomerID, "token-1", 422, payments.ErrorTypeProcessorTokenRejected},
		{"never made", testCustomerID, "token-5", 422, payments.ErrorTypeProcessorTokenRejected},
		{"unsupported", testCustomerID, "token-2", 422, payments.ErrorTypeUnsupportedAccount},
		{"unverified", testCustomerID, "token-3", 422, payments.ErrorTypeAccountVerificationFailed},
		{"malformed", testCustomerID, "token-4", 400, cdp.ErrorTypeInvalidRequest},
		{"unknown customer", "customer_22222222-2222-4222-8222-222222222222", fakeToken, 404, cdp.ErrorTypeNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.CreatePaymentMethod(ctx, uuid.NewString(), fakeInput(tc.customerID, tc.token))
			requireType(t, err, tc.status, tc.errorType)
			assert.False(t, payments.MayHaveCreatedPaymentMethod(err))
			assert.NotContains(t, err.Error(), tc.token)
			if tc.name == "malformed" {
				e, _ := cdp.AsError(err)
				assert.Contains(t, e.Message, tc.token, "the message quotes the token")
			}
		})
	}

	fake.SetLinkProviderEnabled(false)
	_, err := client.CreatePaymentMethod(ctx, uuid.NewString(), fakeInput(testCustomerID, fakeToken))
	requireType(t, err, 403, payments.ErrorTypeLinkProviderNotEnabled)
	fake.SetLinkProviderEnabled(true)

	methods, err := client.ListPaymentMethods(ctx, testCustomerID)
	require.NoError(t, err)
	assert.Empty(t, methods, "nothing refused is created")
}

// A create that Coinbase applied and answered 503 is found by listing, which
// is what stops a second one. The same request under the same key gets the
// answer that was lost.
func TestFake_CreateAppliedButFailed(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	key := uuid.NewString()

	fake.FailNextAfterApply(1, http.StatusServiceUnavailable)
	_, err := client.CreatePaymentMethod(ctx, key, fakeInput(testCustomerID, fakeToken))
	requireType(t, err, 503, cdp.ErrorTypeServiceUnavailable)
	require.True(t, payments.MayHaveCreatedPaymentMethod(err))

	methods, err := client.ListPaymentMethods(ctx, testCustomerID)
	require.NoError(t, err)
	require.Len(t, methods, 1)

	again, err := client.CreatePaymentMethod(ctx, key, fakeInput(testCustomerID, fakeToken))
	require.NoError(t, err)
	assert.Equal(t, &methods[0], again)

	// Creating again without looking makes a second.
	duplicate := createMethod(t, client, testCustomerID, fakeToken)
	assert.NotEqual(t, again.ID, duplicate.ID)

	// Before it is applied, a failure leaves nothing.
	fake.FailNext(1, http.StatusServiceUnavailable)
	_, err = client.CreatePaymentMethod(ctx, uuid.NewString(), fakeInput(otherCustomerID, fakeToken))
	require.True(t, payments.MayHaveCreatedPaymentMethod(err), "the caller cannot tell the two apart")
	methods, err = client.ListPaymentMethods(ctx, otherCustomerID)
	require.NoError(t, err)
	assert.Empty(t, methods)
	assert.Equal(t, 6, fake.Requests())
}

func TestFake_Idempotency(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	accountID := fake.RegisterAccount(testCustomerID, map[payments.Asset]string{payments.AssetUSD: "30"})
	method := createMethod(t, client, testCustomerID, fakeToken)
	input := &payments.WithdrawalInput{
		RequesterIPAddress: testIP,
		SourceAccountID:    accountID, SourceAsset: payments.AssetUSD, PaymentMethodID: method.ID,
		Amount: "20", AmountType: payments.AmountTypeSource, Execute: true,
	}

	// A withdrawal whose response is lost, retried under its key, is the one
	// withdrawal.
	key := uuid.NewString()
	fake.FailNextAfterApply(1, http.StatusBadGateway)
	_, err := client.CreateWithdrawal(ctx, key, input)
	require.True(t, cdp.IsRetryable(err), "%v", err)
	first, err := client.CreateWithdrawal(ctx, key, input)
	require.NoError(t, err)
	assert.Equal(t, payments.TransferStatusProcessing, first.Status)
	assert.Equal(t, "10", fake.Balance(accountID, payments.AssetUSD))
	page, err := client.ListTransfers(ctx, payments.TransferFilter{SourceAccountID: accountID})
	require.NoError(t, err)
	assert.Len(t, page.Transfers, 1)

	// The key with another request is refused.
	input.Amount = "5"
	_, err = client.CreateWithdrawal(ctx, key, input)
	requireType(t, err, 422, cdp.ErrorTypeIdempotency)

	// A refusal is remembered too.
	refusedKey := uuid.NewString()
	input.Amount = "500"
	_, err = client.CreateWithdrawal(ctx, refusedKey, input)
	requireType(t, err, 400, payments.ErrorTypeInsufficientBalance)
	fake.SetBalance(accountID, payments.AssetUSD, "1000")
	_, again := client.CreateWithdrawal(ctx, refusedKey, input)
	assert.Equal(t, err, again)

	// An execute retried under its key runs once.
	input.Execute = false
	quote, err := client.CreateWithdrawal(ctx, uuid.NewString(), input)
	require.NoError(t, err)
	executeKey := uuid.NewString()
	for range 2 {
		executed, err := client.ExecuteTransfer(ctx, executeKey, quote.ID)
		require.NoError(t, err)
		assert.Equal(t, payments.TransferStatusProcessing, executed.Status)
	}
	assert.Equal(t, "500", fake.Balance(accountID, payments.AssetUSD))
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID)
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
}

func TestFake_PaymentMethodLifecycle(t *testing.T) {
	fake, client, clock := newFake(t)
	ctx := context.Background()
	method := createMethod(t, client, testCustomerID, fakeToken)
	requireStatus := func(active bool, status payments.LinkStatus) {
		t.Helper()
		got, err := client.GetPaymentMethod(ctx, method.ID)
		require.NoError(t, err)
		assert.Equal(t, active, got.Active)
		assert.Equal(t, status, got.Ach.LinkStatus)
		assert.Equal(t, clock.now, got.UpdatedAt)
		methods, err := client.ListPaymentMethods(ctx, testCustomerID)
		require.NoError(t, err)
		assert.Equal(t, []payments.PaymentMethod{*got}, methods, "inactive ones are listed")
	}

	assert.False(t, fake.Reactivate(method.ID))
	clock.now = clock.now.Add(time.Minute)
	require.True(t, fake.Deactivate(method.ID))
	requireStatus(false, payments.LinkStatusUnlinked)
	assert.False(t, fake.Deactivate(method.ID))
	clock.now = clock.now.Add(time.Minute)
	require.True(t, fake.Reactivate(method.ID))
	requireStatus(true, payments.LinkStatusLinked)
	clock.now = clock.now.Add(time.Minute)
	require.True(t, fake.Terminate(method.ID))
	requireStatus(false, payments.LinkStatusTerminated)
	assert.False(t, fake.Reactivate(method.ID), "terminated is for good")

	// Deleted, it is gone, and its token makes no other.
	fake.RegisterProcessorToken(fakeToken, paymentstest.ProcessorToken{})
	second := createMethod(t, client, testCustomerID, fakeToken)
	require.NoError(t, client.DeletePaymentMethod(ctx, second.ID))
	_, err := client.GetPaymentMethod(ctx, second.ID)
	require.True(t, cdp.IsNotFound(err), "%v", err)
	require.True(t, cdp.IsNotFound(client.DeletePaymentMethod(ctx, second.ID)))
	requireStatus(false, payments.LinkStatusTerminated)
	_, err = client.CreatePaymentMethod(ctx, uuid.NewString(), fakeInput(testCustomerID, fakeToken))
	requireType(t, err, 422, payments.ErrorTypeProcessorTokenRejected)
	for _, change := range []func(string) bool{fake.Deactivate, fake.Reactivate, fake.Terminate} {
		assert.False(t, change(second.ID))
	}
}

func TestFake_ListPaymentMethodsPagesAndOwnMethod(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	var ids []string
	for n := range 45 {
		token := fmt.Sprintf("processor-sandbox-page-%d", n)
		fake.RegisterProcessorToken(token, paymentstest.ProcessorToken{})
		ids = append(ids, createMethod(t, client, testCustomerID, token).ID)
	}
	createMethod(t, client, otherCustomerID, fakeToken)
	slices.Reverse(ids)

	before := fake.Requests()
	methods, err := client.ListPaymentMethods(ctx, testCustomerID)
	require.NoError(t, err)
	assert.Equal(t, 3, fake.Requests()-before)
	var got []string
	for _, method := range methods {
		got = append(got, method.ID)
	}
	assert.Equal(t, ids, got)

	// Flipcash's own payment method is read by ID, as no customer's.
	own, err := client.GetPaymentMethod(ctx, paymentstest.OwnPaymentMethodID)
	require.NoError(t, err)
	assert.Empty(t, own.CustomerID)
	assert.Equal(t, payments.PaymentRail("fedwire"), own.PaymentRail)
	assert.Nil(t, own.Ach)
	requireType(t, client.DeletePaymentMethod(ctx, own.ID), 400, cdp.ErrorTypeInvalidRequest)

	// It is what a list that names no customer holds, which the client cannot
	// ask for.
	status, body := send(t, fake, http.MethodGet, "/v2/payment-methods", "", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, paymentstest.OwnPaymentMethodID)
	assert.NotContains(t, body, testCustomerID)
}

func TestFake_WithdrawalPaymentMethodMustBeUsable(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	accountID := fake.RegisterAccount(testCustomerID, map[payments.Asset]string{payments.AssetUSD: "100"})
	withdraw := func(paymentMethodID string) (*payments.Transfer, error) {
		return client.CreateWithdrawal(ctx, uuid.NewString(), &payments.WithdrawalInput{
			RequesterIPAddress: testIP,
			SourceAccountID:    accountID, SourceAsset: payments.AssetUSD, PaymentMethodID: paymentMethodID,
			Amount: "10", AmountType: payments.AmountTypeSource,
		})
	}
	makeMethod := func(customerID, token string) string {
		fake.RegisterProcessorToken(token, paymentstest.ProcessorToken{})
		return createMethod(t, client, customerID, token).ID
	}

	inactive := makeMethod(testCustomerID, "inactive")
	require.True(t, fake.Deactivate(inactive))
	deleted := makeMethod(testCustomerID, "deleted")
	require.NoError(t, client.DeletePaymentMethod(ctx, deleted))
	for name, id := range map[string]string{
		"inactive":           inactive,
		"deleted":            deleted,
		"another customer's": makeMethod(otherCustomerID, "other"),
		"Flipcash's own":     paymentstest.OwnPaymentMethodID,
		"unknown":            testPaymentMethodID,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := withdraw(id)
			requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
		})
	}

	// It is checked again when the quote is executed, and the quote stands
	// once the payment method works again.
	require.True(t, fake.Reactivate(inactive))
	quote, err := withdraw(inactive)
	require.NoError(t, err)
	require.True(t, fake.Deactivate(inactive))
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID)
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
	require.True(t, fake.Reactivate(inactive))
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID)
	require.NoError(t, err)
}

func TestFake_AmountsAndFees(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	fake.SetFees(
		payments.Fee{Type: payments.FeeTypeBank, Amount: "0.50", Asset: payments.AssetUSD},
		payments.Fee{Type: payments.FeeTypeConversion, Amount: "0.10", Asset: payments.AssetUSDC},
	)
	accountID := fake.RegisterAccount(testCustomerID, map[payments.Asset]string{payments.AssetUSD: "100", payments.AssetUSDC: "100"})
	method := createMethod(t, client, testCustomerID, fakeToken)

	for _, tc := range []struct {
		name                   string
		asset                  payments.Asset
		amount                 string
		amountType             payments.AmountType
		wantSource, wantTarget string
		wantError              cdp.ErrorType
	}{
		{"fees out of what arrives", payments.AssetUSD, "20", payments.AmountTypeSource, "20", "19.4", ""},
		{"fees on top", payments.AssetUSD, "20", payments.AmountTypeTarget, "20.6", "20", ""},
		{"fees on top, converted", payments.AssetUSDC, "20.25", payments.AmountTypeTarget, "20.85", "20.25", ""},
		{"the whole balance", payments.AssetUSDC, "100", payments.AmountTypeSource, "100", "99.4", ""},
		{"cut to cents", payments.AssetUSDC, "1.234567", payments.AmountTypeSource, "1.234567", "0.63", ""},
		{"more than the balance", payments.AssetUSD, "100.01", payments.AmountTypeSource, "", "", payments.ErrorTypeInsufficientBalance},
		{"no room for the fees", payments.AssetUSD, "100", payments.AmountTypeTarget, "", "", payments.ErrorTypeInsufficientBalance},
		{"below the minimum", payments.AssetUSD, "0.99", payments.AmountTypeSource, "", "", payments.ErrorTypeTransferAmountInvalid},
		{"too precise for usd", payments.AssetUSD, "20.001", payments.AmountTypeSource, "", "", payments.ErrorTypeTransferAmountInvalid},
		{"too precise for usd, from usdc", payments.AssetUSDC, "20.001", payments.AmountTypeTarget, "", "", payments.ErrorTypeTransferAmountInvalid},
		{"too precise for usdc", payments.AssetUSDC, "20.0000001", payments.AmountTypeSource, "", "", payments.ErrorTypeTransferAmountInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), &payments.WithdrawalInput{
				RequesterIPAddress: testIP,
				SourceAccountID:    accountID, SourceAsset: tc.asset, PaymentMethodID: method.ID, Amount: tc.amount, AmountType: tc.amountType,
			})
			if tc.wantError != "" {
				requireType(t, err, 400, tc.wantError)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantSource, transfer.SourceAmount)
			assert.Equal(t, tc.wantTarget, transfer.TargetAmount)
			assert.Len(t, transfer.Fees, 2)
			assert.Equal(t, tc.asset == payments.AssetUSDC, transfer.ExchangeRate != nil)
		})
	}

	// No fees is an empty list, not an absent one.
	fake.SetFees()
	transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), &payments.WithdrawalInput{
		RequesterIPAddress: testIP,
		SourceAccountID:    accountID, SourceAsset: payments.AssetUSD, PaymentMethodID: method.ID, Amount: "20", AmountType: payments.AmountTypeSource,
	})
	require.NoError(t, err)
	assert.Equal(t, []payments.Fee{}, transfer.Fees)
}

func TestFake_EstimatedQuote(t *testing.T) {
	fake, client, clock := newFake(t)
	ctx := context.Background()
	fees := []payments.Fee{{Type: payments.FeeTypeBank, Amount: "0.5", Asset: payments.AssetUSD}}
	fake.SetFees(fees...)
	fake.SetEstimateQuotes(true)
	accountID := fake.RegisterAccount(testCustomerID, map[payments.Asset]string{payments.AssetUSDC: "100"})
	method := createMethod(t, client, testCustomerID, fakeToken)
	rate := &payments.ExchangeRate{SourceAsset: payments.AssetUSDC, TargetAsset: payments.AssetUSD, Rate: "1"}
	estimate := &payments.Estimate{TargetAmount: "19.5", TargetAsset: payments.AssetUSD, ExchangeRate: rate, Fees: fees, EstimatedAt: clock.now}

	transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), &payments.WithdrawalInput{
		RequesterIPAddress: testIP,
		SourceAccountID:    accountID, SourceAsset: payments.AssetUSDC, PaymentMethodID: method.ID, Amount: "20", AmountType: payments.AmountTypeSource,
	})
	require.NoError(t, err)
	assert.Nil(t, transfer.Fees)
	assert.Nil(t, transfer.ExchangeRate)
	assert.Empty(t, transfer.TargetAmount)
	assert.Equal(t, estimate, transfer.Estimate)

	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), transfer.ID)
	require.NoError(t, err)
	require.True(t, fake.CompleteTransfer(transfer.ID))
	transfer, err = client.GetTransfer(ctx, transfer.ID)
	require.NoError(t, err)
	assert.Equal(t, fees, transfer.Fees)
	assert.Equal(t, rate, transfer.ExchangeRate)
	assert.Equal(t, "19.5", transfer.TargetAmount)
	assert.Equal(t, estimate, transfer.Estimate, "the estimate stays as it was")
}

func TestFake_FailedTransfers(t *testing.T) {
	fake, client, clock := newFake(t)
	ctx := context.Background()
	accountID := fake.RegisterAccount(testCustomerID, map[payments.Asset]string{payments.AssetUSD: "100"})
	method := createMethod(t, client, testCustomerID, fakeToken)
	withdraw := func(execute bool) *payments.Transfer {
		t.Helper()
		transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), &payments.WithdrawalInput{
			RequesterIPAddress: testIP,
			SourceAccountID:    accountID, SourceAsset: payments.AssetUSD, PaymentMethodID: method.ID,
			Amount: "40", AmountType: payments.AmountTypeSource, Execute: execute,
		})
		require.NoError(t, err)
		return transfer
	}
	requireFailed := func(id string, code payments.FailureCode) {
		t.Helper()
		transfer, err := client.GetTransfer(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, payments.TransferStatusFailed, transfer.Status)
		require.NotNil(t, transfer.FailureDetails)
		assert.Equal(t, code, transfer.FailureDetails.Code)
		assert.Nil(t, transfer.ExpiresAt)
		assert.False(t, fake.CompleteTransfer(id), "a failed transfer is final")
	}

	// While it ran: the money goes back.
	running := withdraw(true)
	assert.Equal(t, "60", fake.Balance(accountID, payments.AssetUSD))
	require.True(t, fake.FailTransfer(running.ID, payments.FailureCodeRiskReviewRejected))
	requireFailed(running.ID, payments.FailureCodeRiskReviewRejected)
	assert.Equal(t, "100", fake.Balance(accountID, payments.AssetUSD))
	_, err := client.ExecuteTransfer(ctx, uuid.NewString(), running.ID)
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)

	// A quote whose time runs out.
	quote := withdraw(false)
	assert.False(t, fake.FailTransfer(quote.ID, payments.FailureCodeTimeout), "a quote is not running")
	clock.now = quote.ExpiresAt.Add(-time.Second)
	got, err := client.GetTransfer(ctx, quote.ID)
	require.NoError(t, err)
	assert.Equal(t, payments.TransferStatusQuoted, got.Status)
	clock.now = *quote.ExpiresAt
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID)
	requireType(t, err, 400, payments.ErrorTypeTransferQuoteExpired)
	requireFailed(quote.ID, payments.FailureCodeGenericFailure)

	// One the test expires.
	quote = withdraw(false)
	require.True(t, fake.ExpireQuote(quote.ID))
	assert.False(t, fake.ExpireQuote(quote.ID))
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID)
	requireType(t, err, 400, payments.ErrorTypeTransferQuoteExpired)

	// The balance goes between the quote and its execution.
	quote = withdraw(false)
	fake.SetBalance(accountID, payments.AssetUSD, "39.99")
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID)
	requireType(t, err, 400, payments.ErrorTypeInsufficientBalance)

	_, err = client.GetTransfer(ctx, testTransferID)
	require.True(t, cdp.IsNotFound(err), "%v", err)
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), testTransferID)
	require.True(t, cdp.IsNotFound(err), "%v", err)
}

func TestFake_ListTransfers(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	accountID := fake.RegisterAccount(testCustomerID, map[payments.Asset]string{payments.AssetUSD: "100"})
	otherAccountID := fake.RegisterAccount(testCustomerID, map[payments.Asset]string{payments.AssetUSD: "100"})
	method := createMethod(t, client, testCustomerID, fakeToken)
	withdraw := func(from string, execute bool) string {
		t.Helper()
		transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), &payments.WithdrawalInput{
			RequesterIPAddress: testIP,
			SourceAccountID:    from, SourceAsset: payments.AssetUSD, PaymentMethodID: method.ID,
			Amount: "2", AmountType: payments.AmountTypeSource, Execute: execute,
		})
		require.NoError(t, err)
		return transfer.ID
	}
	quoted := withdraw(accountID, false)
	processing := withdraw(accountID, true)
	withdraw(otherAccountID, true)
	completed := withdraw(accountID, true)
	require.True(t, fake.CompleteTransfer(completed))

	list := func(filter payments.TransferFilter) (ids []string, next string) {
		t.Helper()
		filter.SourceAccountID = accountID
		page, err := client.ListTransfers(ctx, filter)
		require.NoError(t, err)
		for _, transfer := range page.Transfers {
			ids = append(ids, transfer.ID)
		}
		return ids, page.NextPageToken
	}

	ids, next := list(payments.TransferFilter{})
	assert.Equal(t, []string{completed, processing, quoted}, ids)
	assert.Empty(t, next)
	ids, _ = list(payments.TransferFilter{Status: payments.TransferStatusProcessing})
	assert.Equal(t, []string{processing}, ids)

	ids, next = list(payments.TransferFilter{PageSize: 2})
	assert.Equal(t, []string{completed, processing}, ids)
	require.NotEmpty(t, next)
	ids, next = list(payments.TransferFilter{PageSize: 2, PageToken: next})
	assert.Equal(t, []string{quoted}, ids)
	assert.Empty(t, next)

	_, err := client.ListTransfers(ctx, payments.TransferFilter{SourceAccountID: accountID, Status: "lost"})
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
	_, err = client.ListTransfers(ctx, payments.TransferFilter{SourceAccountID: accountID, PageToken: "?"})
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
}

// send makes a request the client would not, signed as the client signs.
func send(t *testing.T, fake *paymentstest.Server, method, path, query, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, fake.BaseURL()+path+query, bytes.NewBufferString(body))
	require.NoError(t, err)
	token, err := cdp.NewJWT(method, req.URL.Host, req.URL.Path, paymentstest.KeyID, fake.PrivateKey())
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := fake.HTTPClient().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(data)
}

// The fake refuses what the client must never send, so a mistake in the
// client fails against it.
func TestFake_RefusesMistakes(t *testing.T) {
	fake, client, _ := newFake(t)
	accountID := fake.RegisterAccount(testCustomerID, map[payments.Asset]string{payments.AssetUSDC: "100"})
	method := createMethod(t, client, testCustomerID, fakeToken)
	transfer := func(sourceAsset, targetAsset, asset, amountType, extra string) string {
		return `{"source":{"accountId":"` + accountID + `","asset":"` + sourceAsset + `"},"target":{"paymentMethodId":"` + method.ID + `","asset":"` + targetAsset + `"},` +
			`"amount":"10","asset":"` + asset + `","amountType":"` + amountType + `","execute":false,"compliance":{"requesterIpAddress":"203.0.113.42"}` + extra + `}`
	}
	status, _ := send(t, fake, http.MethodPost, "/v2/transfers", "", transfer("usdc", "usd", "usd", "target", ""))
	require.Equal(t, http.StatusOK, status, "the request the others are mistakes in")

	for _, tc := range []struct {
		name, method, path, query, body string
		wantStatus                      int
		wantType                        string
	}{
		{"asset of the wrong end, target", "POST", "/v2/transfers", "", transfer("usdc", "usd", "usdc", "target", ""), 400, "asset_mismatch"},
		{"asset of the wrong end, source", "POST", "/v2/transfers", "", transfer("usdc", "usd", "usd", "source", ""), 400, "asset_mismatch"},
		{"a bank paid in usdc", "POST", "/v2/transfers", "", transfer("usdc", "usdc", "usdc", "target", ""), 400, "target_asset_not_supported"},
		{"an unknown source asset", "POST", "/v2/transfers", "", transfer("eurc", "usd", "eurc", "source", ""), 400, "source_asset_not_supported"},
		{"an unknown amount type", "POST", "/v2/transfers", "", transfer("usdc", "usd", "usd", "both", ""), 400, "invalid_request"},
		{"an unknown field", "POST", "/v2/transfers", "", transfer("usdc", "usd", "usd", "target", `,"memo":"x"`), 400, "invalid_request"},
		{"no execute", "POST", "/v2/transfers", "", `{"source":{"accountId":"` + accountID + `","asset":"usdc"},"target":{"paymentMethodId":"` + method.ID + `","asset":"usd"},"amount":"10","asset":"usdc","compliance":{"requesterIpAddress":"203.0.113.42"}}`, 400, "invalid_request"},
		{"no requester ip", "POST", "/v2/transfers", "", `{"source":{"accountId":"` + accountID + `","asset":"usdc"},"target":{"paymentMethodId":"` + method.ID + `","asset":"usd"},"amount":"10","asset":"usdc","execute":false}`, 400, "requesterIpAddress is required"},
		{"an execute with a body", "POST", "/v2/transfers/" + testTransferID + "/execute", "", `{"execute":true}`, 400, "invalid_request"},
		{"a payment method of another rail", "POST", "/v2/payment-methods", "", `{"customerId":"` + testCustomerID + `","paymentRail":"fedwire","linkProvider":"plaid","plaid":{"type":"processor_token","processorToken":"x"},"achAuthorization":{"agreementVersionId":"1","acceptedAt":"2026-12-11T18:00:00Z","ipAddress":"203.0.113.42","userAgent":"x"}}`, 400, "invalid_request"},
		{"a payment method with no authorization", "POST", "/v2/payment-methods", "", `{"customerId":"` + testCustomerID + `","paymentRail":"ach","linkProvider":"plaid","plaid":{"type":"processor_token","processorToken":"x"}}`, 400, "invalid_request"},
		{"an unknown query parameter", "GET", "/v2/payment-methods", "?customer=" + testCustomerID, "", 400, "invalid_request"},
		{"a query on a read by id", "GET", "/v2/payment-methods/" + method.ID, "?x=1", "", 400, "invalid_request"},
		{"a page size of nothing", "GET", "/v2/transfers", "?pageSize=0", "", 400, "invalid_request"},
		{"an id of another shape", "GET", "/v2/transfers/1", "", "", 400, "invalid_request"},
		{"a method not served", "PUT", "/v2/transfers", "", "", 405, "invalid_request"},
		{"a path not served", "GET", "/v2/accounts", "", "", 404, "404 page not found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body := send(t, fake, tc.method, tc.path, tc.query, tc.body)
			assert.Equal(t, tc.wantStatus, status)
			assert.Contains(t, body, tc.wantType)
		})
	}

	other, err := payments.NewClient(fake.HTTPClient(), fake.BaseURL(), paymentstest.KeyID, testPrivateKey())
	require.NoError(t, err)
	_, err = other.GetPaymentMethod(context.Background(), method.ID)
	requireType(t, err, 401, cdp.ErrorTypeUnauthorized)
}
