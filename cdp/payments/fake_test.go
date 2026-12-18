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
	fakeToken         = "processor-sandbox-fake-1"
	otherCustomerID   = "customer_11111111-1111-4111-8111-111111111111"
	unknownCustomerID = "customer_22222222-2222-4222-8222-222222222222"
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

// newAccount opens an account through the API and sets what it holds.
func newAccount(t *testing.T, fake *paymentstest.Server, client *payments.Client, customerID string, balances map[payments.Asset]string) string {
	t.Helper()
	account, err := client.CreateAccount(context.Background(), uuid.NewString(), &payments.AccountInput{
		CustomerID: customerID, Name: uuid.NewString(), RequesterIPAddress: testIP,
	})
	require.NoError(t, err)
	for asset, balance := range balances {
		fake.SetBalance(account.ID, asset, balance)
	}
	return account.ID
}

// withdrawal is a quote of an amount out of an account to a bank.
func withdrawal(accountID string, asset payments.Asset, paymentMethodID, amount string) *payments.WithdrawalInput {
	return &payments.WithdrawalInput{
		SourceAccountID: accountID, SourceAsset: asset, PaymentMethodID: paymentMethodID,
		Amount: amount, AmountType: payments.AmountTypeSource, RequesterIPAddress: testIP,
	}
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

// The whole of a cash out, and of one the bank sends back: an account is opened
// and paid into, a withdrawal to a bank quoted, agreed to, executed and
// completed, its return found, and the money sent to a wallet instead.
func TestFake_CashOutReturnedAndSentToAWallet(t *testing.T) {
	fake, client, clock := newFake(t)
	ctx := context.Background()
	start := clock.now
	requireBalances := func(accountID, usd, usdc string) {
		t.Helper()
		balances, err := client.GetBalances(ctx, accountID)
		require.NoError(t, err)
		assert.ElementsMatch(t, []payments.Balance{
			{Asset: payments.AssetUSD, Available: usd, Total: usd}, {Asset: payments.AssetUSDC, Available: usdc, Total: usdc},
		}, balances)
	}

	account, err := client.CreateAccount(ctx, uuid.NewString(), accountInput())
	require.NoError(t, err)
	assert.Equal(t, &payments.Account{
		ID: "account_00000000-0000-4000-8000-000000000001", CustomerID: testCustomerID, Name: testAccountName, CreatedAt: start, UpdatedAt: start,
	}, account)
	balances, err := client.GetBalances(ctx, account.ID)
	require.NoError(t, err)
	assert.Empty(t, balances, "a new account lists nothing")

	address, err := client.CreateDepositAddress(ctx, uuid.NewString(), &payments.DepositAddressInput{AccountID: account.ID, RequesterIPAddress: testIP})
	require.NoError(t, err)
	depositID, ok := fake.Deposit(address.Address, "100.00")
	require.True(t, ok)
	deposit, err := client.GetTransfer(ctx, depositID)
	require.NoError(t, err)
	assert.Equal(t, payments.TransferStatusCompleted, deposit.Status)
	assert.Equal(t, payments.TransferParty{AccountID: account.ID, Asset: payments.AssetUSDC}, deposit.Target)
	require.Len(t, deposit.Details.OnchainTransactions, 1)
	assert.Equal(t, "solana", deposit.Details.OnchainTransactions[0].Network)
	requireBalances(account.ID, "0", "100")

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

	quote, err := client.CreateWithdrawal(ctx, uuid.NewString(), withdrawal(account.ID, payments.AssetUSDC, method.ID, "60.00"))
	require.NoError(t, err)
	want := payments.Transfer{
		ID: "transfer_00000000-0000-4000-8000-000000000002", Status: payments.TransferStatusQuoted,
		Source:       payments.TransferParty{AccountID: account.ID, Asset: payments.AssetUSDC},
		Target:       payments.TransferParty{PaymentMethodID: method.ID, Asset: payments.AssetUSD},
		SourceAmount: "60", SourceAsset: payments.AssetUSDC,
		ExchangeRate: &payments.ExchangeRate{SourceAsset: payments.AssetUSDC, TargetAsset: payments.AssetUSD, Rate: "1"},
		Estimate:     &payments.Estimate{TargetAmount: "60", TargetAsset: payments.AssetUSD, EstimatedAt: start},
		ExpiresAt:    ptr(start.Add(24 * time.Hour)), CreatedAt: start, UpdatedAt: start,
	}
	assert.Equal(t, &want, quote)
	requireBalances(account.ID, "0", "100") // a quote reserves nothing

	clock.now = start.Add(time.Minute)
	executed, err := client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID, testIP)
	require.NoError(t, err)
	want.Status, want.ExpiresAt, want.ExecutedAt, want.UpdatedAt = payments.TransferStatusProcessing, nil, ptr(clock.now), clock.now
	assert.Equal(t, &want, executed)
	requireBalances(account.ID, "0", "40")
	_, ok = fake.ReturnWithdrawal(quote.ID, "R23", "Credit Entry Refused by Receiver")
	assert.False(t, ok, "only a completed withdrawal is returned")

	clock.now = start.Add(time.Hour)
	require.True(t, fake.CompleteTransfer(quote.ID))
	completed, err := client.GetTransfer(ctx, quote.ID)
	require.NoError(t, err)
	want.Status, want.CompletedAt, want.UpdatedAt = payments.TransferStatusCompleted, ptr(clock.now), clock.now
	want.TargetAmount, want.TargetAsset = "60", payments.AssetUSD
	assert.Equal(t, &want, completed)
	assert.False(t, fake.FailTransfer(quote.ID, payments.FailureCodeReversed), "a completed transfer is final")

	// The bank sends it back. The withdrawal says nothing of it, and the money
	// is US dollars now.
	clock.now = start.Add(48 * time.Hour)
	returnID, ok := fake.ReturnWithdrawal(quote.ID, "R23", "Credit Entry Refused by Receiver")
	require.True(t, ok)
	_, ok = fake.ReturnWithdrawal(quote.ID, "R23", "Credit Entry Refused by Receiver")
	assert.False(t, ok, "it comes back once")
	after, err := client.GetTransfer(ctx, quote.ID)
	require.NoError(t, err)
	assert.Equal(t, &want, after)
	requireBalances(account.ID, "60", "40")

	page, err := client.ListTransfers(ctx, payments.TransferFilter{AccountID: account.ID})
	require.NoError(t, err)
	require.Len(t, page.Transfers, 3)
	returned := page.Transfers[0]
	assert.Equal(t, returnID, returned.ID)
	assert.Equal(t, &payments.AchReturn{TransferID: quote.ID, Code: "R23", Reason: "Credit Entry Refused by Receiver"}, returned.Details.AchReturn)
	assert.Equal(t, payments.TransferParty{PaymentMethodID: method.ID, Asset: payments.AssetUSD}, returned.Source)
	assert.Equal(t, payments.TransferParty{AccountID: account.ID, Asset: payments.AssetUSD}, returned.Target)
	assert.Equal(t, "60", returned.TargetAmount)
	for _, other := range page.Transfers[1:] {
		assert.Nil(t, other.Details.AchReturn)
	}

	// The dollars go to the user's wallet as USDC.
	sent, err := client.CreateWalletTransfer(ctx, uuid.NewString(), &payments.WalletTransferInput{
		SourceAccountID: account.ID, SourceAsset: payments.AssetUSD, WalletAddress: testWallet,
		Amount: returned.TargetAmount, AmountType: payments.AmountTypeSource, Execute: true, RequesterIPAddress: testIP,
	})
	require.NoError(t, err)
	assert.Empty(t, sent.Details.OnchainTransactions, "not sent yet")
	require.True(t, fake.CompleteTransfer(sent.ID))
	sent, err = client.GetTransfer(ctx, sent.ID)
	require.NoError(t, err)
	assert.Equal(t, payments.TransferStatusCompleted, sent.Status)
	assert.Equal(t, payments.TransferParty{Asset: payments.AssetUSDC}, sent.Target)
	assert.Equal(t, "60", sent.TargetAmount)
	assert.Len(t, sent.Details.OnchainTransactions, 1)
	requireBalances(account.ID, "0", "40")
	_, ok = fake.ReturnWithdrawal(sent.ID, "R23", "")
	assert.False(t, ok, "only a bank returns")
}

func TestFake_Accounts(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	create := func(key, customerID, name string) (*payments.Account, error) {
		return client.CreateAccount(ctx, key, &payments.AccountInput{CustomerID: customerID, Name: name, RequesterIPAddress: testIP})
	}

	key := uuid.NewString()
	first, err := create(key, testCustomerID, "one")
	require.NoError(t, err)
	again, err := create(key, testCustomerID, "one")
	require.NoError(t, err)
	assert.Equal(t, first, again)

	// The name keeps a second account from being made, whoever asks.
	for _, customerID := range []string{testCustomerID, otherCustomerID} {
		_, err = create(uuid.NewString(), customerID, "one")
		requireType(t, err, 409, cdp.ErrorTypeAlreadyExists)
	}

	fake.SetCustodyCapabilities(otherCustomerID, false)
	_, err = create(uuid.NewString(), otherCustomerID, "two")
	requireType(t, err, 403, payments.ErrorTypeCustomerNotAuthorized)
	fake.SetCustodyCapabilities(otherCustomerID, true)
	others, err := create(uuid.NewString(), otherCustomerID, "two")
	require.NoError(t, err)
	_, err = create(uuid.NewString(), unknownCustomerID, "three")
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)

	second, err := create(uuid.NewString(), testCustomerID, "four")
	require.NoError(t, err)
	accounts, err := client.ListAccounts(ctx, testCustomerID)
	require.NoError(t, err)
	assert.Equal(t, []payments.Account{*second, *first}, accounts)
	got, err := client.GetAccount(ctx, others.ID)
	require.NoError(t, err)
	assert.Equal(t, others, got)

	_, err = client.GetAccount(ctx, testAccountID)
	assert.True(t, cdp.IsNotFound(err), "%v", err)
	_, err = client.GetBalances(ctx, testAccountID)
	assert.True(t, cdp.IsNotFound(err), "%v", err)

	// With its customer gone, an account is read and nothing leaves it.
	fake.SetBalance(first.ID, payments.AssetUSD, "10")
	fake.DeleteCustomer(testCustomerID)
	_, err = client.GetAccount(ctx, first.ID)
	require.NoError(t, err)
	input := walletTransferInput()
	input.SourceAccountID, input.Amount = first.ID, "10"
	_, err = client.CreateWalletTransfer(ctx, uuid.NewString(), input)
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
	assert.Equal(t, "10", fake.Balance(first.ID, payments.AssetUSD))
}

func TestFake_DepositAddresses(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	accountID := newAccount(t, fake, client, testCustomerID, nil)
	otherAccountID := newAccount(t, fake, client, otherCustomerID, nil)
	create := func(key, accountID string) *payments.DepositAddress {
		t.Helper()
		address, err := client.CreateDepositAddress(ctx, key, &payments.DepositAddressInput{AccountID: accountID, RequesterIPAddress: testIP})
		require.NoError(t, err)
		return address
	}

	key := uuid.NewString()
	first := create(key, accountID)
	assert.Equal(t, first, create(key, accountID))
	second := create(uuid.NewString(), accountID)
	assert.NotEqual(t, first.Address, second.Address, "another key makes another address")
	others := create(uuid.NewString(), otherAccountID)

	addresses, err := client.ListDepositAddresses(ctx, accountID)
	require.NoError(t, err)
	assert.Equal(t, []payments.DepositAddress{*second, *first}, addresses)
	got, err := client.GetDepositAddress(ctx, accountID, first.ID)
	require.NoError(t, err)
	assert.Equal(t, first, got)
	_, err = client.GetDepositAddress(ctx, accountID, others.ID)
	assert.ErrorIs(t, err, cdp.ErrMalformedResponse, "another account's")
	_, err = client.GetDepositAddress(ctx, accountID, testDepositAddressID)
	assert.True(t, cdp.IsNotFound(err), "%v", err)
	_, err = client.CreateDepositAddress(ctx, uuid.NewString(), depositAddressInput())
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)

	for _, address := range addresses {
		_, ok := fake.Deposit(address.Address, "1.5")
		require.True(t, ok)
	}
	assert.Equal(t, "3", fake.Balance(accountID, payments.AssetUSDC), "both work")
	_, ok := fake.Deposit(testWallet, "1")
	assert.False(t, ok)
}

// TestFake_DepositAddressReadiness checks an account not ready for deposit
// addresses, whose refusal is remembered under its key, and addresses that
// start, and are moved, in a status other than active.
func TestFake_DepositAddressReadiness(t *testing.T) {
	fake, client, clock := newFake(t)
	ctx := context.Background()
	create := func(key, accountID string) (*payments.DepositAddress, error) {
		return client.CreateDepositAddress(ctx, key, &payments.DepositAddressInput{AccountID: accountID, RequesterIPAddress: testIP})
	}

	fake.SetNewAccountsReady(false)
	accountID := newAccount(t, fake, client, testCustomerID, nil)
	fake.SetNewAccountsReady(true)
	readyID := newAccount(t, fake, client, testCustomerID, nil)
	key := uuid.NewString()
	_, err := create(key, accountID)
	requireType(t, err, http.StatusConflict, payments.ErrorTypeAccountNotReady)
	ready, err := create(uuid.NewString(), readyID)
	require.NoError(t, err)
	assert.Equal(t, payments.DepositAddressStatusActive, ready.Status)

	require.True(t, fake.SetAccountReady(accountID, true))
	assert.False(t, fake.SetAccountReady(testAccountID, true))
	_, err = create(key, accountID)
	requireType(t, err, http.StatusConflict, payments.ErrorTypeAccountNotReady)
	first, err := create(uuid.NewString(), accountID)
	require.NoError(t, err, "a new key is judged afresh")
	assert.Equal(t, payments.DepositAddressStatusActive, first.Status)

	fake.SetNewDepositAddressStatus(payments.DepositAddressStatusPending)
	pending, err := create(uuid.NewString(), accountID)
	require.NoError(t, err)
	assert.Equal(t, payments.DepositAddressStatusPending, pending.Status)
	fake.SetNewDepositAddressStatus(payments.DepositAddressStatusActive)
	got, err := client.GetDepositAddress(ctx, accountID, pending.ID)
	require.NoError(t, err)
	assert.Equal(t, pending, got)

	clock.now = clock.now.Add(time.Minute)
	require.True(t, fake.SetDepositAddressStatus(pending.ID, payments.DepositAddressStatusActive))
	require.True(t, fake.SetDepositAddressStatus(first.ID, payments.DepositAddressStatusInactive))
	assert.False(t, fake.SetDepositAddressStatus(testDepositAddressID, payments.DepositAddressStatusActive))
	got, err = client.GetDepositAddress(ctx, accountID, pending.ID)
	require.NoError(t, err)
	assert.Equal(t, payments.DepositAddressStatusActive, got.Status)
	assert.True(t, clock.now.Equal(got.UpdatedAt), "updated at %v", got.UpdatedAt)
	assert.True(t, pending.CreatedAt.Equal(got.CreatedAt))
	addresses, err := client.ListDepositAddresses(ctx, accountID)
	require.NoError(t, err)
	require.Len(t, addresses, 2)
	assert.Equal(t, []payments.DepositAddressStatus{payments.DepositAddressStatusActive, payments.DepositAddressStatusInactive},
		[]payments.DepositAddressStatus{addresses[0].Status, addresses[1].Status})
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
		{"unknown customer", unknownCustomerID, fakeToken, 404, cdp.ErrorTypeNotFound},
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
	_, err = client.ListPaymentMethods(ctx, unknownCustomerID)
	assert.True(t, cdp.IsNotFound(err), "%v", err)

	// A refusal is not remembered under its key.
	key := uuid.NewString()
	_, err = client.CreatePaymentMethod(ctx, key, fakeInput(testCustomerID, "token-3"))
	requireType(t, err, 422, payments.ErrorTypeAccountVerificationFailed)
	fake.RegisterProcessorToken("token-3", paymentstest.ProcessorToken{})
	_, err = client.CreatePaymentMethod(ctx, key, fakeInput(testCustomerID, "token-3"))
	require.NoError(t, err)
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

	// Under another key the token makes no second for this customer, and one of
	// their own for another.
	_, err = client.CreatePaymentMethod(ctx, uuid.NewString(), fakeInput(testCustomerID, fakeToken))
	requireType(t, err, 409, cdp.ErrorTypeAlreadyExists)
	require.True(t, payments.MayHaveCreatedPaymentMethod(err))

	// Before it is applied, a failure leaves nothing.
	fake.FailNext(1, http.StatusServiceUnavailable)
	_, err = client.CreatePaymentMethod(ctx, uuid.NewString(), fakeInput(otherCustomerID, fakeToken))
	require.True(t, payments.MayHaveCreatedPaymentMethod(err), "the caller cannot tell the two apart")
	methods, err = client.ListPaymentMethods(ctx, otherCustomerID)
	require.NoError(t, err)
	assert.Empty(t, methods)
	assert.Equal(t, 6, fake.Requests())
	assert.NotEqual(t, again.ID, createMethod(t, client, otherCustomerID, fakeToken).ID)
}

func TestFake_TransferIdempotency(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	accountID := newAccount(t, fake, client, testCustomerID, map[payments.Asset]string{payments.AssetUSD: "30"})
	method := createMethod(t, client, testCustomerID, fakeToken)

	// A withdrawal whose response is lost, retried under its key, is the one
	// withdrawal.
	input := withdrawal(accountID, payments.AssetUSD, method.ID, "20")
	input.Execute = true
	key := uuid.NewString()
	fake.FailNextAfterApply(1, http.StatusBadGateway)
	_, err := client.CreateWithdrawal(ctx, key, input)
	require.True(t, cdp.IsRetryable(err), "%v", err)
	first, err := client.CreateWithdrawal(ctx, key, input)
	require.NoError(t, err)
	assert.Equal(t, payments.TransferStatusProcessing, first.Status)
	assert.Equal(t, "10", fake.Balance(accountID, payments.AssetUSD))
	page, err := client.ListTransfers(ctx, payments.TransferFilter{AccountID: accountID})
	require.NoError(t, err)
	assert.Len(t, page.Transfers, 1)

	// The key with another request is refused.
	input.Amount = "5"
	_, err = client.CreateWithdrawal(ctx, key, input)
	requireType(t, err, 422, cdp.ErrorTypeIdempotency)

	// A refused execute is remembered under its key, and another key goes on.
	input.Execute = false
	quote, err := client.CreateWithdrawal(ctx, uuid.NewString(), input)
	require.NoError(t, err)
	refusedKey, executeKey := uuid.NewString(), uuid.NewString()
	fake.SetBalance(accountID, payments.AssetUSD, "4.99")
	_, err = client.ExecuteTransfer(ctx, refusedKey, quote.ID, testIP)
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
	fake.SetBalance(accountID, payments.AssetUSD, "10")
	_, again := client.ExecuteTransfer(ctx, refusedKey, quote.ID, testIP)
	assert.Equal(t, err, again)

	// It runs once, however often it is executed, and answers as it stands.
	for _, key := range []string{executeKey, executeKey, uuid.NewString()} {
		executed, err := client.ExecuteTransfer(ctx, key, quote.ID, testIP)
		require.NoError(t, err)
		assert.Equal(t, payments.TransferStatusProcessing, executed.Status)
	}
	require.True(t, fake.CompleteTransfer(quote.ID))
	executed, err := client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID, testIP)
	require.NoError(t, err)
	assert.Equal(t, payments.TransferStatusCompleted, executed.Status)
	assert.Equal(t, "5", fake.Balance(accountID, payments.AssetUSD))
}

func TestFake_PaymentMethodLifecycle(t *testing.T) {
	fake, client, clock := newFake(t)
	ctx := context.Background()
	method := createMethod(t, client, testCustomerID, fakeToken)
	requireStatus := func(active bool, status payments.LinkStatus) {
		t.Helper()
		got, err := client.GetPaymentMethod(ctx, testCustomerID, method.ID)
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

	// Deleted, one is in no list, and is read by its ID alone, inactive. Its
	// token makes no other, though it gets the 503 of a failure that passes.
	fake.RegisterProcessorToken("second", paymentstest.ProcessorToken{})
	second := createMethod(t, client, testCustomerID, "second")
	for range 2 {
		require.NoError(t, client.DeletePaymentMethod(ctx, second.ID))
	}
	got, err := client.GetPaymentMethod(ctx, testCustomerID, second.ID)
	require.NoError(t, err)
	second.Active, second.UpdatedAt = false, clock.now
	assert.Equal(t, second, got)
	assert.Equal(t, payments.LinkStatusLinked, got.Ach.LinkStatus)
	requireStatus(false, payments.LinkStatusTerminated)
	for range 2 {
		_, err = client.CreatePaymentMethod(ctx, uuid.NewString(), fakeInput(testCustomerID, "second"))
		requireType(t, err, 503, cdp.ErrorTypeServiceUnavailable)
	}
	for _, change := range []func(string) bool{fake.Deactivate, fake.Reactivate, fake.Terminate} {
		assert.False(t, change(second.ID))
	}

	assert.True(t, cdp.IsNotFound(client.DeletePaymentMethod(ctx, testPaymentMethodID)))
	for _, read := range [][2]string{{otherCustomerID, method.ID}, {testCustomerID, testPaymentMethodID}, {testCustomerID, paymentstest.OwnPaymentMethodID}} {
		_, err := client.GetPaymentMethod(ctx, read[0], read[1])
		assert.True(t, cdp.IsNotFound(err), "%v", err)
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

	// Without a customer, which the client cannot leave out, Coinbase answers
	// with Flipcash's own payment method, and for any customer's by its ID. The
	// client can do nothing to its own.
	status, body := send(t, fake, http.MethodGet, "/v2/payment-methods", "", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, paymentstest.OwnPaymentMethodID)
	assert.NotContains(t, body, testCustomerID)
	status, body = send(t, fake, http.MethodGet, "/v2/payment-methods/"+ids[0], "", "")
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, testCustomerID)
	assert.True(t, cdp.IsNotFound(client.DeletePaymentMethod(ctx, paymentstest.OwnPaymentMethodID)))
}

func TestFake_WithdrawalPaymentMethodMustBeUsable(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	accountID := newAccount(t, fake, client, testCustomerID, map[payments.Asset]string{payments.AssetUSD: "100"})
	withdraw := func(paymentMethodID string) (*payments.Transfer, error) {
		return client.CreateWithdrawal(ctx, uuid.NewString(), withdrawal(accountID, payments.AssetUSD, paymentMethodID, "10"))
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

	// It is not checked again when the quote is executed: the bank is paid.
	require.True(t, fake.Reactivate(inactive))
	quote, err := withdraw(inactive)
	require.NoError(t, err)
	require.NoError(t, client.DeletePaymentMethod(ctx, inactive))
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID, testIP)
	require.NoError(t, err)
	assert.Equal(t, "90", fake.Balance(accountID, payments.AssetUSD))
}

func TestFake_AmountsAndFees(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	fake.SetFees(
		payments.Fee{Type: payments.FeeTypeBank, Amount: "0.50", Asset: payments.AssetUSD},
		payments.Fee{Type: payments.FeeTypeConversion, Amount: "0.10", Asset: payments.AssetUSDC},
	)
	accountID := newAccount(t, fake, client, testCustomerID, map[payments.Asset]string{payments.AssetUSD: "100", payments.AssetUSDC: "100"})
	method := createMethod(t, client, testCustomerID, fakeToken)

	for _, tc := range []struct {
		name                   string
		asset                  payments.Asset
		amount                 string
		amountType             payments.AmountType
		wantSource, wantTarget string
		refused                bool
	}{
		{"fees out of what arrives", payments.AssetUSD, "20", payments.AmountTypeSource, "20", "19.4", false},
		{"fees on top", payments.AssetUSD, "20", payments.AmountTypeTarget, "20.6", "20", false},
		{"fees on top, converted", payments.AssetUSDC, "20.25", payments.AmountTypeTarget, "20.85", "20.25", false},
		{"the whole balance", payments.AssetUSDC, "100", payments.AmountTypeSource, "100", "99.4", false},
		{"cut to cents", payments.AssetUSDC, "1.234567", payments.AmountTypeSource, "1.234567", "0.63", false},
		{"more than the balance", payments.AssetUSD, "100.01", payments.AmountTypeSource, "", "", true},
		{"no room for the fees", payments.AssetUSD, "100", payments.AmountTypeTarget, "", "", true},
		{"less than the fees", payments.AssetUSD, "0.60", payments.AmountTypeSource, "", "", true},
		{"too precise for usd", payments.AssetUSD, "20.001", payments.AmountTypeSource, "", "", true},
		{"too precise for usd, from usdc", payments.AssetUSDC, "20.001", payments.AmountTypeTarget, "", "", true},
		{"too precise for usdc", payments.AssetUSDC, "20.0000001", payments.AmountTypeSource, "", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := withdrawal(accountID, tc.asset, method.ID, tc.amount)
			input.AmountType = tc.amountType
			transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), input)
			if tc.refused {
				requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantSource, transfer.SourceAmount)
			assert.Equal(t, tc.wantTarget, transfer.TargetAmount)
			assert.Len(t, transfer.Fees, 2)
			assert.Nil(t, transfer.Estimate)
			assert.Equal(t, tc.asset == payments.AssetUSDC, transfer.ExchangeRate != nil)
		})
	}

	// No fees is an empty list, not an absent one.
	fake.SetFees()
	transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), withdrawal(accountID, payments.AssetUSD, method.ID, "20"))
	require.NoError(t, err)
	assert.Equal(t, []payments.Fee{}, transfer.Fees)
}

// A withdrawal of USDC is priced for certain only while the account holds as
// many US dollars, and one of an exact amount has no source amount until then.
func TestFake_EstimatedQuote(t *testing.T) {
	fake, client, clock := newFake(t)
	ctx := context.Background()
	fees := []payments.Fee{{Type: payments.FeeTypeBank, Amount: "0.5", Asset: payments.AssetUSD}}
	fake.SetFees(fees...)
	accountID := newAccount(t, fake, client, testCustomerID, map[payments.Asset]string{payments.AssetUSDC: "100"})
	method := createMethod(t, client, testCustomerID, fakeToken)
	rate := &payments.ExchangeRate{SourceAsset: payments.AssetUSDC, TargetAsset: payments.AssetUSD, Rate: "1"}

	transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), withdrawal(accountID, payments.AssetUSDC, method.ID, "20"))
	require.NoError(t, err)
	assert.Nil(t, transfer.Fees)
	assert.Empty(t, transfer.TargetAmount)
	assert.Equal(t, rate, transfer.ExchangeRate)
	estimate := &payments.Estimate{TargetAmount: "19.5", TargetAsset: payments.AssetUSD, Fees: fees, EstimatedAt: clock.now}
	assert.Equal(t, estimate, transfer.Estimate)
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), transfer.ID, testIP)
	require.NoError(t, err)
	require.True(t, fake.CompleteTransfer(transfer.ID))
	transfer, err = client.GetTransfer(ctx, transfer.ID)
	require.NoError(t, err)
	assert.Equal(t, fees, transfer.Fees)
	assert.Equal(t, "19.5", transfer.TargetAmount)
	assert.Equal(t, estimate, transfer.Estimate, "the estimate stays as it was")

	input := withdrawal(accountID, payments.AssetUSDC, method.ID, "20")
	input.AmountType = payments.AmountTypeTarget
	exact, err := client.CreateWithdrawal(ctx, uuid.NewString(), input)
	require.NoError(t, err)
	assert.Equal(t, "20", exact.TargetAmount)
	assert.Empty(t, exact.SourceAmount)
	assert.Empty(t, exact.SourceAsset)
	exactEstimate := &payments.Estimate{ExchangeRate: rate, Fees: fees, EstimatedAt: clock.now}
	assert.Equal(t, exactEstimate, exact.Estimate)

	// It is executed all the same, and the amount leaves with the fees on top.
	exact, err = client.ExecuteTransfer(ctx, uuid.NewString(), exact.ID, testIP)
	require.NoError(t, err)
	assert.Equal(t, payments.TransferStatusProcessing, exact.Status)
	assert.Empty(t, exact.SourceAmount, "not until it completes")
	assert.Equal(t, "59.5", fake.Balance(accountID, payments.AssetUSDC))
	require.True(t, fake.CompleteTransfer(exact.ID))
	exact, err = client.GetTransfer(ctx, exact.ID)
	require.NoError(t, err)
	assert.Equal(t, "20.5", exact.SourceAmount)
	assert.Equal(t, payments.AssetUSDC, exact.SourceAsset)
	assert.Equal(t, "20", exact.TargetAmount)
	assert.Equal(t, fees, exact.Fees)
	assert.Equal(t, exactEstimate, exact.Estimate, "the estimate stays as it was")

	// At once too.
	input.Execute = true
	atOnce, err := client.CreateWithdrawal(ctx, uuid.NewString(), input)
	require.NoError(t, err)
	assert.Equal(t, payments.TransferStatusProcessing, atOnce.Status)
	assert.Equal(t, exactEstimate, atOnce.Estimate)
	assert.Equal(t, "39", fake.Balance(accountID, payments.AssetUSDC))

	// With as many US dollars there it is priced, and still takes USDC.
	fake.SetBalance(accountID, payments.AssetUSD, "20")
	transfer, err = client.CreateWithdrawal(ctx, uuid.NewString(), input)
	require.NoError(t, err)
	assert.Equal(t, "20.5", transfer.SourceAmount)
	assert.Nil(t, transfer.Estimate)
	assert.Equal(t, "18.5", fake.Balance(accountID, payments.AssetUSDC))
	assert.Equal(t, "20", fake.Balance(accountID, payments.AssetUSD), "the dollars stay")
}

func TestFake_FailedTransfers(t *testing.T) {
	fake, client, clock := newFake(t)
	ctx := context.Background()
	accountID := newAccount(t, fake, client, testCustomerID, map[payments.Asset]string{payments.AssetUSD: "100"})
	method := createMethod(t, client, testCustomerID, fakeToken)
	withdraw := func(execute bool) *payments.Transfer {
		t.Helper()
		input := withdrawal(accountID, payments.AssetUSD, method.ID, "40")
		input.Execute = execute
		transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), input)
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
	_, err := client.ExecuteTransfer(ctx, uuid.NewString(), running.ID, testIP)
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)

	// A quote whose time runs out.
	quote := withdraw(false)
	assert.False(t, fake.FailTransfer(quote.ID, payments.FailureCodeTimeout), "a quote is not running")
	clock.now = quote.ExpiresAt.Add(-time.Second)
	got, err := client.GetTransfer(ctx, quote.ID)
	require.NoError(t, err)
	assert.Equal(t, payments.TransferStatusQuoted, got.Status)
	clock.now = *quote.ExpiresAt
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID, testIP)
	requireType(t, err, 400, payments.ErrorTypeTransferQuoteExpired)
	requireFailed(quote.ID, payments.FailureCodeGenericFailure)

	// One the test expires.
	quote = withdraw(false)
	require.True(t, fake.ExpireQuote(quote.ID))
	assert.False(t, fake.ExpireQuote(quote.ID))
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID, testIP)
	requireType(t, err, 400, payments.ErrorTypeTransferQuoteExpired)

	_, err = client.GetTransfer(ctx, testTransferID)
	require.True(t, cdp.IsNotFound(err), "%v", err)
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), testTransferID, testIP)
	require.True(t, cdp.IsNotFound(err), "%v", err)
}

func TestFake_ListTransfers(t *testing.T) {
	fake, client, _ := newFake(t)
	ctx := context.Background()
	accountID := newAccount(t, fake, client, testCustomerID, map[payments.Asset]string{payments.AssetUSD: "100"})
	otherAccountID := newAccount(t, fake, client, testCustomerID, map[payments.Asset]string{payments.AssetUSD: "100"})
	method := createMethod(t, client, testCustomerID, fakeToken)
	withdraw := func(from string, execute bool) string {
		t.Helper()
		input := withdrawal(from, payments.AssetUSD, method.ID, "2")
		input.Execute = execute
		transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), input)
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
		filter.AccountID = accountID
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

	_, err := client.ListTransfers(ctx, payments.TransferFilter{AccountID: accountID, Status: "lost"})
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
	_, err = client.ListTransfers(ctx, payments.TransferFilter{AccountID: accountID, PageToken: "?"})
	requireType(t, err, 400, cdp.ErrorTypeInvalidRequest)
}

// A withdrawal completed long ago and returned now is found by a listing of
// what changed lately, whoever's it is, and the rest of what is old is not.
func TestFake_ListTransfersUpdatedSinceFindsReturns(t *testing.T) {
	fake, client, clock := newFake(t)
	ctx := context.Background()
	var withdrawals []string
	for _, customerID := range []string{testCustomerID, otherCustomerID} {
		accountID := newAccount(t, fake, client, customerID, map[payments.Asset]string{payments.AssetUSD: "100"})
		input := withdrawal(accountID, payments.AssetUSD, createMethod(t, client, customerID, fakeToken).ID, "10")
		input.Execute = true
		transfer, err := client.CreateWithdrawal(ctx, uuid.NewString(), input)
		require.NoError(t, err)
		require.True(t, fake.CompleteTransfer(transfer.ID))
		withdrawals = append(withdrawals, transfer.ID)
	}

	since := clock.now.Add(72 * time.Hour)
	clock.now = since
	for _, withdrawal := range withdrawals {
		_, ok := fake.ReturnWithdrawal(withdrawal, "R02", "Account Closed")
		require.True(t, ok)
	}

	// One at a time, the last created first, from the very time given.
	var found []string
	var pageToken string
	for range 2 {
		page, err := client.ListTransfersUpdatedSince(ctx, since, 1, pageToken)
		require.NoError(t, err)
		require.Len(t, page.Transfers, 1)
		require.NotNil(t, page.Transfers[0].Details.AchReturn)
		found = append(found, page.Transfers[0].Details.AchReturn.TransferID)
		pageToken = page.NextPageToken
	}
	assert.Empty(t, pageToken)
	slices.Reverse(found)
	assert.Equal(t, withdrawals, found)

	page, err := client.ListTransfersUpdatedSince(ctx, since.Add(time.Second), 0, "")
	require.NoError(t, err)
	assert.Empty(t, page.Transfers)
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
	accountID := newAccount(t, fake, client, testCustomerID, map[payments.Asset]string{payments.AssetUSDC: "100"})
	method := createMethod(t, client, testCustomerID, fakeToken)
	const compliance = `"compliance":{"requesterIpAddress":"203.0.113.42"}}`
	toTarget := func(target string) string {
		return `{"source":{"accountId":"` + accountID + `","asset":"usdc"},"target":{` + target + `},"amount":"10","asset":"usdc","execute":false,` + compliance
	}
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
		{"both kinds of target", "POST", "/v2/transfers", "", toTarget(`"paymentMethodId":"` + method.ID + `","address":"` + testWallet + `","network":"solana","asset":"usdc"`), 400, "invalid_request"},
		{"a wallet on another network", "POST", "/v2/transfers", "", toTarget(`"address":"` + ethereumAddress + `","network":"base","asset":"usdc"`), 400, "invalid_request"},
		{"an ethereum wallet on solana", "POST", "/v2/transfers", "", toTarget(`"address":"` + ethereumAddress + `","network":"solana","asset":"usdc"`), 400, "invalid_request"},
		{"a wallet paid in usd", "POST", "/v2/transfers", "", toTarget(`"address":"` + testWallet + `","network":"solana","asset":"usd"`), 400, "target_asset_not_supported"},
		{"an execute with no body", "POST", "/v2/transfers/" + testTransferID + "/execute", "", "", 400, "invalid_request"},
		{"an execute with no ip", "POST", "/v2/transfers/" + testTransferID + "/execute", "", `{}`, 400, "requesterIpAddress is required"},
		{"an account with no owner", "POST", "/v2/accounts", "", `{"name":"x",` + compliance, 400, "invalid_request"},
		{"an account with no ip", "POST", "/v2/accounts", "", `{"owner":"` + testCustomerID + `","name":"x"}`, 400, "requesterIpAddress is required"},
		{"a deposit address with no ip", "POST", "/v2/deposit-destinations", "", `{"accountId":"` + accountID + `","type":"crypto","crypto":{"network":"solana"}}`, 400, "requesterIpAddress is required"},
		{"a deposit address on another network", "POST", "/v2/deposit-destinations", "", `{"accountId":"` + accountID + `","type":"crypto","crypto":{"network":"base"},` + compliance, 400, "invalid_request"},
		{"a deposit address that converts", "POST", "/v2/deposit-destinations", "", `{"accountId":"` + accountID + `","type":"crypto","crypto":{"network":"solana"},"target":{"accountId":"` + accountID + `","asset":"usd"},` + compliance, 400, "invalid_request"},
		{"a payment method of another rail", "POST", "/v2/payment-methods", "", `{"customerId":"` + testCustomerID + `","paymentRail":"fedwire","linkProvider":"plaid","plaid":{"type":"processor_token","processorToken":"x"},"achAuthorization":{"agreementVersionId":"1","acceptedAt":"2026-12-11T18:00:00Z","ipAddress":"203.0.113.42","userAgent":"x"}}`, 400, "invalid_request"},
		{"a payment method with no authorization", "POST", "/v2/payment-methods", "", `{"customerId":"` + testCustomerID + `","paymentRail":"ach","linkProvider":"plaid","plaid":{"type":"processor_token","processorToken":"x"}}`, 400, "invalid_request"},
		{"an unknown query parameter", "GET", "/v2/payment-methods", "?customer=" + testCustomerID, "", 400, "invalid_request"},
		{"a query on a read by id", "GET", "/v2/payment-methods/" + method.ID, "?x=1", "", 400, "invalid_request"},
		{"a query where none is taken", "GET", "/v2/accounts/" + accountID, "?owner=" + testCustomerID, "", 400, "invalid_request"},
		{"a time of another shape", "GET", "/v2/transfers", "?updatedAfter=1702317600", "", 400, "invalid_request"},
		{"a page size of nothing", "GET", "/v2/transfers", "?pageSize=0", "", 400, "invalid_request"},
		{"an id of another shape", "GET", "/v2/transfers/1", "", "", 400, "invalid_request"},
		{"a method not served", "PUT", "/v2/transfers", "", "", 405, "invalid_request"},
		{"a path not served", "GET", "/v2/orders", "", "", 404, "404 page not found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body := send(t, fake, tc.method, tc.path, tc.query, tc.body)
			assert.Equal(t, tc.wantStatus, status)
			assert.Contains(t, body, tc.wantType)
		})
	}

	other, err := payments.NewClient(fake.HTTPClient(), fake.BaseURL(), paymentstest.KeyID, testPrivateKey())
	require.NoError(t, err)
	_, err = other.GetPaymentMethod(context.Background(), testCustomerID, method.ID)
	requireType(t, err, 401, cdp.ErrorTypeUnauthorized)
}
