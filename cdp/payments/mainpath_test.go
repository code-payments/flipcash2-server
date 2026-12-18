package payments_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/payments"
	"github.com/code-payments/flipcash2-server/cdp/payments/paymentstest"
)

// world is what the main path runs against, the fake or Coinbase's Sandbox:
// the client, and what happens outside the client's reach.
type world struct {
	client *payments.Client
	// Two customers who hold every capability the path needs.
	customerID, otherCustomerID string
	agreementVersionID          string

	// newToken is a processor token never used before, for a bank account that
	// passes Coinbase's checks.
	newToken func() string
	// deposit sends USDC to a deposit address, and returns the ID of the
	// deposit's transfer.
	deposit func(address, amount string) string
	// settle returns an executed transfer once it is completed.
	settle func(transferID string) *payments.Transfer
	// withdrawReturned makes a withdrawal that the bank then sends back, and
	// returns its ID.
	withdrawReturned func(input *payments.WithdrawalInput) string
	// deleteCustomer deletes a customer.
	deleteCustomer func(customerID string)
}

// observation is what one step of the main path saw: what the client
// returned, without what differs from one run to the next.
type observation struct {
	Step string
	Saw  any
}

// refusal is an error of Coinbase's, as an observation.
type refusal struct {
	Status int
	Type   cdp.ErrorType
}

// observer collects observations. names are the IDs the path has come by, and
// what it calls them, so that an observation says which resource was meant.
type observer struct {
	t     *testing.T
	names map[string]string
	seen  []observation
}

func (o *observer) name(id, name string) { o.names[id] = name }

func (o *observer) nameOf(id string) string {
	if id == "" {
		return ""
	}
	if name, ok := o.names[id]; ok {
		return name
	}
	return "unnamed"
}

// see records what a step returned, or Coinbase's refusal of it.
func (o *observer) see(step string, got any, err error) {
	o.t.Helper()
	if err != nil {
		e, ok := cdp.AsError(err)
		require.True(o.t, ok, "%s: want an answer of Coinbase's, got %v", step, err)
		o.seen = append(o.seen, observation{step, refusal{e.StatusCode, e.Type}})
		return
	}
	o.seen = append(o.seen, observation{step, o.plain(got)})
}

// seeAgain records whether a request sent again under its key was answered
// with the refusal it got the first time, or judged afresh.
func (o *observer) seeAgain(step string, first, again error) {
	o.t.Helper()
	before, ok := cdp.AsError(first)
	require.True(o.t, ok, "%s: %v", step, first)
	after, ok := cdp.AsError(again)
	o.seen = append(o.seen, observation{step, map[string]bool{"the same refusal": ok && after.CorrelationID == before.CorrelationID}})
}

// plain is a value the client returned, with IDs replaced by names, times by
// whether there is one, and amounts written one way.
func (o *observer) plain(value any) any {
	switch v := value.(type) {
	case *payments.Account:
		require.False(o.t, v.CreatedAt.IsZero() || v.UpdatedAt.IsZero())
		return payments.Account{ID: o.nameOf(v.ID), CustomerID: o.nameOf(v.CustomerID), Name: o.nameOf(v.Name)}
	case []payments.Account:
		return each(v, o.plain)
	case []payments.Balance:
		balances := map[payments.Asset][2]string{}
		for _, b := range v {
			// Coinbase lists assets that Flipcash does not move as well.
			if b.Asset != payments.AssetUSD && b.Asset != payments.AssetUSDC {
				assert.Equal(o.t, "0", plainAmount(b.Total), b.Asset)
				continue
			}
			balances[b.Asset] = [2]string{plainAmount(b.Available), plainAmount(b.Total)}
		}
		return balances
	case *payments.DepositAddress:
		require.False(o.t, v.CreatedAt.IsZero() || v.UpdatedAt.IsZero())
		return payments.DepositAddress{ID: o.nameOf(v.ID), AccountID: o.nameOf(v.AccountID), Address: o.nameOf(v.Address), Status: v.Status}
	case []payments.DepositAddress:
		return each(v, o.plain)
	case *payments.PaymentMethod:
		require.False(o.t, v.CreatedAt.IsZero() || v.UpdatedAt.IsZero())
		require.NotNil(o.t, v.Ach)
		// What the bank account is belongs to the token, not to this path.
		assert.NotEmpty(o.t, v.Ach.BankName)
		assert.NotEmpty(o.t, v.Ach.AccountMask)
		plain, ach := *v, *v.Ach
		plain.ID, plain.CustomerID, plain.CreatedAt, plain.UpdatedAt = o.nameOf(v.ID), o.nameOf(v.CustomerID), time.Time{}, time.Time{}
		ach.BankName, ach.AccountMask = "", ""
		plain.Ach = &ach
		return plain
	case []payments.PaymentMethod:
		return each(v, o.plain)
	case *payments.Transfer:
		return o.plainTransfer(*v)
	case []payments.Transfer:
		return each(v, o.plain)
	}
	return value
}

func each[T any](values []T, plain func(any) any) []any {
	var out []any
	for _, value := range values {
		out = append(out, plain(&value))
	}
	return out
}

func (o *observer) plainTransfer(t payments.Transfer) payments.Transfer {
	require.False(o.t, t.CreatedAt.IsZero() || t.UpdatedAt.IsZero())
	t.ID, t.CreatedAt, t.UpdatedAt = o.nameOf(t.ID), time.Time{}, time.Time{}
	t.Source.AccountID, t.Target.AccountID = o.nameOf(t.Source.AccountID), o.nameOf(t.Target.AccountID)
	t.Source.PaymentMethodID, t.Target.PaymentMethodID = o.nameOf(t.Source.PaymentMethodID), o.nameOf(t.Target.PaymentMethodID)
	t.SourceAmount, t.TargetAmount = plainAmount(t.SourceAmount), plainAmount(t.TargetAmount)
	for _, at := range []**time.Time{&t.ExpiresAt, &t.ExecutedAt, &t.CompletedAt} {
		if *at != nil {
			*at = &time.Time{}
		}
	}
	if t.ExchangeRate != nil {
		rate := *t.ExchangeRate
		rate.Rate = plainAmount(rate.Rate)
		t.ExchangeRate = &rate
	}
	if t.Estimate != nil {
		estimate := *t.Estimate
		if estimate.ExchangeRate != nil {
			rate := *estimate.ExchangeRate
			rate.Rate = plainAmount(rate.Rate)
			estimate.ExchangeRate = &rate
		}
		estimate.TargetAmount, estimate.EstimatedAt = plainAmount(estimate.TargetAmount), time.Time{}
		t.Estimate = &estimate
	}
	if t.Details.AchReturn != nil {
		achReturn := *t.Details.AchReturn
		achReturn.TransferID = o.nameOf(achReturn.TransferID)
		t.Details.AchReturn = &achReturn
	}
	var transactions []payments.OnchainTransaction
	for _, transaction := range t.Details.OnchainTransactions {
		assert.NotEmpty(o.t, transaction.Hash)
		network := transaction.Network
		if network == "sandbox" { // what the Sandbox calls a deposit's
			network = "solana"
		}
		transactions = append(transactions, payments.OnchainTransaction{Network: network})
	}
	t.Details.OnchainTransactions = transactions
	return t
}

// plainAmount writes an amount without trailing zeros.
func plainAmount(amount string) string {
	if strings.Contains(amount, ".") {
		amount = strings.TrimRight(strings.TrimRight(amount, "0"), ".")
	}
	return amount
}

// mainPath takes a customer through everything the client does, right and
// wrong, and returns what it observed. It deletes the customer at the end.
func mainPath(t *testing.T, w world) []observation {
	ctx := context.Background()
	client := w.client
	o := &observer{t: t, names: map[string]string{
		w.customerID: "customer", w.otherCustomerID: "other customer", testPaymentMethodID: "unknown payment method",
	}}

	// The account.
	accountInput := newAccountInput(w.customerID)
	o.name(accountInput.Name, "name")
	key := uuid.NewString()
	account, err := client.CreateAccount(ctx, key, accountInput)
	require.NoError(t, err)
	t.Logf("created account %s", account.ID)
	o.name(account.ID, "account")
	o.see("create account", account, err)
	again, err := client.CreateAccount(ctx, key, accountInput)
	o.see("create account again under its key", again, err)
	_, err = client.CreateAccount(ctx, uuid.NewString(), accountInput)
	o.see("create account under a name that is taken", nil, err)
	taken := *accountInput
	taken.CustomerID = w.otherCustomerID
	_, err = client.CreateAccount(ctx, uuid.NewString(), &taken)
	o.see("create another customer's account under a name that is taken", nil, err)
	changed := *accountInput
	changed.Name += "x"
	_, err = client.CreateAccount(ctx, key, &changed)
	o.see("create another account under the key", nil, err)
	unknown := *accountInput
	unknown.CustomerID, unknown.Name = unknownCustomerID, uuid.NewString()
	_, err = client.CreateAccount(ctx, uuid.NewString(), &unknown)
	o.see("create an unknown customer's account", nil, err)

	got, err := client.GetAccount(ctx, account.ID)
	o.see("read account", got, err)
	_, err = client.GetAccount(ctx, testAccountID)
	o.see("read an unknown account", nil, err)
	accounts, err := client.ListAccounts(ctx, w.customerID)
	o.see("list accounts", accounts, err)
	accounts, err = client.ListAccounts(ctx, w.otherCustomerID)
	o.see("list accounts of a customer without any", accounts, err)
	accounts, err = client.ListAccounts(ctx, unknownCustomerID)
	o.see("list an unknown customer's accounts", accounts, err)
	seeBalances := func(step string) {
		t.Helper()
		balances, err := client.GetBalances(ctx, account.ID)
		o.see(step, balances, err)
	}
	seeBalances("balances of a new account")
	_, err = client.GetBalances(ctx, testAccountID)
	o.see("balances of an unknown account", nil, err)

	// Its deposit addresses.
	addressInput := &payments.DepositAddressInput{AccountID: account.ID, RequesterIPAddress: testIP}
	key = uuid.NewString()
	first, err := client.CreateDepositAddress(ctx, key, addressInput)
	require.NoError(t, err)
	o.name(first.ID, "first deposit address")
	o.name(first.Address, "first address")
	o.see("create deposit address", first, err)
	address, err := client.CreateDepositAddress(ctx, key, addressInput)
	o.see("create deposit address again under its key", address, err)
	second, err := client.CreateDepositAddress(ctx, uuid.NewString(), addressInput)
	require.NoError(t, err)
	require.NotEqual(t, first.Address, second.Address)
	o.name(second.ID, "second deposit address")
	o.name(second.Address, "second address")
	o.see("create deposit address under another key", second, err)
	_, err = client.CreateDepositAddress(ctx, uuid.NewString(), depositAddressInput())
	o.see("create an unknown account's deposit address", nil, err)
	address, err = client.GetDepositAddress(ctx, account.ID, first.ID)
	o.see("read deposit address", address, err)
	_, err = client.GetDepositAddress(ctx, account.ID, testDepositAddressID)
	o.see("read an unknown deposit address", nil, err)
	addresses, err := client.ListDepositAddresses(ctx, account.ID)
	o.see("list deposit addresses", addresses, err)

	// The payment method.
	methodInput := fakeInput(w.customerID, w.newToken())
	methodInput.AchAuthorization.AgreementVersionID = w.agreementVersionID
	methodInput.AchAuthorization.AcceptedAt = time.Now().Add(-time.Minute)
	key = uuid.NewString()
	method, err := client.CreatePaymentMethod(ctx, key, methodInput)
	require.NoError(t, err)
	o.name(method.ID, "payment method")
	o.see("create payment method", method, err)
	sameMethod, err := client.CreatePaymentMethod(ctx, key, methodInput)
	o.see("create payment method again under its key", sameMethod, err)
	_, err = client.CreatePaymentMethod(ctx, uuid.NewString(), methodInput)
	o.see("create payment method again under another key", nil, err)
	changedMethod := *methodInput
	changedMethod.ProcessorToken = w.newToken()
	_, err = client.CreatePaymentMethod(ctx, key, &changedMethod)
	o.see("create another payment method under the key", nil, err)
	othersMethodInput := *methodInput
	othersMethodInput.CustomerID = w.otherCustomerID
	othersMethod, err := client.CreatePaymentMethod(ctx, uuid.NewString(), &othersMethodInput)
	require.NoError(t, err)
	o.name(othersMethod.ID, "other customer's payment method")
	o.see("create another customer's payment method from the same token", othersMethod, err)
	unknownMethod := *methodInput
	unknownMethod.CustomerID, unknownMethod.ProcessorToken = unknownCustomerID, w.newToken()
	_, err = client.CreatePaymentMethod(ctx, uuid.NewString(), &unknownMethod)
	o.see("create an unknown customer's payment method", nil, err)
	sameMethod, err = client.GetPaymentMethod(ctx, w.customerID, method.ID)
	o.see("read payment method", sameMethod, err)
	_, err = client.GetPaymentMethod(ctx, w.customerID, othersMethod.ID)
	o.see("read another customer's payment method", nil, err)
	_, err = client.GetPaymentMethod(ctx, w.customerID, testPaymentMethodID)
	o.see("read an unknown payment method", nil, err)
	methods, err := client.ListPaymentMethods(ctx, w.customerID)
	o.see("list payment methods", methods, err)
	_, err = client.ListPaymentMethods(ctx, unknownCustomerID)
	o.see("list an unknown customer's payment methods", nil, err)

	// Money in, and what is refused before it is there.
	withdraw := func(key, paymentMethodID string, asset payments.Asset, amount string, amountType payments.AmountType, execute bool) (*payments.Transfer, error) {
		input := withdrawal(account.ID, asset, paymentMethodID, amount)
		input.AmountType, input.Execute = amountType, execute
		return client.CreateWithdrawal(ctx, key, input)
	}
	early := uuid.NewString()
	_, earlyErr := withdraw(early, method.ID, payments.AssetUSDC, "1", payments.AmountTypeSource, false)
	o.see("quote without the money", nil, earlyErr)
	seeTransfer := func(step, name, id string) {
		t.Helper()
		o.name(id, name)
		transfer, err := client.GetTransfer(ctx, id)
		o.see(step, transfer, err)
	}
	for _, deposit := range []struct{ name, address, amount string }{
		{"first deposit", first.Address, "60.00"}, {"second deposit", second.Address, "70.00"},
	} {
		id := w.deposit(deposit.address, deposit.amount)
		w.settle(id)
		seeTransfer(deposit.name, deposit.name, id)
	}
	seeBalances("balances after the deposits")
	_, err = withdraw(early, method.ID, payments.AssetUSDC, "1", payments.AmountTypeSource, false)
	o.seeAgain("quote without the money, again under its key with the money there", earlyErr, err)

	// A withdrawal, quoted and then executed.
	key = uuid.NewString()
	quote, err := withdraw(key, method.ID, payments.AssetUSDC, "30.00", payments.AmountTypeSource, false)
	require.NoError(t, err)
	o.name(quote.ID, "withdrawal")
	o.see("quote", quote, err)
	transfer, err := withdraw(key, method.ID, payments.AssetUSDC, "30.00", payments.AmountTypeSource, false)
	o.see("quote again under its key", transfer, err)
	_, err = withdraw(key, method.ID, payments.AssetUSDC, "31.00", payments.AmountTypeSource, false)
	o.see("quote another amount under the key", nil, err)
	seeBalances("balances after a quote")
	key = uuid.NewString()
	_, err = client.ExecuteTransfer(ctx, key, quote.ID, testIP)
	require.NoError(t, err)
	o.see("executed", w.settle(quote.ID), nil)
	transfer, err = client.ExecuteTransfer(ctx, uuid.NewString(), quote.ID, testIP)
	o.see("execute again under another key", transfer, err)
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), testTransferID, testIP)
	o.see("execute an unknown transfer", nil, err)
	_, err = client.GetTransfer(ctx, testTransferID)
	o.see("read an unknown transfer", nil, err)
	seeBalances("balances after a withdrawal")

	// Withdrawals of an exact amount at the bank, which Coinbase cannot price
	// while the account holds no US dollars, so that their quotes have only an
	// estimate. It executes them all the same, later or at once.
	quoteExact := func(name string) *payments.Transfer {
		t.Helper()
		quote, err := withdraw(uuid.NewString(), method.ID, payments.AssetUSDC, "10.00", payments.AmountTypeTarget, false)
		require.NoError(t, err)
		o.name(quote.ID, name)
		return quote
	}
	exact := quoteExact("exact withdrawal")
	o.see("quote an exact amount", exact, nil)
	kept := quoteExact("exact quote kept") // until there are dollars
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), exact.ID, testIP)
	require.NoError(t, err)
	o.see("executed an exact amount", w.settle(exact.ID), nil)
	atOnceKey := uuid.NewString()
	atOnce, err := withdraw(atOnceKey, method.ID, payments.AssetUSDC, "10.00", payments.AmountTypeTarget, true)
	require.NoError(t, err)
	o.name(atOnce.ID, "exact withdrawal at once")
	o.see("withdraw an exact amount at once", w.settle(atOnce.ID), nil)
	page, err := client.ListTransfers(ctx, payments.TransferFilter{AccountID: account.ID})
	require.NoError(t, err)
	o.see("transfers after exact amounts", page.Transfers, nil)
	seeBalances("balances after exact amounts")

	// One that comes back, as US dollars, and is found by listing alone.
	before := quote.CreatedAt
	returnedID := w.withdrawReturned(&payments.WithdrawalInput{
		SourceAccountID: account.ID, SourceAsset: payments.AssetUSDC, PaymentMethodID: method.ID,
		Amount: "20.00", AmountType: payments.AmountTypeSource, Execute: true, RequesterIPAddress: testIP,
	})
	o.name(returnedID, "returned withdrawal")
	var returnTransfer *payments.Transfer
	isReturn := func(transfer payments.Transfer) bool {
		return transfer.Details.AchReturn != nil && transfer.Details.AchReturn.TransferID == returnedID
	}
	require.Eventually(t, func() bool {
		page, err := client.ListTransfers(ctx, payments.TransferFilter{AccountID: account.ID})
		require.NoError(t, err)
		if i := slices.IndexFunc(page.Transfers, isReturn); i >= 0 {
			returnTransfer = &page.Transfers[i]
		}
		return returnTransfer != nil
	}, 30*time.Second, time.Second)
	// The Sandbox's withdrawal goes to a payment method of its own, which it
	// returns everything from.
	o.name(returnTransfer.Source.PaymentMethodID, "payment method")
	o.name(returnTransfer.ID, "return")
	o.see("return", w.settle(returnTransfer.ID), nil)
	seeTransfer("returned withdrawal", "returned withdrawal", returnedID)
	seeBalances("balances after a return")
	page, err = client.ListTransfersUpdatedSince(ctx, before, 100, "")
	require.NoError(t, err)
	assert.True(t, slices.ContainsFunc(page.Transfers, isReturn), "a sweep finds the return")

	// With US dollars in the account, as many USDC are priced for certain.
	for _, priced := range []struct {
		step, amount string
		amountType   payments.AmountType
	}{
		{"quote what the dollars cover", "20", payments.AmountTypeSource},
		{"quote more than the dollars cover", "20.01", payments.AmountTypeSource},
		{"quote an exact amount the dollars cover", "20", payments.AmountTypeTarget},
		{"quote an exact amount of more than the dollars cover", "20.01", payments.AmountTypeTarget},
	} {
		quote, err = withdraw(uuid.NewString(), method.ID, payments.AssetUSDC, priced.amount, priced.amountType, false)
		require.NoError(t, err)
		o.name(quote.ID, priced.step)
		o.see(priced.step, quote, err)
	}
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), kept.ID, testIP)
	require.NoError(t, err)
	o.see("execute the exact amount quoted before there were dollars", w.settle(kept.ID), nil)
	// Sent again under its key, the exact withdrawal made at once is answered
	// with the transfer it made, not judged afresh as one the dollars now
	// cover, and is not paid twice.
	transfer, err = withdraw(atOnceKey, method.ID, payments.AssetUSDC, "10.00", payments.AmountTypeTarget, true)
	require.NoError(t, err)
	o.see("withdraw the exact amount at once, again under its key", map[string]bool{"the same transfer": transfer.ID == atOnce.ID}, nil)
	transfer, err = withdraw(uuid.NewString(), method.ID, payments.AssetUSDC, "10.00", payments.AmountTypeTarget, true)
	require.NoError(t, err)
	o.name(transfer.ID, "exact withdrawal the dollars cover")
	o.see("withdraw an exact amount the dollars cover at once", w.settle(transfer.ID), nil)
	seeBalances("balances after exact withdrawals with dollars there")

	// US dollars, to the bank and to a wallet, and USDC to a wallet.
	transfer, err = withdraw(uuid.NewString(), method.ID, payments.AssetUSD, "5.00", payments.AmountTypeSource, true)
	require.NoError(t, err)
	o.name(transfer.ID, "usd withdrawal")
	o.see("usd withdrawal at once", w.settle(transfer.ID), nil)
	send := func(step string, asset payments.Asset, amount string, amountType payments.AmountType) {
		t.Helper()
		transfer, err := client.CreateWalletTransfer(ctx, uuid.NewString(), &payments.WalletTransferInput{
			SourceAccountID: account.ID, SourceAsset: asset, WalletAddress: testWallet,
			Amount: amount, AmountType: amountType, Execute: true, RequesterIPAddress: testIP,
		})
		if err != nil {
			o.see(step, nil, err)
			return
		}
		o.name(transfer.ID, step)
		o.see(step, w.settle(transfer.ID), nil)
	}
	send("send usd to a wallet", payments.AssetUSD, "15.00", payments.AmountTypeSource)
	send("send usdc to a wallet", payments.AssetUSDC, "5.00", payments.AmountTypeSource)
	send("send an exact amount to a wallet", payments.AssetUSDC, "5.00", payments.AmountTypeTarget)
	send("send more than there is to a wallet", payments.AssetUSDC, "1000", payments.AmountTypeSource)
	seeBalances("balances after sending to a wallet")

	// The whole history, oldest first on the last page.
	var all []payments.Transfer
	var token string
	for range 10 {
		page, err := client.ListTransfers(ctx, payments.TransferFilter{AccountID: account.ID, Status: payments.TransferStatusCompleted, PageSize: 4, PageToken: token})
		require.NoError(t, err)
		require.LessOrEqual(t, len(page.Transfers), 4)
		all = append(all, page.Transfers...)
		if token = page.NextPageToken; token == "" {
			break
		}
	}
	assert.Empty(t, token)
	o.see("completed transfers", all, nil)

	// Refused withdrawals.
	for _, refused := range []struct {
		step, paymentMethodID, amount string
		asset                         payments.Asset
	}{
		{"withdraw more than there is", method.ID, "1000", payments.AssetUSDC},
		{"withdraw an asset there is none of", method.ID, "1", payments.AssetUSD},
		{"withdraw too precise an amount of usdc", method.ID, "1.0000001", payments.AssetUSDC},
		{"withdraw to another customer's bank", othersMethod.ID, "1", payments.AssetUSDC},
		{"withdraw to an unknown bank", testPaymentMethodID, "1", payments.AssetUSDC},
	} {
		_, err := withdraw(uuid.NewString(), refused.paymentMethodID, refused.asset, refused.amount, payments.AmountTypeSource, false)
		o.see(refused.step, nil, err)
	}
	_, err = client.CreateWithdrawal(ctx, uuid.NewString(), withdrawal(testAccountID, payments.AssetUSDC, method.ID, "1"))
	o.see("withdraw from an unknown account", nil, err)

	// A quote whose money went to another: 30 is left.
	stale, err := withdraw(uuid.NewString(), method.ID, payments.AssetUSDC, "29", payments.AmountTypeSource, false)
	require.NoError(t, err)
	o.name(stale.ID, "stale quote")
	transfer, err = withdraw(uuid.NewString(), method.ID, payments.AssetUSDC, "29", payments.AmountTypeSource, true)
	require.NoError(t, err)
	o.name(transfer.ID, "what took the money")
	w.settle(transfer.ID)
	key = uuid.NewString()
	_, staleErr := client.ExecuteTransfer(ctx, key, stale.ID, testIP)
	o.see("execute a quote whose money is gone", nil, staleErr)
	seeTransfer("a quote whose execution failed", "stale quote", stale.ID)
	w.settle(w.deposit(first.Address, "39"))
	_, err = client.ExecuteTransfer(ctx, key, stale.ID, testIP)
	o.seeAgain("execute it under its key with the money back", staleErr, err)
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), stale.ID, testIP)
	require.NoError(t, err)
	o.see("execute it under another key with the money back", w.settle(stale.ID), nil)
	seeBalances("balances after a stale quote")

	// The payment method is deleted, with a quote to it open.
	open, err := withdraw(uuid.NewString(), method.ID, payments.AssetUSDC, "1", payments.AmountTypeSource, false)
	require.NoError(t, err)
	o.name(open.ID, "open quote")
	for range 2 {
		require.NoError(t, client.DeletePaymentMethod(ctx, method.ID))
	}
	sameMethod, err = client.GetPaymentMethod(ctx, w.customerID, method.ID)
	o.see("read a deleted payment method", sameMethod, err)
	methods, err = client.ListPaymentMethods(ctx, w.customerID)
	o.see("list payment methods after one is deleted", methods, err)
	o.see("delete an unknown payment method", nil, client.DeletePaymentMethod(ctx, testPaymentMethodID))
	_, err = client.ExecuteTransfer(ctx, uuid.NewString(), open.ID, testIP)
	require.NoError(t, err)
	o.see("executed a quote to a deleted payment method", w.settle(open.ID), nil)
	_, err = withdraw(uuid.NewString(), method.ID, payments.AssetUSDC, "1", payments.AmountTypeSource, false)
	o.see("withdraw to a deleted payment method", nil, err)
	_, err = client.CreatePaymentMethod(ctx, uuid.NewString(), methodInput)
	o.see("create a deleted payment method again", nil, err)
	methodInput.ProcessorToken = w.newToken()
	replacement, err := client.CreatePaymentMethod(ctx, uuid.NewString(), methodInput)
	require.NoError(t, err)
	o.name(replacement.ID, "replacement")
	o.see("replace the payment method", replacement, err)
	methods, err = client.ListPaymentMethods(ctx, w.customerID)
	o.see("list payment methods after one is replaced", methods, err)

	// The customer is deleted, and what is left in the account is stuck.
	w.deleteCustomer(w.customerID)
	got, err = client.GetAccount(ctx, account.ID)
	o.see("read a deleted customer's account", got, err)
	seeBalances("balances of a deleted customer's account")
	accounts, err = client.ListAccounts(ctx, w.customerID)
	o.see("list a deleted customer's accounts", accounts, err)
	send("send a deleted customer's money to a wallet", payments.AssetUSDC, "1", payments.AmountTypeSource)
	_, err = withdraw(uuid.NewString(), replacement.ID, payments.AssetUSDC, "1", payments.AmountTypeSource, true)
	o.see("withdraw a deleted customer's money", nil, err)
	_, err = client.ListPaymentMethods(ctx, w.customerID)
	o.see("list a deleted customer's payment methods", nil, err)
	return o.seen
}

func newAccountInput(customerID string) *payments.AccountInput {
	return &payments.AccountInput{CustomerID: customerID, Name: "Test " + uuid.NewString(), RequesterIPAddress: testIP}
}

func runMainPathOnFake(t *testing.T) []observation {
	fake, client, _ := newFake(t)
	settle := func(id string) *payments.Transfer {
		fake.CompleteTransfer(id)
		transfer, err := client.GetTransfer(context.Background(), id)
		require.NoError(t, err)
		require.Equal(t, payments.TransferStatusCompleted, transfer.Status)
		return transfer
	}
	return mainPath(t, world{
		client:             client,
		customerID:         testCustomerID,
		otherCustomerID:    otherCustomerID,
		agreementVersionID: "agreement-7",
		newToken: func() string {
			token := "processor-sandbox-" + uuid.NewString()
			fake.RegisterProcessorToken(token, paymentstest.ProcessorToken{})
			return token
		},
		deposit: func(address, amount string) string {
			id, ok := fake.Deposit(address, amount)
			require.True(t, ok)
			return id
		},
		settle: settle,
		withdrawReturned: func(input *payments.WithdrawalInput) string {
			transfer, err := client.CreateWithdrawal(context.Background(), uuid.NewString(), input)
			require.NoError(t, err)
			settle(transfer.ID)
			_, ok := fake.ReturnWithdrawal(transfer.ID, "R23", "Credit Entry Refused by Receiver")
			require.True(t, ok)
			return transfer.ID
		},
		deleteCustomer: fake.DeleteCustomer,
	})
}

func TestMainPath_Fake(t *testing.T) {
	assert.NotEmpty(t, runMainPathOnFake(t))
}
