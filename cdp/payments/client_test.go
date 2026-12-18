package payments_test

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/payments"
)

const (
	testKeyID            = "organizations/test/apiKeys/test"
	testIdemKey          = "8e03978e-40d5-43e8-bc93-6894a57f9324"
	testCustomerID       = "customer_0ba20545-0587-44a4-a43e-725937f5f15c"
	testPaymentMethodID  = "paymentMethod_1f6c1d2a-5a0e-4c57-9f0b-2c1f7be1a001"
	testAccountID        = "account_9c2b7f10-3c1d-4e0b-8a55-0d8f6f1a7b21"
	testDepositAddressID = "depositDestination_5b1d7c2e-8f3a-4d69-b0c4-7e2a9f6d3c18"
	testTransferID       = "transfer_4d0a6f3e-77a1-4b1f-9c2e-5b9e3c7d1f42"
	testAccountName      = "Flipcash 7f0c2f4e-6f0b-4a7e-9d54-2b8f1c3e5a60"
	testIP               = "203.0.113.42"

	// testWallet is the public reference's example of a Solana address.
	testWallet      = "HpabPRRCFbBKSuJr5PdkVvQc85FyxyTWkFM2obBRSvHT"
	ethereumAddress = "0x742d35Cc6634C0532925a3b844Bc454e4438f44e"
)

var acceptedAt = time.Date(2026, 12, 11, 18, 0, 0, 0, time.UTC)

func testPrivateKey() ed25519.PrivateKey {
	seed := sha256.Sum256([]byte("payments client test key"))
	return ed25519.NewKeyFromSeed(seed[:])
}

type recorded struct {
	method string
	path   string
	query  url.Values
	header http.Header
	body   string
}

// recorder is a server that records each request and gives the nth (from 0)
// whatever answer says.
type recorder struct {
	*httptest.Server
	mu       sync.Mutex
	requests []recorded
}

func newRecorder(t *testing.T, answer func(n int) (status int, body string)) *recorder {
	r := &recorder{}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		data, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		n := len(r.requests)
		r.requests = append(r.requests, recorded{req.Method, req.URL.Path, req.URL.Query(), req.Header.Clone(), string(data)})
		r.mu.Unlock()
		status, body := answer(n)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(r.Close)
	return r
}

func always(status int, body string) func(int) (int, string) {
	return func(int) (int, string) { return status, body }
}

func (r *recorder) client(t *testing.T) *payments.Client {
	c, err := payments.NewClient(r.Client(), r.URL+"/platform", testKeyID, testPrivateKey())
	require.NoError(t, err)
	return c
}

func (r *recorder) all() []recorded {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recorded(nil), r.requests...)
}

func (r *recorder) last(t *testing.T) recorded {
	all := r.all()
	require.NotEmpty(t, all)
	return all[len(all)-1]
}

const (
	minimalPaymentMethod = `{"paymentMethodId":"` + testPaymentMethodID + `","customerId":"` + testCustomerID + `","paymentRail":"ach","active":true,"createdAt":"2026-12-11T18:00:01Z","updatedAt":"2026-12-11T18:00:01Z"}`
	minimalAccount       = `{"accountId":"` + testAccountID + `","type":"cdp","owner":"` + testCustomerID + `","name":"` + testAccountName + `","createdAt":"2026-12-11T18:00:01Z","updatedAt":"2026-12-11T18:00:01Z"}`
	minimalAddress       = `{"depositDestinationId":"` + testDepositAddressID + `","accountId":"` + testAccountID + `","type":"crypto","crypto":{"network":"solana","address":"` + testWallet + `"},"status":"active","createdAt":"2026-12-11T18:00:01Z","updatedAt":"2026-12-11T18:00:01Z"}`
	minimalTransfer      = `{"transferId":"` + testTransferID + `","status":"quoted","source":{},"target":{},"createdAt":"2026-12-11T18:00:01Z","updatedAt":"2026-12-11T18:00:01Z"}`
)

func paymentMethodInput() *payments.PaymentMethodInput {
	return &payments.PaymentMethodInput{
		CustomerID:     testCustomerID,
		ProcessorToken: "processor-sandbox-1",
		AchAuthorization: payments.AchAuthorization{
			AgreementVersionID: "agreement-7",
			AcceptedAt:         acceptedAt,
			IPAddress:          testIP,
			UserAgent:          "Flipcash/2.0 (iPhone)",
		},
	}
}

func accountInput() *payments.AccountInput {
	return &payments.AccountInput{CustomerID: testCustomerID, Name: testAccountName, RequesterIPAddress: testIP}
}

func depositAddressInput() *payments.DepositAddressInput {
	return &payments.DepositAddressInput{AccountID: testAccountID, RequesterIPAddress: testIP}
}

func walletTransferInput() *payments.WalletTransferInput {
	return &payments.WalletTransferInput{
		SourceAccountID: testAccountID,
		SourceAsset:     payments.AssetUSD,
		WalletAddress:   testWallet,
		Amount:          "25.50",
		AmountType:      payments.AmountTypeSource,

		RequesterIPAddress: testIP,
	}
}

func withdrawalInput() *payments.WithdrawalInput {
	return &payments.WithdrawalInput{
		SourceAccountID: testAccountID,
		SourceAsset:     payments.AssetUSDC,
		PaymentMethodID: testPaymentMethodID,
		Amount:          "25.50",
		AmountType:      payments.AmountTypeSource,

		RequesterIPAddress: testIP,
	}
}

func TestCreateTransfer_Body(t *testing.T) {
	const (
		compliance = `"compliance":{"requesterIpAddress":"203.0.113.42"}}`
		bank       = `"target":{"paymentMethodId":"` + testPaymentMethodID + `","asset":"usd"}`
		wallet     = `"target":{"address":"` + testWallet + `","network":"solana","asset":"usdc"}`
	)
	source := func(asset string) string {
		return `{"source":{"accountId":"` + testAccountID + `","asset":"` + asset + `"},`
	}
	for _, tc := range []struct {
		name       string
		toWallet   bool
		source     payments.Asset
		amountType payments.AmountType
		execute    bool
		want       string
	}{
		{"usd out of the account", false, payments.AssetUSD, payments.AmountTypeSource, false,
			source("usd") + bank + `,"amount":"25.50","asset":"usd","amountType":"source","execute":false,` + compliance},
		{"usdc out of the account, at once", false, payments.AssetUSDC, payments.AmountTypeSource, true,
			source("usdc") + bank + `,"amount":"25.50","asset":"usdc","amountType":"source","execute":true,` + compliance},
		{"usd into the bank, from usdc", false, payments.AssetUSDC, payments.AmountTypeTarget, false,
			source("usdc") + bank + `,"amount":"25.50","asset":"usd","amountType":"target","execute":false,` + compliance},
		{"usd to a wallet, at once", true, payments.AssetUSD, payments.AmountTypeSource, true,
			source("usd") + wallet + `,"amount":"25.50","asset":"usd","amountType":"source","execute":true,` + compliance},
		{"usdc into a wallet, from usd", true, payments.AssetUSD, payments.AmountTypeTarget, false,
			source("usd") + wallet + `,"amount":"25.50","asset":"usdc","amountType":"target","execute":false,` + compliance},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := newRecorder(t, always(http.StatusOK, minimalTransfer))
			var err error
			if tc.toWallet {
				input := walletTransferInput()
				input.SourceAsset, input.AmountType, input.Execute = tc.source, tc.amountType, tc.execute
				_, err = rec.client(t).CreateWalletTransfer(context.Background(), testIdemKey, input)
			} else {
				input := withdrawalInput()
				input.SourceAsset, input.AmountType, input.Execute = tc.source, tc.amountType, tc.execute
				_, err = rec.client(t).CreateWithdrawal(context.Background(), testIdemKey, input)
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, rec.last(t).body)
		})
	}
}

func TestRequests_HeadersAndSigning(t *testing.T) {
	ctx := context.Background()
	const (
		pageToken        = "eyJsYXN0X2lkIjogImFiYzEyMyJ9+/=="
		bodyOfItsOwnTest = "see TestCreateTransfer_Body"
	)
	for _, tc := range []struct {
		name       string
		call       func(c *payments.Client) error
		status     int
		body       string
		wantMethod string
		wantPath   string
		wantQuery  url.Values
		wantKey    bool
		// wantBody is the body, or bodyOfItsOwnTest.
		wantBody string
	}{
		{
			name: "create account",
			call: func(c *payments.Client) error {
				_, err := c.CreateAccount(ctx, testIdemKey, accountInput())
				return err
			},
			status: http.StatusOK, body: minimalAccount,
			wantMethod: "POST", wantPath: "/platform/v2/accounts", wantKey: true,
			wantBody: `{"owner":"` + testCustomerID + `","name":"` + testAccountName + `","compliance":{"requesterIpAddress":"203.0.113.42"}}`,
		},
		{
			name: "get account",
			call: func(c *payments.Client) error {
				_, err := c.GetAccount(ctx, testAccountID)
				return err
			},
			status: http.StatusOK, body: minimalAccount,
			wantMethod: "GET", wantPath: "/platform/v2/accounts/" + testAccountID,
		},
		{
			name: "list accounts",
			call: func(c *payments.Client) error {
				_, err := c.ListAccounts(ctx, testCustomerID)
				return err
			},
			status: http.StatusOK, body: `{"accounts":[]}`,
			wantMethod: "GET", wantPath: "/platform/v2/accounts", wantQuery: url.Values{"owner": {testCustomerID}},
		},
		{
			name: "get balances",
			call: func(c *payments.Client) error {
				_, err := c.GetBalances(ctx, testAccountID)
				return err
			},
			status: http.StatusOK, body: `{"balances":[]}`,
			wantMethod: "GET", wantPath: "/platform/v2/accounts/" + testAccountID + "/balances",
		},
		{
			name: "create deposit address",
			call: func(c *payments.Client) error {
				_, err := c.CreateDepositAddress(ctx, testIdemKey, depositAddressInput())
				return err
			},
			status: http.StatusCreated, body: minimalAddress,
			wantMethod: "POST", wantPath: "/platform/v2/deposit-destinations", wantKey: true,
			wantBody: `{"accountId":"` + testAccountID + `","type":"crypto","crypto":{"network":"solana"},"compliance":{"requesterIpAddress":"203.0.113.42"}}`,
		},
		{
			name: "get deposit address",
			call: func(c *payments.Client) error {
				_, err := c.GetDepositAddress(ctx, testAccountID, testDepositAddressID)
				return err
			},
			status: http.StatusOK, body: minimalAddress,
			wantMethod: "GET", wantPath: "/platform/v2/deposit-destinations/" + testDepositAddressID,
		},
		{
			name: "list deposit addresses",
			call: func(c *payments.Client) error {
				_, err := c.ListDepositAddresses(ctx, testAccountID)
				return err
			},
			status: http.StatusOK, body: `{"depositDestinations":[]}`,
			wantMethod: "GET", wantPath: "/platform/v2/deposit-destinations",
			wantQuery: url.Values{"accountId": {testAccountID}, "type": {"crypto"}, "network": {"solana"}},
		},
		{
			name: "create payment method",
			call: func(c *payments.Client) error {
				_, err := c.CreatePaymentMethod(ctx, testIdemKey, paymentMethodInput())
				return err
			},
			status: http.StatusCreated, body: minimalPaymentMethod,
			wantMethod: "POST", wantPath: "/platform/v2/payment-methods", wantKey: true,
			wantBody: `{"customerId":"` + testCustomerID + `","paymentRail":"ach","linkProvider":"plaid",` +
				`"plaid":{"type":"processor_token","processorToken":"processor-sandbox-1"},` +
				`"achAuthorization":{"agreementVersionId":"agreement-7","acceptedAt":"2026-12-11T18:00:00Z","ipAddress":"203.0.113.42","userAgent":"Flipcash/2.0 (iPhone)"}}`,
		},
		{
			name: "get payment method",
			call: func(c *payments.Client) error {
				_, err := c.GetPaymentMethod(ctx, testCustomerID, testPaymentMethodID)
				return err
			},
			status: http.StatusOK, body: minimalPaymentMethod,
			wantMethod: "GET", wantPath: "/platform/v2/payment-methods/" + testPaymentMethodID, wantQuery: url.Values{"customerId": {testCustomerID}},
		},
		{
			name: "list payment methods",
			call: func(c *payments.Client) error {
				_, err := c.ListPaymentMethods(ctx, testCustomerID)
				return err
			},
			status: http.StatusOK, body: `{"paymentMethods":[]}`,
			wantMethod: "GET", wantPath: "/platform/v2/payment-methods", wantQuery: url.Values{"customerId": {testCustomerID}},
		},
		{
			name:   "delete payment method",
			call:   func(c *payments.Client) error { return c.DeletePaymentMethod(ctx, testPaymentMethodID) },
			status: http.StatusNoContent,

			wantMethod: "DELETE", wantPath: "/platform/v2/payment-methods/" + testPaymentMethodID,
		},
		{
			name: "create withdrawal",
			call: func(c *payments.Client) error {
				_, err := c.CreateWithdrawal(ctx, testIdemKey, withdrawalInput())
				return err
			},
			status: http.StatusOK, body: minimalTransfer,
			wantMethod: "POST", wantPath: "/platform/v2/transfers", wantKey: true, wantBody: bodyOfItsOwnTest,
		},
		{
			name: "execute transfer",
			call: func(c *payments.Client) error {
				_, err := c.ExecuteTransfer(ctx, testIdemKey, testTransferID, testIP)
				return err
			},
			status: http.StatusOK, body: minimalTransfer,
			wantMethod: "POST", wantPath: "/platform/v2/transfers/" + testTransferID + "/execute", wantKey: true,
			wantBody: `{"compliance":{"requesterIpAddress":"203.0.113.42"}}`,
		},
		{
			name: "get transfer",
			call: func(c *payments.Client) error {
				_, err := c.GetTransfer(ctx, testTransferID)
				return err
			},
			status: http.StatusOK, body: minimalTransfer,
			wantMethod: "GET", wantPath: "/platform/v2/transfers/" + testTransferID,
		},
		{
			name: "list transfers",
			call: func(c *payments.Client) error {
				_, err := c.ListTransfers(ctx, payments.TransferFilter{AccountID: testAccountID})
				return err
			},
			status: http.StatusOK, body: `{"transfers":[]}`,
			wantMethod: "GET", wantPath: "/platform/v2/transfers", wantQuery: url.Values{"accountId": {testAccountID}},
		},
		{
			name: "list transfers with every filter",
			call: func(c *payments.Client) error {
				_, err := c.ListTransfers(ctx, payments.TransferFilter{
					AccountID: testAccountID, Status: payments.TransferStatusProcessing, PageSize: 7, PageToken: pageToken,
				})
				return err
			},
			status: http.StatusOK, body: `{"transfers":[]}`,
			wantMethod: "GET", wantPath: "/platform/v2/transfers",
			wantQuery: url.Values{"accountId": {testAccountID}, "status": {"processing"}, "pageSize": {"7"}, "pageToken": {pageToken}},
		},
		{
			name: "list transfers updated since",
			call: func(c *payments.Client) error {
				since := time.Date(2026, 12, 11, 13, 0, 1, 999_000_000, time.FixedZone("", -5*60*60))
				_, err := c.ListTransfersUpdatedSince(ctx, since, 100, pageToken)
				return err
			},
			status: http.StatusOK, body: `{"transfers":[]}`,
			wantMethod: "GET", wantPath: "/platform/v2/transfers",
			wantQuery: url.Values{"updatedAfter": {"2026-12-11T18:00:01Z"}, "pageSize": {"100"}, "pageToken": {pageToken}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := newRecorder(t, always(tc.status, tc.body))
			require.NoError(t, tc.call(rec.client(t)))
			r := rec.last(t)
			assert.Equal(t, tc.wantMethod, r.method)
			assert.Equal(t, tc.wantPath, r.path)
			if tc.wantQuery == nil {
				tc.wantQuery = url.Values{}
			}
			assert.Equal(t, tc.wantQuery, r.query)
			assert.Equal(t, "application/json", r.header.Get("Accept"))
			if tc.wantKey {
				assert.Equal(t, testIdemKey, r.header.Get("X-Idempotency-Key"))
			} else {
				assert.Empty(t, r.header.Get("X-Idempotency-Key"))
			}
			if tc.wantBody != bodyOfItsOwnTest {
				assert.Equal(t, tc.wantBody, r.body)
			}
			if tc.wantBody != "" {
				assert.Equal(t, "application/json", r.header.Get("Content-Type"))
			} else {
				assert.Empty(t, r.header.Get("Content-Type"))
			}
			// The query string is never part of what is signed.
			assertSigned(t, r, tc.wantMethod+" "+strings.TrimPrefix(rec.URL, "http://")+tc.wantPath)
		})
	}
}

func assertSigned(t *testing.T, r recorded, wantURI string) {
	t.Helper()
	token, ok := strings.CutPrefix(r.header.Get("Authorization"), "Bearer ")
	require.True(t, ok)
	parts := strings.Split(token, ".")
	require.Len(t, parts, 3)
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	require.NoError(t, err)
	assert.True(t, ed25519.Verify(testPrivateKey().Public().(ed25519.PublicKey), []byte(parts[0]+"."+parts[1]), sig))
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	require.NoError(t, err)
	var claims struct {
		URI string `json:"uri"`
		Sub string `json:"sub"`
	}
	require.NoError(t, json.Unmarshal(payload, &claims))
	assert.Equal(t, wantURI, claims.URI)
	assert.Equal(t, testKeyID, claims.Sub)
}

func TestDecoding_PaymentMethods(t *testing.T) {
	createdAt := time.Date(2026, 12, 11, 18, 0, 1, 0, time.UTC)
	for _, tc := range []struct {
		name string
		body string
		want payments.PaymentMethod
	}{
		{
			name: "ach",
			body: `{
			  "paymentMethodId": "` + testPaymentMethodID + `", "customerId": "` + testCustomerID + `", "paymentRail": "ach", "active": true,
			  "createdAt": "2026-12-11T18:00:01Z", "updatedAt": "2026-12-11T18:00:01Z",
			  "ach": {"currency": "usd", "bankName": "First Platypus Bank", "accountType": "checking", "linkProvider": "plaid", "linkStatus": "linked", "accountMask": "0000"}
			}`,
			want: payments.PaymentMethod{
				ID: testPaymentMethodID, CustomerID: testCustomerID, PaymentRail: payments.PaymentRailAch, Active: true,
				CreatedAt: createdAt, UpdatedAt: createdAt,
				Ach: &payments.AchDetails{
					Currency: payments.AssetUSD, BankName: "First Platypus Bank", AccountType: payments.AccountTypeChecking,
					LinkProvider: payments.LinkProviderPlaid, LinkStatus: payments.LinkStatusLinked, AccountMask: "0000",
				},
			},
		},
		{
			name: "ach with values and fields added later",
			body: `{
			  "paymentMethodId": "` + testPaymentMethodID + `", "customerId": "` + testCustomerID + `", "paymentRail": "ach", "active": false,
			  "createdAt": "2026-12-11T18:00:01Z", "updatedAt": "2026-12-11T19:00:01.250Z", "limits": {"daily": "100"},
			  "ach": {"currency": "usd", "bankName": "First Platypus Bank", "accountType": "money_market", "linkProvider": "other", "linkStatus": "paused", "accountMask": "0000", "sameDay": true}
			}`,
			want: payments.PaymentMethod{
				ID: testPaymentMethodID, CustomerID: testCustomerID, PaymentRail: payments.PaymentRailAch,
				CreatedAt: createdAt, UpdatedAt: time.Date(2026, 12, 11, 19, 0, 1, 250_000_000, time.UTC),
				Ach: &payments.AchDetails{
					Currency: payments.AssetUSD, BankName: "First Platypus Bank", AccountType: "money_market",
					LinkProvider: "other", LinkStatus: "paused", AccountMask: "0000",
				},
			},
		},
		{
			name: "another rail",
			body: `{
			  "paymentMethodId": "` + testPaymentMethodID + `", "customerId": "` + testCustomerID + `", "paymentRail": "fedwire", "active": true,
			  "createdAt": "2026-12-11T18:00:01Z", "updatedAt": "2026-12-11T18:00:01Z",
			  "fedwire": {"asset": "usd", "bankName": "ALLY BANK", "accountLast4": "1234", "routingNumber": "124003116"}
			}`,
			want: payments.PaymentMethod{
				ID: testPaymentMethodID, CustomerID: testCustomerID, PaymentRail: "fedwire", Active: true, CreatedAt: createdAt, UpdatedAt: createdAt,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := newRecorder(t, always(http.StatusOK, tc.body)).client(t).GetPaymentMethod(context.Background(), testCustomerID, testPaymentMethodID)
			require.NoError(t, err)
			assert.Equal(t, &tc.want, got)
		})
	}
}

// The transfers in the public reference's examples, whose transfer IDs do not
// all match the pattern it gives for them.
const (
	onchainQuotedExample = `{
	  "transferId": "transfer_af2937b0-9846-4fe7-bfe9-ccc22d935114", "status": "quoted",
	  "source": {"accountId": "account_af2937b0-9846-4fe7-bfe9-ccc22d935114", "asset": "usd"},
	  "target": {"address": "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913", "network": "base", "asset": "usdc"},
	  "sourceAmount": "103.50", "sourceAsset": "usd", "targetAmount": "100.00", "targetAsset": "usdc",
	  "exchangeRate": {"sourceAsset": "usd", "targetAsset": "usdc", "rate": "1"},
	  "fees": [{"type": "bank", "amount": "2.50", "asset": "usd"}, {"type": "conversion", "amount": "1.00", "asset": "usd"}],
	  "expiresAt": "2023-10-08T14:45:00Z", "createdAt": "2023-10-08T14:30:00Z", "updatedAt": "2023-10-08T14:30:00Z",
	  "metadata": {"invoiceId": "12345", "reference": "Payment for invoice #12345"}
	}`
	estimatedQuoteExample = `{
	  "transferId": "transfer_bf3948c1-ab57-5gf8-cde3-ddd33e046225", "status": "quoted",
	  "source": {"accountId": "account_af2937b0-9846-4fe7-bfe9-ccc22d935114", "asset": "usdc"},
	  "target": {"accountId": "account_bf3948c1-ab57-5af8-cde3-ddd33e046225", "asset": "eur"},
	  "sourceAmount": "100.00", "sourceAsset": "usdc",
	  "estimate": {
	    "exchangeRate": {"sourceAsset": "usdc", "targetAsset": "eur", "rate": "0.85"}, "targetAmount": "85.00", "targetAsset": "eur",
	    "fees": [{"type": "conversion", "amount": "0.01", "asset": "usdc"}], "estimatedAt": "2023-10-08T14:30:00Z"
	  },
	  "expiresAt": "2023-10-08T14:30:10Z", "createdAt": "2023-10-08T14:30:00Z", "updatedAt": "2023-10-08T14:30:00Z"
	}`
	estimatedCompletedExample = `{
	  "transferId": "transfer_bf3948c1-ab57-5gf8-cde3-ddd33e046225", "status": "completed",
	  "source": {"accountId": "account_af2937b0-9846-4fe7-bfe9-ccc22d935114", "asset": "usdc"},
	  "target": {"accountId": "account_bf3948c1-ab57-5af8-cde3-ddd33e046225", "asset": "eur"},
	  "sourceAmount": "100.00", "sourceAsset": "usdc", "targetAmount": "85.02", "targetAsset": "eur",
	  "exchangeRate": {"sourceAsset": "usdc", "targetAsset": "eur", "rate": "0.8502"},
	  "fees": [{"type": "conversion", "amount": "0.01", "asset": "usdc"}],
	  "estimate": {
	    "exchangeRate": {"sourceAsset": "usdc", "targetAsset": "eur", "rate": "0.85"}, "targetAmount": "85.00", "targetAsset": "eur",
	    "fees": [{"type": "conversion", "amount": "0.01", "asset": "usdc"}], "estimatedAt": "2023-10-08T14:30:00Z"
	  },
	  "completedAt": "2023-10-08T14:31:05Z", "createdAt": "2023-10-08T14:30:00Z", "updatedAt": "2023-10-08T14:31:05Z"
	}`
)

func ptr[T any](v T) *T { return &v }

func exampleTransfers() (onchainQuoted, estimatedQuote, estimatedCompleted payments.Transfer) {
	createdAt := time.Date(2023, 10, 8, 14, 30, 0, 0, time.UTC)
	onchainQuoted = payments.Transfer{
		ID: "transfer_af2937b0-9846-4fe7-bfe9-ccc22d935114", Status: payments.TransferStatusQuoted,
		Source:       payments.TransferParty{AccountID: "account_af2937b0-9846-4fe7-bfe9-ccc22d935114", Asset: payments.AssetUSD},
		Target:       payments.TransferParty{Asset: payments.AssetUSDC},
		SourceAmount: "103.50", SourceAsset: payments.AssetUSD, TargetAmount: "100.00", TargetAsset: payments.AssetUSDC,
		ExchangeRate: &payments.ExchangeRate{SourceAsset: payments.AssetUSD, TargetAsset: payments.AssetUSDC, Rate: "1"},
		Fees: []payments.Fee{
			{Type: payments.FeeTypeBank, Amount: "2.50", Asset: payments.AssetUSD},
			{Type: payments.FeeTypeConversion, Amount: "1.00", Asset: payments.AssetUSD},
		},
		ExpiresAt: ptr(createdAt.Add(15 * time.Minute)), CreatedAt: createdAt, UpdatedAt: createdAt,
	}
	fees := []payments.Fee{{Type: payments.FeeTypeConversion, Amount: "0.01", Asset: payments.AssetUSDC}}
	estimatedQuote = payments.Transfer{
		ID: "transfer_bf3948c1-ab57-5gf8-cde3-ddd33e046225", Status: payments.TransferStatusQuoted,
		Source:       payments.TransferParty{AccountID: "account_af2937b0-9846-4fe7-bfe9-ccc22d935114", Asset: payments.AssetUSDC},
		Target:       payments.TransferParty{AccountID: "account_bf3948c1-ab57-5af8-cde3-ddd33e046225", Asset: "eur"},
		SourceAmount: "100.00", SourceAsset: payments.AssetUSDC,
		Estimate: &payments.Estimate{
			TargetAmount: "85.00", TargetAsset: "eur",
			ExchangeRate: &payments.ExchangeRate{SourceAsset: payments.AssetUSDC, TargetAsset: "eur", Rate: "0.85"},
			Fees:         fees, EstimatedAt: createdAt,
		},
		ExpiresAt: ptr(createdAt.Add(10 * time.Second)), CreatedAt: createdAt, UpdatedAt: createdAt,
	}
	estimatedCompleted = estimatedQuote
	estimatedCompleted.Status = payments.TransferStatusCompleted
	estimatedCompleted.TargetAmount, estimatedCompleted.TargetAsset = "85.02", "eur"
	estimatedCompleted.ExchangeRate = &payments.ExchangeRate{SourceAsset: payments.AssetUSDC, TargetAsset: "eur", Rate: "0.8502"}
	estimatedCompleted.Fees = fees
	estimatedCompleted.ExpiresAt = nil
	estimatedCompleted.CompletedAt = ptr(createdAt.Add(65 * time.Second))
	estimatedCompleted.UpdatedAt = createdAt.Add(65 * time.Second)
	return onchainQuoted, estimatedQuote, estimatedCompleted
}

func TestDecoding_Transfers(t *testing.T) {
	onchainQuoted, estimatedQuote, estimatedCompleted := exampleTransfers()
	for _, tc := range []struct {
		name string
		body string
		want payments.Transfer
	}{
		{"priced quote to an onchain address", onchainQuotedExample, onchainQuoted},
		{"estimated quote", estimatedQuoteExample, estimatedQuote},
		{"completed, with its estimate", estimatedCompletedExample, estimatedCompleted},
		{
			name: "quote of what the bank is to receive",
			body: `{
			  "transferId": "` + testTransferID + `", "status": "quoted",
			  "source": {"accountId": "` + testAccountID + `", "asset": "usdc"}, "target": {"paymentMethodId": "` + testPaymentMethodID + `", "asset": "usd"},
			  "targetAmount": "10", "targetAsset": "usd", "createdAt": "2023-10-08T14:30:00Z", "updatedAt": "2023-10-08T14:30:00Z"
			}`,
			want: payments.Transfer{
				ID: testTransferID, Status: payments.TransferStatusQuoted,
				Source:       payments.TransferParty{AccountID: testAccountID, Asset: payments.AssetUSDC},
				Target:       payments.TransferParty{PaymentMethodID: testPaymentMethodID, Asset: payments.AssetUSD},
				TargetAmount: "10", TargetAsset: payments.AssetUSD, CreatedAt: onchainQuoted.CreatedAt, UpdatedAt: onchainQuoted.CreatedAt,
			},
		},
		{
			name: "returned withdrawal",
			body: `{
			  "transferId": "` + testTransferID + `", "status": "completed",
			  "source": {"paymentMethodId": "` + testPaymentMethodID + `", "asset": "usd"}, "target": {"accountId": "` + testAccountID + `", "asset": "usd"},
			  "createdAt": "2023-10-08T14:30:00Z", "updatedAt": "2023-10-08T14:30:00Z",
			  "details": {"achReturnOf": {"transferId": "transfer_af2937b0-9846-4fe7-bfe9-ccc22d935114", "returnCode": "R23", "returnReason": "Credit Entry Refused by Receiver", "addenda": {}}}
			}`,
			want: payments.Transfer{
				ID: testTransferID, Status: payments.TransferStatusCompleted,
				Source:    payments.TransferParty{PaymentMethodID: testPaymentMethodID, Asset: payments.AssetUSD},
				Target:    payments.TransferParty{AccountID: testAccountID, Asset: payments.AssetUSD},
				CreatedAt: onchainQuoted.CreatedAt, UpdatedAt: onchainQuoted.CreatedAt,
				Details: payments.TransferDetails{AchReturn: &payments.AchReturn{
					TransferID: onchainQuoted.ID, Code: "R23", Reason: "Credit Entry Refused by Receiver",
				}},
			},
		},
		{
			name: "deposit",
			body: `{
			  "transferId": "` + testTransferID + `", "status": "completed",
			  "source": {"address": "` + testWallet + `", "network": "solana", "asset": "usdc"}, "target": {"accountId": "` + testAccountID + `", "asset": "usdc"},
			  "createdAt": "2023-10-08T14:30:00Z", "updatedAt": "2023-10-08T14:30:00Z",
			  "details": {"depositDestination": {"id": "` + testDepositAddressID + `"}, "onchainTransactions": [{"network": "solana", "transactionHash": "5h6x"}], "travelRule": {"status": "completed"}}
			}`,
			want: payments.Transfer{
				ID: testTransferID, Status: payments.TransferStatusCompleted,
				Source:    payments.TransferParty{Asset: payments.AssetUSDC},
				Target:    payments.TransferParty{AccountID: testAccountID, Asset: payments.AssetUSDC},
				CreatedAt: onchainQuoted.CreatedAt, UpdatedAt: onchainQuoted.CreatedAt,
				Details: payments.TransferDetails{OnchainTransactions: []payments.OnchainTransaction{{Network: "solana", Hash: "5h6x"}}},
			},
		},
		{
			name: "failed withdrawal, with values and fields added later",
			body: `{
			  "transferId": "` + testTransferID + `", "status": "failed",
			  "source": {"accountId": "` + testAccountID + `", "asset": "usd"}, "target": {"paymentMethodId": "` + testPaymentMethodID + `", "asset": "usd"},
			  "sourceAmount": "50", "sourceAsset": "usd", "targetAmount": "50", "targetAsset": "usd", "fees": [],
			  "executedAt": "2023-10-08T14:30:00Z", "createdAt": "2023-10-08T14:30:00Z", "updatedAt": "2023-10-08T14:30:00Z",
			  "failureReason": "The bank said no.", "retryAfter": 5,
			  "failureDetails": {"failureCode": "bank_closed", "failureMessage": "The bank said no.", "failureLink": "https://docs.cdp.coinbase.com/", "hint": {}}
			}`,
			want: payments.Transfer{
				ID: testTransferID, Status: payments.TransferStatusFailed,
				Source:       payments.TransferParty{AccountID: testAccountID, Asset: payments.AssetUSD},
				Target:       payments.TransferParty{PaymentMethodID: testPaymentMethodID, Asset: payments.AssetUSD},
				SourceAmount: "50", SourceAsset: payments.AssetUSD, TargetAmount: "50", TargetAsset: payments.AssetUSD,
				Fees:       []payments.Fee{},
				ExecutedAt: ptr(onchainQuoted.CreatedAt), CreatedAt: onchainQuoted.CreatedAt, UpdatedAt: onchainQuoted.CreatedAt,
				FailureDetails: &payments.FailureDetails{Code: "bank_closed", Message: "The bank said no."},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := newRecorder(t, always(http.StatusOK, tc.body)).client(t).GetTransfer(context.Background(), testTransferID)
			require.NoError(t, err)
			assert.Equal(t, &tc.want, got)
		})
	}
}

// Every kind of source and target the public reference has, and some it does
// not, decode without error, and only Flipcash's customers' own are kept.
func TestDecoding_TransferPartiesOfEveryKind(t *testing.T) {
	for party, want := range map[string]payments.TransferParty{
		`{"accountId":"` + testAccountID + `","asset":"usdc"}`:                                                                               {AccountID: testAccountID, Asset: payments.AssetUSDC},
		`{"paymentMethodId":"` + testPaymentMethodID + `","asset":"usd"}`:                                                                    {PaymentMethodID: testPaymentMethodID, Asset: payments.AssetUSD},
		`{"address":"0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913","network":"base","destinationTag":"7","asset":"usdc"}`:                      {Asset: payments.AssetUSDC},
		`{"email":"recipient@example.com","asset":"usd"}`:                                                                                    {Asset: payments.AssetUSD},
		`{"currency":"usd","companyName":"Acme Corp","companyEntryDescription":"PAYROLL","individualIdentificationNumber":"JANE DOE"}`:       {},
		`{"currency":"usd","omad":"20240101MMQFMP2P000001","accountNumber":"","originatorName":"","originatorToBeneficiary":["Invoice 12"]}`: {},
		`{"somethingNew":{"nested":true}}`: {},
		`{}`:                               {},
		`null`:                             {},
	} {
		t.Run(party, func(t *testing.T) {
			body := `{"transferId":"` + testTransferID + `","status":"completed","source":` + party + `,"target":` + party + `}`
			got, err := newRecorder(t, always(http.StatusOK, body)).client(t).GetTransfer(context.Background(), testTransferID)
			require.NoError(t, err)
			assert.Equal(t, want, got.Source)
			assert.Equal(t, want, got.Target)
		})
	}
}

func TestListTransfers_Page(t *testing.T) {
	onchainQuoted, _, estimatedCompleted := exampleTransfers()
	rec := newRecorder(t, always(http.StatusOK, `{"transfers":[`+onchainQuotedExample+`,`+estimatedCompletedExample+`],"nextPageToken":"more=="}`))
	page, err := rec.client(t).ListTransfers(context.Background(), payments.TransferFilter{AccountID: testAccountID})
	require.NoError(t, err)
	assert.Equal(t, &payments.TransferPage{
		Transfers:     []payments.Transfer{onchainQuoted, estimatedCompleted},
		NextPageToken: "more==",
	}, page)
	assert.Len(t, rec.all(), 1, "one call reads one page")

	rec = newRecorder(t, always(http.StatusOK, `{"transfers":[]}`))
	page, err = rec.client(t).ListTransfers(context.Background(), payments.TransferFilter{AccountID: testAccountID})
	require.NoError(t, err)
	assert.Empty(t, page.Transfers)
	assert.Empty(t, page.NextPageToken)
}

func listedPaymentMethod(n int) (id, body string) {
	id = fmt.Sprintf("paymentMethod_00000000-0000-4000-8000-%012x", n)
	return id, `{"paymentMethodId":"` + id + `","customerId":"` + testCustomerID + `","paymentRail":"ach","active":false}`
}

func TestListPaymentMethods_FollowsEveryPage(t *testing.T) {
	var ids []string
	var bodies []string
	for n := range 4 {
		id, body := listedPaymentMethod(n)
		ids = append(ids, id)
		bodies = append(bodies, body)
	}
	pages := []string{
		`{"paymentMethods":[` + bodies[0] + `,` + bodies[1] + `],"nextPageToken":"a+/="}`,
		`{"paymentMethods":[],"nextPageToken":"b"}`,
		`{"paymentMethods":[` + bodies[2] + `,` + bodies[3] + `],"nextPageToken":""}`,
	}
	rec := newRecorder(t, func(n int) (int, string) { return http.StatusOK, pages[n] })
	methods, err := rec.client(t).ListPaymentMethods(context.Background(), testCustomerID)
	require.NoError(t, err)
	var got []string
	for _, method := range methods {
		got = append(got, method.ID)
	}
	assert.Equal(t, ids, got)

	var queries []url.Values
	for _, r := range rec.all() {
		queries = append(queries, r.query)
	}
	assert.Equal(t, []url.Values{
		{"customerId": {testCustomerID}},
		{"customerId": {testCustomerID}, "pageToken": {"a+/="}},
		{"customerId": {testCustomerID}, "pageToken": {"b"}},
	}, queries)
}

func TestListPaymentMethods_NeverPartial(t *testing.T) {
	_, first := listedPaymentMethod(1)
	firstPage := `{"paymentMethods":[` + first + `],"nextPageToken":"a"}`
	for _, tc := range []struct {
		name         string
		answer       func(n int) (int, string)
		wantRequests int
		malformed    bool
	}{
		{
			name: "a later page fails",
			answer: func(n int) (int, string) {
				if n == 0 {
					return http.StatusOK, firstPage
				}
				return http.StatusServiceUnavailable, ""
			},
			wantRequests: 2,
		},
		{
			name:         "a token that repeats at once",
			answer:       always(http.StatusOK, firstPage),
			wantRequests: 2, malformed: true,
		},
		{
			name: "a token that comes round again",
			answer: func(n int) (int, string) {
				return http.StatusOK, fmt.Sprintf(`{"paymentMethods":[],"nextPageToken":"t%d"}`, n%3)
			},
			wantRequests: 4, malformed: true,
		},
		{
			name: "pages without end",
			answer: func(n int) (int, string) {
				return http.StatusOK, fmt.Sprintf(`{"paymentMethods":[],"nextPageToken":"t%d"}`, n)
			},
			wantRequests: 50, malformed: true,
		},
		{
			name:         "no list",
			answer:       always(http.StatusOK, `{"payment_methods":[]}`),
			wantRequests: 1, malformed: true,
		},
		{
			name:         "a payment method with no id",
			answer:       always(http.StatusOK, `{"paymentMethods":[{"customerId":"`+testCustomerID+`"}]}`),
			wantRequests: 1, malformed: true,
		},
		{
			name:         "Flipcash's own payment methods",
			answer:       always(http.StatusOK, `{"paymentMethods":[`+first+`,{"paymentMethodId":"`+testPaymentMethodID+`","paymentRail":"fedwire","active":true}]}`),
			wantRequests: 1, malformed: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := newRecorder(t, tc.answer)
			methods, err := rec.client(t).ListPaymentMethods(context.Background(), testCustomerID)
			require.Error(t, err)
			assert.Nil(t, methods)
			if tc.malformed {
				assert.ErrorIs(t, err, cdp.ErrMalformedResponse)
			}
			assert.Len(t, rec.all(), tc.wantRequests)
		})
	}
}

// Every list reads null as no items, as Coinbase may write an empty one, and
// refuses a page without the list, which says nothing of what there is.
func TestLists_NullAndMissing(t *testing.T) {
	ctx := context.Background()
	for items, list := range map[string]func(c *payments.Client) (int, error){
		"accounts": func(c *payments.Client) (int, error) {
			l, err := c.ListAccounts(ctx, testCustomerID)
			return len(l), err
		},
		"balances": func(c *payments.Client) (int, error) { l, err := c.GetBalances(ctx, testAccountID); return len(l), err },
		"depositDestinations": func(c *payments.Client) (int, error) {
			l, err := c.ListDepositAddresses(ctx, testAccountID)
			return len(l), err
		},
		"paymentMethods": func(c *payments.Client) (int, error) {
			l, err := c.ListPaymentMethods(ctx, testCustomerID)
			return len(l), err
		},
		"transfers": func(c *payments.Client) (int, error) {
			page, err := c.ListTransfers(ctx, payments.TransferFilter{AccountID: testAccountID})
			if err != nil {
				return 0, err
			}
			return len(page.Transfers), nil
		},
	} {
		t.Run(items, func(t *testing.T) {
			n, err := list(newRecorder(t, always(http.StatusOK, `{"`+items+`":null}`)).client(t))
			require.NoError(t, err)
			assert.Zero(t, n)

			for _, body := range []string{`{}`, `null`, `[]`, `{"data":[]}`, `{"` + items + `":{}}`, `{"` + items + `":[{}]}`, `{"` + items + `":[null]}`, `{"` + items + `":[],"nextPageToken":7}`} {
				_, err = list(newRecorder(t, always(http.StatusOK, body)).client(t))
				assert.ErrorIs(t, err, cdp.ErrMalformedResponse, body)
			}
		})
	}
}

func TestListAccounts_RefusesAnotherCustomers(t *testing.T) {
	for _, owner := range []string{otherCustomerID, "entity_af2937b0-9846-4fe7-bfe9-ccc22d935114", ""} {
		body := `{"accounts":[` + minimalAccount + `,` + strings.ReplaceAll(minimalAccount, testCustomerID, owner) + `]}`
		accounts, err := newRecorder(t, always(http.StatusOK, body)).client(t).ListAccounts(context.Background(), testCustomerID)
		require.ErrorIs(t, err, cdp.ErrMalformedResponse)
		assert.Nil(t, accounts)
	}
}

func TestGetBalances(t *testing.T) {
	balance := func(symbol, amount string) string {
		return `{"asset":{"symbol":"` + symbol + `","type":"crypto","name":"An asset","decimals":6},"amount":` + amount + `}`
	}
	get := func(t *testing.T, balances ...string) ([]payments.Balance, error) {
		body := `{"balances":[` + strings.Join(balances, ",") + `]}`
		return newRecorder(t, always(http.StatusOK, body)).client(t).GetBalances(context.Background(), testAccountID)
	}

	got, err := get(t,
		balance("USDC", `{"USDC":{"available":"90.5","total":"100"}}`),
		balance("usd", `{"usd":{"available":"0","total":"0.00"}}`),
		balance("BTC", `{"usd":{"available":"252705.4","total":"303246.48"},"btc":{"available":"2.5","total":"3.0"},"eur":{"available":"1","total":"1"}}`),
		balance("eurc", `{"EURC":{"available":"-1.25","total":"0"}}`),
	)
	require.NoError(t, err)
	assert.Equal(t, []payments.Balance{
		{Asset: payments.AssetUSDC, Available: "90.5", Total: "100"},
		{Asset: payments.AssetUSD, Available: "0", Total: "0.00"},
		{Asset: "btc", Available: "2.5", Total: "3.0"},
		{Asset: "eurc", Available: "-1.25", Total: "0"},
	}, got)

	good := balance("usd", `{"usd":{"available":"1","total":"1"}}`)
	for name, bad := range map[string]string{
		"no symbol":                 balance("", `{"":{"available":"1","total":"1"}}`),
		"no amounts":                balance("usdc", `{}`),
		"an amount of another only": balance("usdc", `{"usd":{"available":"1","total":"1"}}`),
		"no available":              balance("usdc", `{"usdc":{"total":"1"}}`),
		"no total":                  balance("usdc", `{"usdc":{"available":"1"}}`),
		"not a decimal":             balance("usdc", `{"usdc":{"available":"1e3","total":"1000"}}`),
		"a number":                  balance("usdc", `{"usdc":{"available":1,"total":1}}`),
	} {
		t.Run(name, func(t *testing.T) {
			got, err := get(t, good, bad)
			require.ErrorIs(t, err, cdp.ErrMalformedResponse)
			assert.Nil(t, got)
		})
	}
}

// A wrong deposit address loses a user's money, so one that is not exactly what
// was asked for is refused, whichever call returns it.
func TestDepositAddresses_OnlyTheAccountsOwnOnSolana(t *testing.T) {
	ctx := context.Background()
	create := func(body string) ([]payments.DepositAddress, error) {
		address, err := newRecorder(t, always(http.StatusCreated, body)).client(t).CreateDepositAddress(ctx, testIdemKey, depositAddressInput())
		if err != nil {
			return nil, err
		}
		return []payments.DepositAddress{*address}, nil
	}
	get := func(body string) ([]payments.DepositAddress, error) {
		address, err := newRecorder(t, always(http.StatusOK, body)).client(t).GetDepositAddress(ctx, testAccountID, testDepositAddressID)
		if err != nil {
			return nil, err
		}
		return []payments.DepositAddress{*address}, nil
	}
	list := func(bodies ...string) ([]payments.DepositAddress, error) {
		body := `{"depositDestinations":[` + strings.Join(bodies, ",") + `]}`
		return newRecorder(t, always(http.StatusOK, body)).client(t).ListDepositAddresses(ctx, testAccountID)
	}

	createdAt := time.Date(2026, 12, 11, 18, 0, 1, 0, time.UTC)
	want := []payments.DepositAddress{{
		ID: testDepositAddressID, AccountID: testAccountID, Address: testWallet, Status: payments.DepositAddressStatusActive,
		CreatedAt: createdAt, UpdatedAt: createdAt,
	}}
	for name, call := range map[string]func() ([]payments.DepositAddress, error){
		"create": func() ([]payments.DepositAddress, error) { return create(minimalAddress) },
		"get":    func() ([]payments.DepositAddress, error) { return get(minimalAddress) },
		"list":   func() ([]payments.DepositAddress, error) { return list(minimalAddress) },
	} {
		got, err := call()
		require.NoError(t, err, name)
		assert.Equal(t, want, got, name)
	}

	for name, change := range map[string][2]string{
		"no id":                  {testDepositAddressID, ""},
		"another account's":      {testAccountID, "account_00000000-0000-4000-8000-000000000009"},
		"another network":        {`"solana"`, `"base"`},
		"no network":             {`"network":"solana",`, ``},
		"an ethereum address":    {testWallet, ethereumAddress},
		"no address":             {testWallet, ""},
		"not base58":             {testWallet, "0" + testWallet[1:]},
		"an address cut short":   {testWallet, testWallet[:len(testWallet)-2]},
		"a transaction, 64 long": {testWallet, testWallet + testWallet},
	} {
		t.Run(name, func(t *testing.T) {
			bad := strings.Replace(minimalAddress, change[0], change[1], 1)
			require.NotEqual(t, minimalAddress, bad)
			_, err := create(bad)
			assert.ErrorIs(t, err, cdp.ErrMalformedResponse)
			_, err = get(bad)
			assert.ErrorIs(t, err, cdp.ErrMalformedResponse)
			got, err := list(minimalAddress, bad)
			assert.ErrorIs(t, err, cdp.ErrMalformedResponse)
			assert.Nil(t, got)
		})
	}

	// With a conversion set, it is refused where one address was asked for, and
	// left out of a list, which would otherwise never be read again.
	converting := strings.Replace(minimalAddress, `"status"`, `"target":{"accountId":"`+testAccountID+`","asset":"usd"},"status"`, 1)
	_, err := create(converting)
	assert.ErrorIs(t, err, cdp.ErrMalformedResponse)
	_, err = get(converting)
	assert.ErrorIs(t, err, cdp.ErrMalformedResponse)
	got, err := list(converting, minimalAddress)
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestErrors_Mapping(t *testing.T) {
	ctx := context.Background()
	createMethod := func(c *payments.Client) error {
		_, err := c.CreatePaymentMethod(ctx, testIdemKey, paymentMethodInput())
		return err
	}
	withdraw := func(c *payments.Client) error {
		_, err := c.CreateWithdrawal(ctx, testIdemKey, withdrawalInput())
		return err
	}
	execute := func(c *payments.Client) error {
		_, err := c.ExecuteTransfer(ctx, testIdemKey, testTransferID, testIP)
		return err
	}
	createAccount := func(c *payments.Client) error {
		_, err := c.CreateAccount(ctx, testIdemKey, accountInput())
		return err
	}
	balances := func(c *payments.Client) error {
		_, err := c.GetBalances(ctx, testAccountID)
		return err
	}
	get := func(c *payments.Client) error {
		_, err := c.GetTransfer(ctx, testTransferID)
		return err
	}

	for _, tc := range []struct {
		name      string
		call      func(c *payments.Client) error
		status    int
		errorType cdp.ErrorType
		client    bool
		retryable bool
		// created is MayHaveCreatedPaymentMethod, which only a create's error
		// is really asked.
		created bool
	}{
		{"malformed request", createMethod, 400, cdp.ErrorTypeInvalidRequest, true, false, false},
		{"processor tokens not enabled", createMethod, 403, payments.ErrorTypeLinkProviderNotEnabled, true, false, false},
		{"unknown customer", createMethod, 404, cdp.ErrorTypeNotFound, true, false, false},
		{"processor token rejected", createMethod, 422, payments.ErrorTypeProcessorTokenRejected, true, false, false},
		{"unsupported account", createMethod, 422, payments.ErrorTypeUnsupportedAccount, true, false, false},
		{"account failed verification", createMethod, 422, payments.ErrorTypeAccountVerificationFailed, true, false, false},
		{"idempotency key reused", createMethod, 422, cdp.ErrorTypeIdempotency, true, false, false},
		{"service unavailable", createMethod, 503, cdp.ErrorTypeServiceUnavailable, false, true, true},
		{"rate limited", createMethod, 429, cdp.ErrorTypeRateLimitExceeded, false, true, false},
		{"processor token used already", createMethod, 409, cdp.ErrorTypeAlreadyExists, true, false, true},
		{"internal", createMethod, 500, "internal_server_error", false, true, true},
		{"a proxy's page", createMethod, 502, "", false, true, true},
		{"a success that is not the documented one", createMethod, 202, "", false, false, true},
		{"account name taken", createAccount, 409, cdp.ErrorTypeAlreadyExists, true, false, true},
		{"customer may not hold an account", createAccount, 403, payments.ErrorTypeCustomerNotAuthorized, true, false, false},
		{"account still being set up", balances, 409, payments.ErrorTypeAccountNotReady, true, false, true},
		{"customer lost a capability", withdraw, 403, payments.ErrorTypeCustomerNotAuthorized, true, false, false},
		{"not enough money", withdraw, 400, payments.ErrorTypeInsufficientBalance, true, false, false},
		{"amount too small", withdraw, 400, payments.ErrorTypeTransferAmountInvalid, true, false, false},
		{"quote expired", execute, 400, payments.ErrorTypeTransferQuoteExpired, true, false, false},
		{"unauthorized", execute, 401, cdp.ErrorTypeUnauthorized, true, false, false},
		{"unknown transfer", get, 404, cdp.ErrorTypeNotFound, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := "<html>" + tc.name + "</html>"
			if tc.errorType != "" {
				body = `{"errorType":"` + string(tc.errorType) + `","errorMessage":"a message","correlationId":"a58f-IAD","unauthorizedCapabilities":["transferFiat"]}`
			}
			err := tc.call(newRecorder(t, always(tc.status, body)).client(t))
			e, ok := cdp.AsError(err)
			require.True(t, ok, "%v", err)
			assert.Equal(t, tc.status, e.StatusCode)
			assert.Equal(t, tc.errorType, e.Type)
			assert.True(t, cdp.HasType(err, tc.errorType))
			assert.Equal(t, tc.errorType == cdp.ErrorTypeNotFound, cdp.IsNotFound(err))
			assert.Equal(t, tc.client, cdp.IsClientError(err))
			assert.Equal(t, tc.retryable, cdp.IsRetryable(err))
			assert.Equal(t, tc.created, payments.MayHaveCreatedPaymentMethod(err))

			want := fmt.Sprintf("cdp payments: http %d", tc.status)
			if tc.errorType != "" {
				want += " " + string(tc.errorType) + " (correlation id a58f-IAD)"
				assert.Equal(t, "a message", e.Message)
			}
			assert.EqualError(t, err, want)
		})
	}
}

func TestMayHaveCreatedPaymentMethod_WithNoAnswer(t *testing.T) {
	assert.False(t, payments.MayHaveCreatedPaymentMethod(nil))

	// The caller gives up after Coinbase has the request: not retryable, and
	// yet the payment method may exist.
	ctx, cancel := context.WithCancel(context.Background())
	rec := newRecorder(t, func(int) (int, string) {
		cancel()
		time.Sleep(10 * time.Millisecond)
		return http.StatusCreated, minimalPaymentMethod
	})
	_, err := rec.client(t).CreatePaymentMethod(ctx, testIdemKey, paymentMethodInput())
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, cdp.IsRetryable(err))
	assert.True(t, payments.MayHaveCreatedPaymentMethod(err))

	// A success that cannot be read.
	_, err = newRecorder(t, always(http.StatusCreated, `{}`)).client(t).CreatePaymentMethod(context.Background(), testIdemKey, paymentMethodInput())
	require.ErrorIs(t, err, cdp.ErrMalformedResponse)
	assert.True(t, payments.MayHaveCreatedPaymentMethod(err))
}

func TestErrors_MalformedSuccess(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		body string
		call func(c *payments.Client) error
	}{
		"payment method is not json": {`{"paymentMethodId":`, func(c *payments.Client) error {
			_, err := c.GetPaymentMethod(ctx, testCustomerID, testPaymentMethodID)
			return err
		}},
		"payment method has no id": {`{"id":"x"}`, func(c *payments.Client) error {
			_, err := c.GetPaymentMethod(ctx, testCustomerID, testPaymentMethodID)
			return err
		}},
		"payment method is another customer's": {strings.ReplaceAll(minimalPaymentMethod, testCustomerID, otherCustomerID), func(c *payments.Client) error {
			_, err := c.GetPaymentMethod(ctx, testCustomerID, testPaymentMethodID)
			return err
		}},
		"account has no id": {`{}`, func(c *payments.Client) error { _, err := c.GetAccount(ctx, testAccountID); return err }},
		"created account is another customer's": {strings.ReplaceAll(minimalAccount, testCustomerID, otherCustomerID), func(c *payments.Client) error {
			_, err := c.CreateAccount(ctx, testIdemKey, accountInput())
			return err
		}},
		"transfer is of another shape": {`{"transferId":7}`, func(c *payments.Client) error { _, err := c.GetTransfer(ctx, testTransferID); return err }},
		"transfer has no id":           {`{}`, func(c *payments.Client) error { _, err := c.GetTransfer(ctx, testTransferID); return err }},
		"a listed transfer has no id": {`{"transfers":[{"status":"quoted"}]}`, func(c *payments.Client) error {
			_, err := c.ListTransfers(ctx, payments.TransferFilter{AccountID: testAccountID})
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.call(newRecorder(t, always(http.StatusOK, tc.body)).client(t))
			require.ErrorIs(t, err, cdp.ErrMalformedResponse)
			assert.True(t, cdp.IsRetryable(err))
		})
	}
}

func TestErrors_RefusedBeforeSending(t *testing.T) {
	rec := newRecorder(t, always(http.StatusOK, minimalTransfer))
	client := rec.client(t)
	ctx := context.Background()

	createMethod := func(change func(*payments.PaymentMethodInput)) func() error {
		return func() error {
			input := paymentMethodInput()
			change(input)
			_, err := client.CreatePaymentMethod(ctx, testIdemKey, input)
			return err
		}
	}
	withdraw := func(change func(*payments.WithdrawalInput)) func() error {
		return func() error {
			input := withdrawalInput()
			change(input)
			_, err := client.CreateWithdrawal(ctx, testIdemKey, input)
			return err
		}
	}
	account := func(change func(*payments.AccountInput)) func() error {
		return func() error {
			input := accountInput()
			change(input)
			_, err := client.CreateAccount(ctx, testIdemKey, input)
			return err
		}
	}
	toWallet := func(address string) func() error {
		return func() error {
			input := walletTransferInput()
			input.WalletAddress = address
			_, err := client.CreateWalletTransfer(ctx, testIdemKey, input)
			return err
		}
	}
	amount := func(amount string) func() error {
		return withdraw(func(in *payments.WithdrawalInput) { in.Amount = amount })
	}

	for name, call := range map[string]func() error{
		"create method, no key": func() error { _, err := client.CreatePaymentMethod(ctx, "", paymentMethodInput()); return err },
		"create method, uppercase key": func() error {
			_, err := client.CreatePaymentMethod(ctx, strings.ToUpper(testIdemKey), paymentMethodInput())
			return err
		},
		"create method, uuid v1 key": func() error {
			_, err := client.CreatePaymentMethod(ctx, "6ba7b810-9dad-11d1-80b4-00c04fd430c8", paymentMethodInput())
			return err
		},
		"create method, nil input":         func() error { _, err := client.CreatePaymentMethod(ctx, testIdemKey, nil); return err },
		"create method, no customer":       createMethod(func(in *payments.PaymentMethodInput) { in.CustomerID = "" }),
		"create method, bad customer":      createMethod(func(in *payments.PaymentMethodInput) { in.CustomerID = "customer_1" }),
		"create method, no token":          createMethod(func(in *payments.PaymentMethodInput) { in.ProcessorToken = "" }),
		"create method, blank token":       createMethod(func(in *payments.PaymentMethodInput) { in.ProcessorToken = " " }),
		"create method, no agreement":      createMethod(func(in *payments.PaymentMethodInput) { in.AchAuthorization.AgreementVersionID = "" }),
		"create method, no accepted time":  createMethod(func(in *payments.PaymentMethodInput) { in.AchAuthorization.AcceptedAt = time.Time{} }),
		"create method, unencodable time":  createMethod(func(in *payments.PaymentMethodInput) { in.AchAuthorization.AcceptedAt = acceptedAt.AddDate(9000, 0, 0) }),
		"create method, no ip":             createMethod(func(in *payments.PaymentMethodInput) { in.AchAuthorization.IPAddress = "" }),
		"create method, bad ip":            createMethod(func(in *payments.PaymentMethodInput) { in.AchAuthorization.IPAddress = "203.0.113.420" }),
		"create method, ip and port":       createMethod(func(in *payments.PaymentMethodInput) { in.AchAuthorization.IPAddress = "203.0.113.42:443" }),
		"create method, ip with a zone":    createMethod(func(in *payments.PaymentMethodInput) { in.AchAuthorization.IPAddress = "fe80::1%en0" }),
		"create method, no user agent":     createMethod(func(in *payments.PaymentMethodInput) { in.AchAuthorization.UserAgent = "" }),
		"create method, user agent binary": createMethod(func(in *payments.PaymentMethodInput) { in.AchAuthorization.UserAgent = "Flipcash\xff" }),

		"create account, no key":          func() error { _, err := client.CreateAccount(ctx, "", accountInput()); return err },
		"create account, nil input":       func() error { _, err := client.CreateAccount(ctx, testIdemKey, nil); return err },
		"create account, no customer":     account(func(in *payments.AccountInput) { in.CustomerID = "" }),
		"create account, an entity":       account(func(in *payments.AccountInput) { in.CustomerID = "entity_af2937b0-9846-4fe7-bfe9-ccc22d935114" }),
		"create account, no name":         account(func(in *payments.AccountInput) { in.Name = "" }),
		"create account, long name":       account(func(in *payments.AccountInput) { in.Name = strings.Repeat("a", 65) }),
		"create account, name with a _":   account(func(in *payments.AccountInput) { in.Name = "flipcash_1" }),
		"create account, name with a \\n": account(func(in *payments.AccountInput) { in.Name = "flipcash\n" }),
		"create account, no ip":           account(func(in *payments.AccountInput) { in.RequesterIPAddress = "" }),
		"get account, bad id":             func() error { _, err := client.GetAccount(ctx, testAccountID+"/balances"); return err },
		"list accounts, no customer":      func() error { _, err := client.ListAccounts(ctx, ""); return err },
		"list accounts, every customer":   func() error { _, err := client.ListAccounts(ctx, "customer"); return err },
		"balances, bad id":                func() error { _, err := client.GetBalances(ctx, testCustomerID); return err },

		"create address, no key":    func() error { _, err := client.CreateDepositAddress(ctx, "", depositAddressInput()); return err },
		"create address, nil input": func() error { _, err := client.CreateDepositAddress(ctx, testIdemKey, nil); return err },
		"create address, bad account": func() error {
			_, err := client.CreateDepositAddress(ctx, testIdemKey, &payments.DepositAddressInput{AccountID: testCustomerID, RequesterIPAddress: testIP})
			return err
		},
		"create address, no ip": func() error {
			_, err := client.CreateDepositAddress(ctx, testIdemKey, &payments.DepositAddressInput{AccountID: testAccountID})
			return err
		},
		"get address, no account":    func() error { _, err := client.GetDepositAddress(ctx, "", testDepositAddressID); return err },
		"get address, an address":    func() error { _, err := client.GetDepositAddress(ctx, testAccountID, testWallet); return err },
		"list addresses, no account": func() error { _, err := client.ListDepositAddresses(ctx, ""); return err },

		"get method, path in id": func() error {
			_, err := client.GetPaymentMethod(ctx, testCustomerID, "paymentMethod_../../v2/transfers")
			return err
		},
		"get method, no customer":    func() error { _, err := client.GetPaymentMethod(ctx, "", testPaymentMethodID); return err },
		"delete method, no id":       func() error { return client.DeletePaymentMethod(ctx, "") },
		"list methods, no customer":  func() error { _, err := client.ListPaymentMethods(ctx, ""); return err },
		"list methods, bad customer": func() error { _, err := client.ListPaymentMethods(ctx, testCustomerID+"&x=1"); return err },

		"withdraw, no key":            func() error { _, err := client.CreateWithdrawal(ctx, "", withdrawalInput()); return err },
		"withdraw, nil input":         func() error { _, err := client.CreateWithdrawal(ctx, testIdemKey, nil); return err },
		"withdraw, bad account":       withdraw(func(in *payments.WithdrawalInput) { in.SourceAccountID = testCustomerID }),
		"withdraw, no source asset":   withdraw(func(in *payments.WithdrawalInput) { in.SourceAsset = "" }),
		"withdraw, other asset":       withdraw(func(in *payments.WithdrawalInput) { in.SourceAsset = "eurc" }),
		"withdraw, bad method":        withdraw(func(in *payments.WithdrawalInput) { in.PaymentMethodID = testAccountID }),
		"withdraw, no amount type":    withdraw(func(in *payments.WithdrawalInput) { in.AmountType = "" }),
		"withdraw, other amount type": withdraw(func(in *payments.WithdrawalInput) { in.AmountType = "both" }),
		"withdraw, no ip":             withdraw(func(in *payments.WithdrawalInput) { in.RequesterIPAddress = "" }),
		"withdraw, ip and port":       withdraw(func(in *payments.WithdrawalInput) { in.RequesterIPAddress = testIP + ":443" }),
		"withdraw, ip with a zone":    withdraw(func(in *payments.WithdrawalInput) { in.RequesterIPAddress = "fe80::1%en0" }),
		"withdraw, no amount":         amount(""),
		"withdraw, zero":              amount("0.00"),
		"withdraw, negative":          amount("-1"),
		"withdraw, exponent":          amount("1e3"),
		"withdraw, separator":         amount("1,000.00"),
		"withdraw, two points":        amount("1.0.0"),
		"withdraw, whitespace":        amount("1.00 "),
		"withdraw, newline":           amount("1.00\n"),
		"withdraw, other digits":      amount("١٠٠"),

		// The rest of a wallet transfer is checked by what checks a withdrawal.
		"to a wallet, no key":              func() error { _, err := client.CreateWalletTransfer(ctx, "", walletTransferInput()); return err },
		"to a wallet, nil input":           func() error { _, err := client.CreateWalletTransfer(ctx, testIdemKey, nil); return err },
		"to a wallet, no address":          toWallet(""),
		"to a wallet, an ethereum address": toWallet(ethereumAddress),
		"to a wallet, not base58":          toWallet("nonsense"),
		"to a wallet, 31 bytes":            toWallet(strings.Repeat("1", 31)),
		"to a wallet, whitespace":          toWallet(testWallet + " "),

		"execute, no key": func() error { _, err := client.ExecuteTransfer(ctx, "", testTransferID, testIP); return err },
		"execute, bad id": func() error {
			_, err := client.ExecuteTransfer(ctx, testIdemKey, testTransferID+"/execute", testIP)
			return err
		},
		"execute, no ip":         func() error { _, err := client.ExecuteTransfer(ctx, testIdemKey, testTransferID, ""); return err },
		"get transfer, bad id":   func() error { _, err := client.GetTransfer(ctx, "transfer_"); return err },
		"list transfers, no one": func() error { _, err := client.ListTransfers(ctx, payments.TransferFilter{}); return err },
		"list transfers, negative page": func() error {
			_, err := client.ListTransfers(ctx, payments.TransferFilter{AccountID: testAccountID, PageSize: -1})
			return err
		},
		"list transfers since no time": func() error { _, err := client.ListTransfersUpdatedSince(ctx, time.Time{}, 0, ""); return err },
		"list transfers since, negative page": func() error {
			_, err := client.ListTransfersUpdatedSince(ctx, acceptedAt, -1, "")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := call()
			require.ErrorIs(t, err, cdp.ErrInvalidArgument)
			assert.True(t, strings.HasPrefix(err.Error(), "cdp payments: invalid argument: "), err.Error())
			assert.False(t, cdp.IsRetryable(err))
			assert.False(t, payments.MayHaveCreatedPaymentMethod(err))
		})
	}
	assert.Empty(t, rec.all(), "nothing refused may reach Coinbase")

	for _, accepted := range []string{"1", "100.00", "0.05", ".5", "5.", "007.10", "+3"} {
		require.NoError(t, amount(accepted)(), accepted)
		assert.Contains(t, rec.last(t).body, `"amount":"`+accepted+`"`)
	}
}

// TestNoSecretsInErrors makes CreatePaymentMethod fail every way it can, and
// the other calls the ways that are their own, with what was submitted quoted
// back at them, and checks that none of it reaches an error.
func TestNoSecretsInErrors(t *testing.T) {
	const (
		token     = "processor-sandbox-SECRET-TOKEN"
		ip        = "198.51.100.77"
		userAgent = "SECRET-AGENT/1.0"
		name      = "SECRET NAME"
	)
	echo := fmt.Sprintf(`%s from %s in %s, %s, %s`, token, ip, userAgent, name, testWallet)
	input := func() *payments.PaymentMethodInput {
		in := paymentMethodInput()
		in.ProcessorToken, in.AchAuthorization.IPAddress, in.AchAuthorization.UserAgent = token, ip, userAgent
		return in
	}
	create := func(r *recorder, in *payments.PaymentMethodInput) error {
		_, err := r.client(t).CreatePaymentMethod(context.Background(), testIdemKey, in)
		return err
	}

	openAccount := func(r *recorder, name, ip string) error {
		_, err := r.client(t).CreateAccount(context.Background(), testIdemKey, &payments.AccountInput{CustomerID: testCustomerID, Name: name, RequesterIPAddress: ip})
		return err
	}
	address := func(r *recorder) error {
		_, err := r.client(t).CreateDepositAddress(context.Background(), testIdemKey, &payments.DepositAddressInput{AccountID: testAccountID, RequesterIPAddress: ip})
		return err
	}
	toWallet := func(r *recorder, wallet string) error {
		in := walletTransferInput()
		in.WalletAddress, in.RequesterIPAddress = wallet, ip
		_, err := r.client(t).CreateWalletTransfer(context.Background(), testIdemKey, in)
		return err
	}
	execute := func(r *recorder, ip string) error {
		_, err := r.client(t).ExecuteTransfer(context.Background(), testIdemKey, testTransferID, ip)
		return err
	}
	withdraw := func(r *recorder, ip string) error {
		in := withdrawalInput()
		in.RequesterIPAddress = ip
		_, err := r.client(t).CreateWithdrawal(context.Background(), testIdemKey, in)
		return err
	}

	closed := newRecorder(t, always(http.StatusCreated, minimalPaymentMethod))
	closed.Close()
	unencodable := input()
	unencodable.AchAuthorization.AcceptedAt = acceptedAt.AddDate(9000, 0, 0)
	badIP := input()
	badIP.AchAuthorization.IPAddress = ip + ".SECRET"
	badToken := input()
	badToken.ProcessorToken = token + "\xff"
	answer := func(status int, body string) *recorder { return newRecorder(t, always(status, body)) }
	refusal := `{"errorType":"invalid_request","errorMessage":"` + echo + `"}`

	for name, err := range map[string]error{
		"coinbase quotes it":          create(answer(http.StatusBadRequest, `{"errorType":"invalid_request","errorMessage":"plaid.processorToken: `+echo+`","correlationId":"c"}`), input()),
		"a proxy's page quotes it":    create(answer(http.StatusBadGateway, `<html>`+echo+`</html>`), input()),
		"a success that will not do":  create(answer(http.StatusCreated, `{"paymentMethodId":7,"echo":"`+echo+`"}`), input()),
		"a success that is cut short": create(answer(http.StatusCreated, `{"echo":"`+echo), input()),
		"a success with no id":        create(answer(http.StatusCreated, `{"echo":"`+echo+`"}`), input()),
		"no connection":               create(closed, input()),
		"it will not encode":          create(answer(http.StatusCreated, minimalPaymentMethod), unencodable),
		"the ip is refused":           create(answer(http.StatusCreated, minimalPaymentMethod), badIP),
		"the token is refused":        create(answer(http.StatusCreated, minimalPaymentMethod), badToken),
		"a withdrawal's ip is quoted": withdraw(answer(http.StatusBadRequest, refusal), ip),
		"a withdrawal's ip refused":   withdraw(answer(http.StatusOK, minimalTransfer), ip+".SECRET"),
		"an execute's ip is quoted":   execute(answer(http.StatusBadRequest, refusal), ip),
		"an execute's ip is refused":  execute(answer(http.StatusOK, minimalTransfer), ip+".SECRET"),
		"an account's name is quoted": openAccount(answer(http.StatusConflict, refusal), name, ip),
		"an account is another's":     openAccount(answer(http.StatusOK, `{"accountId":"x","owner":"`+echo+`"}`), name, ip),
		"an account's name refused":   openAccount(answer(http.StatusOK, minimalAccount), name+"!", ip),
		"a deposit address is quoted": address(answer(http.StatusBadRequest, refusal)),
		"a deposit address is wrong":  address(answer(http.StatusCreated, strings.Replace(minimalAddress, testWallet, testWallet+"SECRET", 1))),
		"a wallet is quoted":          toWallet(answer(http.StatusBadRequest, refusal), testWallet),
		"a wallet is refused":         toWallet(answer(http.StatusOK, minimalTransfer), testWallet+"SECRET"),
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, err)
			for _, secret := range []string{token, ip, userAgent, name, testWallet, "SECRET"} {
				assert.NotContains(t, err.Error(), secret)
			}
		})
	}
}

func TestNewClient_Validation(t *testing.T) {
	_, err := payments.NewClient(nil, cdp.SandboxBaseURL, testKeyID, testPrivateKey())
	assert.ErrorIs(t, err, cdp.ErrInvalidArgument)
	_, err = payments.NewClient(http.DefaultClient, cdp.SandboxBaseURL+"/", testKeyID, testPrivateKey())
	assert.ErrorIs(t, err, cdp.ErrInvalidArgument)
	_, err = payments.NewClient(http.DefaultClient, cdp.SandboxBaseURL, "", testPrivateKey())
	assert.ErrorIs(t, err, cdp.ErrInvalidArgument)
	_, err = payments.NewClient(http.DefaultClient, cdp.SandboxBaseURL, testKeyID, nil)
	assert.ErrorIs(t, err, cdp.ErrInvalidArgument)

	for _, baseURL := range []string{cdp.SandboxBaseURL, cdp.ProductionBaseURL} {
		_, err := payments.NewClient(http.DefaultClient, baseURL, testKeyID, testPrivateKey())
		assert.NoError(t, err)
	}
}
