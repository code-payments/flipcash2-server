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
	testKeyID           = "organizations/test/apiKeys/test"
	testIdemKey         = "8e03978e-40d5-43e8-bc93-6894a57f9324"
	testCustomerID      = "customer_0ba20545-0587-44a4-a43e-725937f5f15c"
	testPaymentMethodID = "paymentMethod_1f6c1d2a-5a0e-4c57-9f0b-2c1f7be1a001"
	testAccountID       = "account_9c2b7f10-3c1d-4e0b-8a55-0d8f6f1a7b21"
	testTransferID      = "transfer_4d0a6f3e-77a1-4b1f-9c2e-5b9e3c7d1f42"
	testIP              = "203.0.113.42"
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

func TestCreatePaymentMethod_Body(t *testing.T) {
	rec := newRecorder(t, always(http.StatusCreated, minimalPaymentMethod))
	_, err := rec.client(t).CreatePaymentMethod(context.Background(), testIdemKey, paymentMethodInput())
	require.NoError(t, err)
	assert.Equal(t,
		`{"customerId":"`+testCustomerID+`","paymentRail":"ach","linkProvider":"plaid",`+
			`"plaid":{"type":"processor_token","processorToken":"processor-sandbox-1"},`+
			`"achAuthorization":{"agreementVersionId":"agreement-7","acceptedAt":"2026-12-11T18:00:00Z","ipAddress":"203.0.113.42","userAgent":"Flipcash/2.0 (iPhone)"}}`,
		rec.last(t).body)
}

func TestCreateWithdrawal_Body(t *testing.T) {
	for _, tc := range []struct {
		name       string
		source     payments.Asset
		amountType payments.AmountType
		execute    bool
		want       string
	}{
		{
			name: "usd out of the account", source: payments.AssetUSD, amountType: payments.AmountTypeSource,
			want: `{"source":{"accountId":"` + testAccountID + `","asset":"usd"},"target":{"paymentMethodId":"` + testPaymentMethodID + `","asset":"usd"},"amount":"25.50","asset":"usd","amountType":"source","execute":false,"compliance":{"requesterIpAddress":"203.0.113.42"}}`,
		},
		{
			name: "usdc out of the account, at once", source: payments.AssetUSDC, amountType: payments.AmountTypeSource, execute: true,
			want: `{"source":{"accountId":"` + testAccountID + `","asset":"usdc"},"target":{"paymentMethodId":"` + testPaymentMethodID + `","asset":"usd"},"amount":"25.50","asset":"usdc","amountType":"source","execute":true,"compliance":{"requesterIpAddress":"203.0.113.42"}}`,
		},
		{
			name: "usd into the bank, from usdc", source: payments.AssetUSDC, amountType: payments.AmountTypeTarget,
			want: `{"source":{"accountId":"` + testAccountID + `","asset":"usdc"},"target":{"paymentMethodId":"` + testPaymentMethodID + `","asset":"usd"},"amount":"25.50","asset":"usd","amountType":"target","execute":false,"compliance":{"requesterIpAddress":"203.0.113.42"}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := newRecorder(t, always(http.StatusOK, minimalTransfer))
			input := withdrawalInput()
			input.SourceAsset, input.AmountType, input.Execute = tc.source, tc.amountType, tc.execute
			_, err := rec.client(t).CreateWithdrawal(context.Background(), testIdemKey, input)
			require.NoError(t, err)
			assert.Equal(t, tc.want, rec.last(t).body)
		})
	}
}

func TestRequests_HeadersAndSigning(t *testing.T) {
	ctx := context.Background()
	const pageToken = "eyJsYXN0X2lkIjogImFiYzEyMyJ9+/=="
	for _, tc := range []struct {
		name       string
		call       func(c *payments.Client) error
		status     int
		body       string
		wantMethod string
		wantPath   string
		wantQuery  url.Values
		wantKey    bool
		wantBody   bool
	}{
		{
			name: "create payment method",
			call: func(c *payments.Client) error {
				_, err := c.CreatePaymentMethod(ctx, testIdemKey, paymentMethodInput())
				return err
			},
			status: http.StatusCreated, body: minimalPaymentMethod,
			wantMethod: "POST", wantPath: "/platform/v2/payment-methods", wantKey: true, wantBody: true,
		},
		{
			name: "get payment method",
			call: func(c *payments.Client) error {
				_, err := c.GetPaymentMethod(ctx, testPaymentMethodID)
				return err
			},
			status: http.StatusOK, body: minimalPaymentMethod,
			wantMethod: "GET", wantPath: "/platform/v2/payment-methods/" + testPaymentMethodID,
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
			wantMethod: "POST", wantPath: "/platform/v2/transfers", wantKey: true, wantBody: true,
		},
		{
			name: "execute transfer",
			call: func(c *payments.Client) error {
				_, err := c.ExecuteTransfer(ctx, testIdemKey, testTransferID)
				return err
			},
			status: http.StatusOK, body: minimalTransfer,
			wantMethod: "POST", wantPath: "/platform/v2/transfers/" + testTransferID + "/execute", wantKey: true,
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
				_, err := c.ListTransfers(ctx, payments.TransferFilter{SourceAccountID: testAccountID})
				return err
			},
			status: http.StatusOK, body: `{"transfers":[]}`,
			wantMethod: "GET", wantPath: "/platform/v2/transfers", wantQuery: url.Values{"sourceAccountId": {testAccountID}},
		},
		{
			name: "list transfers with every filter",
			call: func(c *payments.Client) error {
				_, err := c.ListTransfers(ctx, payments.TransferFilter{
					SourceAccountID: testAccountID, Status: payments.TransferStatusProcessing, PageSize: 7, PageToken: pageToken,
				})
				return err
			},
			status: http.StatusOK, body: `{"transfers":[]}`,
			wantMethod: "GET", wantPath: "/platform/v2/transfers",
			wantQuery: url.Values{"sourceAccountId": {testAccountID}, "status": {"processing"}, "pageSize": {"7"}, "pageToken": {pageToken}},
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
			if tc.wantBody {
				assert.Equal(t, "application/json", r.header.Get("Content-Type"))
				assert.NotEmpty(t, r.body)
			} else {
				assert.Empty(t, r.header.Get("Content-Type"))
				assert.Empty(t, r.body)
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
			// The public reference's example of one of Flipcash's own kind.
			name: "another rail, of no customer",
			body: `{
			  "paymentMethodId": "paymentMethod_def45678-1234-5678-9abc-def012345678", "paymentRail": "swift", "active": true,
			  "createdAt": "2024-01-15T10:30:00Z", "updatedAt": "2024-01-15T10:30:00Z",
			  "swift": {"asset": "eur", "bankName": "Deutsche Bank", "accountLast4": "5678", "ibanLast4": "5678", "bic": "DEUTDEFF"}
			}`,
			want: payments.PaymentMethod{
				ID: "paymentMethod_def45678-1234-5678-9abc-def012345678", PaymentRail: "swift", Active: true,
				CreatedAt: time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC), UpdatedAt: time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := newRecorder(t, always(http.StatusOK, tc.body)).client(t).GetPaymentMethod(context.Background(), testPaymentMethodID)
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
// not, decode without error, and only a withdrawal's are kept.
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
	page, err := rec.client(t).ListTransfers(context.Background(), payments.TransferFilter{SourceAccountID: testAccountID})
	require.NoError(t, err)
	assert.Equal(t, &payments.TransferPage{
		Transfers:     []payments.Transfer{onchainQuoted, estimatedCompleted},
		NextPageToken: "more==",
	}, page)
	assert.Len(t, rec.all(), 1, "one call reads one page")

	rec = newRecorder(t, always(http.StatusOK, `{"transfers":[]}`))
	page, err = rec.client(t).ListTransfers(context.Background(), payments.TransferFilter{SourceAccountID: testAccountID})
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
		_, err := c.ExecuteTransfer(ctx, testIdemKey, testTransferID)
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
		// created is MayHaveCreatedPaymentMethod, of creates alone.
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
		{"first attempt still running", createMethod, 409, "already_exists", true, false, true},
		{"internal", createMethod, 500, "internal_server_error", false, true, true},
		{"a proxy's page", createMethod, 502, "", false, true, true},
		{"a success that is not the documented one", createMethod, 202, "", false, false, true},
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
		"payment method is not json":   {`{"paymentMethodId":`, func(c *payments.Client) error { _, err := c.GetPaymentMethod(ctx, testPaymentMethodID); return err }},
		"payment method has no id":     {`{"id":"x"}`, func(c *payments.Client) error { _, err := c.GetPaymentMethod(ctx, testPaymentMethodID); return err }},
		"transfer is of another shape": {`{"transferId":7}`, func(c *payments.Client) error { _, err := c.GetTransfer(ctx, testTransferID); return err }},
		"transfer has no id":           {`{}`, func(c *payments.Client) error { _, err := c.GetTransfer(ctx, testTransferID); return err }},
		"transfers have no list": {`{}`, func(c *payments.Client) error {
			_, err := c.ListTransfers(ctx, payments.TransferFilter{SourceAccountID: testAccountID})
			return err
		}},
		"a listed transfer has no id": {`{"transfers":[{"status":"quoted"}]}`, func(c *payments.Client) error {
			_, err := c.ListTransfers(ctx, payments.TransferFilter{SourceAccountID: testAccountID})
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

		"get method, path in id":     func() error { _, err := client.GetPaymentMethod(ctx, "paymentMethod_../../v2/transfers"); return err },
		"get method, a customer":     func() error { _, err := client.GetPaymentMethod(ctx, testCustomerID); return err },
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

		"execute, no key": func() error { _, err := client.ExecuteTransfer(ctx, "", testTransferID); return err },
		"execute, bad id": func() error {
			_, err := client.ExecuteTransfer(ctx, testIdemKey, testTransferID+"/execute")
			return err
		},
		"get transfer, bad id":   func() error { _, err := client.GetTransfer(ctx, "transfer_"); return err },
		"list transfers, no one": func() error { _, err := client.ListTransfers(ctx, payments.TransferFilter{}); return err },
		"list transfers, negative page": func() error {
			_, err := client.ListTransfers(ctx, payments.TransferFilter{SourceAccountID: testAccountID, PageSize: -1})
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
// CreateWithdrawal the ways that are its own, with what was submitted quoted
// back at them, and checks that none of it reaches an error.
func TestNoSecretsInErrors(t *testing.T) {
	const (
		token     = "processor-sandbox-SECRET-TOKEN"
		ip        = "198.51.100.77"
		userAgent = "SECRET-AGENT/1.0"
	)
	echo := fmt.Sprintf(`%s from %s in %s`, token, ip, userAgent)
	input := func() *payments.PaymentMethodInput {
		in := paymentMethodInput()
		in.ProcessorToken, in.AchAuthorization.IPAddress, in.AchAuthorization.UserAgent = token, ip, userAgent
		return in
	}
	create := func(r *recorder, in *payments.PaymentMethodInput) error {
		_, err := r.client(t).CreatePaymentMethod(context.Background(), testIdemKey, in)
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
		"a withdrawal's ip is quoted": withdraw(answer(http.StatusBadRequest, `{"errorType":"invalid_request","errorMessage":"compliance: `+echo+`"}`), ip),
		"a withdrawal's ip refused":   withdraw(answer(http.StatusOK, minimalTransfer), ip+".SECRET"),
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, err)
			for _, secret := range []string{token, ip, userAgent, "SECRET"} {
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
