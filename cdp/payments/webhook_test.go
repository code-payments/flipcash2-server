package payments_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/payments"
)

// The bodies are in the shape Coinbase's Sandbox sent them, down to how each
// kind spells the event's ID.
func TestParseWebhook(t *testing.T) {
	t.Run("payment method", func(t *testing.T) {
		webhook, err := payments.ParseWebhook(payments.WebhookPaymentMethodTerminated, []byte(`{
			"eventId": "d678aabc-1aa2-4e78-8080-d071c64ab016", "eventType": "payments.payment_methods.terminated", "timestamp": "2026-12-16T20:03:21.295Z",
			"data": {
				"paymentMethodId": "`+testPaymentMethodID+`", "customerId": "`+testCustomerID+`", "paymentRail": "ach", "active": false,
				"createdAt": "2026-12-16T20:03:16.226Z", "updatedAt": "2026-12-16T20:03:21.295Z",
				"ach": {"accountMask": "7953", "accountType": "checking", "bankName": "Sandbox Bank", "currency": "usd", "linkProvider": "plaid", "linkStatus": "terminated"}
			}}`))
		require.NoError(t, err)
		assert.Nil(t, webhook.Transfer)
		assert.Equal(t, testPaymentMethodID, webhook.PaymentMethod.ID)
		assert.Equal(t, testCustomerID, webhook.PaymentMethod.CustomerID)
		assert.False(t, webhook.PaymentMethod.Active)
		assert.Equal(t, payments.LinkStatusTerminated, webhook.PaymentMethod.Ach.LinkStatus)
	})

	t.Run("returned withdrawal", func(t *testing.T) {
		const returnID = "transfer_2f9418b9-548a-4ef7-a5af-6beb167ffc96"
		webhook, err := payments.ParseWebhook(payments.WebhookTransferCompleted, []byte(`{
			"eventID": "69025d47-60da-5ab0-903f-a91d2fcf5450", "eventType": "payments.transfers.completed", "timestamp": "2026-12-16T20:02:53.262Z",
			"data": {
				"transferId": "`+returnID+`", "status": "completed",
				"source": {"asset": "usd", "paymentMethodId": "`+testPaymentMethodID+`"}, "sourceAmount": "20", "sourceAsset": "usd",
				"target": {"accountId": "`+testAccountID+`", "asset": "usd"}, "targetAmount": "20", "targetAsset": "usd",
				"details": {"achReturnOf": {"returnCode": "R23", "returnReason": "Credit Entry Refused by Receiver", "transferId": "`+testTransferID+`"}},
				"createdAt": "2026-12-16T20:02:53.256Z", "executedAt": "2026-12-16T20:02:53.251Z", "completedAt": "2026-12-16T20:02:53.251Z", "updatedAt": "2026-12-16T20:02:53.262Z"
			}}`))
		require.NoError(t, err)
		assert.Nil(t, webhook.PaymentMethod)
		assert.Equal(t, returnID, webhook.Transfer.ID)
		assert.Equal(t, testAccountID, webhook.Transfer.Target.AccountID)
		assert.Equal(t, &payments.AchReturn{TransferID: testTransferID, Code: "R23", Reason: "Credit Entry Refused by Receiver"}, webhook.Transfer.Details.AchReturn)
	})

	t.Run("a type it does not know", func(t *testing.T) {
		webhook, err := payments.ParseWebhook("customers.requirements.changed", []byte(`not read`))
		require.NoError(t, err)
		assert.Equal(t, &payments.Webhook{}, webhook)
	})

	for _, eventType := range []string{payments.WebhookPaymentMethodActivated, payments.WebhookTransferFailed} {
		for _, body := range []string{``, `secret-value`, `[]`, `{}`, `{"data":null}`, `{"data":{}}`, `{"data":"secret-value"}`, `{"data":{"paymentMethodId":7,"transferId":7}}`} {
			t.Run(eventType+" "+body, func(t *testing.T) {
				webhook, err := payments.ParseWebhook(eventType, []byte(body))
				require.ErrorIs(t, err, cdp.ErrMalformedResponse)
				assert.Nil(t, webhook)
				assert.NotContains(t, err.Error(), "secret-value")
			})
		}
	}
}
