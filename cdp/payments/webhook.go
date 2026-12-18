package payments

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/code-payments/flipcash2-server/cdp"
)

// The types of the webhooks of payment methods and transfers, as a
// cdp.WebhookEvent has them. Coinbase has others for transfers. There is none
// for a payment method that is deleted.
const (
	// WebhookPaymentMethodActivated: a payment method can be paid, a new one
	// or one whose bank connection was repaired.
	WebhookPaymentMethodActivated = "payments.payment_methods.activated"
	// WebhookPaymentMethodDeactivated: its bank connection no longer works,
	// and may yet be repaired.
	WebhookPaymentMethodDeactivated = "payments.payment_methods.deactivated"
	// WebhookPaymentMethodTerminated: its bank connection is gone for good.
	WebhookPaymentMethodTerminated = "payments.payment_methods.terminated"

	// WebhookTransferProcessing: a transfer was executed. One can complete
	// without it.
	WebhookTransferProcessing = "payments.transfers.processing"
	// WebhookTransferCompleted: a transfer completed, of any kind. A deposit
	// is announced by it, and so is a returned withdrawal: it is the return's
	// own, whose Details.AchReturn names the withdrawal.
	WebhookTransferCompleted = "payments.transfers.completed"
	// WebhookTransferFailed: a transfer failed.
	WebhookTransferFailed = "payments.transfers.failed"
)

// Webhook is what a webhook is about, as it was when the event happened. One
// of its fields is set, or neither, for a type of event that is about neither.
//
// Webhooks come in any order and more than once, and they are of everything
// Flipcash has at Coinbase. So a caller takes the ID and reads the thing as it
// is now, and acts on nothing else here.
type Webhook struct {
	PaymentMethod *PaymentMethod
	Transfer      *Transfer
}

// ParseWebhook reads the body of a webhook that cdp.WebhookVerifier has
// verified, whose event has the type eventType. A body that is not what that
// type has is cdp.ErrMalformedResponse.
func ParseWebhook(eventType string, body []byte) (*Webhook, error) {
	var webhook Webhook
	var data any
	switch {
	case strings.HasPrefix(eventType, "payments.payment_methods."):
		webhook.PaymentMethod = &PaymentMethod{}
		data = webhook.PaymentMethod
	case strings.HasPrefix(eventType, "payments.transfers."):
		webhook.Transfer = &Transfer{}
		data = webhook.Transfer
	default:
		return &webhook, nil
	}
	// The decoder's message can quote the body; leave it out.
	if json.Unmarshal(body, &struct {
		Data any `json:"data"`
	}{data}) != nil ||
		(webhook.PaymentMethod != nil && webhook.PaymentMethod.ID == "") ||
		(webhook.Transfer != nil && webhook.Transfer.ID == "") {
		return nil, fmt.Errorf("%s: %w: body is not a webhook of its type", apiName, cdp.ErrMalformedResponse)
	}
	return &webhook, nil
}
