package task

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/mr-tron/base58"
	"google.golang.org/protobuf/types/known/timestamppb"

	chatpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/chat/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	intentpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/intent/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"
	paymentrequestpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/paymentrequest/v1"

	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/intent"
	"github.com/code-payments/flipcash2-server/messaging"
	ocp_intent "github.com/code-payments/ocp-server/ocp/data/intent"
	ocp_task "github.com/code-payments/ocp-server/ocp/data/task"
)

// sendContactDmPaymentMessage injects the cash message for a contact DM
// payment into the DM between the sender and recipient.
func (e *Executor) sendContactDmPaymentMessage(ctx context.Context, record *ocp_task.Record) error {
	return e.sendDmPaymentMessageOfType(ctx, record, chatpb.ChatType_CONTACT_DM)
}

// sendDmPaymentMessage injects the cash message for a DM payment into the DM
// between the sender and recipient.
func (e *Executor) sendDmPaymentMessage(ctx context.Context, record *ocp_task.Record) error {
	return e.sendDmPaymentMessageOfType(ctx, record, chatpb.ChatType_DM)
}

// sendDmPaymentMessageOfType injects the cash message for a DM payment into
// the canonical DM of the given type between the sender and recipient,
// creating the DM if this is the payment that opens it. A returned error means
// the task is retried with backoff.
//
// In a DM (never a contact DM, which is disabled), the payment that opens the
// chat is recorded on it (chat.Chat.OpeningIntentID) and its cash message
// offers the receiver a one-time return of the payment
// (CashContent.payment_return.offer), with a fresh intent ID drawn for the
// return and stored beside the message (messaging.CashMessageReturn). Whether
// this payment opened the DM is decided off the recorded opening intent, not
// off PutChat's result alone: of payments racing to open the DM only the one
// whose PutChat created it is recorded, and every other one finds the chat
// existing; but a retry of the opener's own task, after its first attempt
// created the DM and failed before the message landed, finds it existing too,
// and must still offer the return. A DM with no opening intent offers no
// return on any payment into it, its first included: one opened without a
// payment, through StartChat with proof that its members share a private
// group (see chat.Server.StartChat), and one created before opening intents
// were recorded. A payment validated while the DM did not exist, whose task
// then finds it opened that way, is such a payment: it cleared the fee, but
// did not open the DM.
func (e *Executor) sendDmPaymentMessageOfType(ctx context.Context, record *ocp_task.Record, chatType chatpb.ChatType) error {
	payment, err := e.loadChatPayment(ctx, record)
	if err != nil {
		return err
	}

	// A DM payment pays the other member of the DM alone, so it is never a
	// multi payment.
	if len(payment.recipients) != 1 {
		return fmt.Errorf("dm payment has %d recipients", len(payment.recipients))
	}
	recipientUserID := payment.recipients[0].userID

	// The metadata must match the DM the payment is being injected into.
	switch chatType {
	case chatpb.ChatType_CONTACT_DM:
		if payment.chatMetadata.GetContactDmPayment() == nil {
			return errors.New("intent is not a contact dm payment")
		}
	case chatpb.ChatType_DM:
		if payment.chatMetadata.GetDmPayment() == nil {
			return errors.New("intent is not a dm payment")
		}
	default:
		return fmt.Errorf("unsupported dm chat type %d", chatType)
	}

	// The message must land in the canonical DM of this type between the two
	// users, which is the chat the client referenced in the validated app
	// metadata.
	chatID := chat.MustDeriveDmChatID(chatType, payment.senderUserID, recipientUserID)
	if !bytes.Equal(payment.chatMetadata.GetChatId().GetValue(), chatID.Value) {
		return errors.New("chat id does not match the dm between sender and recipient")
	}

	// Best-effort create the canonical DM between the two users. An earlier
	// message, a concurrent payment, or a prior attempt of this task may have
	// already created it, so an existing chat is the expected steady state, not
	// a failure. A DM with the team account excludes it from the feed, which
	// the store does on its own (see chat.FeedExclusions).
	intentID := &commonpb.IntentId{Value: payment.rawIntentID}
	var openingIntentID *commonpb.IntentId
	if chatType == chatpb.ChatType_DM {
		openingIntentID = intentID
	}
	err = e.chats.PutChat(ctx, &chat.Chat{
		ID:              chatID,
		Type:            chatType,
		Members:         []*commonpb.UserId{payment.senderUserID, recipientUserID},
		OpeningIntentID: openingIntentID,
		LastActivity:    time.Now().UTC(),
	})
	if err != nil && !errors.Is(err, chat.ErrChatExists) {
		return fmt.Errorf("failed to create dm chat: %w", err)
	}

	if chatType != chatpb.ChatType_DM {
		return e.sendCashMessage(ctx, chatID, payment, cashReturn{})
	}

	opened := err == nil
	if !opened {
		recorded, err := e.chats.GetDmOpeningIntentID(ctx, chatID)
		if err != nil {
			return fmt.Errorf("failed to get dm opening intent: %w", err)
		}
		opened = recorded != nil && bytes.Equal(recorded.Value, intentID.Value)
	}
	if !opened {
		return e.sendCashMessage(ctx, chatID, payment, cashReturn{})
	}

	// A retried task draws a different ID, but the send replays on the task's
	// UUID, so the ID the first send stored is the one that stands.
	returnIntentID, err := messaging.NewReturnIntentID()
	if err != nil {
		return fmt.Errorf("failed to generate return intent id: %w", err)
	}
	return e.sendCashMessage(ctx, chatID, payment, cashReturn{offerIntentID: returnIntentID})
}

// sendGroupPaymentMessage injects the cash message for a group payment, to
// one member or to several at once, into the group it was made in. A returned
// error means the task is retried with backoff.
//
// Nothing about the group is checked again: the payer's standing to speak and
// each recipient's membership were judged when the payment was validated (see
// intent.Integration), and the payment has happened since, so its message
// lands even if any of them has left the group in between. A group is never
// created here; the payment was made in one that exists.
func (e *Executor) sendGroupPaymentMessage(ctx context.Context, record *ocp_task.Record) error {
	payment, err := e.loadChatPayment(ctx, record)
	if err != nil {
		return err
	}

	if payment.chatMetadata.GetGroupPayment() == nil {
		return errors.New("intent is not a group payment")
	}

	chatID := payment.chatMetadata.GetChatId()
	if !chat.IsGroupChatID(chatID) {
		return errors.New("chat id is not a group")
	}

	return e.sendCashMessage(ctx, chatID, payment, cashReturn{})
}

// recordReactionBoost records a reaction boost against the payer's reaction
// once its payment is made (messaging.Sender.RecordBoost), crediting the
// payment's USD market value to the emoji's total and the payer's, and
// broadcasting one BOOSTED update. A returned error means the task is retried
// with backoff.
//
// Nothing about the chat (a group or a DM) or the message is checked again:
// the payer's membership, the message and the payer's reaction were judged
// when the payment was validated (see intent.Integration), and the payment
// has happened since, so the boost lands even if the payer has left or the
// message has been deleted in between. Who was paid is not read here at all:
// the payouts were judged at validation, and the boost credits the whole
// payment.
//
// Idempotency under at-least-once delivery comes from the store, which
// records a boost once per intent ID on the message; a repeat changes nothing
// and broadcasts nothing. Refusals that a validated payment never produces
// (an emoji that is not one, a chat ID that is neither a group's nor a DM's,
// a payment worth nothing) are returned like
// any failure, so they are retried and surfaced rather than dropping the
// record of a payment that was made.
func (e *Executor) recordReactionBoost(ctx context.Context, record *ocp_task.Record) error {
	_, rawIntentID, intentRecord, err := e.loadIntent(ctx, record)
	if err != nil {
		return err
	}

	boost := intent.GetReactionBoost(intentRecord.AppMetadata)
	if boost == nil {
		return errors.New("intent is not a reaction boost")
	}

	chatID := intent.GetChatMetadata(intentRecord.AppMetadata).GetChatId()
	if !chat.IsGroupChatID(chatID) && len(chatID.GetValue()) != chat.DmChatIDSize {
		return errors.New("chat id is not a group or a dm")
	}

	payment, err := intent.GetDirectPayment(intentRecord)
	if err != nil {
		return err
	}

	payerUserID, err := e.accounts.GetUserId(ctx, &commonpb.PublicKey{Value: payment.Payer.PublicKey().ToBytes()})
	if err != nil {
		return fmt.Errorf("failed to get payer user id: %w", err)
	}

	if _, _, err := e.sender.RecordBoost(
		ctx,
		chatID,
		boost.GetMessageId(),
		payerUserID,
		boost.GetEmoji().GetValue(),
		messaging.BoostInput{
			IntentID:  &commonpb.IntentId{Value: rawIntentID},
			Amount:    payment.Amount,
			UsdMicros: messaging.MicrosFromUsd(payment.UsdMarketValue),
			Ts:        time.Now().UTC(),
		},
	); err != nil {
		return fmt.Errorf("failed to record boost: %w", err)
	}

	return nil
}

// recordRequestedPayment records a requested payment against its payment
// request, as paid by the payment's intent as of when the intent was created,
// then injects one cash message into the request's chat, a group or a DM, as
// the payer, naming the request's creator as its single receiver and carrying
// the request's ID. In a DM the message offers no return: only the payment
// that opens a DM does (see sendDmPaymentMessageOfType), and a request is
// made only in a DM that already exists. A returned error means the task is
// retried with backoff.
//
// The request is read first, for its type, which never changes: for a split,
// the payment marks the payer's share paid (paymentrequest.Store.PayShare,
// which completes the request if it was the last unpaid share); for a
// collection, it records the payer's contribution
// (paymentrequest.Store.RecordContribution, which never ends a collection).
//
// Nothing about the request or the chat is checked again: the request being
// open, the payer's unpaid share or their not having contributed, the amount,
// the currency and the payee were judged when the payment was validated (see
// intent.Integration), and the payment has happened since. So the payment is
// recorded whatever the request's status now (a close or an expiry in between
// must not lose a payment; the store records a payment whatever the status),
// and the message lands whoever has left a group. A share the creator
// marked paid by hand in between is replaced by this payment (see
// paymentrequest.PaidShareSupersedes), so the record shows the money that
// arrived. A share already paid by this payment, or a contribution already
// recorded by it (a repeat of this task), is the store's no-op, and the
// message is still sent: the money moved either way, and the message records
// that it did.
//
// A record that changed the request is announced (paymentrequest.Publisher's
// SharePaid, or Contribution: on a group's topic, or to a DM's members) before
// the message is sent; a no-op is not, since a change is announced at the
// version it produced and a repeat does not know which version that was. A
// record whose run stopped before announcing it is therefore never announced,
// and clients reconcile it from the cash message, which is durable and names
// the request. That includes a DM's announcement whose read of the DM's
// members failed, which fails the run: its retry records nothing new and
// sends the message.
//
// The payment is recorded before the message is sent, so a failure between
// the two is retried as a no-op record and then the one message; the reverse
// order could post a message for a payment never recorded. Idempotency under
// at-least-once delivery comes from the store for the record (a share's first
// payment stands, and a member contributes once, with their one intent) and,
// for the message, from the task's UUID as its client message ID (see
// sendCashMessage). Concurrent runs of the task are safe for the same
// reasons: the store's writes are conditional, so one records and announces
// and the other is a no-op, and the sends dedupe. Refusals that a validated
// payment never produces (a request that does not exist, or that was made in
// another chat than the one the payment names, a payer with no share, a
// payment to several people) are returned like any failure, so they
// are retried and surfaced rather than dropping the record of a payment that
// was made. That includes a payment whose intent is not the one the store
// holds for the payer (the store refuses it, see
// paymentrequest.ValidatePaymentIntent and Store.RecordContribution): only a
// path that skipped intent validation produces one, and it fails here on
// every retry rather than passing as a no-op on a share already paid or a
// contribution already recorded.
func (e *Executor) recordRequestedPayment(ctx context.Context, record *ocp_task.Record) error {
	payment, err := e.loadChatPayment(ctx, record)
	if err != nil {
		return err
	}

	requested := payment.chatMetadata.GetRequestedPayment()
	if requested == nil {
		return errors.New("intent is not a requested payment")
	}

	// A request is paid to its creator alone, so a requested payment is never
	// a multi payment.
	if len(payment.recipients) != 1 {
		return fmt.Errorf("requested payment has %d recipients", len(payment.recipients))
	}

	chatID := payment.chatMetadata.GetChatId()
	if !chat.IsGroupChatID(chatID) && len(chatID.GetValue()) != chat.DmChatIDSize {
		return errors.New("chat id is not a group or a dm")
	}

	requestID := requested.GetPaymentRequestId()
	r, err := e.requests.Get(ctx, requestID)
	if err != nil {
		// paymentrequest.ErrNotFound included: a validated payment never
		// produces it, so it is surfaced, not dropped.
		return fmt.Errorf("failed to get payment request: %w", err)
	}
	// The message lands in the chat the payment names, which validation
	// held to the request's; a payment naming any other, which only a path
	// that skipped validation produces, is refused here too, rather than
	// recorded with its message posted into a chat the request is not in.
	if !bytes.Equal(r.ChatID.GetValue(), chatID.GetValue()) {
		return errors.New("payment request was not made in the chat")
	}

	// The payment was made when its intent was created, not when this task
	// runs: a retried task must not move paid_at (nor, for a split's last
	// share, the request's closed_at) later, past an ends_at the payment was
	// validated before.
	paid := &paymentrequestpb.Paid{
		PaidAt: timestamppb.New(payment.intentRecord.CreatedAt),
		How: &paymentrequestpb.Paid_Intent{
			Intent: &commonpb.IntentId{Value: payment.rawIntentID},
		},
	}
	now := time.Now()
	if r.IsCollection() {
		r, changed, err := e.requests.RecordContribution(ctx, requestID, payment.senderUserID, paid, now)
		if err != nil {
			// paymentrequest.ErrNotFound and ErrWrongIntent included: a
			// validated payment never produces them, so they are surfaced,
			// not dropped.
			return fmt.Errorf("failed to record contribution: %w", err)
		}
		if changed {
			if err := e.requestEvents.Contribution(ctx, r, payment.senderUserID, paid, now); err != nil {
				return fmt.Errorf("failed to announce contribution: %w", err)
			}
		}
	} else {
		r, changed, completed, err := e.requests.PayShare(ctx, requestID, payment.senderUserID, paid, now)
		if err != nil {
			// paymentrequest.ErrNotFound, ErrNotAShare and ErrWrongIntent
			// included: a validated payment never produces them, so they are
			// surfaced, not dropped.
			return fmt.Errorf("failed to mark share paid: %w", err)
		}
		if changed {
			if err := e.requestEvents.SharePaid(ctx, r, payment.senderUserID, completed, now); err != nil {
				return fmt.Errorf("failed to announce share paid: %w", err)
			}
		}
	}

	payment.paymentRequestID = requestID
	return e.sendCashMessage(ctx, chatID, payment, cashReturn{})
}

// sendReturnPaymentMessage records a return payment, a DM cash message's
// receiver paying its sender back the payment it offered for returning:
// marking the offer returned (messaging.Store.MarkCashMessageReturned), then
// injecting the return's cash message into the DM as the payer, naming the
// returned message (CashContent.payment_return.return_of). The returned
// message itself is never changed; clients learn the offer is gone from
// GetCashMessageReturnStatus and from the return's message. A returned error
// means the task is retried with backoff.
//
// The mark comes first so that a return's message never lands while the
// offer still reads as available. Both steps are idempotent, so a retry after
// either fails repeats it safely: the store accepts a repeat mark under the
// same intent ID, and the send dedupes on the task's UUID.
//
// Nothing about the DM or the message is checked again beyond what the
// writes need: the payer, the payee, the offer and the amount were judged
// when the payment was validated (see intent.Integration), and the payment has
// happened since. The store marks the offer only under the intent ID it
// holds for it, so a task for any other intent, which a validated payment
// never produces, fails here on every retry (messaging.ErrWrongReturnIntent),
// as does a message that is missing or offers no return, rather than passing
// as a no-op.
func (e *Executor) sendReturnPaymentMessage(ctx context.Context, record *ocp_task.Record) error {
	payment, err := e.loadChatPayment(ctx, record)
	if err != nil {
		return err
	}

	returnPayment := payment.chatMetadata.GetReturnPayment()
	if returnPayment == nil {
		return errors.New("intent is not a return payment")
	}

	// A return pays the returned payment's sender alone, so it is never a
	// multi payment.
	if len(payment.recipients) != 1 {
		return fmt.Errorf("return payment has %d recipients", len(payment.recipients))
	}

	// The message must land in the DM between the two users, which is the
	// chat the client referenced in the validated app metadata.
	chatID := chat.MustDeriveDmChatID(chatpb.ChatType_DM, payment.senderUserID, payment.recipients[0].userID)
	if !bytes.Equal(payment.chatMetadata.GetChatId().GetValue(), chatID.Value) {
		return errors.New("chat id does not match the dm between sender and recipient")
	}

	messageID := returnPayment.GetMessageId()
	if err := e.messages.MarkCashMessageReturned(ctx, chatID, messageID, &commonpb.IntentId{Value: payment.rawIntentID}); err != nil {
		// messaging.ErrMessageNotFound, ErrNoCashMessageReturn and
		// ErrWrongReturnIntent included: a validated payment never produces
		// them, so they are surfaced, not dropped.
		return fmt.Errorf("failed to mark payment returned: %w", err)
	}

	return e.sendCashMessage(ctx, chatID, payment, cashReturn{of: messageID})
}

// chatPayment is a validated chat payment, reloaded for the task that injects
// its cash message.
type chatPayment struct {
	taskID       uuid.UUID
	rawIntentID  []byte
	intentRecord *ocp_intent.Record
	chatMetadata *intentpb.ChatMetadata

	senderUserID *commonpb.UserId

	// recipients are who the payment paid, one per destination, in the
	// payment's own order: one for a SendPublicPayment, several for a
	// SendPublicMultiPayment.
	recipients []chatPaymentRecipient

	// amount is the whole payment, every recipient's part together.
	amount *commonpb.CryptoPaymentAmount

	// paymentRequestID is the payment request the payment paid into (a
	// split's share, or a collection's contribution), set by
	// recordRequestedPayment alone and carried on its cash message; nil for
	// every other payment.
	paymentRequestID *paymentrequestpb.PaymentRequestId
}

// chatPaymentRecipient is one recipient of a chat payment and their part of
// it, in the payment's currency and mint.
type chatPaymentRecipient struct {
	userID       *commonpb.UserId
	nativeAmount float64
	quarks       uint64
}

// loadChatPayment reloads the authoritative intent record a payment message
// task references, and resolves the payment's sender and recipients. It checks
// only what every chat payment shares; which chat the message goes to, and how
// many recipients it may name, is the caller's.
func (e *Executor) loadChatPayment(ctx context.Context, record *ocp_task.Record) (*chatPayment, error) {
	taskID, rawIntentID, intentRecord, err := e.loadIntent(ctx, record)
	if err != nil {
		return nil, err
	}

	// The task is only ever scheduled for a validated chat payment, which is
	// always a direct payment between Flipcash users carrying the matching
	// chat payment app metadata (enforced in intent.Integration.AllowCreation):
	// a SendPublicPayment to one of them, or a SendPublicMultiPayment to
	// several in a group.
	payment, err := intent.GetDirectPayment(intentRecord)
	if err != nil {
		return nil, err
	}

	senderUserID, err := e.accounts.GetUserId(ctx, &commonpb.PublicKey{Value: payment.Payer.PublicKey().ToBytes()})
	if err != nil {
		return nil, fmt.Errorf("failed to get sender user id: %w", err)
	}

	pubKeys := make([]*commonpb.PublicKey, len(payment.Destinations))
	for j, destination := range payment.Destinations {
		pubKeys[j] = &commonpb.PublicKey{Value: destination.Owner.PublicKey().ToBytes()}
	}
	userIDsByKey, err := e.accounts.GetUserIds(ctx, pubKeys)
	if err != nil {
		return nil, fmt.Errorf("failed to get recipient user ids: %w", err)
	}

	recipients := make([]chatPaymentRecipient, len(payment.Destinations))
	for j, destination := range payment.Destinations {
		userID, ok := userIDsByKey[destination.Owner.PublicKey().ToBase58()]
		if !ok {
			return nil, fmt.Errorf("recipient %s is not a flipcash user", destination.Owner.PublicKey().ToBase58())
		}
		recipients[j] = chatPaymentRecipient{
			userID:       userID,
			nativeAmount: destination.NativeAmount,
			quarks:       destination.Quarks,
		}
	}

	return &chatPayment{
		taskID:       taskID,
		rawIntentID:  rawIntentID,
		intentRecord: intentRecord,
		chatMetadata: intent.GetChatMetadata(intentRecord.AppMetadata),
		senderUserID: senderUserID,
		recipients:   recipients,
		amount:       payment.Amount,
	}, nil
}

// cashReturn is how a cash message takes part in a return of a payment
// (CashContent.payment_return), each part independent of the other.
type cashReturn struct {
	// offerIntentID, when set, makes the message offer its receiver a return
	// of the payment (payment_return.offer), the ID being the one the return
	// must use; the messaging store refuses an offer on anything but a cash
	// message to one receiver.
	offerIntentID *commonpb.IntentId

	// of, when set, marks the message as the return of the payment in the
	// message it names (payment_return.return_of).
	of *messagingpb.MessageId
}

// sendCashMessage sends the payment's cash message into chatID as the
// payer: carrying the whole payment as its total, and naming its recipient as
// its single receiver, or, for a payment to several, listing each recipient
// with their part, in the payment's order, as its multi receiver. A requested
// payment's message also carries the request's ID (payment.paymentRequestID);
// every other cash message leaves it unset.
//
// ret says how the message takes part in a return (see cashReturn); its zero
// value is a message that does neither. An offer's intent ID is stored beside
// the message rather than carried in it, which only a batch send can do, so
// every cash message goes through SendBatch with a batch of one, whose side
// effects are Send's.
//
// Idempotency under at-least-once delivery comes from the messaging layer:
// sends dedupe on (chatID, clientMessageID) for the same sender, and the
// client message ID is the task's UUID and the sender the payer, both stable
// across retries. A replayed send keeps the message and return ID the first
// send stored. A send whose ID names another sender's message would be
// refused (messaging.ErrClientMessageIDTaken) on every retry, but the task's
// UUID is drawn at random and reaches no client, so no one else can send
// with it first.
func (e *Executor) sendCashMessage(ctx context.Context, chatID *commonpb.ChatId, payment *chatPayment, ret cashReturn) error {
	cash := &messagingpb.CashContent{
		IntentId:    &commonpb.IntentId{Value: payment.rawIntentID},
		TotalAmount: payment.amount,
		// The verb is how the client renders the payment.
		Verb:             intent.GetChatPaymentVerb(payment.intentRecord.AppMetadata, payment.intentRecord.CreatedAt),
		PaymentRequestId: payment.paymentRequestID,
	}
	switch len(payment.recipients) {
	case 0:
		return errors.New("payment has no recipients")
	case 1:
		cash.Recipient = &messagingpb.CashContent_SingleReceiver{SingleReceiver: payment.recipients[0].userID}
	default:
		items := make([]*messagingpb.CashContent_Payment, len(payment.recipients))
		for j, recipient := range payment.recipients {
			items[j] = &messagingpb.CashContent_Payment{
				Receiver:     recipient.userID,
				NativeAmount: recipient.nativeAmount,
				Quarks:       recipient.quarks,
			}
		}
		cash.Recipient = &messagingpb.CashContent_MultiReceiver{MultiReceiver: &messagingpb.CashContent_Payments{Items: items}}
	}

	if ret.offerIntentID != nil || ret.of != nil {
		cash.PaymentReturn = &messagingpb.CashContent_Return{}
		if ret.offerIntentID != nil {
			cash.PaymentReturn.Offer = &messagingpb.CashContent_Return_Offer{}
		}
		if ret.of != nil {
			cash.PaymentReturn.ReturnOf = &messagingpb.CashContent_Return_ReturnOf{MessageId: ret.of}
		}
	}

	content := []*messagingpb.Content{{
		Type: &messagingpb.Content_Cash{Cash: cash},
	}}

	if _, err := e.sender.SendBatch(ctx, chatID, []messaging.OutgoingMessage{{
		SenderID:           payment.senderUserID,
		Content:            content,
		ClientMessageID:    &messagingpb.ClientMessageId{Value: payment.taskID[:]},
		CountsTowardUnread: true,
		ReturnIntentID:     ret.offerIntentID,
	}}); err != nil {
		return fmt.Errorf("failed to send payment message: %w", err)
	}

	return nil
}

// loadIntent reloads the authoritative intent record a task references by
// its reference ID, returning it with the task's UUID and the intent's raw ID.
func (e *Executor) loadIntent(ctx context.Context, record *ocp_task.Record) (taskID uuid.UUID, rawIntentID []byte, intentRecord *ocp_intent.Record, err error) {
	taskID, err = uuid.Parse(record.TaskId)
	if err != nil {
		return uuid.UUID{}, nil, nil, fmt.Errorf("task id is not a uuid: %w", err)
	}

	if record.ReferenceId == nil {
		return uuid.UUID{}, nil, nil, errors.New("task is missing the intent id reference")
	}

	intentID := *record.ReferenceId
	rawIntentID, err = base58.Decode(intentID)
	if err != nil {
		return uuid.UUID{}, nil, nil, fmt.Errorf("invalid intent id: %w", err)
	}

	intentRecord, err = e.ocpData.GetIntent(ctx, intentID)
	if err != nil {
		return uuid.UUID{}, nil, nil, fmt.Errorf("failed to get intent record: %w", err)
	}

	return taskID, rawIntentID, intentRecord, nil
}
