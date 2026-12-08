package paymentrequest

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	eventpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/event/v1"
	paymentrequestpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/paymentrequest/v1"

	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/event"
	"github.com/code-payments/flipcash2-server/model"
)

// Payment request updates are announced to whoever reads the request's chat,
// by the one Publisher every change goes through, which routes each by the
// chat's kind, told by its ID's length (see PaymentRequest.IsDM), as every
// chat update is:
//   - a group chat's, once on the chat's topic, excluding no one, so the
//     actor's own devices hear them too, and the delivery layer decides who
//     receives them: the chat's members, and a chat preview reading the chat
//     in full. A redacted preview never sees one, since redact.ChatUpdate
//     carries only what it knows to redact.
//   - a DM's, which has no chat topic, as the same ChatUpdate on each of its
//     two members' user topics, the actor's own included, as
//     messaging.Sender's DM updates are; never on the chat topic, and never
//     to the Flipcash team account, which is delivered nothing (see
//     messaging.NewSender), though no request is ever made in its DMs (see
//     Server.CreatePaymentRequest).
//
// A request is announced whole when it is created (Publisher.Created), its
// PayerSummary included, and every change after that as what it did at the
// version it produced (SharePaid, Contribution, Closed): clients apply a
// change to a copy at the version before it and refetch on a gap, so each
// change must be announced at most once and only by the write that made it,
// never on a no-op, whose version may be some other change's. Publishing is
// best effort: it queues the event, and a client reconciles a lost one by a
// refetch. A group's cannot fail; a DM's first reads its members (chat.Store
// GetMembers, which a store caches for DMs, whose membership is fixed), and a
// failed read is returned, announcing nothing.
//
// Expiry is never announced: it is the clock's, moves no version, and every
// reader derives it from ends_at.

// publishTimeout bounds a DM's members read, detached from the caller's
// cancellation: the change it announces has already been written, so a
// caller going away must not keep the other member from hearing of it.
const publishTimeout = 5 * time.Second

// Publisher announces the changes to payment requests (see above). It is
// shared by the Server and by whatever records a requested payment (the task
// executor), so every change is routed the same way.
type Publisher struct {
	chats        chat.Store
	chatEventBus *event.Bus[*commonpb.ChatId, *eventpb.ChatEvent]
	userEventBus *event.Bus[*commonpb.UserId, *eventpb.Event]

	// teamUserID is the Flipcash team account, never delivered to, nil when
	// there is none.
	teamUserID *commonpb.UserId
}

// NewPublisher returns a Publisher that announces a group's changes on
// chatEventBus and a DM's on userEventBus, to the DM's members as chats reads
// them, skipping teamUserID (nil when there is no team account). Every
// argument is required, so no parent builds one without deciding where a
// DM's updates go.
func NewPublisher(
	chats chat.Store,
	chatEventBus *event.Bus[*commonpb.ChatId, *eventpb.ChatEvent],
	userEventBus *event.Bus[*commonpb.UserId, *eventpb.Event],
	teamUserID *commonpb.UserId,
) *Publisher {
	return &Publisher{
		chats:        chats,
		chatEventBus: chatEventBus,
		userEventBus: userEventBus,
		teamUserID:   teamUserID,
	}
}

// Created announces r, just created, whole, as a reader sees it at now.
func (p *Publisher) Created(ctx context.Context, r *PaymentRequest, now time.Time) error {
	return p.publish(ctx, r, now, &paymentrequestpb.PaymentRequestUpdate{
		PaymentRequestId: proto.Clone(r.ID).(*paymentrequestpb.PaymentRequestId),
		Kind:             &paymentrequestpb.PaymentRequestUpdate_Created{Created: r.ToProto(now)},
	})
}

// SharePaid announces the payment, or marking, of userID's share of r,
// as Store.PayShare returned it from a write that changed it (a share paid, by
// payment or by hand, or a hand mark replaced by a payment), as the updates
// the proto lays down for a recorded payment, in order: the share as it now
// stands (SharePaymentUpdate), userID's Payer as it now stands (PayerUpdate),
// the request's PayerSummary as it now stands (PayerSummaryUpdate) and, when
// the write completed the request (PayShare's completed), its completion
// (StatusUpdate), last.
func (p *Publisher) SharePaid(ctx context.Context, r *PaymentRequest, userID *commonpb.UserId, completed bool, now time.Time) error {
	updates := []*paymentrequestpb.PaymentRequestUpdate_Update{
		{Kind: &paymentrequestpb.PaymentRequestUpdate_Update_SharePaymentUpdate{SharePaymentUpdate: &paymentrequestpb.PaymentRequestUpdate_SharePaymentUpdate{
			Share: proto.Clone(r.Share(userID)).(*paymentrequestpb.Share),
		}}},
		{Kind: &paymentrequestpb.PaymentRequestUpdate_Update_PayerUpdate{PayerUpdate: &paymentrequestpb.PaymentRequestUpdate_PayerUpdate{
			Payer: r.Payer(userID),
		}}},
		{Kind: &paymentrequestpb.PaymentRequestUpdate_Update_PayerSummaryUpdate{PayerSummaryUpdate: &paymentrequestpb.PaymentRequestUpdate_PayerSummaryUpdate{
			PayerSummary: r.PayerSummary(),
		}}},
	}
	if completed {
		updates = append(updates, statusUpdate(paymentrequestpb.PaymentRequestStatus_PAYMENT_REQUEST_STATUS_COMPLETED, r))
	}
	return p.publishUpdates(ctx, r, now, updates)
}

// Contribution announces userID's contribution to the collection r,
// paid by paid, as Store.RecordContribution returned it from a write that
// changed it (never a repeat, which is a no-op), as the updates the proto lays
// down for a recorded contribution, in order: userID's Payer as it now stands
// (PayerUpdate, see PaymentRequest.ContributionPayer, which is what the write
// stored) and the request's PayerSummary as it now stands
// (PayerSummaryUpdate). A contribution never ends a collection, so no
// StatusUpdate comes with it.
func (p *Publisher) Contribution(ctx context.Context, r *PaymentRequest, userID *commonpb.UserId, paid *paymentrequestpb.Paid, now time.Time) error {
	return p.publishUpdates(ctx, r, now, []*paymentrequestpb.PaymentRequestUpdate_Update{
		{Kind: &paymentrequestpb.PaymentRequestUpdate_Update_PayerUpdate{PayerUpdate: &paymentrequestpb.PaymentRequestUpdate_PayerUpdate{
			Payer: r.ContributionPayer(userID, paid),
		}}},
		{Kind: &paymentrequestpb.PaymentRequestUpdate_Update_PayerSummaryUpdate{PayerSummaryUpdate: &paymentrequestpb.PaymentRequestUpdate_PayerSummaryUpdate{
			PayerSummary: r.PayerSummary(),
		}}},
	})
}

// Closed announces the close of r, as Store.Close returned it from a
// write that changed it: the status change alone, since a close records no
// payment and leaves the PayerSummary as it was.
func (p *Publisher) Closed(ctx context.Context, r *PaymentRequest, now time.Time) error {
	return p.publishUpdates(ctx, r, now, []*paymentrequestpb.PaymentRequestUpdate_Update{
		statusUpdate(paymentrequestpb.PaymentRequestStatus_PAYMENT_REQUEST_STATUS_CLOSED, r),
	})
}

// statusUpdate is r leaving OPEN for status, at its stored ClosedAt, which
// the write that finalized it set.
func statusUpdate(status paymentrequestpb.PaymentRequestStatus, r *PaymentRequest) *paymentrequestpb.PaymentRequestUpdate_Update {
	return &paymentrequestpb.PaymentRequestUpdate_Update{
		Kind: &paymentrequestpb.PaymentRequestUpdate_Update_StatusUpdate{StatusUpdate: &paymentrequestpb.PaymentRequestUpdate_StatusUpdate{
			Status:   status,
			ClosedAt: timestamppb.New(*r.ClosedAt),
		}},
	}
}

// publishUpdates announces updates as the one change to r at its version.
func (p *Publisher) publishUpdates(ctx context.Context, r *PaymentRequest, now time.Time, updates []*paymentrequestpb.PaymentRequestUpdate_Update) error {
	return p.publish(ctx, r, now, &paymentrequestpb.PaymentRequestUpdate{
		PaymentRequestId: proto.Clone(r.ID).(*paymentrequestpb.PaymentRequestId),
		Kind: &paymentrequestpb.PaymentRequestUpdate_Updates_{Updates: &paymentrequestpb.PaymentRequestUpdate_Updates{
			Version: r.Version,
			Updates: updates,
		}},
	})
}

// publish announces update as one ChatUpdate for r's chat, routed by its kind
// (see above): a group's on its chat topic, and a DM's on each member's user
// topic but the team account's.
func (p *Publisher) publish(ctx context.Context, r *PaymentRequest, now time.Time, update *paymentrequestpb.PaymentRequestUpdate) error {
	e := &eventpb.Event{
		Id: model.MustGenerateEventID(),
		Ts: timestamppb.New(now),
		Type: &eventpb.Event_ChatUpdate{ChatUpdate: &eventpb.ChatUpdate{
			Chat: r.ChatID,
			PaymentRequestUpdates: &paymentrequestpb.PaymentRequestUpdateBatch{
				PaymentRequestUpdates: []*paymentrequestpb.PaymentRequestUpdate{update},
			},
		}},
	}

	if !r.IsDM() {
		p.chatEventBus.OnEvent(r.ChatID, &eventpb.ChatEvent{ChatId: r.ChatID, Event: e})
		return nil
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), publishTimeout)
	defer cancel()
	members, err := p.chats.GetMembers(ctx, r.ChatID)
	if err != nil {
		return fmt.Errorf("failed to get dm members: %w", err)
	}
	for _, m := range members {
		if p.teamUserID != nil && bytes.Equal(m.GetValue(), p.teamUserID.Value) {
			continue
		}
		p.userEventBus.OnEvent(m, e)
	}
	return nil
}
