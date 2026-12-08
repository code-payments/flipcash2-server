package task

import (
	"context"
	"fmt"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	eventpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/event/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/event"
	"github.com/code-payments/flipcash2-server/intent"
	"github.com/code-payments/flipcash2-server/messaging"
	"github.com/code-payments/flipcash2-server/paymentrequest"
	ocp_data "github.com/code-payments/ocp-server/ocp/data"
	ocp_task "github.com/code-payments/ocp-server/ocp/data/task"
	ocp_integration "github.com/code-payments/ocp-server/ocp/integration"
)

// Executor executes Flipcash-defined tasks whose execution is guaranteed by
// the OCP task system. Tasks are delivered at least once and may execute
// concurrently on any process, so every handler must be idempotent.
type Executor struct {
	accounts account.Store
	chats    chat.Store
	messages messaging.Store
	requests paymentrequest.Store
	sender   *messaging.Sender
	ocpData  ocp_data.Provider

	// requestEvents announces a recorded requested payment (see
	// recordRequestedPayment).
	requestEvents *paymentrequest.Publisher
}

// NewExecutor constructs the task executor. messages is the messaging store,
// written to mark a payment's return offer returned (see
// sendReturnPaymentMessage); requests is the payment request store, written to
// record a requested payment (a split's share paid, or a collection's
// contribution). The record is announced (see paymentrequest.Publisher) on
// chatEventBus, the chat-keyed event bus, for a request in a group, and on
// userEventBus, the user-keyed one, to each member but the team account
// (sender's, see messaging.Sender.TeamAccount) for a request in a DM. Both
// buses are required, so no parent builds an Executor without deciding where
// a DM's updates go.
func NewExecutor(
	accounts account.Store,
	chats chat.Store,
	messages messaging.Store,
	requests paymentrequest.Store,
	sender *messaging.Sender,
	ocpData ocp_data.Provider,
	chatEventBus *event.Bus[*commonpb.ChatId, *eventpb.ChatEvent],
	userEventBus *event.Bus[*commonpb.UserId, *eventpb.Event],
) ocp_integration.TaskExecutor {
	return &Executor{
		accounts:      accounts,
		chats:         chats,
		messages:      messages,
		requests:      requests,
		sender:        sender,
		ocpData:       ocpData,
		requestEvents: paymentrequest.NewPublisher(chats, chatEventBus, userEventBus, sender.TeamAccount()),
	}
}

func (e *Executor) Execute(ctx context.Context, record *ocp_task.Record) error {
	switch record.Type {
	case intent.TaskTypeSendContactDmPaymentMessage:
		return e.sendContactDmPaymentMessage(ctx, record)
	case intent.TaskTypeSendDmPaymentMessage:
		return e.sendDmPaymentMessage(ctx, record)
	case intent.TaskTypeSendGroupPaymentMessage:
		return e.sendGroupPaymentMessage(ctx, record)
	case intent.TaskTypeRecordReactionBoost:
		return e.recordReactionBoost(ctx, record)
	case intent.TaskTypeRecordRequestedPayment:
		return e.recordRequestedPayment(ctx, record)
	case intent.TaskTypeSendReturnPaymentMessage:
		return e.sendReturnPaymentMessage(ctx, record)
	default:
		return fmt.Errorf("unknown task type %d", record.Type)
	}
}
