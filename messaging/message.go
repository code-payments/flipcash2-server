package messaging

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	eventpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/event/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"
	paymentrequestpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/paymentrequest/v1"
	pollpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/poll/v1"

	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/database"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/paymentrequest"
	"github.com/code-payments/flipcash2-server/poll"
	"github.com/code-payments/flipcash2-server/redact"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

// maxMessagesPerPage is the most messages a GetMessages page carries: the
// response's validated cap on its MessageBatch.
const maxMessagesPerPage = 100

// pageOptions converts a request's QueryOptions into store options, with the
// page size clamped to max. A request's page_size may be larger than the
// response can carry (common.v1.QueryOptions allows up to 1024), and a larger
// page would cost the full read and then fail the response's validation, so
// it is clamped rather than refused, as QueryOptions allows ("Server may
// choose to return less items").
func pageOptions(protoOptions *commonpb.QueryOptions, max int) []database.QueryOption {
	opts := database.FromProtoQueryOptions(protoOptions)
	return append(opts, database.WithLimit(min(database.ApplyQueryOptions(opts...).Limit, max)))
}

func (s *Server) GetMessage(ctx context.Context, req *messagingpb.GetMessageRequest) (*messagingpb.GetMessageResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(zap.String("user_id", model.UserIDString(userID)))

	read, err := s.reading(ctx, log, req.ChatId, userID, req.GetViewMode())
	if err != nil {
		return nil, err
	}
	if read.reading == chat.ReadingDenied {
		return &messagingpb.GetMessageResponse{Result: messagingpb.GetMessageResponse_DENIED}, nil
	}

	msg, err := s.messages.GetMessage(ctx, req.ChatId, req.MessageId)
	switch {
	case errors.Is(err, ErrMessageNotFound):
		return &messagingpb.GetMessageResponse{Result: messagingpb.GetMessageResponse_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure getting message")
		return nil, status.Error(codes.Internal, "")
	}

	protos, err := s.present(ctx, log, read, []*Message{msg})
	if err != nil {
		return nil, err
	}

	return &messagingpb.GetMessageResponse{
		Result:  messagingpb.GetMessageResponse_OK,
		Message: protos[0],
	}, nil
}

func (s *Server) GetMessages(ctx context.Context, req *messagingpb.GetMessagesRequest) (*messagingpb.GetMessagesResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(zap.String("user_id", model.UserIDString(userID)))

	read, err := s.reading(ctx, log, req.ChatId, userID, req.GetViewMode())
	if err != nil {
		return nil, err
	}
	if read.reading == chat.ReadingDenied {
		return &messagingpb.GetMessagesResponse{Result: messagingpb.GetMessagesResponse_DENIED}, nil
	}

	var msgs []*Message
	if batch := req.GetMessageIds(); batch != nil {
		refs := make([]MessageRef, len(batch.MessageIds))
		for i, id := range batch.MessageIds {
			refs[i] = MessageRef{ChatID: req.ChatId, MessageID: id}
		}
		msgs, err = s.messages.GetMessagesByRefs(ctx, refs)
	} else {
		msgs, err = s.messages.GetMessages(ctx, req.ChatId, pageOptions(req.GetOptions(), maxMessagesPerPage)...)
	}
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure getting messages")
		return nil, status.Error(codes.Internal, "")
	}

	if len(msgs) == 0 {
		return &messagingpb.GetMessagesResponse{Result: messagingpb.GetMessagesResponse_NOT_FOUND}, nil
	}
	protos, err := s.present(ctx, log, read, msgs)
	if err != nil {
		return nil, err
	}
	return &messagingpb.GetMessagesResponse{
		Result:   messagingpb.GetMessagesResponse_OK,
		Messages: &messagingpb.MessageBatch{Messages: protos},
	}, nil
}

// present projects stored messages of one chat into what a read of the
// Messaging service returns (GetMessage, GetMessages, GetDelta): the messages
// as their reading answers them (see presentMessages), each with its reactions
// attached for the viewer (Message.reactions, see
// reactionSummariesBestEffort). It fails the read with Internal when a message
// cannot be redacted.
//
// The reactions are attached to the copy presentMessages returns, after any
// redaction, and are the same for a redacted reader as for a full one: they
// are an overlay on the conversation, not its words (see overlayStanding). A
// message with no reactions carries an empty summary, not none, so a client
// can tell "no one reacts to this" from "this copy says nothing of
// reactions", which is what every other carrier of a message means by leaving
// the field unset: a send's response, an event, a push, the Chat service's
// reads. It is also what a read falls back to when the reactions cannot be
// read (see reactionSummariesBestEffort): the messages are what was asked
// for, and a client refreshes an overlay it was not given.
//
// The two are read side by side, since neither needs the other, so the
// reactions add to a read's latency only what they take beyond resolving the
// messages' media.
func (s *Server) present(ctx context.Context, log *zap.Logger, read messageRead, msgs []*Message) ([]*messagingpb.Message, error) {
	var (
		wg        sync.WaitGroup
		reactions map[uint64]*messagingpb.ReactionSummary
	)
	wg.Go(func() {
		reactions = s.reactionSummariesBestEffort(ocp_metrics.NewGoroutineContext(ctx), log, read, msgs)
	})
	protos, err := presentMessages(ctx, log, s.media, read.reading, msgs)
	wg.Wait()
	if err != nil {
		return nil, status.Error(codes.Internal, "")
	}
	for _, p := range protos {
		p.Reactions = reactions[p.GetMessageId().GetValue()]
	}
	return protos, nil
}

// presentMessages projects stored messages into what a read returns for the
// given reading: the protos with their media resolved (see hydrateMedia) and,
// for a redacted reading, every message replaced by its placeholder (see
// redact.Message), each redacted as a message of its own chat. This is the
// one place a message read leaves the server — every read path of the
// Messaging service (GetMessage, GetMessages, GetDelta) and the Chat
// service's reads of chosen messages (see chatMessagingReader.Messages) —
// so all of them answer a redacted viewer the same way, and a page is wholly
// full or wholly redacted. It leaves Message.reactions unset: the Messaging
// service's reads attach them afterwards (see Server.present), and the Chat
// service's carry none.
//
// Media is resolved before redaction, not skipped for it: the placeholder
// keeps each rendition's intrinsic metadata — dimensions, blurhash — and drops
// only the download URL, and the metadata is what resolution supplies. A
// resolution failure is logged and the messages returned with their stored
// renditions, as before; a redaction failure is logged and returned as an
// error, since a message that cannot be redacted must not be returned to a
// viewer who may only see it redacted.
func presentMessages(ctx context.Context, log *zap.Logger, media Media, reading chat.Reading, msgs []*Message) ([]*messagingpb.Message, error) {
	protos := make([]*messagingpb.Message, len(msgs))
	for i, m := range msgs {
		protos[i] = m.ToProto()
	}
	if err := hydrateMedia(ctx, media, protos); err != nil {
		log.With(zap.Error(err)).Warn("Failure resolving media metadata")
	}
	if reading != chat.ReadingRedacted {
		return protos, nil
	}
	for i, p := range protos {
		redacted, err := redact.Message(msgs[i].ChatID, p)
		if err != nil {
			log.With(zap.Error(err), zap.Uint64("message_id", p.GetMessageId().GetValue())).Warn("Failure redacting message")
			return nil, fmt.Errorf("redacting message %d: %w", p.GetMessageId().GetValue(), err)
		}
		protos[i] = redacted
	}
	return protos, nil
}

func (s *Server) SendMessage(ctx context.Context, req *messagingpb.SendMessageRequest) (*messagingpb.SendMessageResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(zap.String("user_id", model.UserIDString(userID)))

	repliedMessageID, ok := clientAllowedContent(req.Content)
	if !ok {
		return &messagingpb.SendMessageResponse{Result: messagingpb.SendMessageResponse_DENIED}, nil
	}

	speaker, err := s.speakerStanding(ctx, log, req.ChatId, userID)
	if err != nil {
		return nil, err
	}
	if !speaker.CanSpeak {
		return &messagingpb.SendMessageResponse{Result: messagingpb.SendMessageResponse_DENIED}, nil
	}

	// What the chat takes as far as encryption goes (see encryptionVerdict).
	// Judged after the speaker gate so a non-member is DENIED like any other
	// send.
	switch encryptionVerdictOf(speaker, req.Content) {
	case encryptionNotAllowed:
		return &messagingpb.SendMessageResponse{Result: messagingpb.SendMessageResponse_ENCRYPTION_NOT_ALLOWED}, nil
	case encryptionRequired:
		return &messagingpb.SendMessageResponse{Result: messagingpb.SendMessageResponse_ENCRYPTION_REQUIRED}, nil
	}

	// The replied-to message must exist in this chat and be repliable. Checked
	// after membership so non-members can't probe which message IDs exist.
	if repliedMessageID != nil {
		repliedMessage, err := s.messages.GetMessage(ctx, req.ChatId, repliedMessageID)
		switch {
		case errors.Is(err, ErrMessageNotFound):
			return &messagingpb.SendMessageResponse{Result: messagingpb.SendMessageResponse_DENIED}, nil
		case err != nil:
			log.With(zap.Error(err)).Warn("Failure getting replied-to message")
			return nil, status.Error(codes.Internal, "")
		}
		if !repliedMessage.IsReplyable() {
			return &messagingpb.SendMessageResponse{Result: messagingpb.SendMessageResponse_DENIED}, nil
		}
	}

	// A poll may be sent only by its creator, in its chat, while it is open,
	// and only once: the send makes it live, as sent by this client message
	// ID, before the message is persisted and broadcast, so everyone who sees
	// the message can see the poll, and only a retry of that send passes again
	// (see poll.PrepareSend), which the sender then answers with the original
	// message. Only a public group reaches this: a private group's plaintext
	// was refused above, and its polls travel inside encrypted content.
	if pollID := sentPollID(req.Content); pollID != nil {
		switch err := poll.PrepareSend(ctx, s.polls, req.ChatId, userID, pollID, req.ClientMessageId, time.Now()); {
		case errors.Is(err, poll.ErrNotSendable):
			return &messagingpb.SendMessageResponse{Result: messagingpb.SendMessageResponse_DENIED}, nil
		case err != nil:
			log.With(zap.Error(err)).Warn("Failure preparing poll to send")
			return nil, status.Error(codes.Internal, "")
		}
	}

	// A payment request may be sent only by its creator, in its chat, but
	// whatever its status and any number of times: it is live from creation,
	// and sending it writes nothing on it (see canSendPaymentRequest). A
	// private group's plaintext was refused above, as for a poll, and its
	// requests travel inside encrypted content; a DM that reaches this is
	// refused, since a request is only ever made in a group.
	if requestID := sentPaymentRequestID(req.Content); requestID != nil {
		allowed, err := canSendPaymentRequest(ctx, s.requests, req.ChatId, userID, requestID)
		if err != nil {
			log.With(zap.Error(err)).Warn("Failure getting payment request to send")
			return nil, status.Error(codes.Internal, "")
		}
		if !allowed {
			return &messagingpb.SendMessageResponse{Result: messagingpb.SendMessageResponse_DENIED}, nil
		}
	}

	// Share any media into the chat — validate the sender owns each blob and it is
	// a READY original, then grant the chat listen access — before the message is
	// persisted and broadcast, so the grants are durable before any recipient can
	// resolve the blobs.
	if denied, err := s.shareMessageMedia(ctx, log, userID, req.ChatId, req.Content); err != nil {
		return nil, err
	} else if denied {
		return &messagingpb.SendMessageResponse{Result: messagingpb.SendMessageResponse_DENIED}, nil
	}

	// The one send marked FromClient: the caller's client message ID is kept
	// on the message and carried on every copy of it, so the caller's clients
	// can match each copy to their pending send (see Message.client_message_id).
	sent, err := s.sender.SendBatch(ctx, req.ChatId, []OutgoingMessage{{
		SenderID:           userID,
		Content:            req.Content,
		ClientMessageID:    req.ClientMessageId,
		CountsTowardUnread: true,
		FromClient:         true,
	}})
	if errors.Is(err, ErrClientMessageIDTaken) {
		// The ID names a message another sender sent in this chat, so this is
		// no retry of the caller's, and is not answered with that message.
		return &messagingpb.SendMessageResponse{Result: messagingpb.SendMessageResponse_DENIED}, nil
	} else if err != nil {
		return nil, err
	}

	return &messagingpb.SendMessageResponse{
		Result:  messagingpb.SendMessageResponse_OK,
		Message: sent[0],
	}, nil
}

func (s *Server) EditMessage(ctx context.Context, req *messagingpb.EditMessageRequest) (*messagingpb.EditMessageResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(zap.String("user_id", model.UserIDString(userID)))

	// The replacement content is held to the same whitelist as a send, less a
	// poll or a payment request, which are only ever sent: a message is never
	// edited into one.
	repliedMessageID, ok := clientAllowedContent(req.Content)
	if !ok || sentPollID(req.Content) != nil || sentPaymentRequestID(req.Content) != nil {
		return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_DENIED}, nil
	}

	speaker, err := s.speakerStanding(ctx, log, req.ChatId, userID)
	if err != nil {
		return nil, err
	}
	if !speaker.CanSpeak {
		return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_DENIED}, nil
	}

	// The same rule as a send.
	switch encryptionVerdictOf(speaker, req.Content) {
	case encryptionNotAllowed:
		return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_ENCRYPTION_NOT_ALLOWED}, nil
	case encryptionRequired:
		return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_ENCRYPTION_REQUIRED}, nil
	}

	// The target must exist in this chat. Checked after membership so non-members
	// can't probe which message IDs exist.
	msg, err := s.messages.GetMessage(ctx, req.ChatId, req.MessageId)
	switch {
	case errors.Is(err, ErrMessageNotFound):
		return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_MESSAGE_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure getting message to edit")
		return nil, status.Error(codes.Internal, "")
	}

	// Only the original sender may edit their own message; a system message (no
	// sender) is never user-editable.
	if msg.SenderID == nil || !bytes.Equal(msg.SenderID.Value, userID.Value) {
		return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_DENIED}, nil
	}

	// Only user-authored conversational content is editable; a cash payment, a
	// system message, or an already-deleted tombstone is not (see IsEditable).
	if !msg.IsEditable() {
		return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_CANNOT_EDIT}, nil
	}

	// When the new content is a reply, the replied-to message must exist in this
	// chat and be repliable — the same rule a send is held to.
	if repliedMessageID != nil {
		repliedMessage, err := s.messages.GetMessage(ctx, req.ChatId, repliedMessageID)
		switch {
		case errors.Is(err, ErrMessageNotFound):
			return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_DENIED}, nil
		case err != nil:
			log.With(zap.Error(err)).Warn("Failure getting replied-to message")
			return nil, status.Error(codes.Internal, "")
		}
		if !repliedMessage.IsReplyable() {
			return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_DENIED}, nil
		}
	}

	// New media on an edit is shared into the chat just like a send, before the
	// edit is persisted and broadcast.
	if denied, err := s.shareMessageMedia(ctx, log, userID, req.ChatId, req.Content); err != nil {
		return nil, err
	} else if denied {
		return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_DENIED}, nil
	}

	now := time.Now().UTC()
	updated, err := s.messages.EditMessage(ctx, req.ChatId, req.MessageId, req.Content, now, req.ExpectedEventSequence)
	switch {
	case errors.Is(err, ErrEventSequenceConflict):
		// The optimistic guard rejected a stale expectation: a concurrent edit or
		// delete advanced the message past the version the caller edited against.
		// Unlike a delete an edit has no idempotent end-state to absorb, so this is
		// always a genuine conflict; surface the current state for the client to
		// reconcile rather than retrying blindly.
		return &messagingpb.EditMessageResponse{
			Result:  messagingpb.EditMessageResponse_CONFLICT,
			Message: updated.ToProto(),
		}, nil
	case errors.Is(err, ErrMessageNotFound):
		return &messagingpb.EditMessageResponse{Result: messagingpb.EditMessageResponse_MESSAGE_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure editing message")
		return nil, status.Error(codes.Internal, "")
	}

	// The edit rides only the event log: no new_messages (so no push, and no spurious
	// "new message" on pre-event-log clients) and no unread/pointer change. Members
	// apply the edit live via the message_edited event, or pick it up on their next
	// history load.
	updatedProto := updated.ToProto()
	// Resolve media metadata onto the edited message before it is broadcast and
	// returned. Best-effort: the edit is already committed, so a resolution failure
	// just leaves Blob unset for the client to re-fetch rather than failing the edit.
	if err := hydrateMedia(ctx, s.media, []*messagingpb.Message{updatedProto}); err != nil {
		log.With(zap.Error(err)).Warn("Failure resolving media metadata for edit")
	}
	s.sender.publishChatUpdate(ctx, log, req.ChatId, &eventpb.ChatUpdate{
		Events: &messagingpb.EventBatch{Events: []*messagingpb.Event{NewMessageEditedEvent(updatedProto)}},
	}, nil, nil)

	return &messagingpb.EditMessageResponse{
		Result:  messagingpb.EditMessageResponse_OK,
		Message: updatedProto,
	}, nil
}

func (s *Server) DeleteMessage(ctx context.Context, req *messagingpb.DeleteMessageRequest) (*messagingpb.DeleteMessageResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(zap.String("user_id", model.UserIDString(userID)))

	// The speaker gate less a silence (see canDelete): a silenced member may
	// still take back their own messages.
	if allowed, err := s.canDelete(ctx, log, req.ChatId, userID); err != nil {
		return nil, err
	} else if !allowed {
		return &messagingpb.DeleteMessageResponse{Result: messagingpb.DeleteMessageResponse_DENIED}, nil
	}

	// The target must exist in this chat. Checked after membership so non-members
	// can't probe which message IDs exist.
	msg, err := s.messages.GetMessage(ctx, req.ChatId, req.MessageId)
	switch {
	case errors.Is(err, ErrMessageNotFound):
		return &messagingpb.DeleteMessageResponse{Result: messagingpb.DeleteMessageResponse_MESSAGE_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure getting message to delete")
		return nil, status.Error(codes.Internal, "")
	}

	// Only the original sender may delete their own message; a system message (no
	// sender) is never user-deletable.
	if msg.SenderID == nil || !bytes.Equal(msg.SenderID.Value, userID.Value) {
		return &messagingpb.DeleteMessageResponse{Result: messagingpb.DeleteMessageResponse_DENIED}, nil
	}

	// Deleting an already-deleted message is an idempotent no-op: the desired end
	// state (tombstoned) already holds, so return OK with the current tombstone
	// without advancing the event log or re-broadcasting. This makes a retried or
	// double-tapped delete — whose expected_event_sequence is now stale — succeed
	// rather than fail. A tombstone is also non-deletable, so this precedes the
	// IsDeletable check below.
	if msg.IsDeleted() {
		return &messagingpb.DeleteMessageResponse{
			Result:  messagingpb.DeleteMessageResponse_OK,
			Message: msg.ToProto(),
		}, nil
	}

	if !msg.IsDeletable() {
		return &messagingpb.DeleteMessageResponse{Result: messagingpb.DeleteMessageResponse_CANNOT_DELETE}, nil
	}

	now := time.Now().UTC()
	updated, err := s.messages.DeleteMessage(ctx, req.ChatId, req.MessageId, userID, now, req.ExpectedEventSequence)
	switch {
	case errors.Is(err, ErrEventSequenceConflict):
		// The optimistic guard rejected a stale expectation. If the message is
		// already tombstoned, the delete's intent is already satisfied, so treat it
		// as the same idempotent no-op as above — this also covers the window where
		// the eventually-consistent pre-read missed a just-completed delete.
		// Otherwise it's a genuine conflict (e.g. a concurrent edit): surface the
		// current state so the client can reconcile rather than retrying blindly.
		if updated.IsDeleted() {
			return &messagingpb.DeleteMessageResponse{
				Result:  messagingpb.DeleteMessageResponse_OK,
				Message: updated.ToProto(),
			}, nil
		}
		return &messagingpb.DeleteMessageResponse{
			Result:  messagingpb.DeleteMessageResponse_CONFLICT,
			Message: updated.ToProto(),
		}, nil
	case errors.Is(err, ErrMessageNotFound):
		return &messagingpb.DeleteMessageResponse{Result: messagingpb.DeleteMessageResponse_MESSAGE_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure deleting message")
		return nil, status.Error(codes.Internal, "")
	}

	// The tombstone rides only the event log: no new_messages (so no push, and no
	// spurious "new message" on pre-event-log clients) and no unread/pointer change.
	// Members apply the deletion live via the message_deleted event, or pick it up
	// on their next history load.
	updatedProto := updated.ToProto()
	s.sender.publishChatUpdate(ctx, log, req.ChatId, &eventpb.ChatUpdate{
		Events: &messagingpb.EventBatch{Events: []*messagingpb.Event{NewMessageDeletedEvent(updatedProto)}},
	}, nil, nil)

	return &messagingpb.DeleteMessageResponse{
		Result:  messagingpb.DeleteMessageResponse_OK,
		Message: updatedProto,
	}, nil
}

// clientAllowedContent reports whether content is a message body a client may
// author via SendMessage or EditMessage, and extracts the replied-to message ID
// when it is a reply. The permitted set is a whitelist — currently a text or media
// message, a reply whose own body is text or media, encrypted content, a poll
// widget or a payment request widget — so it excludes server-injected content
// (e.g. cash payment messages, and every other widget, which only the server
// sends; see flipcashteam) and any content type added later until it is
// explicitly allowed. A text, as a message or a reply's body, may carry link
// previews, each of which must be well formed and describe a whole link in
// that text (see validLinkPreviews); a media caption may carry none. A poll
// widget and a payment request widget are top-level only, never a reply's
// body, and are sent, never edited in (see sentPollID and
// sentPaymentRequestID); whether its sender may send a poll is the poll's to
// say (see poll.PrepareSend), and a payment request only its creator sends,
// in its chat (see canSendPaymentRequest). repliedMessageID is non-nil only for a valid reply,
// signaling the caller to verify the replied-to message exists and is
// repliable. Whether encrypted content is allowed depends on the chat and so
// is the caller's to enforce (see encryptionVerdictOf), which also keeps an
// encrypted message from being edited down to plaintext: the only chats that
// take encrypted content take nothing else.
//
// Encrypted content is opaque: whatever it wraps — the proto allows text, media,
// or a reply whose body is either — is the recipient's to check, not the
// server's, so a reply inside it names a replied-to message the server never
// sees or verifies, and media inside it names blobs the server never shares
// into the chat (an encrypted blob is granted to its chat when it becomes READY,
// see blob.Finalizer) and never hydrates.
func clientAllowedContent(content []*messagingpb.Content) (repliedMessageID *messagingpb.MessageId, ok bool) {
	if len(content) != 1 {
		return nil, false
	}
	switch c := content[0].Type.(type) {
	case *messagingpb.Content_Text:
		return nil, validLinkPreviews(c.Text)
	case *messagingpb.Content_Media:
		return nil, validClientMedia(c.Media)
	case *messagingpb.Content_Reply:
		if len(c.Reply.Content) != 1 {
			return nil, false
		}
		if !validReplyBody(c.Reply.Content[0]) {
			return nil, false
		}
		return c.Reply.RepliedMessageId, true
	case *messagingpb.Content_Encrypted:
		return nil, true
	case *messagingpb.Content_Widget:
		return nil, c.Widget.GetPoll() != nil || c.Widget.GetPaymentRequest() != nil
	default:
		return nil, false
	}
}

// sentPollID returns the poll a message body sends, or nil when it sends none.
// A poll is only ever sent as the whole body (see clientAllowedContent).
func sentPollID(content []*messagingpb.Content) *pollpb.PollId {
	if len(content) != 1 {
		return nil
	}
	return content[0].GetWidget().GetPoll().GetPollId()
}

// sentPaymentRequestID returns the payment request a message body sends, or
// nil when it sends none. A request is only ever sent as the whole body (see
// clientAllowedContent).
func sentPaymentRequestID(content []*messagingpb.Content) *paymentrequestpb.PaymentRequestId {
	if len(content) != 1 {
		return nil
	}
	return content[0].GetWidget().GetPaymentRequest().GetPaymentRequestId()
}

// canSendPaymentRequest reports whether userID may send the payment request
// requestID in chatID as a messagingpb.PaymentRequestWidget: only its creator,
// and only in the chat it was made for. Unlike a poll's, the send is judged
// whatever the request's status, may be made any number of times, and writes
// nothing on the request, which is live from creation and shown alike by every
// message carrying it (see paymentrequest). A request that does not exist is
// refused like any other, so the refusal says nothing of which IDs exist.
func canSendPaymentRequest(ctx context.Context, requests paymentrequest.Store, chatID *commonpb.ChatId, userID *commonpb.UserId, requestID *paymentrequestpb.PaymentRequestId) (bool, error) {
	r, err := requests.Get(ctx, requestID)
	switch {
	case errors.Is(err, paymentrequest.ErrNotFound):
		return false, nil
	case err != nil:
		return false, err
	}
	return bytes.Equal(r.ChatID.GetValue(), chatID.GetValue()) && bytes.Equal(r.Creator.GetValue(), userID.GetValue()), nil
}

// isEncrypted reports whether content is end-to-end encrypted (see
// messagingpb.EncryptedContent). Encrypted content is only ever top-level,
// never a reply's body (see clientAllowedContent).
func isEncrypted(content []*messagingpb.Content) bool {
	return len(content) == 1 && content[0].GetEncrypted() != nil
}

// encryptionVerdict is what a chat says of content as far as encryption goes
// (see encryptionVerdictOf): it takes it, it takes no encrypted content like
// it, or it takes nothing but encrypted content.
type encryptionVerdict uint8

const (
	encryptionOK encryptionVerdict = iota
	encryptionNotAllowed
	encryptionRequired
)

// encryptionVerdictOf judges content against the speaker's standing in the
// chat (see chat.SpeakerStanding), the one thing in encrypted content the server
// reads being its scheme. What a chat takes is the chat domain's to say and
// comes with the standing; this only applies it:
//
//   - EncryptionNone (a public group) takes plaintext alone: any encrypted
//     content is ENCRYPTION_NOT_ALLOWED.
//   - EncryptionRequired (a DM, or a private group with its key) takes
//     encrypted content under the standing's Scheme and nothing else: plaintext is
//     ENCRYPTION_REQUIRED, including a reply, which is encrypted whole, and
//     any other scheme is ENCRYPTION_NOT_ALLOWED.
//
// It is asked only of a speaker the gate admitted, so a keyless private
// group, whose members the gate refuses, never reaches it.
func encryptionVerdictOf(speaker chat.SpeakerStanding, content []*messagingpb.Content) encryptionVerdict {
	if !isEncrypted(content) {
		if speaker.Encryption == chat.EncryptionRequired {
			return encryptionRequired
		}
		return encryptionOK
	}
	if speaker.Encryption == chat.EncryptionNone || content[0].GetEncrypted().Scheme != speaker.Scheme {
		return encryptionNotAllowed
	}
	return encryptionOK
}

// validReplyBody reports whether a reply's body is content a client may author:
// text with well-formed link previews, or well-formed media.
func validReplyBody(content *messagingpb.Content) bool {
	switch c := content.Type.(type) {
	case *messagingpb.Content_Text:
		return validLinkPreviews(c.Text)
	case *messagingpb.Content_Media:
		return validClientMedia(c.Media)
	default:
		return false
	}
}
