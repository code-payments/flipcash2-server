package messaging

import (
	"bytes"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/pkg/errors"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	chatpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/chat/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	eventpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/event/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"

	"github.com/code-payments/flipcash2-server/badge"
	"github.com/code-payments/flipcash2-server/blocklist"
	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/event"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/profile"
	"github.com/code-payments/flipcash2-server/push"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
	ocp_data "github.com/code-payments/ocp-server/ocp/data"
)

// sideEffectTimeout bounds the post-persistence side effects of a send
// (broadcast, pointer advance, last-message bump, pushes) once they have been
// detached from the caller's cancellation.
const sideEffectTimeout = 5 * time.Second

// Sender is the engine behind a message send: it persists the message and
// performs every side effect — advancing the sender's read pointer, bumping the
// chat's last message, broadcasting (with pushes) to members, and, in a group,
// recording the sender's activity. It carries no
// authentication or transport concerns, so internal callers (e.g. injecting a
// cash message after a payment) can construct just a Sender rather than the full
// gRPC Server. The Server holds one and delegates SendMessage to it.
type Sender struct {
	log *zap.Logger

	badges     badge.Store
	chats      chat.Store
	messages   Store
	profiles   profile.Store
	blocklists blocklist.Store

	// media resolves blob metadata so a broadcast new-message event carries the
	// same resolved media a read would. Hydration is best-effort and a no-op for
	// media-free sends (e.g. server-authored cash messages).
	media Media

	ocpData ocp_data.Provider

	pusher push.Pusher

	userEventBus *event.Bus[*commonpb.UserId, *eventpb.Event]
	chatEventBus *event.Bus[*commonpb.ChatId, *eventpb.ChatEvent]

	// pushPageSize, pushMutedWholeSetCap and pushPageSlots shape the push
	// fan-out (see push.go); the defaults are production's, and the options
	// exist so tests can drive a multi-page walk over a handful of members.
	pushPageSize         int
	pushMutedWholeSetCap uint64

	// pushPageSlots bounds how many group pages this Sender has in send at
	// once across every fan-out it runs, one token per page in flight (see
	// defaultPushPageConcurrency). It is what makes a walk's pages send in
	// parallel, and what stops a burst of sends into large groups from
	// running unboundedly many page sends at once.
	pushPageSlots chan struct{}

	// teamUserID is the Flipcash team account (see NewSender), nil when there
	// is none.
	teamUserID *commonpb.UserId
}

// SenderOption configures a Sender beyond its dependencies.
type SenderOption func(*Sender)

// WithPushPageSize sets how many members a push fan-out walks per page (see
// defaultPushPageSize). Values below one are ignored.
func WithPushPageSize(n int) SenderOption {
	return func(s *Sender) {
		if n > 0 {
			s.pushPageSize = n
		}
	}
}

// WithPushMutedWholeSetCap sets the recorded-mute count at or below which a
// fan-out reads a chat's muted set whole rather than per page (see
// defaultPushMutedWholeSetCap). Zero forces the per-page read for every
// group.
func WithPushMutedWholeSetCap(n uint64) SenderOption {
	return func(s *Sender) { s.pushMutedWholeSetCap = n }
}

// WithPushPageConcurrency sets how many group pages the Sender sends at once
// across every fan-out it runs (see defaultPushPageConcurrency). One
// serializes pages, as a walk did before pages were sent concurrently.
// Values below one are ignored.
func WithPushPageConcurrency(n int) SenderOption {
	return func(s *Sender) {
		if n > 0 {
			s.pushPageSlots = make(chan struct{}, n)
		}
	}
}

// NewSender returns a Sender. teamUserID is the Flipcash team account (see
// flipcashteam), nil when there is none: it is an argument rather than an
// option so that a parent cannot build a Sender without deciding it, since a
// Sender that does not know the team delivers every event in its DMs to it.
//
// The team account is one the server writes as and nobody reads as, in a DM
// with every user. A send by it does not advance its read pointer, which
// would only claim, to the user it talks to, that it had read what they
// sent. And nothing in its DMs is delivered to it, on the event stream or by
// push (see publishChatUpdate): a stream opened as it would carry every event
// in every one of its DMs, and a push to it is a profile, mute, blocklist and
// token read spent on an account with no devices. The user it talks to hears
// about everything as usual. Nor is it pushed to in a group it is a member
// of, the private groups it creates for users among them, whoever sends:
// every page of a group's push fan-out drops it (see pushSentMessages), and
// the group's other members hear about everything as usual. A group's events
// go out on its chat topic, which reaches only the streams subscribed to it,
// and the team opens none.
//
// Its DMs are the team's to write in alone: they carry a Never speaker rule
// (see chat.RuleEvaluator, which the parent builds with the same team
// account), so the Server refuses every send, edit, deletion and typing
// notification in one, whoever asks, the team account included, and the team
// only ever writes through the Sender, which no rule gates. A user cannot
// message it.
//
// Its DMs are created with it excluded from the feed, which the parent
// configures the chat store to do for every DM with it (see
// chat.FeedExclusions), so no send in them moves its copy of the chat's
// activity either: its copies of every DM share one partition, which would
// take a write from every message in all of them, and the feed they order is
// one nobody reads.
func NewSender(
	log *zap.Logger,
	badges badge.Store,
	chats chat.Store,
	messages Store,
	profiles profile.Store,
	blocklists blocklist.Store,
	media Media,
	ocpData ocp_data.Provider,
	pusher push.Pusher,
	userEventBus *event.Bus[*commonpb.UserId, *eventpb.Event],
	chatEventBus *event.Bus[*commonpb.ChatId, *eventpb.ChatEvent],
	teamUserID *commonpb.UserId,
	opts ...SenderOption,
) *Sender {
	s := &Sender{
		log:          log,
		badges:       badges,
		chats:        chats,
		messages:     messages,
		profiles:     profiles,
		blocklists:   blocklists,
		media:        media,
		ocpData:      ocpData,
		pusher:       pusher,
		userEventBus: userEventBus,
		chatEventBus: chatEventBus,

		teamUserID: teamUserID,

		pushPageSize:         defaultPushPageSize,
		pushMutedWholeSetCap: defaultPushMutedWholeSetCap,
		pushPageSlots:        make(chan struct{}, defaultPushPageConcurrency),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// OutgoingMessage is one message of a SendBatch: what Send takes per message,
// minus the chat, which a batch shares, plus what only a batch carries,
// ReturnIntentID and FromClient.
type OutgoingMessage struct {
	SenderID           *commonpb.UserId // nil for a system message
	Content            []*messagingpb.Content
	ClientMessageID    *messagingpb.ClientMessageId
	CountsTowardUnread bool

	// ReturnIntentID, when set, is stored as the message's return offer
	// (MessageInput.ReturnIntentID, see CashMessageReturn) and appears in
	// nothing the send returns or broadcasts. Send has no way to carry it: a
	// sender offering a return sends a batch of one through SendBatch. On a
	// retried send the ID the first send stored stands.
	ReturnIntentID *commonpb.IntentId

	// FromClient marks a message a user's client sent with the SendMessage
	// RPC, the one caller that sets it: ClientMessageID is then the client's
	// and is kept on the message and carried on every copy of it, the send's
	// result, its events, reads and pushes alike (see
	// MessageInput.FromClient). Every server-authored send leaves it false,
	// so its derived ID stays the server's idempotency key and reaches no
	// client. Send has no way to set it, as for ReturnIntentID.
	FromClient bool
}

// Send persists content as a message in the chat and performs every side effect
// of a send. It is SendBatch with a batch of one, for internal, server-authored
// sends, which bypass the SendMessage RPC's client-side content and membership
// checks (e.g. injecting a cash message after a payment settles). Its message
// is never FromClient: the RPC sends through SendBatch, as a batch of one
// marked FromClient (see OutgoingMessage.FromClient).
func (s *Sender) Send(
	ctx context.Context,
	chatID *commonpb.ChatId,
	senderID *commonpb.UserId,
	content []*messagingpb.Content,
	clientMessageID *messagingpb.ClientMessageId,
	countsTowardUnread bool,
) (*messagingpb.Message, error) {
	sent, err := s.SendBatch(ctx, chatID, []OutgoingMessage{{
		SenderID:           senderID,
		Content:            content,
		ClientMessageID:    clientMessageID,
		CountsTowardUnread: countsTowardUnread,
	}})
	if err != nil {
		return nil, err
	}
	return sent[0], nil
}

// SendBatch persists a batch of messages in one chat atomically (see
// Store.PutMessages) and performs every side effect of a send once for the
// whole batch. It first broadcasts one update carrying every message and the
// chat's new last activity to all members, so that delivery waits on nothing
// but the write. It then advances each sender's own read pointer past the
// last message they sent in it and records the batch's last message as the
// chat's most recent, tells a DM's members of the pointers that moved in a
// second update (a group send publishes once), and in a group records each
// sender's activity (see recordGroupSenders). The result is in batch order.
//
// A SenderID may be nil to denote a system message, in which case no read
// pointer is advanced for it. CountsTowardUnread controls whether a message
// advances the chat's unread sequence: true for user-authored messages (the
// sender doesn't see their own message as unread because their read pointer is
// advanced past it), false for messages that shouldn't bump anyone's unread
// count. Sends are idempotent on the batch's client message IDs: a retry returns
// the originally persisted messages and skips the side effects, which already
// ran on the first send — re-running them would duplicate pushes to members.
// Only a sender's own send is retried that way: a batch whose every ID names a
// message, one of them sent by a different sender, is refused with
// ErrClientMessageIDTaken, and nothing is persisted or sent (a batch only some
// of whose IDs are spent fails as Internal, as before; see ErrPartialReplay).
// Each message earns its own push, as it would sent alone. A message marked
// FromClient carries its client message ID on every copy (see
// OutgoingMessage.FromClient); every other carries none.
//
// It is for server-authored sends whose messages must be seen together or not
// at all (e.g. a chat's opening messages); a client sends one at a time, and
// the SendMessage RPC sends that one as a batch of one, marked FromClient.
func (s *Sender) SendBatch(
	ctx context.Context,
	chatID *commonpb.ChatId,
	outgoing []OutgoingMessage,
) ([]*messagingpb.Message, error) {
	log := s.log
	if senderID := commonSender(outgoing); senderID != nil {
		log = log.With(zap.String("user_id", model.UserIDString(senderID)))
	}

	if err := chatID.Validate(); err != nil {
		return nil, errors.Wrap(err, "chat id failed validation")
	}
	if len(outgoing) == 0 {
		return nil, errors.New("expected at least one message")
	}
	// now is when the send arrived. A store that has to retry the write stamps
	// the messages later than this (see Store.PutMessages), so everything
	// after the write reads a message's time off the stored message.
	now := time.Now().UTC()
	inputs := make([]MessageInput, len(outgoing))
	for i, out := range outgoing {
		if err := out.SenderID.Validate(); err != nil {
			return nil, errors.Wrap(err, "sender id failed validation")
		}
		if len(out.Content) != 1 {
			return nil, errors.New("expected one piece of content")
		}
		if err := out.Content[0].Validate(); err != nil {
			return nil, errors.Wrap(err, "content failed validation")
		}
		if err := out.ClientMessageID.Validate(); err != nil {
			return nil, errors.Wrap(err, "client message id failed validation")
		}
		inputs[i] = MessageInput{
			SenderID:           out.SenderID,
			Content:            out.Content,
			Timestamp:          now,
			ClientMessageID:    out.ClientMessageID,
			CountsTowardUnread: out.CountsTowardUnread,
			ReturnIntentID:     out.ReturnIntentID,
			FromClient:         out.FromClient,
		}
	}

	msgs, created, err := s.messages.PutMessages(ctx, chatID, inputs)
	if errors.Is(err, ErrClientMessageIDTaken) {
		// Not a retry of this send: an ID names a message someone else sent.
		// It is the request's fault, not the server's, so it is not a warning;
		// but a server-authored send refused here means a member took its
		// derived ID first, and is worth being able to find. Returned as is,
		// so the SendMessage RPC can answer it as DENIED.
		log.Info("Client message id names another sender's message", zap.String("chat_id", model.ChatIDString(chatID)))
		return nil, ErrClientMessageIDTaken
	}
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure persisting messages")
		return nil, status.Error(codes.Internal, "")
	}

	// Build the message protos once and resolve their media metadata, so the
	// protos returned to the caller (the SendMessage response) and the ones
	// broadcast to members carry the same hydrated messages. Best-effort and a
	// no-op for media-free sends; the messages are already persisted, so a
	// resolution failure just leaves Blob unset for clients to re-fetch.
	msgProtos := make([]*messagingpb.Message, len(msgs))
	for i, msg := range msgs {
		msgProtos[i] = msg.ToProto()
	}
	if s.media != nil {
		if err := hydrateMedia(ctx, s.media, msgProtos); err != nil {
			log.With(zap.Error(err)).Warn("Failure resolving media metadata")
		}
	}

	// A retried send (same client message IDs) already ran every side effect
	// when the messages were first persisted — most importantly the push to
	// members. Re-running them would duplicate notifications, so return the
	// original messages and stop here.
	if !created {
		return msgProtos, nil
	}

	// The messages are now durable, and a retry skips the side effects below —
	// so one lost here (most importantly the push) is never re-run. Detach from
	// the caller's cancellation so a client disconnect or RPC deadline can't
	// abort them, keeping context values (auth/trace metadata) intact. The
	// timeout bounds the work, since the side effects run synchronously in the
	// handler and a never-canceled context would let a wedged call hold it
	// forever.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sideEffectTimeout)
	defer cancel()

	// Notify all members (including the senders' other devices) of the new
	// messages first, ahead of the bookkeeping below. Nothing there is needed
	// to deliver a message, and concurrent sends publish in the order their
	// handlers get here, not the order they committed: every store call made
	// between the commit and this publish is time in which a later message's
	// update can overtake this one. Each send rides the gap-detected event log
	// as a message_sent event, and only there: the deprecated new_messages
	// field is no longer populated, so a message crosses the wire once per
	// recipient. msgProtos were already built and media-hydrated above. A DM's
	// members are loaded by the publish, which is no read where the chat store
	// holds a DM's fixed membership (see chat/cache).
	//
	// The update also carries the chat's new last activity, the last message's
	// timestamp, although the write that records it has yet to run. It is
	// announced on the assumption that the write succeeds, so that a send is
	// one publish and a group never needs a second for this alone. That is a
	// deliberate exception to publishing only what a write changed: when the
	// write turns out to be a no-op (a later message got there first) or
	// fails, members were still told this message's time. That is the time of
	// a message the chat holds, so it is never ahead of the chat's newest, and
	// the next send's bump repairs a record a failure left behind.
	events := make([]*messagingpb.Event, len(msgProtos))
	for i, msgProto := range msgProtos {
		events[i] = NewMessageSentEvent(msgProto)
	}
	last := msgs[len(msgs)-1]
	s.publishChatUpdate(ctx, log, chatID, &eventpb.ChatUpdate{
		Events: &messagingpb.EventBatch{Events: events},
		MetadataUpdates: []*chatpb.MetadataUpdate{{
			Kind: &chatpb.MetadataUpdate_LastActivityChanged_{
				LastActivityChanged: &chatpb.MetadataUpdate_LastActivityChanged{
					NewLastActivity: timestamppb.New(last.Timestamp),
				},
			},
		}},
	}, nil, nil)

	// The bookkeeping runs concurrently: the two writes are independent and
	// best effort, and each logs its own failure. The handler still waits for
	// both, so the pointers and the chat's last message are in place when the
	// send returns.
	var (
		wg               sync.WaitGroup
		advancedPointers []*messagingpb.Pointer
		members          []*commonpb.UserId
	)

	// Each sender has implicitly read their own messages, so advance their READ
	// pointer past the last one they sent. The targets are messages we just
	// persisted, so their existence is guaranteed, and each carries the
	// unread_seq the advance records — advance directly without a separate
	// read. Best-effort: it's reconstructable and self-heals. A system message
	// (no sender) has no pointer to advance, and neither does the team
	// account, which reads nothing (see NewSender).
	wg.Go(func() {
		ctx := ocp_metrics.NewGoroutineContext(ctx)
		for _, last := range lastMessagePerSender(msgs) {
			if s.isTeamAccount(last.SenderID) {
				continue
			}
			pointer, advanced, err := s.messages.AdvancePointer(ctx, chatID, last.SenderID, messagingpb.Pointer_READ, last.ID, last.UnreadSeq)
			if err != nil {
				log.With(zap.Error(err)).Warn("Failure advancing sender read pointer")
				continue
			}
			if advanced {
				advancedPointers = append(advancedPointers, pointer)
			}
		}
	})

	// Record the batch's last message as the chat's most recent: bumps
	// last_activity so the chat sorts to the top of members' inboxes and
	// denormalizes last_message_id for the feed. Decoupled from persistence: a
	// lagging bump self-heals on the next message. It also hands back the chat
	// members, which the pointer update below reuses to avoid a membership read
	// — only for DMs, whose members ride on the canonical record the bump
	// touches anyway. A group chat's membership lives in its own records, so
	// members comes back empty.
	wg.Go(func() {
		var err error
		_, members, err = s.chats.AdvanceLastMessage(ocp_metrics.NewGoroutineContext(ctx), chatID, last.ID, last.Timestamp)
		if err != nil && !errors.Is(err, chat.ErrChatNotFound) {
			log.With(zap.Error(err)).Warn("Failure advancing chat last message")
		}
	})
	wg.Wait()

	// A DM's members then hear of the senders' read pointers, in an update of
	// its own and only those that actually advanced — a no-op must not
	// broadcast a stale pointer. Each is the pointer the store returned, so it
	// carries the unread_seq it recorded. Pointers are a convergent overlay
	// outside the event log, so they need not arrive with the messages they
	// follow.
	//
	// A group never carries real-time pointers (see AdvancePointer): the
	// senders' auto-advances are stored, but riding them along here would give
	// group clients a partial pointer stream they can't rely on. A group send
	// is therefore the one publish above.
	if len(advancedPointers) > 0 && !chat.IsGroupChatID(chatID) {
		// Reuse the members AdvanceLastMessage already loaded (empty if it
		// failed, in which case publishChatUpdate loads them itself).
		s.publishChatUpdate(ctx, log, chatID, &eventpb.ChatUpdate{
			PointerUpdates: &messagingpb.PointerBatch{Pointers: advancedPointers},
		}, nil, members)
	}

	s.recordGroupSenders(ctx, log, chatID, msgs)

	return msgProtos, nil
}

// recordGroupSenders records each sender's last message in a group batch in
// the group's activity records (see chat.Store.RecordSend), which order the
// group's recent senders for mention suggestions. It runs after the broadcast
// so it never delays delivery, and is best effort like the other side
// effects: a failed record costs a suggestion, never the send, and the
// sender's next message repairs it. A DM records nothing, since its only
// candidate is the other member, and neither does a system message, which
// has no sender. Most calls are a throttled no-op answered without a write
// when the store is cached (see chat/cache).
func (s *Sender) recordGroupSenders(ctx context.Context, log *zap.Logger, chatID *commonpb.ChatId, msgs []*Message) {
	if !chat.IsGroupChatID(chatID) {
		return
	}
	for _, last := range lastMessagePerSender(msgs) {
		if _, err := s.chats.RecordSend(ctx, chatID, last.SenderID, last.Timestamp); err != nil {
			log.With(zap.Error(err), zap.String("sender_id", model.UserIDString(last.SenderID))).Warn("Failure recording group sender activity")
		}
	}
}

// TeamAccount returns the team account the Sender was built with (see
// NewSender), or nil when there is none. It is for sending as the team
// (see flipcashteam.SendDmMessages), so that the account sent as is the one the
// Sender treats as the team, from one configuration.
func (s *Sender) TeamAccount() *commonpb.UserId {
	if s.teamUserID == nil {
		return nil
	}
	return &commonpb.UserId{Value: bytes.Clone(s.teamUserID.Value)}
}

// isTeamAccount reports whether userID is the team account (see
// NewSender).
func (s *Sender) isTeamAccount(userID *commonpb.UserId) bool {
	return s.teamUserID != nil && bytes.Equal(userID.GetValue(), s.teamUserID.Value)
}

// withoutTeamAccount returns userIDs less the team account (see
// NewSender), or userIDs itself when it holds no team account.
func (s *Sender) withoutTeamAccount(userIDs []*commonpb.UserId) []*commonpb.UserId {
	if s.teamUserID == nil || !slices.ContainsFunc(userIDs, s.isTeamAccount) {
		return userIDs
	}
	out := make([]*commonpb.UserId, 0, len(userIDs))
	for _, userID := range userIDs {
		if !s.isTeamAccount(userID) {
			out = append(out, userID)
		}
	}
	return out
}

// commonSender returns the sender every message of a batch shares, or nil when
// they differ or the batch's messages are system messages.
func commonSender(outgoing []OutgoingMessage) *commonpb.UserId {
	if len(outgoing) == 0 || outgoing[0].SenderID == nil {
		return nil
	}
	for _, out := range outgoing[1:] {
		if !bytes.Equal(out.SenderID.GetValue(), outgoing[0].SenderID.Value) {
			return nil
		}
	}
	return outgoing[0].SenderID
}

// lastMessagePerSender returns, for each sender of a batch in order of first
// appearance, the last message they sent in it. System messages (no sender)
// are left out, since they have no pointer to advance.
func lastMessagePerSender(msgs []*Message) []*Message {
	var order []string
	last := make(map[string]*Message)
	for _, msg := range msgs {
		if msg.SenderID == nil {
			continue
		}
		key := string(msg.SenderID.Value)
		if _, ok := last[key]; !ok {
			order = append(order, key)
		}
		last[key] = msg
	}
	out := make([]*Message, len(order))
	for i, key := range order {
		out[i] = last[key]
	}
	return out
}
