package tests

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	blobpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/blob/v1"
	chatpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/chat/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	eventpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/event/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"
	paymentrequestpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/paymentrequest/v1"
	pollpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/poll/v1"
	pushpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/push/v1"

	"github.com/code-payments/flipcash2-server/account"
	accountmemory "github.com/code-payments/flipcash2-server/account/memory"
	"github.com/code-payments/flipcash2-server/auth"
	"github.com/code-payments/flipcash2-server/badge"
	"github.com/code-payments/flipcash2-server/balance"
	"github.com/code-payments/flipcash2-server/blob"
	blob_memory "github.com/code-payments/flipcash2-server/blob/memory"
	"github.com/code-payments/flipcash2-server/blocklist"
	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/event"
	"github.com/code-payments/flipcash2-server/messaging"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/paymentrequest"
	paymentrequest_memory "github.com/code-payments/flipcash2-server/paymentrequest/memory"
	"github.com/code-payments/flipcash2-server/poll"
	poll_memory "github.com/code-payments/flipcash2-server/poll/memory"
	"github.com/code-payments/flipcash2-server/profile"
	"github.com/code-payments/flipcash2-server/push"
	"github.com/code-payments/flipcash2-server/testutil"
	ocp_balancepb "github.com/code-payments/ocp-protobuf-api/generated/go/balance/v1"
	ocp_common "github.com/code-payments/ocp-server/ocp/common"
	ocp_data "github.com/code-payments/ocp-server/ocp/data"
)

// TeamUserID is the Flipcash team account every env built with a team (see
// newServerEnvWithTeam) is built with. The chats store passed to
// RunServerTests must be built excluding it from the feed (see
// chat.FeedExclusions), as production's chat store excludes the team, so the
// store creates the team's private groups as production's does (see
// chat.Store.PutPrivateGroup). It is one account for the whole suite, as
// production has one.
var TeamUserID = model.MustGenerateUserID()

// RunServerTests runs the shared messaging.Server test suite. chats and messages
// are the backing stores, chats built excluding TeamUserID from the feed;
// teardown resets both between tests.
func RunServerTests(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store, teardown func()) {
	for _, tf := range []func(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store){
		// Messaging
		testServer_SendAndGet,
		testServer_SendMessage_Idempotent,
		testServer_ClientMessageID,
		testServer_SendReply,
		testServer_SendMessage_DisallowedContent,
		testServer_SendMedia,
		testServer_LinkPreviews,
		testServer_ResolvesMediaOnRead,
		testServer_EncryptedContent,
		testServer_EncryptedContent_NotInGroups,
		testServer_WidgetContent,
		testServer_PollWidget,
		testServer_PollWidget_PrivateGroup,
		testServer_PaymentRequestWidget,
		testServer_PaymentRequestWidget_PrivateGroup,
		testServer_SendMessage_Broadcast,
		testServer_SendMessage_PublishedBeforeBookkeeping,
		testServer_SendBatch,
		testServer_SendBatch_SideEffects,
		testServer_SendBatch_Group,
		testServer_SendBatch_RecordsGroupSenders,
		testServer_SendUserJoined,
		testServer_SendMessage_TeamAccount,
		testServer_TeamAccount_Refused,
		testServer_EditMessage,
		testServer_DeleteMessage,
		testServer_GetMessage_NotFound,
		testServer_GetMessages_NotFound,
		testServer_GetMessages_Paging,
		testServer_PageSizeClamped,
		testServer_GetMessages_ByIDs,
		testServer_GetDelta,
		testServer_GetDelta_ResetRequired,
		testServer_GetDelta_Batches,
		testServer_GetCashMessageReturnStatus,
		// Pointers
		testServer_AdvancePointer,
		testServer_AdvancePointer_PointerTypes,
		testServer_AdvancePointer_GroupNotBroadcast,
		testServer_AdvancePointer_UnreadSeq,
		testServer_BatchAdvancePointer,
		// Reactions
		testServer_Reactions,
		testServer_Reactions_Reactors,
		testServer_Reactions_Summaries,
		testServer_Reactions_SummaryOrder,
		testServer_Reactions_Errors,
		testServer_Reactions_GroupSelfReaction,
		testServer_Reactions_OnMessageReads,
		testServer_Reactions_OnMessageReads_Unavailable,
		testServer_Reactions_RemoveBoosted,
		testServer_Reactions_Boost,
		testServer_Reactions_BoostDm,
		// Typing
		testServer_NotifyIsTyping,
		// Cross-cutting
		testServer_NonMember_Denied,
		testServer_NonMember_Group_Reads,
		testServer_ViewMode,
		testServer_RedactedTextLimits,
		testServer_StaffOnlyGroup_Rules,
		testServer_CreatorOnlyGroup_Rules,
		testServer_OpenVersusPrivate_NonMember,
		testServer_PrivateGroup_Keyless,
		testServer_PrivateGroup_Keyed,
		testServer_PrivateGroup_TeamCreated,
		testServer_SendMessage_TeamNotPushedInGroups,
		testServer_BalanceGatedGroup_Rules,
		testServer_SpeakerBalanceGroup_Rules,
		testServer_SilencedMember,
		testServer_BannedNonMember_Reads,
		testServer_Broadcast_IncludesActor,
		testServer_SendMessage_PushPerChatType,
		testServer_SendMessage_GroupChatPush,
		testServer_SendMessage_GroupPaymentPush,
		testServer_SendMessage_GroupMultiPaymentPush,
		testServer_GroupCashMessage,
		testServer_SendMessage_SuppressedForBlockedSender,
		testServer_SendMessage_MutedRecipientsFlagged,
		testServer_SendMessage_GroupPushPaged,
		testServer_SendMessage_GroupPushPagesConcurrent,
		testServer_SendMessage_ArchivedGroupMembersNotPushed,
		testServer_SendMessage_ArchivedDmRecipientNotPushed,
		testServer_SendMessage_ArchiveReadFailsOpen,
	} {
		tf(t, badges, blocklists, chats, messages, profiles)
		teardown()
	}
}

type serverEnv struct {
	t            *testing.T
	ctx          context.Context
	client       messagingpb.MessagingClient
	sender       *messaging.Sender
	authz        *auth.StaticAuthorizer
	observer     *event.TestEventObserver[*commonpb.UserId, *eventpb.Event]
	chatObserver *event.TestEventObserver[*commonpb.ChatId, *eventpb.ChatEvent]
	pusher       *capturingPusher

	chatID *commonpb.ChatId
	userA  *commonpb.UserId
	keysA  model.KeyPair
	userB  *commonpb.UserId
	keysB  model.KeyPair

	blocklist  blocklist.Store
	accounts   *staffAccounts
	ocpBalance *fakeOcpBalance

	blobStore  blob.Store
	blobAccess blob.AccessStore

	// polls is the poll store the server checks a poll's send against.
	polls poll.Store

	// requests is the payment request store the server checks a payment
	// request's send against.
	requests paymentrequest.Store
}

// fakeOcpBalance is the OCP balance service behind the env's balance client,
// answering each owner's total from a ledger a test sets in USDF quarks. It
// ignores the request's mint filter: mint restriction is covered by the rule
// evaluator's own tests.
type fakeOcpBalance struct {
	mu      sync.Mutex
	byOwner map[string]uint64
	err     error
}

func (f *fakeOcpBalance) setBalance(owner *commonpb.PublicKey, quarks uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byOwner[base58.Encode(owner.Value)] = quarks
}

func (f *fakeOcpBalance) setErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakeOcpBalance) GetBalances(_ context.Context, req *ocp_balancepb.GetBalancesRequest, _ ...grpc.CallOption) (*ocp_balancepb.GetBalancesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	resp := &ocp_balancepb.GetBalancesResponse{BalancesByOwner: make(map[string]*ocp_balancepb.OwnerBalance)}
	for _, owner := range req.Owners {
		key := base58.Encode(owner.Value)
		quarks, ok := f.byOwner[key]
		if !ok {
			continue // An owner OCP has no accounts for is left out.
		}
		resp.BalancesByOwner[key] = &ocp_balancepb.OwnerBalance{Owner: owner, CoreMintValue: quarks}
	}
	return resp, nil
}

// staffAccounts is an account.Store whose staff flag a test can set: the
// in-memory store answers IsStaff false for everyone, and has no setter.
type staffAccounts struct {
	account.Store

	mu    sync.Mutex
	staff map[string]bool
}

func newStaffAccounts(db account.Store) *staffAccounts {
	return &staffAccounts{Store: db, staff: make(map[string]bool)}
}

func (a *staffAccounts) setStaff(userID *commonpb.UserId, isStaff bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.staff[string(userID.Value)] = isStaff
}

func (a *staffAccounts) IsStaff(_ context.Context, userID *commonpb.UserId) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.staff[string(userID.Value)], nil
}

// newServerEnv builds a messaging server over the given stores, with no team
// account. senderOpts configure its Sender beyond the defaults, e.g. a small
// push page size so a handful of members walks several pages.
func newServerEnv(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store, senderOpts ...messaging.SenderOption) *serverEnv {
	return newServerEnvWithTeam(t, badges, blocklists, chats, messages, profiles, nil, senderOpts...)
}

// newServerEnvWithTeam is newServerEnv with teamUserID as the Sender's team
// account.
func newServerEnvWithTeam(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store, teamUserID *commonpb.UserId, senderOpts ...messaging.SenderOption) *serverEnv {
	ctx := context.Background()
	log := zaptest.NewLogger(t)

	authz := auth.NewStaticAuthorizer(log)
	bus := event.NewBus[*commonpb.UserId, *eventpb.Event]()
	observer := event.NewTestEventObserver[*commonpb.UserId, *eventpb.Event]()
	bus.AddHandler(observer)
	chatBus := event.NewBus[*commonpb.ChatId, *eventpb.ChatEvent]()
	chatObserver := event.NewTestEventObserver[*commonpb.ChatId, *eventpb.ChatEvent]()
	chatBus.AddHandler(chatObserver)

	env := &serverEnv{
		t:            t,
		ctx:          ctx,
		authz:        authz,
		observer:     observer,
		chatObserver: chatObserver,
		pusher:       &capturingPusher{},
		blocklist:    blocklists,
		chatID:       generateChatID(),
	}
	env.userA, env.keysA = env.addUser()
	env.userB, env.keysB = env.addUser()

	require.NoError(t, chats.PutChat(ctx, &chat.Chat{
		ID:           env.chatID,
		Type:         chatpb.ChatType_CONTACT_DM,
		Members:      []*commonpb.UserId{env.userA, env.userB},
		LastActivity: at(1),
	}))

	blobStore := blob_memory.NewInMemory()
	blobAccess := blob_memory.NewInMemoryAccessStore()
	env.blobStore = blobStore
	env.blobAccess = blobAccess
	media := blob.NewIntegration(blobStore, blob_memory.NewInMemoryStorage(), blobAccess)

	env.accounts = newStaffAccounts(accountmemory.NewInMemory())
	env.ocpBalance = &fakeOcpBalance{byOwner: make(map[string]uint64)}
	balances := balance.NewClient(log, env.accounts, env.ocpBalance)

	sender := messaging.NewSender(log, badges, chats, messages, profiles, blocklists, media, ocp_data.NewTestDataProvider(), env.pusher, bus, chatBus, teamUserID, senderOpts...)
	// Speech is never remembered here, so a rule's change is seen on the very
	// next send; the window production remembers it for is chat.Access's to
	// test (see chat.DefaultSpeakerAdmissionTTL).
	access := chat.NewAccess(chats, chat.NewRuleEvaluator(env.accounts, balances, chats, teamUserID), chat.WithSpeakerAdmissionTTL(0))
	env.polls = poll_memory.NewInMemory()
	env.requests = paymentrequest_memory.NewInMemory()
	server := messaging.NewServer(log, authz, chats, media, messages, env.polls, env.requests, access, sender)
	cc := testutil.RunGRPCServer(t, log, testutil.WithService(func(s *grpc.Server) {
		messagingpb.RegisterMessagingServer(s, server)
	}))
	env.client = messagingpb.NewMessagingClient(cc)
	env.sender = sender
	return env
}

// useOpenGroup points the env's chat at a new public group of userA and userB
// with no rules, so open to all: the chat for a test of plaintext content,
// which no DM takes (see chat.EncryptionRequired).
func (e *serverEnv) useOpenGroup(chats chat.Store) {
	e.chatID = chat.MustGenerateGroupChatID()
	require.NoError(e.t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           e.chatID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))
}

func (e *serverEnv) addUser() (*commonpb.UserId, model.KeyPair) {
	userID := model.MustGenerateUserID()
	keys := model.MustGenerateKeyPair()
	e.authz.Add(userID, keys)
	return userID, keys
}

type capturedPush struct {
	title   string
	body    string
	payload *pushpb.Payload
	users   []*commonpb.UserId
	// badged reports whether the push asked for badge counts — the unmuted
	// batch does, the muted batch must not.
	badged bool
}

// capturingPusher records every push so tests can assert on exactly what
// would reach a device.
type capturingPusher struct {
	mu     sync.Mutex
	pushes []capturedPush

	// hold, when set, is what every send waits on before returning (closed
	// to release them all), so a test can observe how many sends the caller
	// has in flight at once: inFlight is the current number, maxInFlight the
	// most seen.
	hold        chan struct{}
	inFlight    int
	maxInFlight int

	// resolveBadges, when set, makes a badged send resolve its recipients'
	// badges, as the real pusher does for each recipient with an iOS device,
	// so a test can see whose stored count a push moved. Off by default,
	// leaving the badge store untouched.
	resolveBadges bool
}

// setResolveBadges turns on badge resolution for every send after it (see
// capturingPusher.resolveBadges).
func (p *capturingPusher) setResolveBadges() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.resolveBadges = true
}

func (p *capturingPusher) SendPushes(ctx context.Context, title, body string, customPayload *pushpb.Payload, users ...*commonpb.UserId) error {
	return p.record(ctx, capturedPush{title: title, body: body, payload: customPayload, users: users})
}

func (p *capturingPusher) SendPushesWithBadges(ctx context.Context, title, body string, customPayload *pushpb.Payload, resolve push.BadgeResolver, users ...*commonpb.UserId) error {
	p.mu.Lock()
	resolveBadges := p.resolveBadges
	p.mu.Unlock()
	if resolveBadges && resolve != nil {
		if _, err := resolve(ctx, users); err != nil {
			return err
		}
	}
	return p.record(ctx, capturedPush{title: title, body: body, payload: customPayload, users: users, badged: resolve != nil})
}

func (p *capturingPusher) record(ctx context.Context, push capturedPush) error {
	p.mu.Lock()
	p.inFlight++
	p.maxInFlight = max(p.maxInFlight, p.inFlight)
	hold := p.hold
	p.mu.Unlock()

	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.inFlight--
	p.pushes = append(p.pushes, push)
	return nil
}

func (p *capturingPusher) snapshot() []capturedPush {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]capturedPush(nil), p.pushes...)
}

func (p *capturingPusher) inFlightCounts() (current, most int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.inFlight, p.maxInFlight
}

// ============================================================================
// Request helpers
//
// One per RPC, each stamping the chat ID and signing as the given caller so a
// test expresses only what differs (who calls, with what payload). Every RPC —
// messaging, pointers, reactions, typing — is invoked through these, so the
// call sites read uniformly across the suite.
// ============================================================================

// --- messaging ---

func (e *serverEnv) send(keys model.KeyPair, text string, clientID *messagingpb.ClientMessageId) (*messagingpb.SendMessageResponse, error) {
	return e.sendContent(keys, textContent(text), clientID)
}

// sendEncrypted sends encrypted content in the env's chat, the only content a
// DM takes, for a test that needs a message there and not what it says.
func (e *serverEnv) sendEncrypted(keys model.KeyPair, clientID *messagingpb.ClientMessageId) (*messagingpb.SendMessageResponse, error) {
	return e.sendContent(keys, encryptedContent(1), clientID)
}

func (e *serverEnv) sendContent(keys model.KeyPair, content []*messagingpb.Content, clientID *messagingpb.ClientMessageId) (*messagingpb.SendMessageResponse, error) {
	return e.sendContentToChat(keys, e.chatID, content, clientID)
}

func (e *serverEnv) sendContentToChat(keys model.KeyPair, chatID *commonpb.ChatId, content []*messagingpb.Content, clientID *messagingpb.ClientMessageId) (*messagingpb.SendMessageResponse, error) {
	req := &messagingpb.SendMessageRequest{ChatId: chatID, Content: content, ClientMessageId: clientID}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.SendMessage(e.ctx, req)
}

func (e *serverEnv) getMessage(keys model.KeyPair, msgID *messagingpb.MessageId) (*messagingpb.GetMessageResponse, error) {
	return e.getMessageInChat(keys, e.chatID, msgID)
}

func (e *serverEnv) getMessageInChat(keys model.KeyPair, chatID *commonpb.ChatId, msgID *messagingpb.MessageId) (*messagingpb.GetMessageResponse, error) {
	return e.getMessageInChatWithMode(keys, chatID, msgID, messagingpb.ViewMode_FULL)
}

func (e *serverEnv) getMessageInChatWithMode(keys model.KeyPair, chatID *commonpb.ChatId, msgID *messagingpb.MessageId, mode messagingpb.ViewMode) (*messagingpb.GetMessageResponse, error) {
	req := &messagingpb.GetMessageRequest{ChatId: chatID, MessageId: msgID, ViewMode: mode}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.GetMessage(e.ctx, req)
}

func (e *serverEnv) getMessagesByOptions(keys model.KeyPair, opts *commonpb.QueryOptions) (*messagingpb.GetMessagesResponse, error) {
	return e.getMessagesByOptionsInChat(keys, e.chatID, opts)
}

func (e *serverEnv) getMessagesByOptionsInChat(keys model.KeyPair, chatID *commonpb.ChatId, opts *commonpb.QueryOptions) (*messagingpb.GetMessagesResponse, error) {
	return e.getMessagesByOptionsInChatWithMode(keys, chatID, opts, messagingpb.ViewMode_FULL)
}

func (e *serverEnv) getMessagesByOptionsInChatWithMode(keys model.KeyPair, chatID *commonpb.ChatId, opts *commonpb.QueryOptions, mode messagingpb.ViewMode) (*messagingpb.GetMessagesResponse, error) {
	req := &messagingpb.GetMessagesRequest{
		ChatId:   chatID,
		Query:    &messagingpb.GetMessagesRequest_Options{Options: opts},
		ViewMode: mode,
	}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.GetMessages(e.ctx, req)
}

func (e *serverEnv) getMessagesByIDs(keys model.KeyPair, vals ...uint64) (*messagingpb.GetMessagesResponse, error) {
	return e.getMessagesByIDsInChatWithMode(keys, e.chatID, messagingpb.ViewMode_FULL, vals...)
}

func (e *serverEnv) getMessagesByIDsInChatWithMode(keys model.KeyPair, chatID *commonpb.ChatId, mode messagingpb.ViewMode, vals ...uint64) (*messagingpb.GetMessagesResponse, error) {
	req := &messagingpb.GetMessagesRequest{
		ChatId:   chatID,
		Query:    &messagingpb.GetMessagesRequest_MessageIds{MessageIds: &messagingpb.MessageIdBatch{MessageIds: ids(vals...)}},
		ViewMode: mode,
	}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.GetMessages(e.ctx, req)
}

// getDelta opens the GetDelta server stream and drains it to completion,
// returning every response batch in order (or any non-EOF receive error).
func (e *serverEnv) getDelta(keys model.KeyPair, afterSequence uint64) ([]*messagingpb.GetDeltaResponse, error) {
	return e.getDeltaInChat(keys, e.chatID, afterSequence)
}

func (e *serverEnv) getDeltaInChat(keys model.KeyPair, chatID *commonpb.ChatId, afterSequence uint64) ([]*messagingpb.GetDeltaResponse, error) {
	return e.getDeltaInChatWithMode(keys, chatID, afterSequence, messagingpb.ViewMode_FULL)
}

func (e *serverEnv) getDeltaInChatWithMode(keys model.KeyPair, chatID *commonpb.ChatId, afterSequence uint64, mode messagingpb.ViewMode) ([]*messagingpb.GetDeltaResponse, error) {
	req := &messagingpb.GetDeltaRequest{ChatId: chatID, AfterSequence: afterSequence, ViewMode: mode}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	stream, err := e.client.GetDelta(e.ctx, req)
	if err != nil {
		return nil, err
	}
	var out []*messagingpb.GetDeltaResponse
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out = append(out, resp)
	}
}

func (e *serverEnv) editMessage(keys model.KeyPair, msgID *messagingpb.MessageId, content []*messagingpb.Content, expectedEventSeq uint64) (*messagingpb.EditMessageResponse, error) {
	return e.editMessageInChat(keys, e.chatID, msgID, content, expectedEventSeq)
}

func (e *serverEnv) editMessageInChat(keys model.KeyPair, chatID *commonpb.ChatId, msgID *messagingpb.MessageId, content []*messagingpb.Content, expectedEventSeq uint64) (*messagingpb.EditMessageResponse, error) {
	req := &messagingpb.EditMessageRequest{ChatId: chatID, MessageId: msgID, Content: content, ExpectedEventSequence: expectedEventSeq}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.EditMessage(e.ctx, req)
}

func (e *serverEnv) deleteMessage(keys model.KeyPair, msgID *messagingpb.MessageId, expectedEventSeq uint64) (*messagingpb.DeleteMessageResponse, error) {
	return e.deleteMessageInChat(keys, e.chatID, msgID, expectedEventSeq)
}

func (e *serverEnv) deleteMessageInChat(keys model.KeyPair, chatID *commonpb.ChatId, msgID *messagingpb.MessageId, expectedEventSeq uint64) (*messagingpb.DeleteMessageResponse, error) {
	req := &messagingpb.DeleteMessageRequest{ChatId: chatID, MessageId: msgID, ExpectedEventSequence: expectedEventSeq}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.DeleteMessage(e.ctx, req)
}

// --- pointers ---

func (e *serverEnv) advancePointer(keys model.KeyPair, pointerType messagingpb.Pointer_Type, newValue *messagingpb.MessageId) (*messagingpb.AdvancePointerResponse, error) {
	return e.advancePointerInChat(keys, e.chatID, pointerType, newValue)
}

func (e *serverEnv) advancePointerInChat(keys model.KeyPair, chatID *commonpb.ChatId, pointerType messagingpb.Pointer_Type, newValue *messagingpb.MessageId) (*messagingpb.AdvancePointerResponse, error) {
	req := &messagingpb.AdvancePointerRequest{ChatId: chatID, PointerType: pointerType, NewValue: newValue}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.AdvancePointer(e.ctx, req)
}

func (e *serverEnv) batchAdvancePointer(keys model.KeyPair, advances ...*messagingpb.BatchAdvancePointerRequest_Advance) (*messagingpb.BatchAdvancePointerResponse, error) {
	req := &messagingpb.BatchAdvancePointerRequest{Advances: advances}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.BatchAdvancePointer(e.ctx, req)
}

// --- reactions ---

func (e *serverEnv) addReaction(keys model.KeyPair, msgID *messagingpb.MessageId, emoji string) (*messagingpb.AddReactionResponse, error) {
	return e.addReactionInChat(keys, e.chatID, msgID, emoji)
}

func (e *serverEnv) addReactionInChat(keys model.KeyPair, chatID *commonpb.ChatId, msgID *messagingpb.MessageId, emoji string) (*messagingpb.AddReactionResponse, error) {
	req := &messagingpb.AddReactionRequest{ChatId: chatID, MessageId: msgID, Emoji: &messagingpb.Emoji{Value: emoji}}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.AddReaction(e.ctx, req)
}

func (e *serverEnv) removeReaction(keys model.KeyPair, msgID *messagingpb.MessageId, emoji string) (*messagingpb.RemoveReactionResponse, error) {
	return e.removeReactionInChat(keys, e.chatID, msgID, emoji)
}

func (e *serverEnv) removeReactionInChat(keys model.KeyPair, chatID *commonpb.ChatId, msgID *messagingpb.MessageId, emoji string) (*messagingpb.RemoveReactionResponse, error) {
	req := &messagingpb.RemoveReactionRequest{ChatId: chatID, MessageId: msgID, Emoji: &messagingpb.Emoji{Value: emoji}}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.RemoveReaction(e.ctx, req)
}

func (e *serverEnv) getReactionSummary(keys model.KeyPair, msgID *messagingpb.MessageId) (*messagingpb.GetReactionSummaryResponse, error) {
	return e.getReactionSummaryInChat(keys, e.chatID, msgID)
}

func (e *serverEnv) getReactionSummaryInChat(keys model.KeyPair, chatID *commonpb.ChatId, msgID *messagingpb.MessageId) (*messagingpb.GetReactionSummaryResponse, error) {
	req := &messagingpb.GetReactionSummaryRequest{ChatId: chatID, MessageId: msgID}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.GetReactionSummary(e.ctx, req)
}

func (e *serverEnv) getReactionSummariesByOptions(keys model.KeyPair, opts *commonpb.QueryOptions) (*messagingpb.GetReactionSummariesResponse, error) {
	req := &messagingpb.GetReactionSummariesRequest{
		ChatId: e.chatID,
		Query:  &messagingpb.GetReactionSummariesRequest_Options{Options: opts},
	}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.GetReactionSummaries(e.ctx, req)
}

func (e *serverEnv) getReactionSummariesByIDs(keys model.KeyPair, vals ...uint64) (*messagingpb.GetReactionSummariesResponse, error) {
	return e.getReactionSummariesByIDsInChat(keys, e.chatID, vals...)
}

func (e *serverEnv) getReactionSummariesByIDsInChat(keys model.KeyPair, chatID *commonpb.ChatId, vals ...uint64) (*messagingpb.GetReactionSummariesResponse, error) {
	req := &messagingpb.GetReactionSummariesRequest{
		ChatId: chatID,
		Query:  &messagingpb.GetReactionSummariesRequest_MessageIds{MessageIds: &messagingpb.MessageIdBatch{MessageIds: ids(vals...)}},
	}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.GetReactionSummaries(e.ctx, req)
}

func (e *serverEnv) getReactors(keys model.KeyPair, msgID *messagingpb.MessageId, emoji string, opts *commonpb.QueryOptions) (*messagingpb.GetReactorsResponse, error) {
	return e.getReactorsInChat(keys, e.chatID, msgID, emoji, opts)
}

func (e *serverEnv) getReactorsInChat(keys model.KeyPair, chatID *commonpb.ChatId, msgID *messagingpb.MessageId, emoji string, opts *commonpb.QueryOptions) (*messagingpb.GetReactorsResponse, error) {
	req := &messagingpb.GetReactorsRequest{ChatId: chatID, MessageId: msgID, Emoji: &messagingpb.Emoji{Value: emoji}, Options: opts}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.GetReactors(e.ctx, req)
}

// --- typing ---

func (e *serverEnv) notifyIsTyping(keys model.KeyPair, state messagingpb.IsTypingNotification_State) (*messagingpb.NotifyIsTypingResponse, error) {
	return e.notifyIsTypingInChat(keys, e.chatID, state)
}

func (e *serverEnv) notifyIsTypingInChat(keys model.KeyPair, chatID *commonpb.ChatId, state messagingpb.IsTypingNotification_State) (*messagingpb.NotifyIsTypingResponse, error) {
	req := &messagingpb.NotifyIsTypingRequest{ChatId: chatID, State: state}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	return e.client.NotifyIsTyping(e.ctx, req)
}

// ============================================================================
// Event-observation helpers
//
// Every broadcast a server RPC emits arrives as a ChatUpdate delivered to a
// member. The whole suite asserts on those updates through this one pair —
// chatUpdatesFor for synchronous counts, waitForChatUpdate for async arrival —
// so a new-message, pointer, reaction, or typing broadcast is checked the same
// way. The typed waiters/counters below are thin wrappers expressing the per-
// kind predicate.
// ============================================================================

// chatUpdatesFor returns every ChatUpdate observed for recipient so far —
// user-keyed events addressed to them (DM fan-out), plus chat-keyed events
// that do not exclude them: a chat-keyed publish reaches every member's
// stream, and these tests only ever ask about members. Per-bus observation
// order.
func (e *serverEnv) chatUpdatesFor(recipient *commonpb.UserId) []*eventpb.ChatUpdate {
	var out []*eventpb.ChatUpdate
	for _, ev := range e.observer.GetEvents(func(k *commonpb.UserId) bool { return bytes.Equal(k.Value, recipient.Value) }) {
		if u := ev.Event.GetChatUpdate(); u != nil {
			out = append(out, u)
		}
	}
	for _, ev := range e.chatObserver.GetEvents(func(*commonpb.ChatId) bool { return true }) {
		excluded := false
		for _, ex := range ev.Event.ExcludeUserIds {
			if bytes.Equal(ex.Value, recipient.Value) {
				excluded = true
				break
			}
		}
		if excluded {
			continue
		}
		if u := ev.Event.Event.GetChatUpdate(); u != nil {
			out = append(out, u)
		}
	}
	return out
}

// waitForChatUpdate blocks until some ChatUpdate observed for recipient matches.
func (e *serverEnv) waitForChatUpdate(recipient *commonpb.UserId, match func(*eventpb.ChatUpdate) bool) {
	require.Eventually(e.t, func() bool {
		for _, u := range e.chatUpdatesFor(recipient) {
			if match(u) {
				return true
			}
		}
		return false
	}, 250*time.Millisecond, 50*time.Millisecond, "timed out waiting for chat update")
}

// withoutReactions returns a copy of a read message with its reaction overlay
// taken off (see Message.reactions): the message itself, comparable with the
// copy a carrier without the overlay holds, such as a send's response, an
// event or a push.
func withoutReactions(m *messagingpb.Message) *messagingpb.Message {
	out := proto.Clone(m).(*messagingpb.Message)
	out.Reactions = nil
	return out
}

// carriesSentMessage reports whether the update introduces msgID as a
// message_sent event. A send rides only the event log — the deprecated
// new_messages field is no longer populated — so this is the one carrier to
// assert on.
func carriesSentMessage(u *eventpb.ChatUpdate, msgID uint64) bool {
	for _, ev := range u.GetEvents().GetEvents() {
		for _, mut := range ev.GetMutations() {
			if s := mut.GetMessageSent(); s != nil && s.MessageId.Value == msgID {
				return true
			}
		}
	}
	return false
}

// waitForNewMessage blocks until recipient observes a broadcast carrying msgID.
func (e *serverEnv) waitForNewMessage(recipient *commonpb.UserId, msgID uint64) {
	e.waitForChatUpdate(recipient, func(u *eventpb.ChatUpdate) bool {
		return carriesSentMessage(u, msgID)
	})
}

// waitForMessageDeleted blocks until recipient observes a message_deleted event
// for msgID.
func (e *serverEnv) waitForMessageDeleted(recipient *commonpb.UserId, msgID uint64) {
	e.waitForChatUpdate(recipient, func(u *eventpb.ChatUpdate) bool {
		if u.Events == nil {
			return false
		}
		for _, ev := range u.Events.Events {
			for _, mut := range ev.Mutations {
				if d := mut.GetMessageDeleted(); d != nil && d.MessageId.Value == msgID {
					return true
				}
			}
		}
		return false
	})
}

// waitForMessageEdited blocks until recipient observes a message_edited event for
// msgID.
func (e *serverEnv) waitForMessageEdited(recipient *commonpb.UserId, msgID uint64) {
	e.waitForChatUpdate(recipient, func(u *eventpb.ChatUpdate) bool {
		if u.Events == nil {
			return false
		}
		for _, ev := range u.Events.Events {
			for _, mut := range ev.Mutations {
				if d := mut.GetMessageEdited(); d != nil && d.MessageId.Value == msgID {
					return true
				}
			}
		}
		return false
	})
}

// countNewMessages returns how many observed broadcasts carried msgID to
// recipient — used to assert a retried send doesn't re-broadcast.
func (e *serverEnv) countNewMessages(recipient *commonpb.UserId, msgID uint64) (n int) {
	for _, u := range e.chatUpdatesFor(recipient) {
		if carriesSentMessage(u, msgID) {
			n++
		}
	}
	return n
}

// waitForPointerUpdate blocks until recipient observes actor's pointer of the
// given type advanced to value.
func (e *serverEnv) waitForPointerUpdate(recipient *commonpb.UserId, pointerType messagingpb.Pointer_Type, actor *commonpb.UserId, value uint64) {
	e.waitForChatUpdate(recipient, func(u *eventpb.ChatUpdate) bool {
		return u.PointerUpdates != nil && hasPointer(u.PointerUpdates.Pointers, pointerType, actor, value)
	})
}

// pointerUpdate blocks until recipient observes actor's pointer of the given
// type advanced to value, and returns the pointer the update carried.
func (e *serverEnv) pointerUpdate(recipient *commonpb.UserId, pointerType messagingpb.Pointer_Type, actor *commonpb.UserId, value uint64) *messagingpb.Pointer {
	var found *messagingpb.Pointer
	e.waitForChatUpdate(recipient, func(u *eventpb.ChatUpdate) bool {
		if u.PointerUpdates == nil {
			return false
		}
		for _, p := range u.PointerUpdates.Pointers {
			if p.Type == pointerType && bytes.Equal(p.UserId.Value, actor.Value) && p.Value.Value == value {
				found = p
				return true
			}
		}
		return false
	})
	return found
}

// storedPointer returns actor's stored pointer of the given type in the chat,
// or nil when they have none.
func (e *serverEnv) storedPointer(messages messaging.Store, chatID *commonpb.ChatId, pointerType messagingpb.Pointer_Type, actor *commonpb.UserId) *messagingpb.Pointer {
	pointers, err := messages.GetPointers(e.ctx, chatID)
	require.NoError(e.t, err)
	for _, p := range pointers {
		if p.Type == pointerType && bytes.Equal(p.UserId.Value, actor.Value) {
			return p
		}
	}
	return nil
}

// countPointerUpdates returns how many observed broadcasts carried actor's
// pointer of the given type to recipient. Filtering on the pointer's own actor
// discriminates a member's explicit advances from the sender's auto-advanced
// READ pointers that ride along with each send.
func (e *serverEnv) countPointerUpdates(recipient *commonpb.UserId, pointerType messagingpb.Pointer_Type, actor *commonpb.UserId) (n int) {
	for _, u := range e.chatUpdatesFor(recipient) {
		if u.PointerUpdates == nil {
			continue
		}
		for _, p := range u.PointerUpdates.Pointers {
			if p.Type == pointerType && bytes.Equal(p.UserId.Value, actor.Value) {
				n++
			}
		}
	}
	return n
}

// waitForReactionUpdate blocks until recipient observes a ReactionUpdate matching
// the given action, message, emoji, and actor.
func (e *serverEnv) waitForReactionUpdate(recipient *commonpb.UserId, action messagingpb.ReactionUpdate_Action, msgID uint64, emoji string, actor *commonpb.UserId) {
	e.waitForChatUpdate(recipient, func(u *eventpb.ChatUpdate) bool {
		if u.ReactionUpdates == nil {
			return false
		}
		for _, ru := range u.ReactionUpdates.ReactionUpdates {
			if ru.Action == action &&
				ru.MessageId.Value == msgID &&
				ru.Emoji.Value == emoji &&
				bytes.Equal(ru.Actor.Value, actor.Value) {
				return true
			}
		}
		return false
	})
}

// waitForTyping blocks until recipient observes a typing notification.
func (e *serverEnv) waitForTyping(recipient *commonpb.UserId) {
	e.waitForChatUpdate(recipient, func(u *eventpb.ChatUpdate) bool {
		return u.IsTypingNotifications != nil
	})
}

// collectDelta flattens a drained GetDelta stream: every message across batches in
// order, the head (latest_sequence, constant across the stream), and the final
// checkpoint_sequence reached.
func collectDelta(resps []*messagingpb.GetDeltaResponse) (msgs []*messagingpb.Message, latest, checkpoint uint64) {
	for _, r := range resps {
		if r.Messages != nil {
			msgs = append(msgs, r.Messages.Messages...)
		}
		if r.LatestSequence != 0 {
			latest = r.LatestSequence
		}
		if r.CheckpointSequence != 0 {
			checkpoint = r.CheckpointSequence
		}
	}
	return msgs, latest, checkpoint
}

func containsMessage(msgs []*messagingpb.Message, msgID uint64) bool {
	for _, m := range msgs {
		if m.MessageId.Value == msgID {
			return true
		}
	}
	return false
}

func hasPointer(pointers []*messagingpb.Pointer, pointerType messagingpb.Pointer_Type, actor *commonpb.UserId, value uint64) bool {
	for _, p := range pointers {
		if p.Type == pointerType && bytes.Equal(p.UserId.Value, actor.Value) && p.Value.Value == value {
			return true
		}
	}
	return false
}

func protoMessageIDs(msgs []*messagingpb.Message) []uint64 {
	out := make([]uint64, len(msgs))
	for i, m := range msgs {
		out[i] = m.MessageId.Value
	}
	return out
}

func lastMessageID(resp *messagingpb.GetMessagesResponse) *messagingpb.MessageId {
	msgs := resp.Messages.Messages
	return msgs[len(msgs)-1].MessageId
}

// putReadyBlob seeds a READY original blob owned by owner into the blob store and
// returns its id, so a media message can reference a real, shareable blob.
// newBlobID returns a random, well-formed (16-byte) blob id.
func (e *serverEnv) putReadyBlob(owner *commonpb.UserId) *blobpb.BlobId {
	id := blob.MustGenerateID()
	require.NoError(e.t, e.blobStore.CreatePending(e.ctx, &blob.Blob{
		ID:         id,
		Rendition:  blob.RenditionOriginal,
		Owner:      owner,
		State:      blob.StatePending,
		StorageKey: "images/x/original.png",
		MimeType:   "image/png",
		SizeBytes:  1,
	}))
	_, err := e.blobStore.Advance(e.ctx, id, blob.StateReady, nil)
	require.NoError(e.t, err)
	return id
}

// chatGrantedRead reports whether the chat has been granted read access to
// blobID — i.e. whether a chat-read grant was written when the blob was shared.
func (e *serverEnv) chatGrantedRead(blobID *blobpb.BlobId) bool {
	has, err := e.blobAccess.HasGrant(e.ctx, blobID, blob.PrincipalForChat(e.chatID), blob.PermissionRead)
	require.NoError(e.t, err)
	return has
}

// ============================================================================
// Messaging
// ============================================================================

func testServer_SendAndGet(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	resp, err := e.send(e.keysA, "hello", generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)
	require.Equal(t, uint64(1), resp.Message.MessageId.Value)
	require.Equal(t, e.userA.Value, resp.Message.SenderId.Value)

	getResp, err := e.getMessage(e.keysB, resp.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)
	require.Equal(t, "hello", getResp.Message.Content[0].GetText().Text)

	listResp, err := e.getMessagesByOptions(e.keysB, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, listResp.Result)
	require.Len(t, listResp.Messages.Messages, 1)
}

func testServer_SendMedia(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	// Media owned by the sender is sent, and the blob is granted to the chat.
	ownedBlob := e.putReadyBlob(e.userA)
	ownedResp, err := e.sendContent(e.keysA, mediaContent(ownedBlob), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, ownedResp.Result)
	require.True(t, e.chatGrantedRead(ownedBlob))

	// Media owned by another user is denied, and nothing is granted.
	othersBlob := e.putReadyBlob(e.userB)
	deniedResp, err := e.sendContent(e.keysA, mediaContent(othersBlob), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, deniedResp.Result)
	require.False(t, e.chatGrantedRead(othersBlob))

	// A reply whose body is media shares the media too.
	original, err := e.send(e.keysA, "original", generateClientID())
	require.NoError(t, err)
	replyBlob := e.putReadyBlob(e.userB)
	replyResp, err := e.sendContent(e.keysB, replyMediaContent(original.Message.MessageId.Value, replyBlob), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, replyResp.Result)
	require.True(t, e.chatGrantedRead(replyBlob))
}

// testServer_LinkPreviews: a text may carry a preview of a link in it, whose
// image is shared into the chat like a media item and resolved on every read,
// and is refused when it names a link the text does not carry as a whole, or
// an image the sender may not share. A caption carries none. An edit is judged
// against the edited text. A redacted read keeps the preview's shape and
// drops its link and the image's download URL.
func testServer_LinkPreviews(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)
	const link = "https://news.example/story?id=7"
	const text = "worth a read: " + link + "."

	// A preview with an image the sender uploaded is sent, the image is
	// granted to the chat, and the send response and a member's read carry
	// it resolved.
	imageBlob := e.putReadyBlob(e.userA)
	sent, err := e.sendContent(e.keysA, linkPreviewContent(text, link, imageBlob), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	require.True(t, e.chatGrantedRead(imageBlob))
	requireResolved := func(image *blobpb.Media, blobID *blobpb.BlobId) {
		t.Helper()
		require.Len(t, image.GetRenditions(), 1)
		r := image.Renditions[0]
		require.Equal(t, blobID.Value, r.BlobId.Value)
		require.NotNil(t, r.Blob)
		require.Equal(t, "image/png", r.Blob.MimeType)
		require.NotEmpty(t, r.Blob.GetDownloadUrl().GetUrl())
	}
	requirePreview := func(m *messagingpb.Message) {
		t.Helper()
		previews := m.Content[0].GetText().GetLinkPreviews()
		require.Len(t, previews, 1)
		require.Equal(t, link, previews[0].Url)
		requireResolved(previews[0].GetImage(), imageBlob)
	}
	requirePreview(sent.Message)
	got, err := e.getMessage(e.keysB, sent.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, got.Result)
	require.Equal(t, text, got.Message.Content[0].GetText().Text)
	requirePreview(got.Message)
	listed, err := e.getMessagesByOptions(e.keysB, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, listed.Result)
	requirePreview(listed.Messages.Messages[0])

	// A preview without an image shares nothing and is sent as is.
	bare, err := e.sendContent(e.keysA, linkPreviewContent(text, link, nil), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, bare.Result)
	require.Nil(t, bare.Message.Content[0].GetText().GetLinkPreviews()[0].GetImage())

	// A reply's text body carries one too, and its image is shared.
	replyBlob := e.putReadyBlob(e.userB)
	reply := replyContent(sent.Message.MessageId.Value, text)
	reply[0].GetReply().Content = linkPreviewContent(text, link, replyBlob)
	replied, err := e.sendContent(e.keysB, reply, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, replied.Result)
	require.True(t, e.chatGrantedRead(replyBlob))
	requireResolved(replied.Message.Content[0].GetReply().Content[0].GetText().GetLinkPreviews()[0].GetImage(), replyBlob)

	// Refused: a link the text does not carry, or carries only as part of a
	// longer link; a caption with a preview; an image the sender does not
	// own. Nothing is granted on a refusal.
	for name, content := range map[string][]*messagingpb.Content{
		"link not in text":      linkPreviewContent("nothing to see", link, nil),
		"link is a prefix":      linkPreviewContent("see "+link+"&evil=1", link, nil),
		"link embedded":         linkPreviewContent("see https://evil.example/?u="+link, link, nil),
		"link behind a bracket": linkPreviewContent("see https://evil.example/("+link+")", link, nil),
		"link run into a word":  linkPreviewContent("see x"+link, link, nil),
	} {
		resp, err := e.sendContent(e.keysA, content, generateClientID())
		require.NoError(t, err, name)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, resp.Result, name)
	}
	captioned := mediaContent(e.putReadyBlob(e.userA))
	captioned[0].GetMedia().Caption = &messagingpb.TextContent{Text: text, LinkPreviews: []*messagingpb.LinkPreview{linkPreview(link, nil)}}
	captionedResp, err := e.sendContent(e.keysA, captioned, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, captionedResp.Result)
	othersBlob := e.putReadyBlob(e.userB)
	stolen, err := e.sendContent(e.keysA, linkPreviewContent(text, link, othersBlob), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, stolen.Result)
	require.False(t, e.chatGrantedRead(othersBlob))

	// An edit is judged against the edited text: keeping the preview while
	// editing the link out is refused, and an edit may add a preview, whose
	// image is shared then.
	editedOut, err := e.editMessage(e.keysA, bare.Message.MessageId, linkPreviewContent("link removed", link, nil), bare.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_DENIED, editedOut.Result)
	plain, err := e.send(e.keysA, "no link yet", generateClientID())
	require.NoError(t, err)
	editBlob := e.putReadyBlob(e.userA)
	editedIn, err := e.editMessage(e.keysA, plain.Message.MessageId, linkPreviewContent(text, link, editBlob), plain.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_OK, editedIn.Result)
	require.True(t, e.chatGrantedRead(editBlob))
	require.NotEmpty(t, editedIn.Message.Content[0].GetText().GetLinkPreviews()[0].GetImage().GetRenditions()[0].GetBlob().GetDownloadUrl().GetUrl())

	// A redacted read keeps the preview in place and resolved, less what it
	// says: the link is a placeholder and the image has no download URL.
	redacted, err := e.getMessageInChatWithMode(e.keysB, e.chatID, sent.Message.MessageId, messagingpb.ViewMode_REDACTED)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, redacted.Result)
	require.True(t, redacted.Message.Redacted)
	previews := redacted.Message.Content[0].GetText().GetLinkPreviews()
	require.Len(t, previews, 1)
	require.NotEqual(t, link, previews[0].Url)
	require.NotContains(t, previews[0].Url, "news.example")
	require.NotEqual(t, "A page worth a look", previews[0].Title)
	require.NotEmpty(t, previews[0].Title)
	require.Len(t, previews[0].GetImage().GetRenditions(), 1)
	require.Equal(t, "image/png", previews[0].Image.Renditions[0].GetBlob().GetMimeType())
	require.Nil(t, previews[0].Image.Renditions[0].GetBlob().GetDownloadUrl())
}

func testServer_ResolvesMediaOnRead(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	// A sends a media message referencing a blob that has a derived rendition, so the
	// read path is exercised expanding the full set, not just the ORIGINAL.
	blobID := e.putReadyBlob(e.userA)
	displayID := blob.MustGenerateID()
	require.NoError(t, e.blobStore.AttachRenditions(e.ctx, blobID, []blob.RenditionRef{{
		ID:         displayID,
		Rendition:  blob.RenditionDisplay,
		MimeType:   "image/jpeg",
		SizeBytes:  10,
		StorageKey: "images/x/display_800x600.jpg",
		Image:      &blob.ImageMetadata{Width: 800, Height: 600},
	}}))
	sendResp, err := e.sendContent(e.keysA, mediaContent(blobID), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sendResp.Result)

	// The send response itself carries the resolved metadata.
	sent := sendResp.Message.Content[0].GetMedia().Items[0].Renditions[0]
	require.NotNil(t, sent.Blob)
	require.NotEmpty(t, sent.Blob.GetDownloadUrl().GetUrl())

	// The live broadcast (message_sent event) carries the resolved metadata too.
	e.waitForChatUpdate(e.userB, func(u *eventpb.ChatUpdate) bool {
		if u.Events == nil || len(u.Events.Events) != 1 || len(u.Events.Events[0].Mutations) != 1 {
			return false
		}
		sent := u.Events.Events[0].Mutations[0].GetMessageSent()
		if sent == nil || sent.MessageId.Value != sendResp.Message.MessageId.Value {
			return false
		}
		r := sent.Content[0].GetMedia().Items[0].Renditions[0]
		return r.GetBlob().GetDownloadUrl().GetUrl() != ""
	})

	// B (a member) reads it, and the server fills the rendition's resolved metadata
	// — a download URL it can fetch the bytes from — alongside the blob id.
	getResp, err := e.getMessage(e.keysB, sendResp.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)

	// The item now carries the full rendition set: the ORIGINAL plus the derived
	// DISPLAY, each with its own resolved metadata and download URL.
	gotItem := getResp.Message.Content[0].GetMedia().Items[0]
	require.Len(t, gotItem.Renditions, 2)

	got := gotItem.Renditions[0]
	require.Equal(t, blobpb.Rendition_ORIGINAL, got.Role)
	require.Equal(t, blobID.Value, got.BlobId.Value)
	require.NotNil(t, got.Blob)
	require.Equal(t, "image/png", got.Blob.MimeType)
	require.NotNil(t, got.Blob.DownloadUrl)
	require.NotEmpty(t, got.Blob.DownloadUrl.Url)

	display := gotItem.Renditions[1]
	require.Equal(t, blobpb.Rendition_DISPLAY, display.Role)
	require.Equal(t, displayID.Value, display.BlobId.Value)
	require.Equal(t, "image/jpeg", display.Blob.MimeType)
	require.EqualValues(t, 800, display.Blob.GetImage().GetWidth())
	require.NotEmpty(t, display.Blob.GetDownloadUrl().GetUrl())

	// The same metadata is filled on the list (GetMessages) path.
	listResp, err := e.getMessagesByOptions(e.keysB, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, listResp.Result)
	listed := listResp.Messages.Messages[0].Content[0].GetMedia().Items[0].Renditions[0]
	require.NotNil(t, listed.Blob)
	require.NotEmpty(t, listed.Blob.DownloadUrl.Url)

	// And on the delta (GetDelta) catch-up path.
	deltaResps, err := e.getDelta(e.keysB, 0)
	require.NoError(t, err)
	deltaMsgs, _, _ := collectDelta(deltaResps)
	var delivered *blobpb.Rendition
	for _, m := range deltaMsgs {
		if m.MessageId.Value == sendResp.Message.MessageId.Value {
			delivered = m.Content[0].GetMedia().Items[0].Renditions[0]
		}
	}
	require.NotNil(t, delivered)
	require.NotNil(t, delivered.Blob)
	require.NotEmpty(t, delivered.Blob.DownloadUrl.Url)
}

func testServer_SendMessage_Idempotent(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	clientID := generateClientID()
	first, err := e.send(e.keysA, "hi", clientID)
	require.NoError(t, err)
	again, err := e.send(e.keysA, "hi", clientID)
	require.NoError(t, err)
	require.Equal(t, first.Message.MessageId.Value, again.Message.MessageId.Value)

	// Another member's send carrying A's ID is no retry of A's: it is DENIED
	// rather than answered with A's message. The next send taking the very
	// next ID shows it persisted nothing.
	denied, err := e.send(e.keysB, "not mine", clientID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, denied.Result)
	require.Nil(t, denied.Message)

	next, err := e.send(e.keysA, "hi again", generateClientID())
	require.NoError(t, err)
	require.Equal(t, first.Message.MessageId.Value+1, next.Message.MessageId.Value)

	// The retried send must not re-run side effects (most importantly pushes, which
	// ride the same broadcast). The bus delivers in no particular order, so wait
	// for both messages to reach userB, give it a moment more for a duplicate to
	// land, then check the first message was broadcast to them exactly once.
	e.waitForNewMessage(e.userB, first.Message.MessageId.Value)
	e.waitForNewMessage(e.userB, next.Message.MessageId.Value)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 1, e.countNewMessages(e.userB, first.Message.MessageId.Value))
}

// testServer_ClientMessageID: a message a user sends with SendMessage carries
// the client message ID it was sent with on every copy, the send's response
// and its retry's, the live event, the push, GetMessage, GetMessages and
// GetDelta reads by any member, and an edit of it. A message the server
// writes carries none, whether sent as a user or as the system, and neither
// does a redacted copy.
func testServer_ClientMessageID(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Alice"))

	// sentEvent waits for the message_sent event of msgID to reach userB and
	// returns its message.
	sentEvent := func(msgID uint64) *messagingpb.Message {
		t.Helper()
		var found *messagingpb.Message
		e.waitForChatUpdate(e.userB, func(u *eventpb.ChatUpdate) bool {
			for _, ev := range u.GetEvents().GetEvents() {
				for _, mut := range ev.GetMutations() {
					if s := mut.GetMessageSent(); s != nil && s.MessageId.Value == msgID {
						found = s
						return true
					}
				}
			}
			return false
		})
		return found
	}
	// pushed waits for the push of msgID and returns the message it carries.
	pushed := func(msgID uint64) *messagingpb.Message {
		t.Helper()
		var found *messagingpb.Message
		require.Eventually(t, func() bool {
			for _, p := range e.pusher.snapshot() {
				if m := p.payload.GetChatMetadata().GetMessage(); m.GetMessageId().GetValue() == msgID {
					found = m
					return true
				}
			}
			return false
		}, 5*time.Second, 10*time.Millisecond)
		return found
	}

	// The client's send carries its ID back, on the response, the event and
	// the push alike, and its retry is answered with the same message.
	clientID := generateClientID()
	sent, err := e.send(e.keysA, "hello", clientID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	require.Equal(t, clientID.Value, sent.Message.GetClientMessageId().GetValue())
	require.NoError(t, sent.Message.Validate())
	again, err := e.send(e.keysA, "hello", clientID)
	require.NoError(t, err)
	require.True(t, proto.Equal(sent.Message, again.Message))
	msgID := sent.Message.MessageId.Value
	require.True(t, proto.Equal(sent.Message, sentEvent(msgID)))
	require.True(t, proto.Equal(sent.Message, pushed(msgID)))

	// Server-authored sends carry none, as a user through Send or SendBatch
	// or as the system, though each has a client message ID of its own.
	byServer, err := e.sender.Send(e.ctx, e.chatID, e.userA, textContent("as alice"), generateClientID(), true)
	require.NoError(t, err)
	require.Nil(t, byServer.ClientMessageId)
	batch, err := e.sender.SendBatch(e.ctx, e.chatID, []messaging.OutgoingMessage{
		{SenderID: e.userA, Content: textContent("batched"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	})
	require.NoError(t, err)
	require.Nil(t, batch[0].ClientMessageId)
	require.NoError(t, e.sender.SendUserJoined(e.ctx, e.chatID, e.userB, chat.JoinedDirectly(), 1))
	serverIDs := []uint64{byServer.MessageId.Value, batch[0].MessageId.Value, batch[0].MessageId.Value + 1}
	joined, err := messages.GetMessage(e.ctx, e.chatID, &messagingpb.MessageId{Value: serverIDs[2]})
	require.NoError(t, err)
	require.NotNil(t, joined.Content[0].GetSystem().GetUserJoined())
	for _, id := range serverIDs {
		require.Nil(t, sentEvent(id).ClientMessageId, "message %d", id)
	}
	require.Nil(t, pushed(byServer.MessageId.Value).ClientMessageId)
	require.Nil(t, pushed(batch[0].MessageId.Value).ClientMessageId)

	// An edit keeps it, on the response and the edit's event.
	edited, err := e.editMessage(e.keysA, sent.Message.MessageId, textContent("hello, edited"), sent.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_OK, edited.Result)
	require.Equal(t, clientID.Value, edited.Message.GetClientMessageId().GetValue())
	e.waitForChatUpdate(e.userB, func(u *eventpb.ChatUpdate) bool {
		for _, ev := range u.GetEvents().GetEvents() {
			for _, mut := range ev.GetMutations() {
				if m := mut.GetMessageEdited(); m != nil && m.MessageId.Value == msgID {
					return proto.Equal(edited.Message, m)
				}
			}
		}
		return false
	})

	// requireCarried checks a full read of the chat: the client's message
	// carries its ID, every other none.
	requireCarried := func(msgs []*messagingpb.Message) {
		t.Helper()
		require.Len(t, msgs, 4)
		for _, m := range msgs {
			require.False(t, m.Redacted)
			if m.MessageId.Value == msgID {
				require.Equal(t, clientID.Value, m.GetClientMessageId().GetValue())
			} else {
				require.Nil(t, m.ClientMessageId, "message %d", m.MessageId.Value)
			}
		}
	}
	// requireRedacted checks a redacted read of the chat: no copy carries one.
	requireRedacted := func(msgs []*messagingpb.Message) {
		t.Helper()
		require.Len(t, msgs, 4)
		for _, m := range msgs {
			require.Nil(t, m.ClientMessageId, "message %d", m.MessageId.Value)
		}
	}

	// Every read by either member carries it, and no redacted read does.
	for _, keys := range []model.KeyPair{e.keysA, e.keysB} {
		got, err := e.getMessage(keys, sent.Message.MessageId)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_OK, got.Result)
		require.True(t, proto.Equal(edited.Message, withoutReactions(got.Message)))
		listed, err := e.getMessagesByOptions(keys, &commonpb.QueryOptions{})
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, listed.Result)
		requireCarried(listed.Messages.Messages)
		deltaResps, err := e.getDelta(keys, 0)
		require.NoError(t, err)
		deltaMsgs, _, _ := collectDelta(deltaResps)
		requireCarried(deltaMsgs)

		redacted, err := e.getMessageInChatWithMode(keys, e.chatID, sent.Message.MessageId, messagingpb.ViewMode_REDACTED)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_OK, redacted.Result)
		require.True(t, redacted.Message.Redacted)
		require.Nil(t, redacted.Message.ClientMessageId)
		listed, err = e.getMessagesByOptionsInChatWithMode(keys, e.chatID, &commonpb.QueryOptions{}, messagingpb.ViewMode_REDACTED)
		require.NoError(t, err)
		requireRedacted(listed.Messages.Messages)
		deltaResps, err = e.getDeltaInChatWithMode(keys, e.chatID, 0, messagingpb.ViewMode_REDACTED)
		require.NoError(t, err)
		deltaMsgs, _, _ = collectDelta(deltaResps)
		requireRedacted(deltaMsgs)
	}
}

func testServer_SendReply(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	// Seed a message to reply to.
	original, err := e.send(e.keysA, "original", generateClientID())
	require.NoError(t, err)

	// A text reply to that message is accepted and round-trips its content.
	replyResp, err := e.sendContent(e.keysB, replyContent(original.Message.MessageId.Value, "replying"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, replyResp.Result)

	reply := replyResp.Message.Content[0].GetReply()
	require.NotNil(t, reply)
	require.Equal(t, original.Message.MessageId.Value, reply.RepliedMessageId.Value)
	require.Equal(t, "replying", reply.Content[0].GetText().Text)

	// A reply wrapping unsupported content (e.g. a nested reply) is denied.
	nested := []*messagingpb.Content{{
		Type: &messagingpb.Content_Reply{
			Reply: &messagingpb.ReplyContent{
				RepliedMessageId: original.Message.MessageId,
				Content:          replyContent(original.Message.MessageId.Value, "nested"),
			},
		},
	}}
	deniedResp, err := e.sendContent(e.keysB, nested, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, deniedResp.Result)

	// Replying to a message that does not exist is denied.
	missingResp, err := e.sendContent(e.keysB, replyContent(original.Message.MessageId.Value+999, "ghost"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, missingResp.Result)

	// Replying to a non-replyable (system) message is denied.
	systemMsg, _, err := messages.PutMessage(e.ctx, e.chatID, nil, systemContent("joined"), at(100), generateClientID(), false)
	require.NoError(t, err)
	systemReplyResp, err := e.sendContent(e.keysB, replyContent(systemMsg.ID.Value, "to a system message"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, systemReplyResp.Result)
}

func testServer_SendMessage_DisallowedContent(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	// A server-injected system message may not be authored by a client.
	systemResp, err := e.sendContent(e.keysA, systemContent("i joined"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, systemResp.Result)

	// Media referencing a non-ORIGINAL rendition is rejected: a client references
	// only the original; the server derives and serves the rest.
	derivedRole := mediaContent(blob.MustGenerateID())
	derivedRole[0].GetMedia().Items[0].Renditions[0].Role = blobpb.Rendition_DISPLAY
	roleResp, err := e.sendContent(e.keysA, derivedRole, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, roleResp.Result)

	// Media whose item carries more than the single ORIGINAL rendition a client may
	// supply is rejected.
	extraRendition := mediaContent(blob.MustGenerateID())
	item := extraRendition[0].GetMedia().Items[0]
	item.Renditions = append(item.Renditions, &blobpb.Rendition{
		Role:   blobpb.Rendition_ORIGINAL,
		BlobId: blob.MustGenerateID(),
	})
	extraResp, err := e.sendContent(e.keysA, extraRendition, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, extraResp.Result)
}

// testServer_WidgetContent: a profile share is server-authored, so no client
// may send one, directly, as a reply's body or as an edit. Once sent it is a
// message in the thread like any other: replyable and reactable, but its
// sender cannot edit or delete it. (A poll is the one widget a client sends;
// see testServer_PollWidget.)
func testServer_WidgetContent(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	sendResp, err := e.sendContent(e.keysA, widgetContent("alice_1"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)

	original, err := e.send(e.keysA, "original", generateClientID())
	require.NoError(t, err)
	replyWidget := []*messagingpb.Content{{Type: &messagingpb.Content_Reply{Reply: &messagingpb.ReplyContent{
		RepliedMessageId: original.Message.MessageId,
		Content:          widgetContent("alice_1"),
	}}}}
	replyWidgetResp, err := e.sendContent(e.keysA, replyWidget, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, replyWidgetResp.Result)

	editToWidget, err := e.editMessage(e.keysA, original.Message.MessageId, widgetContent("alice_1"), original.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_DENIED, editToWidget.Result)

	// The server sends one, as the team's welcome does.
	widget, _, err := messages.PutMessage(e.ctx, e.chatID, e.userA, widgetContent("alice_1"), at(100), generateClientID(), false)
	require.NoError(t, err)

	reply, err := e.sendContent(e.keysB, replyContent(widget.ID.Value, "thanks"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, reply.Result)

	reacted, err := e.addReaction(e.keysB, widget.ID, "👍")
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, reacted.Result)

	edited, err := e.editMessage(e.keysA, widget.ID, textContent("edited"), widget.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_CANNOT_EDIT, edited.Result)

	deleted, err := e.deleteMessage(e.keysA, widget.ID, widget.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_CANNOT_DELETE, deleted.Result)
}

// testServer_EncryptedContent: a DM takes encrypted content alone, as a
// user-authored message like any other — sent, read, reacted to, edited,
// deleted — with the ciphertext passed through untouched, a redacted read
// included, and a generic push body in place of a preview the server cannot
// render (and only the message's ID in a push it would not fit in). Plaintext
// is refused, a reply included, as a send and as an edit; a plaintext message
// from before may still be edited into an encrypted one.
func testServer_EncryptedContent(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Sender Name"))

	// The push path recovers the chat type from the canonical DM derivation, so
	// the DM lives at its derived ID.
	chatID := chat.MustDeriveDmChatID(chatpb.ChatType_DM, e.userA, e.userB)
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           chatID,
		Type:         chatpb.ChatType_DM,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))

	sent, err := e.sendContentToChat(e.keysA, chatID, encryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	require.True(t, proto.Equal(encryptedContent(1)[0], sent.Message.Content[0]))
	msgID := sent.Message.MessageId
	e.waitForNewMessage(e.userB, msgID.Value)

	// Both members read the ciphertext back as sent, in any mode: a redacted
	// read has no placeholder to give and passes it through.
	for _, keys := range []model.KeyPair{e.keysA, e.keysB} {
		for _, mode := range []messagingpb.ViewMode{messagingpb.ViewMode_FULL, messagingpb.ViewMode_REDACTED} {
			got, err := e.getMessageInChatWithMode(keys, chatID, msgID, mode)
			require.NoError(t, err)
			require.Equal(t, messagingpb.GetMessageResponse_OK, got.Result)
			require.True(t, proto.Equal(encryptedContent(1)[0], got.Message.Content[0]), mode)
			require.Equal(t, mode == messagingpb.ViewMode_REDACTED, got.Message.Redacted)
		}
	}

	// The push cannot preview the content, so its body is generic; the payload
	// still carries the whole message for a client that can decrypt it.
	require.Eventually(t, func() bool {
		return len(e.pusher.snapshot()) >= 1
	}, 5*time.Second, 10*time.Millisecond)
	encryptedPush := e.pusher.snapshot()[0]
	require.Equal(t, "Sender Name", encryptedPush.title)
	require.Equal(t, "Sent you a message", encryptedPush.body)
	require.True(t, proto.Equal(sent.Message, encryptedPush.payload.ChatMetadata.GetMessage()))

	// An encrypted message may be reacted to. A reply is encrypted whole, so
	// a plaintext one is refused, as is plaintext of any kind.
	for _, content := range [][]*messagingpb.Content{
		textContent("plaintext"),
		replyContent(msgID.Value, "plain reply"),
	} {
		resp, err := e.sendContentToChat(e.keysB, chatID, content, generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_ENCRYPTION_REQUIRED, resp.Result)
		require.Nil(t, resp.Message)
	}
	react, err := e.addReactionInChat(e.keysB, chatID, msgID, "👍")
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, react.Result)

	// Encrypted content is never a reply's body: a reply is encrypted whole.
	nested := []*messagingpb.Content{{Type: &messagingpb.Content_Reply{Reply: &messagingpb.ReplyContent{
		RepliedMessageId: msgID,
		Content:          encryptedContent(2),
	}}}}
	nestedResp, err := e.sendContentToChat(e.keysB, chatID, nested, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, nestedResp.Result)

	// The sender may edit an encrypted message.
	edited, err := e.editMessageInChat(e.keysA, chatID, msgID, encryptedContent(3), sent.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_OK, edited.Result)
	require.True(t, proto.Equal(encryptedContent(3)[0], edited.Message.Content[0]))

	// An encrypted message is never downgraded: an edit to plaintext, bare or
	// as a reply, is ENCRYPTION_REQUIRED and the message keeps its ciphertext.
	for _, downgrade := range [][]*messagingpb.Content{
		textContent("plaintext"),
		replyContent(msgID.Value, "plaintext reply"),
	} {
		resp, err := e.editMessageInChat(e.keysA, chatID, msgID, downgrade, edited.Message.EventSequence)
		require.NoError(t, err)
		require.Equal(t, messagingpb.EditMessageResponse_ENCRYPTION_REQUIRED, resp.Result)
	}
	unchanged, err := e.getMessageInChatWithMode(e.keysA, chatID, msgID, messagingpb.ViewMode_FULL)
	require.NoError(t, err)
	require.True(t, proto.Equal(encryptedContent(3)[0], unchanged.Message.Content[0]))
	require.Equal(t, edited.Message.EventSequence, unchanged.Message.EventSequence)

	// A plaintext message sent before DMs took encrypted content alone is
	// upgraded by an edit like any other.
	plain, _, err := messages.PutMessage(e.ctx, chatID, e.userA, textContent("plaintext"), time.Now(), generateClientID(), true)
	require.NoError(t, err)
	upgraded, err := e.editMessageInChat(e.keysA, chatID, plain.ID, encryptedContent(4), plain.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_OK, upgraded.Result)
	require.True(t, proto.Equal(encryptedContent(4)[0], upgraded.Message.Content[0]))

	// A DM takes only its own scheme: a private group's is refused on a send
	// and on an edit, and the edited message stays as it was.
	wrongScheme, err := e.sendContentToChat(e.keysA, chatID, chatKeyEncryptedContent(6), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_ENCRYPTION_NOT_ALLOWED, wrongScheme.Result)
	require.Nil(t, wrongScheme.Message)
	wrongSchemeEdit, err := e.editMessageInChat(e.keysA, chatID, msgID, chatKeyEncryptedContent(6), edited.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_ENCRYPTION_NOT_ALLOWED, wrongSchemeEdit.Result)
	stillEdited, err := e.getMessageInChat(e.keysA, chatID, msgID)
	require.NoError(t, err)
	require.True(t, proto.Equal(encryptedContent(3)[0], stillEdited.Message.Content[0]))

	// A message too large to carry in a push is pushed by its ID alone, for
	// the recipient to fetch; the sender and generic body are still there.
	large := encryptedContent(5)
	large[0].GetEncrypted().Ciphertext = bytes.Repeat([]byte{5}, 4096)
	largeSent, err := e.sendContentToChat(e.keysA, chatID, large, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, largeSent.Result)
	var largePush capturedPush
	require.Eventually(t, func() bool {
		for _, p := range e.pusher.snapshot() {
			if proto.Equal(largeSent.Message.MessageId, p.payload.GetChatMetadata().GetMessageId()) {
				largePush = p
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)
	require.Nil(t, largePush.payload.ChatMetadata.GetMessage())
	require.True(t, proto.Equal(e.userA, largePush.payload.ChatMetadata.SendingUserId))
	require.Equal(t, "Sent you a message", largePush.body)

	// And delete it.
	deleted, err := e.deleteMessageInChat(e.keysA, chatID, msgID, edited.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_OK, deleted.Result)
	require.NotNil(t, deleted.Message.Content[0].GetDeleted())
}

// testServer_EncryptedContent_NotInGroups: encrypted content is a DM's alone.
// A group member's send or edit carrying it is ENCRYPTION_NOT_ALLOWED under
// either scheme and nothing is written; a non-member is DENIED before the chat
// type matters.
func testServer_EncryptedContent_NotInGroups(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))

	resp, err := e.sendContentToChat(e.keysA, groupID, encryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_ENCRYPTION_NOT_ALLOWED, resp.Result)
	require.Nil(t, resp.Message)

	chatKeyResp, err := e.sendContentToChat(e.keysA, groupID, chatKeyEncryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_ENCRYPTION_NOT_ALLOWED, chatKeyResp.Result)
	require.Nil(t, chatKeyResp.Message)

	_, strangerKeys := e.addUser()
	strangerResp, err := e.sendContentToChat(strangerKeys, groupID, encryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, strangerResp.Result)

	sent, err := e.sendContentToChat(e.keysA, groupID, textContent("plaintext"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)

	edit, err := e.editMessageInChat(e.keysA, groupID, sent.Message.MessageId, encryptedContent(2), sent.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_ENCRYPTION_NOT_ALLOWED, edit.Result)

	chatKeyEdit, err := e.editMessageInChat(e.keysA, groupID, sent.Message.MessageId, chatKeyEncryptedContent(2), sent.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_ENCRYPTION_NOT_ALLOWED, chatKeyEdit.Result)

	// Only the plaintext message was written, and it is unchanged.
	got, err := e.getMessagesByOptionsInChat(e.keysA, groupID, nil)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, got.Result)
	require.Len(t, got.Messages.Messages, 1)
	require.Equal(t, "plaintext", got.Messages.Messages[0].Content[0].GetText().GetText())
	require.Equal(t, sent.Message.EventSequence, got.Messages.Messages[0].EventSequence)
}

func testServer_SendMessage_Broadcast(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	resp, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	id := resp.Message.MessageId.Value

	// The response message carries event_sequence == message_id (every event is a
	// new message in this phase).
	require.Equal(t, id, resp.Message.EventSequence)

	// userB hears of the send in two updates. The first carries the send, as a
	// gap-detected, single-mutation message_sent event (sequenced at its
	// event_sequence), alongside a last-activity metadata update. It is
	// published ahead of the send's bookkeeping, so it has no pointer. The
	// deprecated new_messages field is not asserted on either way.
	e.waitForChatUpdate(e.userB, func(u *eventpb.ChatUpdate) bool {
		if u.Events == nil || len(u.Events.Events) != 1 {
			return false
		}
		ev := u.Events.Events[0]
		if ev.Sequence != id || ev.Count != 1 || len(ev.Mutations) != 1 {
			return false
		}
		sent := ev.Mutations[0].GetMessageSent()
		if sent == nil || sent.MessageId.Value != id || sent.EventSequence != id {
			return false
		}
		return carriesLastActivityOnly(u)
	})

	// The second carries the sender's auto-advanced READ pointer (the sender
	// has implicitly read their own message) and nothing else.
	e.waitForChatUpdate(e.userB, func(u *eventpb.ChatUpdate) bool {
		return isPointerFollowUp(u) &&
			len(u.GetPointerUpdates().GetPointers()) == 1 &&
			hasPointer(u.GetPointerUpdates().GetPointers(), messagingpb.Pointer_READ, e.userA, id)
	})
}

// testServer_SendMessage_PublishedBeforeBookkeeping pins the order of a send's
// side effects: members hear of the message while the chat's last-message
// bump is still outstanding, in an update that already names the chat's new
// last activity, the send returns only once the bump has landed, and a DM's
// members then hear of the sender's pointer in a second update, while a group
// hears nothing more.
func testServer_SendMessage_PublishedBeforeBookkeeping(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	gated := &gatedChats{Store: chats}
	e := newServerEnv(t, badges, blocklists, gated, messages, profiles)

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))

	for _, tc := range []struct {
		name   string
		chatID *commonpb.ChatId
	}{
		{"dm", e.chatID},
		{"group", groupID},
	} {
		isGroup := chat.IsGroupChatID(tc.chatID)
		updates := func() (out []*eventpb.ChatUpdate) {
			for _, u := range e.chatUpdatesFor(e.userB) {
				if bytes.Equal(u.GetChat().GetValue(), tc.chatID.Value) {
					out = append(out, u)
				}
			}
			return out
		}

		release := gated.hold()
		done := make(chan error, 1)
		go func() {
			_, err := e.sender.Send(e.ctx, tc.chatID, e.userA, textContent("hello"), generateClientID(), true)
			done <- err
		}()

		// The message is out with the bump still held...
		require.Eventually(t, func() bool {
			return slices.ContainsFunc(updates(), func(u *eventpb.ChatUpdate) bool { return carriesSentMessage(u, 1) })
		}, 2*time.Second, 10*time.Millisecond, tc.name)
		record, err := chats.GetChatByID(e.ctx, tc.chatID)
		require.NoError(t, err)
		require.Zero(t, record.LastMessageID.GetValue(), "%s: the bump is still held", tc.name)

		// ...alone, already naming the new last activity, and the send has not
		// returned.
		require.Len(t, updates(), 1, tc.name)
		require.True(t, carriesLastActivityOnly(updates()[0]), tc.name)
		select {
		case err := <-done:
			t.Fatalf("%s: send returned ahead of its bookkeeping (err: %v)", tc.name, err)
		default:
		}

		release()
		require.NoError(t, <-done, tc.name)
		record, err = chats.GetChatByID(e.ctx, tc.chatID)
		require.NoError(t, err)
		require.Equal(t, uint64(1), record.LastMessageID.GetValue(), tc.name)

		if isGroup {
			// A group send publishes once.
			require.Never(t, func() bool { return len(updates()) != 1 }, 200*time.Millisecond, 20*time.Millisecond, tc.name)
			continue
		}
		e.waitForChatUpdate(e.userB, func(u *eventpb.ChatUpdate) bool {
			return bytes.Equal(u.GetChat().GetValue(), tc.chatID.Value) && isPointerFollowUp(u) &&
				hasPointer(u.GetPointerUpdates().GetPointers(), messagingpb.Pointer_READ, e.userA, 1)
		})
		require.Len(t, updates(), 2, tc.name)
	}
}

// gatedChats is a chat.Store whose AdvanceLastMessage can be held, so that a
// test can observe what a send has done while that part of its bookkeeping is
// still outstanding.
type gatedChats struct {
	chat.Store

	mu   sync.Mutex
	gate chan struct{} // nil when nothing is held
}

// hold makes every AdvanceLastMessage from now on wait until the returned
// function is called.
func (g *gatedChats) hold() (release func()) {
	gate := make(chan struct{})
	g.mu.Lock()
	g.gate = gate
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		g.gate = nil
		g.mu.Unlock()
		close(gate)
	}
}

func (g *gatedChats) AdvanceLastMessage(ctx context.Context, chatID *commonpb.ChatId, messageID *messagingpb.MessageId, ts time.Time) (bool, []*commonpb.UserId, error) {
	g.mu.Lock()
	gate := g.gate
	g.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return false, nil, ctx.Err()
		}
	}
	return g.Store.AdvanceLastMessage(ctx, chatID, messageID, ts)
}

// carriesLastActivityOnly reports whether, beyond its events, the update
// carries the chat's new last activity and nothing else: no other metadata
// and no pointers. It is what the update carrying a send's messages looks
// like, being published ahead of the send's bookkeeping.
func carriesLastActivityOnly(u *eventpb.ChatUpdate) bool {
	return u.PointerUpdates == nil &&
		len(u.MetadataUpdates) == 1 &&
		u.MetadataUpdates[0].GetLastActivityChanged() != nil
}

// isPointerFollowUp reports whether the update is the one a DM send follows
// its messages with: pointers, and neither events nor metadata. The caller
// checks which pointers it expects.
func isPointerFollowUp(u *eventpb.ChatUpdate) bool {
	return u.Events == nil && len(u.MetadataUpdates) == 0 && u.PointerUpdates != nil
}

func testServer_SendBatch(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	outgoing := []messaging.OutgoingMessage{
		{SenderID: e.userA, Content: textContent("first"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: e.userB, Content: textContent("second"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: e.userA, Content: textContent("third"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	}
	sent, err := e.sender.SendBatch(e.ctx, e.chatID, outgoing)
	require.NoError(t, err)
	require.Len(t, sent, 3)
	for i, text := range []string{"first", "second", "third"} {
		require.Equal(t, uint64(i+1), sent[i].MessageId.Value)
		require.Equal(t, outgoing[i].SenderID.Value, sent[i].SenderId.Value)
		require.Equal(t, text, sent[i].Content[0].GetText().Text)
	}

	// One update carries the whole batch, one message_sent event per message in
	// batch order, with the new last activity, and a second follows with each
	// sender's READ pointer past the last message they sent in it.
	e.waitForChatUpdate(e.userB, func(u *eventpb.ChatUpdate) bool {
		events := u.GetEvents().GetEvents()
		if len(events) != 3 {
			return false
		}
		for i, ev := range events {
			if ev.Sequence != uint64(i+1) || ev.Mutations[0].GetMessageSent().GetMessageId().GetValue() != uint64(i+1) {
				return false
			}
		}
		return carriesLastActivityOnly(u)
	})
	e.waitForChatUpdate(e.userB, func(u *eventpb.ChatUpdate) bool {
		return isPointerFollowUp(u) &&
			hasPointer(u.GetPointerUpdates().GetPointers(), messagingpb.Pointer_READ, e.userA, 3) &&
			hasPointer(u.GetPointerUpdates().GetPointers(), messagingpb.Pointer_READ, e.userB, 2)
	})

	// A retry returns the original messages and persists nothing.
	replayed, err := e.sender.SendBatch(e.ctx, e.chatID, outgoing)
	require.NoError(t, err)
	require.Equal(t, protoMessageIDs(sent), protoMessageIDs(replayed))
	stored, err := messages.GetMessages(e.ctx, e.chatID)
	require.NoError(t, err)
	require.Len(t, stored, 3)

	// The same batch naming another sender for one of its messages is no
	// retry of it: refused with the store's sentinel, persisting nothing. A
	// system send reusing a user's ID is refused the same way.
	swapped := slices.Clone(outgoing)
	swapped[1].SenderID = e.userA
	_, err = e.sender.SendBatch(e.ctx, e.chatID, swapped)
	require.ErrorIs(t, err, messaging.ErrClientMessageIDTaken)
	_, err = e.sender.Send(e.ctx, e.chatID, nil, systemContent("joined"), outgoing[0].ClientMessageID, false)
	require.ErrorIs(t, err, messaging.ErrClientMessageIDTaken)
	stored, err = messages.GetMessages(e.ctx, e.chatID)
	require.NoError(t, err)
	require.Len(t, stored, 3)

	// An empty batch is refused.
	_, err = e.sender.SendBatch(e.ctx, e.chatID, nil)
	require.Error(t, err)
}

// testServer_SendBatch_SideEffects pins everything a DM batch does beyond
// persisting: unread accumulation across a system message, per-sender
// pointers, the chat's last message, one push per sender-authored message,
// catch-up that agrees with the live update (including from a cursor inside
// the batch), and a retry, partial reuse or oversized batch that adds nothing.
func testServer_SendBatch_SideEffects(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Alice"))
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userB, "Bob"))

	dmID := chat.MustDeriveDmChatID(chatpb.ChatType_DM, e.userA, e.userB)
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           dmID,
		Type:         chatpb.ChatType_DM,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))

	outgoing := []messaging.OutgoingMessage{
		{SenderID: e.userA, Content: textContent("one"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: e.userA, Content: textContent("two"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: nil, Content: textContent("system"), ClientMessageID: generateClientID(), CountsTowardUnread: false},
		{SenderID: e.userB, Content: textContent("three"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	}
	sent, err := e.sender.SendBatch(e.ctx, dmID, outgoing)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3, 4}, protoMessageIDs(sent))
	for i, msg := range sent {
		require.Equal(t, uint64(i+1), msg.EventSequence)
	}
	// The system message carries the unread sequence forward.
	unread := make([]uint64, len(sent))
	for i, msg := range sent {
		unread[i] = msg.UnreadSeq
	}
	require.Equal(t, []uint64{1, 2, 2, 3}, unread)
	require.Nil(t, sent[2].SenderId)

	// Each sender's READ pointer sits at the last message they sent; the
	// system message advances no one's.
	pointers, err := messages.GetPointers(e.ctx, dmID)
	require.NoError(t, err)
	require.True(t, hasPointer(pointers, messagingpb.Pointer_READ, e.userA, 2))
	require.True(t, hasPointer(pointers, messagingpb.Pointer_READ, e.userB, 4))

	// The chat's most recent message is the batch's last, on the record and on
	// both members' feed rows.
	record, err := chats.GetChatByID(e.ctx, dmID)
	require.NoError(t, err)
	require.Equal(t, uint64(4), record.LastMessageID.GetValue())
	for _, member := range []*commonpb.UserId{e.userA, e.userB} {
		page, err := chats.GetDmFeedPage(e.ctx, member, chatpb.ChatType_DM, chat.FolderInbox, time.Now().Add(time.Hour), nil, 0)
		require.NoError(t, err)
		require.Len(t, page, 1)
		require.Equal(t, uint64(4), page[0].LastMessageID.GetValue())
	}

	// One update per member carries the whole batch and the new last activity,
	// and one more carries both senders' pointers.
	for _, member := range []*commonpb.UserId{e.userA, e.userB} {
		e.waitForChatUpdate(member, func(u *eventpb.ChatUpdate) bool {
			events := u.GetEvents().GetEvents()
			if len(events) != 4 {
				return false
			}
			for i, ev := range events {
				if ev.Sequence != uint64(i+1) || ev.Count != 1 || ev.Mutations[0].GetMessageSent().GetMessageId().GetValue() != uint64(i+1) {
					return false
				}
			}
			return carriesLastActivityOnly(u)
		})
		e.waitForChatUpdate(member, func(u *eventpb.ChatUpdate) bool {
			return isPointerFollowUp(u) &&
				len(u.GetPointerUpdates().GetPointers()) == 2 &&
				hasPointer(u.GetPointerUpdates().GetPointers(), messagingpb.Pointer_READ, e.userA, 2) &&
				hasPointer(u.GetPointerUpdates().GetPointers(), messagingpb.Pointer_READ, e.userB, 4)
		})
	}

	// One push per sender-authored message, in batch order, each to the other
	// member only: A's two reach B, B's one reaches A, the system message none.
	type pushed struct {
		messageID uint64
		to        string
	}
	pushes := func() []pushed {
		var out []pushed
		for _, p := range e.pusher.snapshot() {
			for _, u := range p.users {
				out = append(out, pushed{p.payload.GetChatMetadata().GetMessage().GetMessageId().GetValue(), string(u.Value)})
			}
		}
		return out
	}
	want := []pushed{{1, string(e.userB.Value)}, {2, string(e.userB.Value)}, {4, string(e.userA.Value)}}
	require.Eventually(t, func() bool { return len(pushes()) >= len(want) }, time.Second, 20*time.Millisecond)
	require.Equal(t, want, pushes())

	// Catch-up agrees with the live update, from the start and from cursors
	// inside the batch's single event-log run.
	for after, wantIDs := range map[uint64][]uint64{0: {1, 2, 3, 4}, 1: {2, 3, 4}, 2: {3, 4}, 3: {4}} {
		resps, err := e.getDeltaInChat(e.keysB, dmID, after)
		require.NoError(t, err)
		msgs, latest, checkpoint := collectDelta(resps)
		require.Equal(t, wantIDs, protoMessageIDs(msgs), "after %d", after)
		for _, m := range msgs {
			require.True(t, proto.Equal(sent[m.MessageId.Value-1], withoutReactions(m)), "after %d: message %d", after, m.MessageId.Value)
		}
		require.Equal(t, uint64(4), latest)
		require.Equal(t, uint64(4), checkpoint)
	}

	updatesBefore := len(e.chatUpdatesFor(e.userA)) + len(e.chatUpdatesFor(e.userB))
	pushesBefore := len(e.pusher.snapshot())

	// A retry returns the originals and runs no side effect again.
	replayed, err := e.sender.SendBatch(e.ctx, dmID, outgoing)
	require.NoError(t, err)
	require.Len(t, replayed, len(sent))
	for i := range sent {
		require.True(t, proto.Equal(sent[i], replayed[i]), "message %d", i+1)
	}

	// A batch reusing some spent IDs is refused whole.
	_, err = e.sender.SendBatch(e.ctx, dmID, []messaging.OutgoingMessage{
		outgoing[0],
		{SenderID: e.userA, Content: textContent("fresh"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	})
	require.Equal(t, codes.Internal, status.Code(err))

	// So is one over the store's cap.
	tooMany := make([]messaging.OutgoingMessage, messaging.MaxMessagesPerPut+1)
	for i := range tooMany {
		tooMany[i] = messaging.OutgoingMessage{SenderID: e.userA, Content: textContent("x"), ClientMessageID: generateClientID(), CountsTowardUnread: true}
	}
	_, err = e.sender.SendBatch(e.ctx, dmID, tooMany)
	require.Error(t, err)

	// And one with an invalid message, before anything is written.
	_, err = e.sender.SendBatch(e.ctx, dmID, []messaging.OutgoingMessage{
		{SenderID: e.userA, Content: textContent("ok"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: e.userA, Content: nil, ClientMessageID: generateClientID(), CountsTowardUnread: true},
	})
	require.Error(t, err)

	stored, err := messages.GetMessages(e.ctx, dmID)
	require.NoError(t, err)
	require.Len(t, stored, 4)
	require.Never(t, func() bool {
		return len(e.chatUpdatesFor(e.userA))+len(e.chatUpdatesFor(e.userB)) != updatesBefore ||
			len(e.pusher.snapshot()) != pushesBefore
	}, 300*time.Millisecond, 20*time.Millisecond)
}

// testServer_SendBatch_Group pins a group batch: one publish on the chat
// topic carrying every message and no pointers (a group never carries
// real-time pointers), the sender's pointer still stored, and one push per
// message to the other member.
func testServer_SendBatch_Group(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Alice"))

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))

	sent, err := e.sender.SendBatch(e.ctx, groupID, []messaging.OutgoingMessage{
		{SenderID: e.userA, Content: textContent("one"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: e.userA, Content: textContent("two"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	})
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, protoMessageIDs(sent))

	var groupEvents []*event.KeyAndEvent[*commonpb.ChatId, *eventpb.ChatEvent]
	require.Eventually(t, func() bool {
		groupEvents = e.chatObserver.GetEvents(func(id *commonpb.ChatId) bool { return bytes.Equal(id.Value, groupID.Value) })
		return len(groupEvents) >= 1
	}, time.Second, 20*time.Millisecond)
	require.Len(t, groupEvents, 1)
	update := groupEvents[0].Event.Event.GetChatUpdate()
	require.Len(t, update.GetEvents().GetEvents(), 2)
	require.Nil(t, update.PointerUpdates)
	require.Len(t, update.MetadataUpdates, 1)

	pointers, err := messages.GetPointers(e.ctx, groupID)
	require.NoError(t, err)
	require.True(t, hasPointer(pointers, messagingpb.Pointer_READ, e.userA, 2))

	record, err := chats.GetChatByID(e.ctx, groupID)
	require.NoError(t, err)
	require.Equal(t, uint64(2), record.LastMessageID.GetValue())

	require.Eventually(t, func() bool { return len(e.pusher.snapshot()) >= 2 }, time.Second, 20*time.Millisecond)
	var pushedIDs []uint64
	for _, p := range e.pusher.snapshot() {
		require.Len(t, p.users, 1)
		require.Equal(t, e.userB.Value, p.users[0].Value)
		pushedIDs = append(pushedIDs, p.payload.GetChatMetadata().GetMessage().GetMessageId().GetValue())
	}
	require.Equal(t, []uint64{1, 2}, pushedIDs)
}

func testServer_SendBatch_RecordsGroupSenders(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))

	senders, err := chats.GetRecentSenders(e.ctx, groupID, 0)
	require.NoError(t, err)
	require.Empty(t, senders)

	// Each sender in the batch is recorded once, at their last message; the
	// system message has no sender to record.
	sent, err := e.sender.SendBatch(e.ctx, groupID, []messaging.OutgoingMessage{
		{SenderID: e.userA, Content: textContent("one"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: e.userB, Content: textContent("two"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: e.userA, Content: textContent("three"), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{Content: textContent("system"), ClientMessageID: generateClientID()},
	})
	require.NoError(t, err)

	senders, err = chats.GetRecentSenders(e.ctx, groupID, 0)
	require.NoError(t, err)
	require.Len(t, senders, 2)
	sentAt := time.UnixMilli(sent[2].Ts.AsTime().UnixMilli()).UTC()
	recorded := make(map[string]time.Time)
	for _, sender := range senders {
		recorded[string(sender.UserID.Value)] = sender.LastSentAt
	}
	require.Contains(t, recorded, string(e.userA.Value))
	require.Contains(t, recorded, string(e.userB.Value))
	for _, at := range recorded {
		require.True(t, at.Equal(sentAt), "recorded %v, want %v", at, sentAt)
	}

	// A DM send records nothing and fails nothing.
	_, err = e.sender.Send(e.ctx, e.chatID, e.userA, textContent("hi"), generateClientID(), true)
	require.NoError(t, err)
}

// testServer_SendUserJoined pins the UserJoined system message: no sender, a
// fallback naming no one, the method the caller names (Admitted, Direct or
// Invited), unread carried forward, the group's last message, broadcast but
// never pushed; a repeat of one join writes nothing, whatever method it
// names, a later join writes its own, and a DM, an unknown method or one
// naming no one is refused.
func testServer_SendUserJoined(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Alice"))

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))
	groupEvents := func() []*event.KeyAndEvent[*commonpb.ChatId, *eventpb.ChatEvent] {
		return e.chatObserver.GetEvents(func(id *commonpb.ChatId) bool { return bytes.Equal(id.Value, groupID.Value) })
	}

	// One message from Alice first, which userB is pushed and counts toward
	// unread.
	_, err := e.sender.Send(e.ctx, groupID, e.userA, textContent("welcome"), generateClientID(), true)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(e.pusher.snapshot()) == 1 }, time.Second, 20*time.Millisecond)

	// userB, admitted by Alice.
	require.NoError(t, e.sender.SendUserJoined(e.ctx, groupID, e.userB, chat.AdmittedBy(e.userA), 1))
	msg, err := messages.GetMessage(e.ctx, groupID, &messagingpb.MessageId{Value: 2})
	require.NoError(t, err)
	require.Nil(t, msg.SenderID)
	require.Equal(t, uint64(1), msg.UnreadSeq)
	require.Len(t, msg.Content, 1)
	system := msg.Content[0].GetSystem()
	require.NotNil(t, system)
	require.Equal(t, "A new member joined the group", system.FallbackText)
	require.Equal(t, e.userB.Value, system.GetUserJoined().GetUserId().GetValue())
	require.Equal(t, e.userA.Value, system.GetUserJoined().GetAdmitted().GetAdmittedBy().GetValue())
	require.NoError(t, msg.ToProto().Validate())

	record, err := chats.GetChatByID(e.ctx, groupID)
	require.NoError(t, err)
	require.Equal(t, uint64(2), record.LastMessageID.GetValue())

	require.Eventually(t, func() bool { return len(groupEvents()) == 2 }, time.Second, 20*time.Millisecond)
	sent := groupEvents()[1].Event.Event.GetChatUpdate().GetEvents().GetEvents()
	require.Len(t, sent, 1)
	require.Len(t, sent[0].Mutations, 1)
	require.True(t, proto.Equal(msg.ToProto(), sent[0].Mutations[0].GetMessageSent()))

	// A repeat of the same join writes nothing.
	require.NoError(t, e.sender.SendUserJoined(e.ctx, groupID, e.userB, chat.AdmittedBy(e.userA), 1))
	_, err = messages.GetMessage(e.ctx, groupID, &messagingpb.MessageId{Value: 3})
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)

	// A later join, on their own, writes its own.
	require.NoError(t, e.sender.SendUserJoined(e.ctx, groupID, e.userA, chat.JoinedDirectly(), 2))
	msg, err = messages.GetMessage(e.ctx, groupID, &messagingpb.MessageId{Value: 3})
	require.NoError(t, err)
	require.Nil(t, msg.SenderID)
	require.Equal(t, uint64(1), msg.UnreadSeq)
	require.Equal(t, e.userA.Value, msg.Content[0].GetSystem().GetUserJoined().GetUserId().GetValue())
	require.NotNil(t, msg.Content[0].GetSystem().GetUserJoined().GetDirect())
	require.NoError(t, msg.ToProto().Validate())

	// A join with Alice's invite writes its own, naming her as who invited
	// them and still no one in the fallback.
	require.NoError(t, e.sender.SendUserJoined(e.ctx, groupID, e.userB, chat.InvitedBy(e.userA), 3))
	msg, err = messages.GetMessage(e.ctx, groupID, &messagingpb.MessageId{Value: 4})
	require.NoError(t, err)
	require.Nil(t, msg.SenderID)
	system = msg.Content[0].GetSystem()
	require.Equal(t, "A new member joined the group", system.FallbackText)
	require.Equal(t, e.userB.Value, system.GetUserJoined().GetUserId().GetValue())
	require.Equal(t, e.userA.Value, system.GetUserJoined().GetInvited().GetInvitedBy().GetValue())
	require.NoError(t, msg.ToProto().Validate())

	// The client message ID names the join alone, never the method, so a
	// repeat of that join writes nothing whatever method it names.
	require.NoError(t, e.sender.SendUserJoined(e.ctx, groupID, e.userB, chat.InvitedBy(e.userA), 3))
	require.NoError(t, e.sender.SendUserJoined(e.ctx, groupID, e.userB, chat.JoinedDirectly(), 3))
	_, err = messages.GetMessage(e.ctx, groupID, &messagingpb.MessageId{Value: 5})
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)

	// Broadcast once per join, and never pushed.
	require.Eventually(t, func() bool { return len(groupEvents()) == 4 }, time.Second, 20*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	require.Len(t, groupEvents(), 4)
	require.Len(t, e.pusher.snapshot(), 1)

	// A DM takes none, and a method it does not know or one naming no one is
	// refused, with nothing written.
	require.Error(t, e.sender.SendUserJoined(e.ctx, e.chatID, e.userB, chat.AdmittedBy(e.userA), 1))
	require.Error(t, e.sender.SendUserJoined(e.ctx, groupID, e.userB, chat.JoinMethod{Kind: chat.JoinInvited + 1, By: e.userA}, 4))
	require.Error(t, e.sender.SendUserJoined(e.ctx, groupID, e.userB, chat.AdmittedBy(nil), 4))
	require.Error(t, e.sender.SendUserJoined(e.ctx, groupID, e.userB, chat.InvitedBy(nil), 4))
	_, err = messages.GetMessage(e.ctx, groupID, &messagingpb.MessageId{Value: 5})
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)
}

func testServer_SendMessage_TeamAccount(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	team := TeamUserID
	e := newServerEnvWithTeam(t, badges, blocklists, chats, messages, profiles, team)

	// A display name is what a DM push renders, so both have one: a push
	// that is missing is missing because of the team account, not the name.
	require.NoError(t, profiles.SetDisplayName(e.ctx, team, "Flipcash"))
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Sender Name"))

	// pushedTo reports whether any push so far was addressed to the user.
	pushedTo := func(userID *commonpb.UserId) bool {
		for _, p := range e.pusher.snapshot() {
			for _, u := range p.users {
				if bytes.Equal(u.Value, userID.Value) {
					return true
				}
			}
		}
		return false
	}

	// Whether the team's feed lists the DM is the chat store's to decide (see
	// chat.FeedExclusions), and not what this test is about.
	dmID := chat.MustDeriveDmChatID(chatpb.ChatType_DM, e.userA, team)
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           dmID,
		Type:         chatpb.ChatType_DM,
		Members:      []*commonpb.UserId{e.userA, team},
		LastActivity: at(1),
	}))

	// feedEntry is the DM as the member's own DM feed lists it.
	feedEntry := func(member *commonpb.UserId) *chat.Chat {
		t.Helper()
		page, err := chats.GetDmFeedPage(e.ctx, member, chatpb.ChatType_DM, chat.FolderInbox, time.Now().Add(time.Hour), nil, 0)
		require.NoError(t, err)
		require.Len(t, page, 1)
		return page[0]
	}

	// A send by the team account advances the chat and the user's feed, but
	// not the team's read pointer.
	fromTeam, err := e.sender.Send(e.ctx, dmID, team, textContent("welcome"), generateClientID(), true)
	require.NoError(t, err)

	pointers, err := messages.GetPointers(e.ctx, dmID)
	require.NoError(t, err)
	require.Empty(t, pointers)

	record, err := chats.GetChatByID(e.ctx, dmID)
	require.NoError(t, err)
	require.Equal(t, fromTeam.MessageId.Value, record.LastMessageID.GetValue())
	require.Equal(t, fromTeam.MessageId.Value, feedEntry(e.userA).LastMessageID.GetValue())

	// The user hears about it on the stream and by push.
	e.waitForNewMessage(e.userA, fromTeam.MessageId.Value)
	require.Eventually(t, func() bool { return pushedTo(e.userA) }, time.Second, 20*time.Millisecond)

	// A message from the user, which only the Sender can put in the DM (a DM
	// payment's message, say; the server refuses a user's own send, see
	// testServer_TeamAccount_Refused), advances their own pointer as usual.
	reply, err := e.sender.Send(e.ctx, dmID, e.userA, textContent("thanks"), generateClientID(), true)
	require.NoError(t, err)

	pointers, err = messages.GetPointers(e.ctx, dmID)
	require.NoError(t, err)
	require.True(t, hasPointer(pointers, messagingpb.Pointer_READ, e.userA, reply.MessageId.Value))
	for _, p := range pointers {
		require.NotEqual(t, team.Value, p.UserId.Value)
	}
	require.Equal(t, reply.MessageId.Value, feedEntry(e.userA).LastMessageID.GetValue())

	// Nothing in the DM is ever delivered to the team account: no event on its
	// stream, and no push, for its own message or the user's reply. The window
	// gives the asynchronous paths room to (not) fire.
	e.waitForNewMessage(e.userA, reply.MessageId.Value)
	require.Never(t, func() bool {
		return len(e.chatUpdatesFor(team)) > 0 || pushedTo(team)
	}, 500*time.Millisecond, 20*time.Millisecond)
}

func testServer_TeamAccount_Refused(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	team := TeamUserID
	e := newServerEnvWithTeam(t, badges, blocklists, chats, messages, profiles, team)
	teamKeys := model.MustGenerateKeyPair()
	e.authz.Add(team, teamKeys)

	// A DM of each type between userA and the team, each with a message from
	// userA put there through the Sender (as a DM payment's message is), so
	// an edit and a deletion have something of userA's to target.
	for _, chatType := range []chatpb.ChatType{chatpb.ChatType_CONTACT_DM, chatpb.ChatType_DM} {
		dmID := chat.MustDeriveDmChatID(chatType, e.userA, team)
		require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
			ID:           dmID,
			Type:         chatType,
			Members:      []*commonpb.UserId{e.userA, team},
			LastActivity: at(1),
		}))
		own, err := e.sender.Send(e.ctx, dmID, e.userA, textContent("hello"), generateClientID(), true)
		require.NoError(t, err)

		// Nobody speaks in it through the server: not the user, and not the
		// team account either, which writes only through the Sender.
		for _, keys := range []model.KeyPair{e.keysA, teamKeys} {
			sent, err := e.sendContentToChat(keys, dmID, textContent("hello"), generateClientID())
			require.NoError(t, err)
			require.Equal(t, messagingpb.SendMessageResponse_DENIED, sent.Result)

			typing, err := e.notifyIsTypingInChat(keys, dmID, messagingpb.IsTypingNotification_STARTED_TYPING)
			require.NoError(t, err)
			require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, typing.Result)
		}

		edited, err := e.editMessageInChat(e.keysA, dmID, own.MessageId, textContent("edited"), own.EventSequence)
		require.NoError(t, err)
		require.Equal(t, messagingpb.EditMessageResponse_DENIED, edited.Result)

		deleted, err := e.deleteMessageInChat(e.keysA, dmID, own.MessageId, own.EventSequence)
		require.NoError(t, err)
		require.Equal(t, messagingpb.DeleteMessageResponse_DENIED, deleted.Result)

		// Nothing the refusals were asked for landed.
		read, err := e.getMessagesByOptionsInChat(e.keysA, dmID, &commonpb.QueryOptions{})
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, read.Result)
		require.Len(t, read.Messages.Messages, 1)
		require.Equal(t, own.MessageId.Value, read.Messages.Messages[0].MessageId.Value)
		require.Equal(t, "hello", read.Messages.Messages[0].Content[0].GetText().GetText())
	}

	// A DM with anyone else is unaffected.
	sent, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
}

func (e *serverEnv) getCashMessageReturnStatus(keys model.KeyPair, chatID *commonpb.ChatId, msgID *messagingpb.MessageId) *messagingpb.GetCashMessageReturnStatusResponse {
	req := &messagingpb.GetCashMessageReturnStatusRequest{ChatId: chatID, MessageId: msgID}
	require.NoError(e.t, keys.Auth(req, &req.Auth))
	resp, err := e.client.GetCashMessageReturnStatus(e.ctx, req)
	require.NoError(e.t, err)
	return resp
}

// testServer_GetCashMessageReturnStatus pins the return status read: the
// chat's members see whether an offered payment can still be returned, only
// the message's single receiver is given the return's intent ID, whatever the
// status, and anything that offers no return, a deleted offer's tombstone
// included, is NOT_FOUND.
func testServer_GetCashMessageReturnStatus(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	_, strangerKeys := e.addUser()

	dmChatID := chat.MustDeriveDmChatID(chatpb.ChatType_DM, e.userA, e.userB)
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           dmChatID,
		Type:         chatpb.ChatType_DM,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))

	returnIntentID := generateReturnIntentID()
	sent, err := e.sender.SendBatch(e.ctx, dmChatID, []messaging.OutgoingMessage{
		{SenderID: e.userA, Content: offeringCashContent(e.userB), ClientMessageID: generateClientID(), CountsTowardUnread: true, ReturnIntentID: returnIntentID},
		{SenderID: e.userA, Content: cashContent(e.userB), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	})
	require.NoError(t, err)
	require.Len(t, sent, 2)
	offered, plain := sent[0], sent[1]

	requireStatus := func(keys model.KeyPair, want messagingpb.GetCashMessageReturnStatusResponse_Status, wantIntentID *commonpb.IntentId) {
		resp := e.getCashMessageReturnStatus(keys, dmChatID, offered.MessageId)
		require.Equal(t, messagingpb.GetCashMessageReturnStatusResponse_OK, resp.Result)
		require.Equal(t, want, resp.Status)
		if wantIntentID == nil {
			require.Nil(t, resp.PaymentIntentId)
		} else {
			require.True(t, proto.Equal(wantIntentID, resp.PaymentIntentId))
		}
	}

	// The receiver gets the ID; the payer, though a member, does not.
	requireStatus(e.keysB, messagingpb.GetCashMessageReturnStatusResponse_AVAILABLE, returnIntentID)
	requireStatus(e.keysA, messagingpb.GetCashMessageReturnStatusResponse_AVAILABLE, nil)

	// A non-member is denied, whatever the message.
	for _, msgID := range []*messagingpb.MessageId{offered.MessageId, {Value: 99}} {
		resp := e.getCashMessageReturnStatus(strangerKeys, dmChatID, msgID)
		require.Equal(t, messagingpb.GetCashMessageReturnStatusResponse_DENIED, resp.Result)
		require.Nil(t, resp.PaymentIntentId)
	}

	// A missing message, and a cash message sent with no offer, are not
	// found.
	for _, msgID := range []*messagingpb.MessageId{plain.MessageId, {Value: 99}} {
		for _, keys := range []model.KeyPair{e.keysA, e.keysB} {
			resp := e.getCashMessageReturnStatus(keys, dmChatID, msgID)
			require.Equal(t, messagingpb.GetCashMessageReturnStatusResponse_NOT_FOUND, resp.Result)
			require.Nil(t, resp.PaymentIntentId)
		}
	}

	// Once returned, both members read RETURNED, and the receiver still gets
	// the ID.
	require.NoError(t, messages.MarkCashMessageReturned(e.ctx, dmChatID, offered.MessageId, returnIntentID))
	requireStatus(e.keysB, messagingpb.GetCashMessageReturnStatusResponse_RETURNED, returnIntentID)
	requireStatus(e.keysA, messagingpb.GetCashMessageReturnStatusResponse_RETURNED, nil)

	// A deleted offer's tombstone offers nothing, though the store keeps its
	// state.
	_, err = messages.DeleteMessage(e.ctx, dmChatID, offered.MessageId, e.userA, at(2), offered.EventSequence)
	require.NoError(t, err)
	_, state, err := messages.GetCashMessageReturn(e.ctx, dmChatID, offered.MessageId)
	require.NoError(t, err)
	require.NotNil(t, state)
	for _, keys := range []model.KeyPair{e.keysA, e.keysB} {
		resp := e.getCashMessageReturnStatus(keys, dmChatID, offered.MessageId)
		require.Equal(t, messagingpb.GetCashMessageReturnStatusResponse_NOT_FOUND, resp.Result)
		require.Nil(t, resp.PaymentIntentId)
	}
}

func testServer_GetMessage_NotFound(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	resp, err := e.getMessage(e.keysA, &messagingpb.MessageId{Value: 99})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_NOT_FOUND, resp.Result)
}

func testServer_EditMessage(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	// userA sends a message; in this phase event_sequence == message_id.
	sent, err := e.send(e.keysA, "original", generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	msgID := sent.Message.MessageId
	eventSeq := sent.Message.EventSequence

	// A non-sender cannot edit someone else's message.
	denied, err := e.editMessage(e.keysB, msgID, textContent("hijacked"), eventSeq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_DENIED, denied.Result)

	// Disallowed replacement content (a system message a client may not author) is
	// rejected before the message is touched.
	badContent, err := e.editMessage(e.keysA, msgID, systemContent("system"), eventSeq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_DENIED, badContent.Result)

	// A missing message is a not-found.
	notFound, err := e.editMessage(e.keysA, &messagingpb.MessageId{Value: 999}, textContent("nope"), eventSeq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_MESSAGE_NOT_FOUND, notFound.Result)

	// A stale expected event_sequence conflicts, returning the current (untouched)
	// state rather than clobbering it.
	conflict, err := e.editMessage(e.keysA, msgID, textContent("edited"), eventSeq+1)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_CONFLICT, conflict.Result)
	require.Equal(t, msgID.Value, conflict.Message.MessageId.Value)
	require.Equal(t, "original", conflict.Message.Content[0].GetText().Text)
	require.Nil(t, conflict.Message.LastEditedTs)

	// The sender edits their own message with the matching expected event_sequence.
	ok, err := e.editMessage(e.keysA, msgID, textContent("edited"), eventSeq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_OK, ok.Result)
	// The response carries the new content, last_edited_ts set, event_sequence
	// advanced past the message ID, ID unchanged.
	require.Equal(t, msgID.Value, ok.Message.MessageId.Value)
	require.Equal(t, "edited", ok.Message.Content[0].GetText().Text)
	require.NotNil(t, ok.Message.LastEditedTs)
	require.Greater(t, ok.Message.EventSequence, msgID.Value)

	// Members observe the edit as a message_edited event on the event log.
	e.waitForMessageEdited(e.userB, msgID.Value)

	// A second edit must supply the now-current event_sequence; the original is stale.
	editedSeq := ok.Message.EventSequence
	reEditStale, err := e.editMessage(e.keysA, msgID, textContent("edited again"), eventSeq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_CONFLICT, reEditStale.Result)

	reEdit, err := e.editMessage(e.keysA, msgID, textContent("edited again"), editedSeq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_OK, reEdit.Result)
	require.Equal(t, "edited again", reEdit.Message.Content[0].GetText().Text)
	require.Greater(t, reEdit.Message.EventSequence, editedSeq)

	// Editing to media the sender owns shares the blob into the chat and resolves
	// its metadata onto the returned message, just like a send.
	ownedBlob := e.putReadyBlob(e.userA)
	toMedia, err := e.editMessage(e.keysA, msgID, mediaContent(ownedBlob), reEdit.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_OK, toMedia.Result)
	require.True(t, e.chatGrantedRead(ownedBlob))
	rendition := toMedia.Message.Content[0].GetMedia().Items[0].Renditions[0]
	require.Equal(t, ownedBlob.Value, rendition.BlobId.Value)
	require.NotNil(t, rendition.Blob)
	require.NotEmpty(t, rendition.Blob.GetDownloadUrl().GetUrl())

	// Editing to media owned by another user is denied, and nothing is granted.
	othersBlob := e.putReadyBlob(e.userB)
	deniedMedia, err := e.editMessage(e.keysA, msgID, mediaContent(othersBlob), toMedia.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_DENIED, deniedMedia.Result)
	require.False(t, e.chatGrantedRead(othersBlob))

	// A non-editable message the caller authored (seeded directly as a system
	// message, which SendMessage won't accept) is rejected with CANNOT_EDIT.
	sysMsg, _, err := messages.PutMessage(e.ctx, e.chatID, e.userA, systemContent("system"), at(50), generateClientID(), false)
	require.NoError(t, err)
	cannot, err := e.editMessage(e.keysA, sysMsg.ID, textContent("edited"), sysMsg.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_CANNOT_EDIT, cannot.Result)

	// A tombstone is not editable: deleting then editing is rejected with CANNOT_EDIT.
	del, err := e.deleteMessage(e.keysA, msgID, toMedia.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_OK, del.Result)
	cannotEditDeleted, err := e.editMessage(e.keysA, msgID, textContent("resurrect"), del.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_CANNOT_EDIT, cannotEditDeleted.Result)
}

func testServer_DeleteMessage(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	// userA sends a message; in this phase event_sequence == message_id.
	sent, err := e.send(e.keysA, "delete me", generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	msgID := sent.Message.MessageId
	eventSeq := sent.Message.EventSequence

	// A non-sender cannot delete someone else's message.
	denied, err := e.deleteMessage(e.keysB, msgID, eventSeq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_DENIED, denied.Result)

	// A missing message is a not-found.
	notFound, err := e.deleteMessage(e.keysA, &messagingpb.MessageId{Value: 999}, eventSeq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_MESSAGE_NOT_FOUND, notFound.Result)

	// A stale expected event_sequence conflicts, returning the current (untouched)
	// state rather than clobbering it.
	conflict, err := e.deleteMessage(e.keysA, msgID, eventSeq+1)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_CONFLICT, conflict.Result)
	require.Equal(t, msgID.Value, conflict.Message.MessageId.Value)
	require.Nil(t, conflict.Message.Content[0].GetDeleted())

	// The sender deletes their own message with the matching expected event_sequence.
	ok, err := e.deleteMessage(e.keysA, msgID, eventSeq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_OK, ok.Result)
	// The response is the tombstone: content replaced with DeletedContent (attributed
	// to the deleter), event_sequence advanced past the message ID, ID unchanged.
	require.Equal(t, msgID.Value, ok.Message.MessageId.Value)
	deleted := ok.Message.Content[0].GetDeleted()
	require.NotNil(t, deleted)
	require.Equal(t, e.userA.Value, deleted.DeletedBy.Value)
	require.Greater(t, ok.Message.EventSequence, msgID.Value)

	// Members observe the tombstone as a message_deleted event on the event log.
	e.waitForMessageDeleted(e.userB, msgID.Value)

	// Re-deleting an already-deleted message is an idempotent no-op: even though the
	// original expected_event_sequence is now stale, the desired end state already
	// holds, so it returns OK with the unchanged tombstone and does not advance the
	// event log a second time.
	deletedSeq := ok.Message.EventSequence
	reDelete, err := e.deleteMessage(e.keysA, msgID, eventSeq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_OK, reDelete.Result)
	require.NotNil(t, reDelete.Message.Content[0].GetDeleted())
	require.Equal(t, deletedSeq, reDelete.Message.EventSequence)
	head, err := messages.GetLatestEventSequence(e.ctx, e.chatID)
	require.NoError(t, err)
	require.Equal(t, deletedSeq, head)

	// A non-deletable message the caller authored (seeded directly as a system
	// message, which SendMessage won't accept) is rejected with CANNOT_DELETE.
	sysMsg, _, err := messages.PutMessage(e.ctx, e.chatID, e.userA, systemContent("system"), at(50), generateClientID(), false)
	require.NoError(t, err)
	cannot, err := e.deleteMessage(e.keysA, sysMsg.ID, sysMsg.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_CANNOT_DELETE, cannot.Result)
}

func testServer_GetMessages_NotFound(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	resp, err := e.getMessagesByOptions(e.keysA, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_NOT_FOUND, resp.Result)
}

func testServer_GetMessages_Paging(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	// Seed 5 messages, assigned gapless IDs 1..5.
	for i := 0; i < 5; i++ {
		_, err := e.send(e.keysA, "m", generateClientID())
		require.NoError(t, err)
	}

	asc := func(token *commonpb.PagingToken) *commonpb.QueryOptions {
		return &commonpb.QueryOptions{PageSize: 2, Order: commonpb.QueryOptions_ASC, PagingToken: token}
	}

	// Page ascending in chunks of 2: [1,2], [3,4], [5], then empty → NOT_FOUND.
	page1, err := e.getMessagesByOptions(e.keysB, asc(nil))
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, page1.Result)
	require.Equal(t, []uint64{1, 2}, protoMessageIDs(page1.Messages.Messages))

	page2, err := e.getMessagesByOptions(e.keysB, asc(messaging.PageTokenFromID(lastMessageID(page1))))
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, page2.Result)
	require.Equal(t, []uint64{3, 4}, protoMessageIDs(page2.Messages.Messages))

	page3, err := e.getMessagesByOptions(e.keysB, asc(messaging.PageTokenFromID(lastMessageID(page2))))
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, page3.Result)
	require.Equal(t, []uint64{5}, protoMessageIDs(page3.Messages.Messages))

	page4, err := e.getMessagesByOptions(e.keysB, asc(messaging.PageTokenFromID(lastMessageID(page3))))
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_NOT_FOUND, page4.Result)

	// Descending first page returns the newest messages.
	desc, err := e.getMessagesByOptions(e.keysB, &commonpb.QueryOptions{PageSize: 2, Order: commonpb.QueryOptions_DESC})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, desc.Result)
	require.Equal(t, []uint64{5, 4}, protoMessageIDs(desc.Messages.Messages))
}

// testServer_PageSizeClamped pins that a paged read asking for more than a
// response can carry (QueryOptions allows a page_size of 1024, MessageBatch and
// the summaries list at most 100) is answered with a full page of 100, not a
// larger read that the response's validation would refuse.
func testServer_PageSizeClamped(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	const sent = 101
	for i := 0; i < sent; i++ {
		_, err := e.send(e.keysA, "m", generateClientID())
		require.NoError(t, err)
	}

	opts := &commonpb.QueryOptions{PageSize: 1024, Order: commonpb.QueryOptions_ASC}

	msgs, err := e.getMessagesByOptions(e.keysB, opts)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, msgs.Result)
	require.Len(t, msgs.Messages.Messages, 100)
	require.EqualValues(t, 1, msgs.Messages.Messages[0].MessageId.Value)
	require.EqualValues(t, 100, lastMessageID(msgs).Value)

	summaries, err := e.getReactionSummariesByOptions(e.keysB, opts)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, summaries.Result)
	require.Len(t, summaries.Summaries, 100)
}

func testServer_GetMessages_ByIDs(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	for i := 0; i < 5; i++ {
		_, err := e.send(e.keysA, "m", generateClientID())
		require.NoError(t, err)
	}

	// A mix of existing and missing IDs returns only the existing ones, sorted
	// ascending; the missing 99 is omitted and duplicates collapse.
	resp, err := e.getMessagesByIDs(e.keysB, 4, 2, 99, 2)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, resp.Result)
	require.Equal(t, []uint64{2, 4}, protoMessageIDs(resp.Messages.Messages))

	// All IDs missing → NOT_FOUND.
	none, err := e.getMessagesByIDs(e.keysB, 100, 200)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_NOT_FOUND, none.Result)
}

func testServer_GetDelta(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)

	// Seed 3 messages, assigned gapless IDs 1..3.
	for i := 0; i < 3; i++ {
		_, err := e.send(e.keysA, "m", generateClientID())
		require.NoError(t, err)
	}

	// Cold boot (after=0): the full history comes back as a state delta, ascending,
	// each message at event_sequence == its ID, converging on head == 3.
	resps, err := e.getDelta(e.keysB, 0)
	require.NoError(t, err)
	msgs, latest, checkpoint := collectDelta(resps)
	require.Equal(t, []uint64{1, 2, 3}, protoMessageIDs(msgs))
	for _, m := range msgs {
		require.Equal(t, m.MessageId.Value, m.EventSequence)
	}
	require.Equal(t, uint64(3), latest)
	require.Equal(t, uint64(3), checkpoint)

	// Incremental catch-up from a mid cursor returns only what changed past it.
	resps, err = e.getDelta(e.keysB, 1)
	require.NoError(t, err)
	msgs, latest, checkpoint = collectDelta(resps)
	require.Equal(t, []uint64{2, 3}, protoMessageIDs(msgs))
	require.Equal(t, uint64(3), latest)
	require.Equal(t, uint64(3), checkpoint)

	// Already current (cursor == head): a single response, no messages, head still
	// reported, and checkpoint left unset so the client's cursor is unchanged.
	resps, err = e.getDelta(e.keysB, 3)
	require.NoError(t, err)
	require.Len(t, resps, 1)
	require.Equal(t, messagingpb.GetDeltaResponse_OK, resps[0].Result)
	require.Nil(t, resps[0].Messages)
	require.Equal(t, uint64(3), resps[0].LatestSequence)
	require.Zero(t, resps[0].CheckpointSequence)

	// A cursor past the head (client somehow ahead) is treated as already current.
	resps, err = e.getDelta(e.keysB, 99)
	require.NoError(t, err)
	require.Len(t, resps, 1)
	require.Equal(t, messagingpb.GetDeltaResponse_OK, resps[0].Result)
	require.Nil(t, resps[0].Messages)
	require.Equal(t, uint64(3), resps[0].LatestSequence)

	// Deleting the middle message exercises the first divergence of the event
	// sequence from the message ID through the full RPC path: the delete advances
	// the event-log head to 4 and re-stamps message 2's event_sequence to 4, leaving
	// its ID untouched.
	del, err := e.deleteMessage(e.keysA, &messagingpb.MessageId{Value: 2}, 2)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_OK, del.Result)
	require.Equal(t, uint64(4), del.Message.EventSequence)

	// A cold catch-up now returns each message once at its CURRENT event sequence —
	// the untouched 1 and 3, then the tombstone at the new head 4 — so IDs order
	// [1, 3, 2] and the head/checkpoint converge on 4 (not the message-ID head 3).
	resps, err = e.getDelta(e.keysB, 0)
	require.NoError(t, err)
	msgs, latest, checkpoint = collectDelta(resps)
	require.Equal(t, []uint64{1, 3, 2}, protoMessageIDs(msgs))
	require.Equal(t, uint64(4), latest)
	require.Equal(t, uint64(4), checkpoint)

	// Message 2 is surfaced as a materialized tombstone at event_sequence 4 — proving
	// the delta reflects the delete rather than the pre-delete text.
	require.True(t, containsMessage(msgs, 2))
	for _, m := range msgs {
		if m.MessageId.Value == 2 {
			require.Equal(t, uint64(4), m.EventSequence)
			require.NotNil(t, m.Content[0].GetDeleted())
			require.Equal(t, e.userA.Value, m.Content[0].GetDeleted().DeletedBy.Value)
		}
	}

	// An incremental catch-up from just past the untouched tail (cursor 3) returns
	// only the tombstone: it alone advanced past the cursor, and it appears exactly
	// once (no echo at its vacated original position 2).
	resps, err = e.getDelta(e.keysB, 3)
	require.NoError(t, err)
	msgs, latest, checkpoint = collectDelta(resps)
	require.Equal(t, []uint64{2}, protoMessageIDs(msgs))
	require.Equal(t, uint64(4), latest)
	require.Equal(t, uint64(4), checkpoint)
}

func testServer_GetDelta_ResetRequired(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	// Seed one past the cap (maxDeltaEvents + 1 == 1001), assigning gapless IDs
	// 1..1001. Seeded straight through the store to skip the per-send RPC and
	// broadcast overhead.
	const seeded = 1001
	for i := 0; i < seeded; i++ {
		_, _, err := messages.PutMessage(e.ctx, e.chatID, e.userA, textContent("m"), at(int64(i+1)), generateClientID(), true)
		require.NoError(t, err)
	}

	// Cold boot (after=0): the gap of 1001 exceeds the cap, so the server returns a
	// single RESET_REQUIRED and no messages.
	resps, err := e.getDelta(e.keysB, 0)
	require.NoError(t, err)
	require.Len(t, resps, 1)
	require.Equal(t, messagingpb.GetDeltaResponse_RESET_REQUIRED, resps[0].Result)
	require.Nil(t, resps[0].Messages)
	require.Equal(t, uint64(seeded), resps[0].LatestSequence)

	// A cursor at the cap boundary (gap of exactly 1000) still streams the delta,
	// in ascending 100-message batches, converging on the head.
	resps, err = e.getDelta(e.keysB, 1)
	require.NoError(t, err)
	msgs, latest, checkpoint := collectDelta(resps)
	require.Len(t, msgs, seeded-1)
	require.Equal(t, uint64(2), msgs[0].MessageId.Value)
	require.Equal(t, uint64(seeded), msgs[len(msgs)-1].MessageId.Value)
	require.Equal(t, uint64(seeded), latest)
	require.Equal(t, uint64(seeded), checkpoint)
}

func testServer_GetDelta_Batches(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	putBatches := func(n int) {
		for b := 0; b < n; b++ {
			inputs := make([]messaging.MessageInput, messaging.MaxMessagesPerPut)
			for i := range inputs {
				inputs[i] = messaging.MessageInput{SenderID: e.userA, Content: textContent("m"), Timestamp: at(int64(b*100 + i + 1)), ClientMessageID: generateClientID(), CountsTowardUnread: true}
			}
			_, _, err := messages.PutMessages(e.ctx, e.chatID, inputs)
			require.NoError(t, err)
		}
	}

	// Three full batches, seeded straight through the store: events 1..147,
	// the third batch holding 99..147.
	putBatches(3)
	const total = 3 * messaging.MaxMessagesPerPut

	// Cold boot streams two pages. The first ends at event 100, inside the
	// third batch, and its checkpoint is that mid-batch event; the second
	// resumes right after it and converges on the head.
	resps, err := e.getDelta(e.keysB, 0)
	require.NoError(t, err)
	require.Len(t, resps, 2)
	require.Equal(t, uint64(100), resps[0].CheckpointSequence)
	require.Len(t, resps[0].Messages.Messages, 100)
	require.Equal(t, uint64(total), resps[1].CheckpointSequence)
	msgs, latest, checkpoint := collectDelta(resps)
	require.Len(t, msgs, total)
	for i, m := range msgs {
		require.Equal(t, uint64(i+1), m.MessageId.Value)
		require.Equal(t, uint64(i+1), m.EventSequence)
	}
	require.Equal(t, uint64(total), latest)
	require.Equal(t, uint64(total), checkpoint)

	// A client whose cursor sits inside the second batch (it saw event 50 on
	// the live stream) catches up on the rest of that batch onward only.
	resps, err = e.getDelta(e.keysB, 50)
	require.NoError(t, err)
	msgs, latest, checkpoint = collectDelta(resps)
	require.Len(t, msgs, total-50)
	require.Equal(t, uint64(51), msgs[0].MessageId.Value)
	require.Equal(t, uint64(total), latest)
	require.Equal(t, uint64(total), checkpoint)

	// The reset threshold counts events, not stored rows: grow the log to 1029
	// events (21 batches) and a gap of 1001 resets while a gap of exactly 1000,
	// from a cursor inside a batch, streams.
	putBatches(18)
	const grown = 21 * messaging.MaxMessagesPerPut
	resps, err = e.getDelta(e.keysB, grown-1001)
	require.NoError(t, err)
	require.Len(t, resps, 1)
	require.Equal(t, messagingpb.GetDeltaResponse_RESET_REQUIRED, resps[0].Result)
	require.Equal(t, uint64(grown), resps[0].LatestSequence)
	resps, err = e.getDelta(e.keysB, grown-1000)
	require.NoError(t, err)
	msgs, latest, checkpoint = collectDelta(resps)
	require.Len(t, msgs, 1000)
	require.Equal(t, uint64(grown-999), msgs[0].MessageId.Value)
	require.Equal(t, uint64(grown), msgs[len(msgs)-1].MessageId.Value)
	require.Equal(t, uint64(grown), latest)
	require.Equal(t, uint64(grown), checkpoint)
}

// ============================================================================
// Pointers
// ============================================================================

func testServer_AdvancePointer(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	m1, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	m2, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)

	// A forward advance succeeds and broadcasts userB's new READ pointer to the
	// other member.
	okResp, err := e.advancePointer(e.keysB, messagingpb.Pointer_READ, m2.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, okResp.Result)
	e.waitForPointerUpdate(e.userA, messagingpb.Pointer_READ, e.userB, m2.Message.MessageId.Value)

	// Snapshot userB's broadcast count before the no-op below.
	before := e.countPointerUpdates(e.userA, messagingpb.Pointer_READ, e.userB)

	// Moving the pointer backward is a monotonic no-op: the result is still OK, but
	// nothing must be broadcast.
	backResp, err := e.advancePointer(e.keysB, messagingpb.Pointer_READ, m1.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, backResp.Result)

	// Give any erroneous broadcast a moment to land, then assert none did.
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, before, e.countPointerUpdates(e.userA, messagingpb.Pointer_READ, e.userB), "a no-op pointer move must not broadcast")

	// A pointer past the last message is rejected.
	missResp, err := e.advancePointer(e.keysB, messagingpb.Pointer_READ, &messagingpb.MessageId{Value: 999})
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_MESSAGE_NOT_FOUND, missResp.Result)
}

func testServer_AdvancePointer_PointerTypes(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	m1, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	m2, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)

	// Advance userB's DELIVERED pointer to m1: it broadcasts a DELIVERED update to
	// userA and leaves userB's (distinct-typed) READ pointer untouched — no READ
	// update is broadcast.
	delResp, err := e.advancePointer(e.keysB, messagingpb.Pointer_DELIVERED, m1.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, delResp.Result)
	e.waitForPointerUpdate(e.userA, messagingpb.Pointer_DELIVERED, e.userB, m1.Message.MessageId.Value)
	require.Zero(t, e.countPointerUpdates(e.userA, messagingpb.Pointer_READ, e.userB))

	// Advance userB's READ pointer further, to m2: it broadcasts a READ update,
	// while the DELIVERED pointer stays at m1.
	readResp, err := e.advancePointer(e.keysB, messagingpb.Pointer_READ, m2.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, readResp.Result)
	e.waitForPointerUpdate(e.userA, messagingpb.Pointer_READ, e.userB, m2.Message.MessageId.Value)

	// Give any stray broadcast a moment, then assert each type advanced exactly
	// once — the READ advance did not disturb or re-broadcast DELIVERED.
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, 1, e.countPointerUpdates(e.userA, messagingpb.Pointer_DELIVERED, e.userB))
	require.Equal(t, 1, e.countPointerUpdates(e.userA, messagingpb.Pointer_READ, e.userB))
}

// testServer_AdvancePointer_GroupNotBroadcast pins that a group chat's pointer
// advances are stored but never delivered in real time — neither a member's
// explicit advance nor the sender's auto-advanced READ pointer on a send. A DM
// in the same env still broadcasts, proving the suppression is group-scoped.
func testServer_AdvancePointer_GroupNotBroadcast(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	userC, keysC := e.addUser()
	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB, userC},
		Title:        "Pointers",
		LastActivity: at(1),
	}))

	sent, err := e.sendContentToChat(e.keysA, groupID, textContent("read me"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	msgID := sent.Message.MessageId

	// The send itself reaches the group, but without the sender's auto-advanced
	// READ pointer riding along.
	e.waitForNewMessage(e.userB, msgID.Value)
	for _, u := range e.chatUpdatesFor(e.userB) {
		if carriesSentMessage(u, msgID.Value) {
			require.Nil(t, u.PointerUpdates, "a group send must not carry the sender's pointer")
		}
	}

	// An explicit advance succeeds and is persisted, but nothing is broadcast to
	// any member, the actor included.
	resp, err := e.advancePointerInChat(keysC, groupID, messagingpb.Pointer_READ, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, resp.Result)

	stored, err := messages.GetPointers(e.ctx, groupID)
	require.NoError(t, err)
	require.True(t, hasPointer(stored, messagingpb.Pointer_READ, userC, msgID.Value), "the advance must still be stored")

	time.Sleep(50 * time.Millisecond)
	for _, member := range []*commonpb.UserId{e.userA, e.userB, userC} {
		require.Zero(t, e.countPointerUpdates(member, messagingpb.Pointer_READ, userC), "a group pointer advance must not broadcast")
		require.Zero(t, e.countPointerUpdates(member, messagingpb.Pointer_READ, e.userA), "a group send must not broadcast the sender's pointer")
	}

	// The env's DM still broadcasts pointer advances.
	dmSent, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	dmResp, err := e.advancePointer(e.keysB, messagingpb.Pointer_READ, dmSent.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, dmResp.Result)
	e.waitForPointerUpdate(e.userA, messagingpb.Pointer_READ, e.userB, dmSent.Message.MessageId.Value)
}

// testServer_BatchAdvancePointer pins that each of a batch's advances is
// answered as AdvancePointer would answer it, in request order, across chats
// and pointer types: one DENIED or MESSAGE_NOT_FOUND leaves the rest made,
// DM advances broadcast and group ones are only stored, and a retried batch
// is all no-ops that broadcast nothing.
func testServer_BatchAdvancePointer(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	userC, _ := e.addUser()
	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB, userC},
		Title:        "Pointers",
		LastActivity: at(1),
	}))
	// A group userB is not in.
	otherGroupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           otherGroupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, userC},
		Title:        "Not userB's",
		LastActivity: at(1),
	}))

	m1, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	m2, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	groupSent, err := e.sendContentToChat(e.keysA, groupID, textContent("read me"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, groupSent.Result)
	otherSent, err := e.sendContentToChat(e.keysA, otherGroupID, textContent("not for userB"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, otherSent.Result)

	advance := func(chatID *commonpb.ChatId, pointerType messagingpb.Pointer_Type, value *messagingpb.MessageId) *messagingpb.BatchAdvancePointerRequest_Advance {
		return &messagingpb.BatchAdvancePointerRequest_Advance{ChatId: chatID, PointerType: pointerType, NewValue: value}
	}
	advances := []*messagingpb.BatchAdvancePointerRequest_Advance{
		advance(e.chatID, messagingpb.Pointer_DELIVERED, m2.Message.MessageId),
		advance(e.chatID, messagingpb.Pointer_READ, m1.Message.MessageId),
		advance(groupID, messagingpb.Pointer_READ, groupSent.Message.MessageId),
		advance(otherGroupID, messagingpb.Pointer_READ, otherSent.Message.MessageId),
		advance(e.chatID, messagingpb.Pointer_READ, &messagingpb.MessageId{Value: 999}),
		// The same pointer again, further on: the higher value wins.
		advance(e.chatID, messagingpb.Pointer_READ, m2.Message.MessageId),
	}
	want := []messagingpb.AdvancePointerResponse_Result{
		messagingpb.AdvancePointerResponse_OK,
		messagingpb.AdvancePointerResponse_OK,
		messagingpb.AdvancePointerResponse_OK,
		messagingpb.AdvancePointerResponse_DENIED,
		messagingpb.AdvancePointerResponse_MESSAGE_NOT_FOUND,
		messagingpb.AdvancePointerResponse_OK,
	}

	resp, err := e.batchAdvancePointer(e.keysB, advances...)
	require.NoError(t, err)
	require.Equal(t, messagingpb.BatchAdvancePointerResponse_OK, resp.Result)
	require.Equal(t, want, resp.Results)

	// The DM's advances are broadcast to the peer, the READ pointer at the
	// higher of its two values.
	e.waitForPointerUpdate(e.userA, messagingpb.Pointer_DELIVERED, e.userB, m2.Message.MessageId.Value)
	e.waitForPointerUpdate(e.userA, messagingpb.Pointer_READ, e.userB, m2.Message.MessageId.Value)
	dmPointers, err := messages.GetPointers(e.ctx, e.chatID)
	require.NoError(t, err)
	require.True(t, hasPointer(dmPointers, messagingpb.Pointer_DELIVERED, e.userB, m2.Message.MessageId.Value))
	require.True(t, hasPointer(dmPointers, messagingpb.Pointer_READ, e.userB, m2.Message.MessageId.Value))

	// The group's advance is stored, not broadcast; the denied one left no
	// record.
	groupPointers, err := messages.GetPointers(e.ctx, groupID)
	require.NoError(t, err)
	require.True(t, hasPointer(groupPointers, messagingpb.Pointer_READ, e.userB, groupSent.Message.MessageId.Value))
	otherPointers, err := messages.GetPointers(e.ctx, otherGroupID)
	require.NoError(t, err)
	for _, p := range otherPointers {
		require.NotEqual(t, e.userB.Value, p.UserId.Value, "a denied advance must leave no pointer")
	}

	time.Sleep(50 * time.Millisecond)
	beforeDelivered := e.countPointerUpdates(e.userA, messagingpb.Pointer_DELIVERED, e.userB)
	beforeRead := e.countPointerUpdates(e.userA, messagingpb.Pointer_READ, e.userB)
	require.Zero(t, e.countPointerUpdates(userC, messagingpb.Pointer_READ, e.userB), "a group pointer advance must not broadcast")

	// A retry gets the same answers and, every advance now a no-op,
	// broadcasts nothing.
	retry, err := e.batchAdvancePointer(e.keysB, advances...)
	require.NoError(t, err)
	require.Equal(t, want, retry.Results)

	time.Sleep(50 * time.Millisecond)
	require.Equal(t, beforeDelivered, e.countPointerUpdates(e.userA, messagingpb.Pointer_DELIVERED, e.userB), "a retried batch must not broadcast")
	require.Equal(t, beforeRead, e.countPointerUpdates(e.userA, messagingpb.Pointer_READ, e.userB), "a retried batch must not broadcast")
}

// testServer_AdvancePointer_UnreadSeq pins that a READ pointer records the
// unread_seq of the message it is at (Pointer.unread_seq), on both paths that
// advance one: a send, for the sender's own pointer, and the AdvancePointer
// RPC, which reads the target's. Messages that don't count toward unread sit
// between the sends, so a pointer's unread_seq is not its value. The DM's
// pointer events carry it, as the stored pointers do; a DELIVERED pointer
// never does.
func testServer_AdvancePointer_UnreadSeq(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	// putUncounted writes a system message that doesn't count toward unread
	// straight to the store: no client sends one.
	putUncounted := func(chatID *commonpb.ChatId) *messaging.Message {
		msg, _, err := messages.PutMessage(e.ctx, chatID, nil, systemContent("m"), time.Now(), generateClientID(), false)
		require.NoError(t, err)
		return msg
	}
	requireUnreadSeq := func(want uint64, p *messagingpb.Pointer) {
		t.Helper()
		require.NotNil(t, p)
		require.NotNil(t, p.UnreadSeq, "a READ pointer recorded from now on carries its unread_seq")
		require.Equal(t, want, p.UnreadSeq.Value)
	}

	// Message 1 precedes everything that counts: unread_seq 0.
	first := putUncounted(e.chatID)
	require.Zero(t, first.UnreadSeq)

	// A send records the sender's READ pointer at their message with its
	// unread_seq, and the DM's pointer follow-up carries it to the peer.
	sent, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	require.Equal(t, uint64(2), sent.Message.MessageId.Value)
	require.Equal(t, uint64(1), sent.Message.UnreadSeq)
	requireUnreadSeq(1, e.pointerUpdate(e.userB, messagingpb.Pointer_READ, e.userA, 2))
	requireUnreadSeq(1, e.storedPointer(messages, e.chatID, messagingpb.Pointer_READ, e.userA))

	// userB reads message 1: its 0 is carried, not dropped.
	resp, err := e.advancePointer(e.keysB, messagingpb.Pointer_READ, first.ID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, resp.Result)
	requireUnreadSeq(0, e.pointerUpdate(e.userA, messagingpb.Pointer_READ, e.userB, 1))
	requireUnreadSeq(0, e.storedPointer(messages, e.chatID, messagingpb.Pointer_READ, e.userB))

	// Two more that don't count, and userB reads the last: the RPC records the
	// target's own unread_seq, 1, not its ID, 4.
	putUncounted(e.chatID)
	last := putUncounted(e.chatID)
	require.Equal(t, uint64(4), last.ID.Value)
	require.Equal(t, uint64(1), last.UnreadSeq)
	resp, err = e.advancePointer(e.keysB, messagingpb.Pointer_READ, last.ID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, resp.Result)
	requireUnreadSeq(1, e.pointerUpdate(e.userA, messagingpb.Pointer_READ, e.userB, 4))
	requireUnreadSeq(1, e.storedPointer(messages, e.chatID, messagingpb.Pointer_READ, e.userB))

	// A DELIVERED pointer carries none, on its event or stored.
	resp, err = e.advancePointer(e.keysB, messagingpb.Pointer_DELIVERED, last.ID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, resp.Result)
	require.Nil(t, e.pointerUpdate(e.userA, messagingpb.Pointer_DELIVERED, e.userB, 4).UnreadSeq)
	require.Nil(t, e.storedPointer(messages, e.chatID, messagingpb.Pointer_DELIVERED, e.userB).UnreadSeq)

	// A target that is no message is still MESSAGE_NOT_FOUND, for either type,
	// and moves nothing.
	for _, pointerType := range []messagingpb.Pointer_Type{messagingpb.Pointer_READ, messagingpb.Pointer_DELIVERED} {
		resp, err = e.advancePointer(e.keysB, pointerType, &messagingpb.MessageId{Value: 999})
		require.NoError(t, err)
		require.Equal(t, messagingpb.AdvancePointerResponse_MESSAGE_NOT_FOUND, resp.Result, pointerType.String())
	}
	stored := e.storedPointer(messages, e.chatID, messagingpb.Pointer_READ, e.userB)
	require.Equal(t, uint64(4), stored.Value.Value)
	requireUnreadSeq(1, stored)

	// A group records it the same way, on both paths, though it broadcasts
	// neither (see testServer_AdvancePointer_GroupNotBroadcast).
	userC, keysC := e.addUser()
	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB, userC},
		Title:        "Unread",
		LastActivity: at(1),
	}))
	putUncounted(groupID)
	groupSent, err := e.sendContentToChat(e.keysA, groupID, textContent("read me"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, groupSent.Result)
	require.Equal(t, uint64(1), groupSent.Message.UnreadSeq)
	groupLast := putUncounted(groupID)
	resp, err = e.advancePointerInChat(keysC, groupID, messagingpb.Pointer_READ, groupLast.ID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, resp.Result)
	requireUnreadSeq(1, e.storedPointer(messages, groupID, messagingpb.Pointer_READ, e.userA))
	requireUnreadSeq(1, e.storedPointer(messages, groupID, messagingpb.Pointer_READ, userC))
}

// ============================================================================
// Reactions
// ============================================================================

// testServer_Reactions covers the core add/remove lifecycle: the aggregate and
// its per-viewer self_reactor entry, idempotent re-add, a second reactor, the
// ADDED/REMOVED broadcasts to the other member, and removal down to empty (the
// aggregate is retained while a reactor remains, then omitted).
func testServer_Reactions(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const emoji = "👍"

	sent, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	msgID := sent.Message.MessageId

	// userB reacts: the aggregate returns with the reactor's own bit set.
	addResp, err := e.addReaction(e.keysB, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, addResp.Result)
	require.Equal(t, emoji, addResp.Reaction.Emoji.Value)
	require.Equal(t, uint64(1), addResp.Reaction.Count)
	require.NotNil(t, addResp.Reaction.SelfReactor)

	// The add is broadcast to the other member (userA) as an ADDED update.
	e.waitForReactionUpdate(e.userA, messagingpb.ReactionUpdate_ADDED, msgID.Value, emoji, e.userB)

	// self_reactor is per-viewer: set for the reactor, absent for the other.
	sumB, err := e.getReactionSummary(e.keysB, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, sumB.Result)
	require.Len(t, sumB.Summary.Reactions, 1)
	require.NotNil(t, sumB.Summary.Reactions[0].SelfReactor)
	sumA, err := e.getReactionSummary(e.keysA, msgID)
	require.NoError(t, err)
	require.Len(t, sumA.Summary.Reactions, 1)
	require.Nil(t, sumA.Summary.Reactions[0].SelfReactor)

	// Re-adding the same emoji is idempotent: the count holds at 1.
	again, err := e.addReaction(e.keysB, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, again.Result)
	require.Equal(t, uint64(1), again.Reaction.Count)

	// A second, distinct reactor (userA) on the same emoji brings the count to 2.
	addA, err := e.addReaction(e.keysA, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, uint64(2), addA.Reaction.Count)
	require.NotNil(t, addA.Reaction.SelfReactor)

	// userB removes: one reactor (userA) remains, so the aggregate still stands
	// (count 1), with no self entry for the now-removed userB.
	rmB, err := e.removeReaction(e.keysB, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_OK, rmB.Result)
	require.NotNil(t, rmB.Reaction)
	require.Equal(t, uint64(1), rmB.Reaction.Count)
	require.Nil(t, rmB.Reaction.SelfReactor)

	// The removal is broadcast to the other member (userA) as a REMOVED update.
	e.waitForReactionUpdate(e.userA, messagingpb.ReactionUpdate_REMOVED, msgID.Value, emoji, e.userB)

	// Removing the last reactor still surfaces the emoji's aggregate, now at Count 0
	// (it carries the advanced sequence), and drops it from the message's summary.
	rmA, err := e.removeReaction(e.keysA, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_OK, rmA.Result)
	require.NotNil(t, rmA.Reaction)
	require.Equal(t, emoji, rmA.Reaction.Emoji.Value)
	require.Zero(t, rmA.Reaction.Count)
	// The message still exists, so the summary is returned but empty (not omitted).
	emptied, err := e.getReactionSummary(e.keysA, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, emptied.Result)
	require.NotNil(t, emptied.Summary)
	require.Equal(t, msgID.Value, emptied.Summary.MessageId.Value)
	require.Empty(t, emptied.Summary.Reactions)
}

// testServer_Reactions_Reactors covers the reactor drill-down (GetReactors):
// paging with the server-issued token round-tripped through options.paging_token,
// and an empty result for an emoji with no reactors.
func testServer_Reactions_Reactors(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const emoji = "👍"

	sent, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	msgID := sent.Message.MessageId

	_, err = e.addReaction(e.keysB, msgID, emoji)
	require.NoError(t, err)
	_, err = e.addReaction(e.keysA, msgID, emoji)
	require.NoError(t, err)

	// Full list: both reactors, newest first, each stamped with the version that
	// added them, and the page current to the aggregate's version (two adds).
	full, err := e.getReactors(e.keysA, msgID, emoji, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactorsResponse_OK, full.Result)
	require.False(t, full.HasMore)
	require.Len(t, full.Reactors, 2)
	require.Equal(t, uint64(2), full.Version)
	require.Equal(t, e.userA.Value, full.Reactors[0].UserId.Value)
	require.Equal(t, uint64(2), full.Reactors[0].Version)
	require.Equal(t, e.userB.Value, full.Reactors[1].UserId.Value)
	require.Equal(t, uint64(1), full.Reactors[1].Version)

	// Page one row at a time, resuming via the server-issued token (set only while
	// more remain, cleared on the final page).
	page1, err := e.getReactors(e.keysA, msgID, emoji, &commonpb.QueryOptions{PageSize: 1})
	require.NoError(t, err)
	require.Len(t, page1.Reactors, 1)
	require.True(t, page1.HasMore)
	require.NotNil(t, page1.PagingToken)

	page2, err := e.getReactors(e.keysA, msgID, emoji, &commonpb.QueryOptions{PageSize: 1, PagingToken: page1.PagingToken})
	require.NoError(t, err)
	require.Len(t, page2.Reactors, 1)
	require.False(t, page2.HasMore)
	require.Nil(t, page2.PagingToken)

	// The two single-row pages cover both reactors exactly once (no overlap).
	covered := map[string]bool{
		string(page1.Reactors[0].UserId.Value): true,
		string(page2.Reactors[0].UserId.Value): true,
	}
	require.Len(t, covered, 2)
	require.True(t, covered[string(e.userA.Value)])
	require.True(t, covered[string(e.userB.Value)])

	// An unknown (but valid) emoji on a real message is an empty OK at version 0:
	// nothing has ever happened to it.
	none, err := e.getReactors(e.keysB, msgID, "🚀", &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactorsResponse_OK, none.Result)
	require.Empty(t, none.Reactors)
	require.False(t, none.HasMore)
	require.Zero(t, none.Version)

	// Sampled reactors carry their versions too.
	summary, err := e.getReactionSummary(e.keysA, msgID)
	require.NoError(t, err)
	require.Len(t, summary.Summary.Reactions, 1)
	require.Len(t, summary.Summary.Reactions[0].SampleReactors, 2)
	require.Equal(t, uint64(2), summary.Summary.Reactions[0].SampleReactors[0].Version)
	require.Equal(t, uint64(1), summary.Summary.Reactions[0].SampleReactors[1].Version)
}

// testServer_Reactions_Summaries covers GetReactionSummaries across both request
// branches (paged query options and an explicit message-ID batch): the per-viewer
// self_reactor overlay is resolved correctly across messages, and a message
// with no reactions is returned with an empty summary rather than omitted.
func testServer_Reactions_Summaries(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const thumbsUp = "👍"
	const heart = "❤️"

	m1, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	msg1 := m1.Message.MessageId
	m2, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	msg2 := m2.Message.MessageId
	m3, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	msg3 := m3.Message.MessageId // stays reactionless

	// Both members react 👍 on msg1; only userB reacts ❤️ on msg2; msg3 gets none.
	_, err = e.addReaction(e.keysA, msg1, thumbsUp)
	require.NoError(t, err)
	_, err = e.addReaction(e.keysB, msg1, thumbsUp)
	require.NoError(t, err)
	_, err = e.addReaction(e.keysB, msg2, heart)
	require.NoError(t, err)

	selfOf := func(summaries []*messagingpb.ReactionSummary, msgID uint64, emoji string) (found, self bool) {
		for _, sm := range summaries {
			if sm.MessageId.Value != msgID {
				continue
			}
			for _, r := range sm.Reactions {
				if r.Emoji.Value == emoji {
					return true, r.SelfReactor != nil
				}
			}
		}
		return false, false
	}

	reactionsOf := func(summaries []*messagingpb.ReactionSummary, msgID uint64) (found bool, n int) {
		for _, sm := range summaries {
			if sm.MessageId.Value == msgID {
				return true, len(sm.Reactions)
			}
		}
		return false, 0
	}

	// Paged, as userA: every message in the page is present — msg1's 👍 overlays as
	// self (userA reacted), msg2's ❤️ does not, and the reactionless msg3 comes back
	// with an empty summary rather than being omitted.
	byOpts, err := e.getReactionSummariesByOptions(e.keysA, &commonpb.QueryOptions{Order: commonpb.QueryOptions_ASC})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, byOpts.Result)
	require.Len(t, byOpts.Summaries, 3)
	found, self := selfOf(byOpts.Summaries, msg1.Value, thumbsUp)
	require.True(t, found)
	require.True(t, self)
	found, self = selfOf(byOpts.Summaries, msg2.Value, heart)
	require.True(t, found)
	require.False(t, self)
	found, n := reactionsOf(byOpts.Summaries, msg3.Value)
	require.True(t, found)
	require.Zero(t, n)

	// By explicit IDs, as userB: both of userB's own reactions overlay as self, and
	// the requested-but-reactionless msg3 is echoed with an empty summary.
	byIDs, err := e.getReactionSummariesByIDs(e.keysB, msg3.Value, msg2.Value, msg1.Value)
	require.NoError(t, err)
	require.Len(t, byIDs.Summaries, 3)
	_, self = selfOf(byIDs.Summaries, msg1.Value, thumbsUp)
	require.True(t, self)
	_, self = selfOf(byIDs.Summaries, msg2.Value, heart)
	require.True(t, self)
	found, n = reactionsOf(byIDs.Summaries, msg3.Value)
	require.True(t, found)
	require.Zero(t, n)
}

// testServer_Reactions_SummaryOrder pins the wire order of a summary's
// aggregates (messaging.ReactionLess): most reacted first, ties by the emoji's
// bytes, on both summary RPCs, and follows the order as counts move so a tie
// that forms or breaks is re-ranked deterministically.
func testServer_Reactions_SummaryOrder(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const (
		thumbsUp = "👍"  // F0 9F 91 8D
		heart    = "❤️" // E2 9D A4 EF B8 8F: the lowest bytes of the three
		joy      = "😂"  // F0 9F 98 82: the highest
	)

	m, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	msgID := m.Message.MessageId

	emojiOrder := func(reactions []*messagingpb.EmojiReaction) []string {
		out := make([]string, len(reactions))
		for i, r := range reactions {
			out[i] = r.Emoji.Value
		}
		return out
	}
	// Both RPCs, for both viewers, must agree on the order.
	expectOrder := func(want ...string) {
		t.Helper()
		for _, keys := range []model.KeyPair{e.keysA, e.keysB} {
			single, err := e.getReactionSummary(keys, msgID)
			require.NoError(t, err)
			require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, single.Result)
			require.Equal(t, want, emojiOrder(single.Summary.Reactions))

			byIDs, err := e.getReactionSummariesByIDs(keys, msgID.Value)
			require.NoError(t, err)
			require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, byIDs.Result)
			require.Len(t, byIDs.Summaries, 1)
			require.Equal(t, want, emojiOrder(byIDs.Summaries[0].Reactions))

			byOpts, err := e.getReactionSummariesByOptions(keys, &commonpb.QueryOptions{Order: commonpb.QueryOptions_ASC})
			require.NoError(t, err)
			require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, byOpts.Result)
			require.Len(t, byOpts.Summaries, 1)
			require.Equal(t, want, emojiOrder(byOpts.Summaries[0].Reactions))
		}
	}

	// Added in an order that is neither the wire order nor its reverse: 😂 first
	// (highest bytes), then 👍 by both members, then ❤️.
	_, err = e.addReaction(e.keysB, msgID, joy)
	require.NoError(t, err)
	_, err = e.addReaction(e.keysA, msgID, thumbsUp)
	require.NoError(t, err)
	_, err = e.addReaction(e.keysB, msgID, thumbsUp)
	require.NoError(t, err)
	_, err = e.addReaction(e.keysA, msgID, heart)
	require.NoError(t, err)

	// 👍 leads on count; ❤️ and 😂 tie at one and fall back to emoji bytes.
	expectOrder(thumbsUp, heart, joy)

	// Breaking 👍's lead makes a three-way tie: pure emoji order, and 👍 drops
	// to the middle rather than keeping its slot.
	_, err = e.removeReaction(e.keysB, msgID, thumbsUp)
	require.NoError(t, err)
	expectOrder(heart, thumbsUp, joy)

	// A new leader jumps to the front regardless of its bytes.
	_, err = e.addReaction(e.keysA, msgID, joy)
	require.NoError(t, err)
	expectOrder(joy, heart, thumbsUp)
}

// testServer_Reactions_Errors covers the reaction-specific rejection matrix:
// invalid emoji, missing message, the idempotent no-op remove, an unknown-emoji
// empty read, non-reactable messages, and the per-message distinct-emoji cap.
// Non-member denial is covered uniformly across all RPCs by
// testServer_NonMember_Denied.
func testServer_Reactions_Errors(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const emoji = "👍"

	sent, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	msgID := sent.Message.MessageId
	ghost := &messagingpb.MessageId{Value: msgID.Value + 999}

	// A non-emoji value is rejected by the RPCs that carry one, even though it
	// clears the proto's size bounds.
	bad, err := e.addReaction(e.keysB, msgID, "abc")
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_DENIED, bad.Result)
	badRm, err := e.removeReaction(e.keysB, msgID, "abc")
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_DENIED, badRm.Result)
	badReactors, err := e.getReactors(e.keysB, msgID, "abc", &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactorsResponse_DENIED, badReactors.Result)

	// A missing message is MESSAGE_NOT_FOUND for the RPCs that probe one — checked
	// after membership, so a member (not the stranger) surfaces it.
	mAdd, err := e.addReaction(e.keysB, ghost, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_MESSAGE_NOT_FOUND, mAdd.Result)
	mRm, err := e.removeReaction(e.keysB, ghost, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_MESSAGE_NOT_FOUND, mRm.Result)
	mSum, err := e.getReactionSummary(e.keysB, ghost)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_MESSAGE_NOT_FOUND, mSum.Result)
	mReactors, err := e.getReactors(e.keysB, ghost, emoji, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactorsResponse_MESSAGE_NOT_FOUND, mReactors.Result)

	// Removing an emoji the caller never added is an idempotent OK with no aggregate.
	noop, err := e.removeReaction(e.keysB, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_OK, noop.Result)
	require.Nil(t, noop.Reaction)

	// A non-reactable (system) message is rejected with CANNOT_REACT.
	systemMsg, _, err := messages.PutMessage(e.ctx, e.chatID, nil, systemContent("joined"), at(100), generateClientID(), false)
	require.NoError(t, err)
	cannot, err := e.addReaction(e.keysB, systemMsg.ID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_CANNOT_REACT, cannot.Result)

	// Exceeding the per-message distinct-emoji cap yields TOO_MANY_REACTION_TYPES.
	// The cap is filled straight through the store (which treats the emoji as an
	// opaque key) to avoid enumerating MaxReactionTypesPerMessage real emoji; the
	// server path then validates and rejects one real emoji over the line.
	capped, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	for i := 0; i < messaging.MaxReactionTypesPerMessage; i++ {
		_, _, tooMany, err := messages.AddReaction(e.ctx, e.chatID, capped.Message.MessageId, e.userA, fmt.Sprintf("e-%d", i), at(int64(i+1)))
		require.NoError(t, err)
		require.False(t, tooMany)
	}
	over, err := e.addReaction(e.keysB, capped.Message.MessageId, "🎉")
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_TOO_MANY_REACTION_TYPES, over.Result)
	require.Nil(t, over.Reaction)
}

// ============================================================================
// Typing
// ============================================================================

func testServer_NotifyIsTyping(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	resp, err := e.notifyIsTyping(e.keysA, messagingpb.IsTypingNotification_STARTED_TYPING)
	require.NoError(t, err)
	require.Equal(t, messagingpb.NotifyIsTypingResponse_OK, resp.Result)

	// userB (the other member) is notified; the sender is excluded.
	e.waitForTyping(e.userB)

	// Give any erroneous self-notification a moment, then assert none landed for userA.
	time.Sleep(50 * time.Millisecond)
	for _, u := range e.chatUpdatesFor(e.userA) {
		require.Nil(t, u.IsTypingNotifications, "sender should not receive their own typing notification")
	}
}

// ============================================================================
// Cross-cutting
// ============================================================================

// testServer_NonMember_Denied asserts that a non-member is denied on every RPC
// the service exposes. Membership is checked before any payload-specific
// validation, so a valid message ID and emoji still come back DENIED.
func testServer_NonMember_Denied(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	_, strangerKeys := e.addUser()

	msgID := &messagingpb.MessageId{Value: 1}
	const emoji = "👍"

	// Messaging.
	sendResp, err := e.send(strangerKeys, "intruder", generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)

	getResp, err := e.getMessage(strangerKeys, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_DENIED, getResp.Result)

	editResp, err := e.editMessage(strangerKeys, msgID, textContent("intruder edit"), 1)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_DENIED, editResp.Result)

	delResp, err := e.deleteMessage(strangerKeys, msgID, 1)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_DENIED, delResp.Result)

	listResp, err := e.getMessagesByOptions(strangerKeys, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_DENIED, listResp.Result)

	// Delta (server stream): a single DENIED response ends the stream.
	deltaResps, err := e.getDelta(strangerKeys, 0)
	require.NoError(t, err)
	require.Len(t, deltaResps, 1)
	require.Equal(t, messagingpb.GetDeltaResponse_DENIED, deltaResps[0].Result)

	// Pointers.
	advResp, err := e.advancePointer(strangerKeys, messagingpb.Pointer_READ, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_DENIED, advResp.Result)

	// Reactions.
	addResp, err := e.addReaction(strangerKeys, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_DENIED, addResp.Result)

	rmResp, err := e.removeReaction(strangerKeys, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_DENIED, rmResp.Result)

	sumResp, err := e.getReactionSummary(strangerKeys, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_DENIED, sumResp.Result)

	sumsResp, err := e.getReactionSummariesByOptions(strangerKeys, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummariesResponse_DENIED, sumsResp.Result)

	reactorsResp, err := e.getReactors(strangerKeys, msgID, emoji, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactorsResponse_DENIED, reactorsResp.Result)

	// Typing.
	typingResp, err := e.notifyIsTyping(strangerKeys, messagingpb.IsTypingNotification_STARTED_TYPING)
	require.NoError(t, err)
	require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, typingResp.Result)
}

// testServer_NonMember_Group_Reads pins that a non-member who satisfies a
// group's listener rules reads it — every read path — and nothing more: no
// send, no pointer advance, no reaction. One who does not satisfy them is
// denied the messages but still reads the reaction overlay, which is any
// reader's (see messaging.Server's overlayStanding), with no self entry; a
// group with no listener rules is open, so every non-member reads it, and
// still writes nothing in it. See chat.Access for the gates.
func testServer_NonMember_Group_Reads(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const emoji = "👍"

	// A group with one funded member, a message, and a reaction on it.
	const requirement = 100
	_, err := e.accounts.Bind(e.ctx, e.userA, e.keysA.Proto())
	require.NoError(t, err)
	e.ocpBalance.setBalance(e.keysA.Proto(), ocp_common.ToCoreMintQuarks(requirement))

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:                     groupID,
		Type:                   chatpb.ChatType_GROUP,
		Members:                []*commonpb.UserId{e.userA},
		Title:                  "Whales",
		MinimumListenerBalance: &chat.MinimumBalance{Currency: "usd", NativeAmount: requirement},
		LastActivity:           at(1),
	}))
	sent, err := e.sendContentToChat(e.keysA, groupID, textContent("whales only"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	msgID := sent.Message.MessageId
	addResp, err := e.addReactionInChat(e.keysA, groupID, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, addResp.Result)

	// A funded non-member reads every part of the chat...
	stranger, strangerKeys := e.addUser()
	_, err = e.accounts.Bind(e.ctx, stranger, strangerKeys.Proto())
	require.NoError(t, err)
	e.ocpBalance.setBalance(strangerKeys.Proto(), ocp_common.ToCoreMintQuarks(requirement))

	getResp, err := e.getMessageInChat(strangerKeys, groupID, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)
	require.Equal(t, "whales only", getResp.Message.Content[0].GetText().Text)

	listResp, err := e.getMessagesByOptionsInChat(strangerKeys, groupID, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, listResp.Result)
	require.Len(t, listResp.Messages.GetMessages(), 1)

	deltaResps, err := e.getDeltaInChat(strangerKeys, groupID, 0)
	require.NoError(t, err)
	require.NotEmpty(t, deltaResps)
	require.Equal(t, messagingpb.GetDeltaResponse_OK, deltaResps[0].Result)

	sumResp, err := e.getReactionSummaryInChat(strangerKeys, groupID, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, sumResp.Result)

	sumsResp, err := e.getReactionSummariesByIDsInChat(strangerKeys, groupID, msgID.Value)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, sumsResp.Result)

	reactorsResp, err := e.getReactorsInChat(strangerKeys, groupID, msgID, emoji, &commonpb.QueryOptions{})
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactorsResponse_OK, reactorsResp.Result)
	require.Len(t, reactorsResp.Reactors, 1)
	require.Equal(t, e.userA.Value, reactorsResp.Reactors[0].UserId.Value)

	// ...and changes nothing in it. Sends are a speaker's, pointers and
	// reactions a member's.
	deniedToWrite := func(keys model.KeyPair) {
		t.Helper()

		sendResp, err := e.sendContentToChat(keys, groupID, textContent("intruder"), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)

		editResp, err := e.editMessageInChat(keys, groupID, msgID, textContent("intruder edit"), 1)
		require.NoError(t, err)
		require.Equal(t, messagingpb.EditMessageResponse_DENIED, editResp.Result)

		delResp, err := e.deleteMessageInChat(keys, groupID, msgID, 1)
		require.NoError(t, err)
		require.Equal(t, messagingpb.DeleteMessageResponse_DENIED, delResp.Result)

		typingResp, err := e.notifyIsTypingInChat(keys, groupID, messagingpb.IsTypingNotification_STARTED_TYPING)
		require.NoError(t, err)
		require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, typingResp.Result)

		advResp, err := e.advancePointerInChat(keys, groupID, messagingpb.Pointer_READ, msgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AdvancePointerResponse_DENIED, advResp.Result)

		addResp, err := e.addReactionInChat(keys, groupID, msgID, emoji)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AddReactionResponse_DENIED, addResp.Result)

		rmResp, err := e.removeReactionInChat(keys, groupID, msgID, emoji)
		require.NoError(t, err)
		require.Equal(t, messagingpb.RemoveReactionResponse_DENIED, rmResp.Result)
	}
	deniedToWrite(strangerKeys)

	// Nothing of theirs landed in the chat: no pointer, no reaction, and they
	// are no more a member than before.
	pointers, err := messages.GetPointers(e.ctx, groupID)
	require.NoError(t, err)
	for _, p := range pointers {
		require.NotEqual(t, stranger.Value, p.UserId.Value)
	}
	sumResp, err = e.getReactionSummaryInChat(e.keysA, groupID, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, sumResp.Result)
	require.Len(t, sumResp.Summary.Reactions, 1)
	require.Equal(t, uint64(1), sumResp.Summary.Reactions[0].Count)
	isMember, err := chats.IsMember(e.ctx, groupID, stranger)
	require.NoError(t, err)
	require.False(t, isMember)

	// A non-member who does not satisfy the rules — here, one with no owner
	// account, who holds nothing — is denied the messages...
	_, unfundedKeys := e.addUser()
	deniedToRead := func(keys model.KeyPair) {
		t.Helper()

		getResp, err := e.getMessageInChat(keys, groupID, msgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_DENIED, getResp.Result)

		listResp, err := e.getMessagesByOptionsInChat(keys, groupID, &commonpb.QueryOptions{})
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_DENIED, listResp.Result)

		deltaResps, err := e.getDeltaInChat(keys, groupID, 0)
		require.NoError(t, err)
		require.Len(t, deltaResps, 1)
		require.Equal(t, messagingpb.GetDeltaResponse_DENIED, deltaResps[0].Result)
	}
	deniedToRead(unfundedKeys)
	deniedToWrite(unfundedKeys)

	// ...but reads the reaction overlay as any reader of the group does: the
	// group carries a listener rule, so they may read it at all, and the
	// overlay is the same whatever the reading. No rule is evaluated for it
	// — a balance that cannot be read does not fail it — and a non-member has
	// no self entry to find.
	readsOverlay := func(keys model.KeyPair) {
		t.Helper()

		sumResp, err := e.getReactionSummaryInChat(keys, groupID, msgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, sumResp.Result)
		require.Len(t, sumResp.Summary.Reactions, 1)
		require.Equal(t, emoji, sumResp.Summary.Reactions[0].Emoji.Value)
		require.Equal(t, uint64(1), sumResp.Summary.Reactions[0].Count)
		require.Nil(t, sumResp.Summary.Reactions[0].SelfReactor)

		sumsResp, err := e.getReactionSummariesByIDsInChat(keys, groupID, msgID.Value)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, sumsResp.Result)
		require.Len(t, sumsResp.Summaries, 1)
		require.Len(t, sumsResp.Summaries[0].Reactions, 1)
		require.Nil(t, sumsResp.Summaries[0].Reactions[0].SelfReactor)

		reactorsResp, err := e.getReactorsInChat(keys, groupID, msgID, emoji, &commonpb.QueryOptions{})
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactorsResponse_OK, reactorsResp.Result)
		require.Len(t, reactorsResp.Reactors, 1)
		require.Equal(t, e.userA.Value, reactorsResp.Reactors[0].UserId.Value)
	}
	readsOverlay(unfundedKeys)
	e.ocpBalance.setErr(errors.New("ocp is down"))
	readsOverlay(unfundedKeys)
	readsOverlay(strangerKeys)
	e.ocpBalance.setErr(nil)

	// A group with no listener rules is open: every non-member reads all of
	// it, funded or not, with no rule evaluated — a balance that cannot be
	// read does not fail it (see chat.Access). They still write nothing.
	openID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           openID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA},
		Title:        "Legacy",
		LastActivity: at(1),
	}))
	openSent, err := e.sendContentToChat(e.keysA, openID, textContent("open to all"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, openSent.Result)
	openMsgID := openSent.Message.MessageId
	openAdd, err := e.addReactionInChat(e.keysA, openID, openMsgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, openAdd.Result)
	e.ocpBalance.setErr(errors.New("ocp is down"))
	for _, keys := range []model.KeyPair{strangerKeys, unfundedKeys} {
		openGet, err := e.getMessageInChat(keys, openID, openMsgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_OK, openGet.Result)
		require.False(t, openGet.Message.Redacted)
		require.Equal(t, "open to all", openGet.Message.Content[0].GetText().Text)
		openList, err := e.getMessagesByOptionsInChat(keys, openID, &commonpb.QueryOptions{})
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, openList.Result)
		require.Len(t, openList.Messages.GetMessages(), 1)
		openDelta, err := e.getDeltaInChat(keys, openID, 0)
		require.NoError(t, err)
		require.NotEmpty(t, openDelta)
		require.Equal(t, messagingpb.GetDeltaResponse_OK, openDelta[0].Result)
		openSum, err := e.getReactionSummaryInChat(keys, openID, openMsgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, openSum.Result)
		openSums, err := e.getReactionSummariesByIDsInChat(keys, openID, openMsgID.Value)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, openSums.Result)
		openReactors, err := e.getReactorsInChat(keys, openID, openMsgID, emoji, &commonpb.QueryOptions{})
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactorsResponse_OK, openReactors.Result)
		require.Len(t, openReactors.Reactors, 1)

		openSend, err := e.sendContentToChat(keys, openID, textContent("intruder"), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, openSend.Result)
		openReact, err := e.addReactionInChat(keys, openID, openMsgID, emoji)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AddReactionResponse_DENIED, openReact.Result)
		openAdv, err := e.advancePointerInChat(keys, openID, messagingpb.Pointer_READ, openMsgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AdvancePointerResponse_DENIED, openAdv.Result)
	}
	e.ocpBalance.setErr(nil)

	// A balance that cannot be read fails a non-member's read outright, never
	// waving it through: their admission is the rules' answer, and there is
	// none.
	blind, blindKeys := e.addUser()
	_, err = e.accounts.Bind(e.ctx, blind, blindKeys.Proto())
	require.NoError(t, err)
	e.ocpBalance.setErr(errors.New("ocp is down"))
	_, err = e.getMessageInChat(blindKeys, groupID, msgID)
	require.Equal(t, codes.Internal, status.Code(err))
	e.ocpBalance.setErr(nil)
}

// testServer_ViewMode pins how the view mode a client asks for decides what a
// message read returns (see messagingpb.ViewMode and messaging.Server.present):
// a non-member who fails a gated group's rules is DENIED under FULL, as before,
// and reads the group redacted under FULL_OR_REDACTED and REDACTED — every
// message path, one placeholder per message, stable across paths and viewers —
// while REDACTED gives a placeholder to anyone who may read the chat at all,
// a member included. The reaction reads carry no mode and answer a redacted
// reader too (see testServer_NonMember_Group_Reads).
func testServer_ViewMode(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	every := []messagingpb.ViewMode{messagingpb.ViewMode_FULL, messagingpb.ViewMode_FULL_OR_REDACTED, messagingpb.ViewMode_REDACTED}
	redacting := every[1:]

	// A gated group with one funded member, who sends a text, a media message
	// and a reply.
	const requirement = 100
	_, err := e.accounts.Bind(e.ctx, e.userA, e.keysA.Proto())
	require.NoError(t, err)
	e.ocpBalance.setBalance(e.keysA.Proto(), ocp_common.ToCoreMintQuarks(requirement))

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:                     groupID,
		Type:                   chatpb.ChatType_GROUP,
		Members:                []*commonpb.UserId{e.userA},
		Title:                  "Whales",
		MinimumListenerBalance: &chat.MinimumBalance{Currency: "usd", NativeAmount: requirement},
		LastActivity:           at(1),
	}))
	const secret = "meet at the old bank at six, bring the cash"
	textSent, err := e.sendContentToChat(e.keysA, groupID, textContent(secret), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, textSent.Result)
	textID := textSent.Message.MessageId
	blobID := e.putReadyBlob(e.userA)
	mediaSent, err := e.sendContentToChat(e.keysA, groupID, mediaContent(blobID), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, mediaSent.Result)
	mediaID := mediaSent.Message.MessageId
	replySent, err := e.sendContentToChat(e.keysA, groupID, replyContent(textID.Value, "see above"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, replySent.Result)
	replyID := replySent.Message.MessageId

	// requireRedacted asserts a message is the redacted copy of what was
	// sent: same identity, sender and sequence, placeholder content, the flag
	// set, and returns the placeholder text for comparison across reads.
	requireRedacted := func(sent, got *messagingpb.Message) string {
		t.Helper()
		require.True(t, got.Redacted)
		require.Equal(t, sent.MessageId.Value, got.MessageId.Value)
		require.Equal(t, sent.SenderId.Value, got.SenderId.Value)
		require.NotNil(t, sent.ClientMessageId)
		require.Nil(t, got.ClientMessageId)
		require.Equal(t, sent.EventSequence, got.EventSequence)
		require.Equal(t, sent.UnreadSeq, got.UnreadSeq)
		require.True(t, proto.Equal(sent.Ts, got.Ts))
		require.Len(t, got.Content, 1)
		switch c := got.Content[0].Type.(type) {
		case *messagingpb.Content_Text:
			require.NotEmpty(t, c.Text.Text)
			require.NotEqual(t, secret, c.Text.Text)
			return c.Text.Text
		case *messagingpb.Content_Reply:
			require.Equal(t, textID.Value, c.Reply.RepliedMessageId.Value)
			require.Len(t, c.Reply.Content, 1)
			body := c.Reply.Content[0].GetText().GetText()
			require.NotEmpty(t, body)
			require.NotEqual(t, "see above", body)
			return body
		case *messagingpb.Content_Media:
			// The media is resolved before it is redacted: its metadata is
			// there for the client to render from, its download URL is not.
			require.Len(t, c.Media.Items, 1)
			require.NotEmpty(t, c.Media.Items[0].Renditions)
			for _, r := range c.Media.Items[0].Renditions {
				require.NotNil(t, r.Blob)
				require.NotEmpty(t, r.Blob.MimeType)
				require.Nil(t, r.Blob.DownloadUrl)
			}
			return ""
		default:
			t.Fatalf("unexpected content %T", c)
			return ""
		}
	}
	requireFull := func(got *messagingpb.Message) {
		t.Helper()
		require.False(t, got.Redacted)
		switch c := got.Content[0].Type.(type) {
		case *messagingpb.Content_Text:
			require.Equal(t, secret, c.Text.Text)
		case *messagingpb.Content_Reply:
			require.Equal(t, "see above", c.Reply.Content[0].GetText().GetText())
		case *messagingpb.Content_Media:
			require.NotEmpty(t, c.Media.Items[0].Renditions[0].GetBlob().GetDownloadUrl().GetUrl())
		}
	}

	// A non-member with no owner account fails the rules: DENIED under FULL,
	// the group redacted under the other two — on every message path, and the
	// same placeholder on each.
	stranger, strangerKeys := e.addUser()
	getResp, err := e.getMessageInChat(strangerKeys, groupID, textID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_DENIED, getResp.Result)

	var placeholder string
	for _, mode := range redacting {
		getResp, err := e.getMessageInChatWithMode(strangerKeys, groupID, textID, mode)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result, mode)
		got := requireRedacted(textSent.Message, getResp.Message)
		if placeholder == "" {
			placeholder = got
		}
		require.Equal(t, placeholder, got, mode)

		listResp, err := e.getMessagesByOptionsInChatWithMode(strangerKeys, groupID, &commonpb.QueryOptions{}, mode)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, listResp.Result, mode)
		require.Len(t, listResp.Messages.GetMessages(), 3)
		for _, sent := range []*messagingpb.Message{textSent.Message, mediaSent.Message, replySent.Message} {
			var got *messagingpb.Message
			for _, m := range listResp.Messages.GetMessages() {
				if m.MessageId.Value == sent.MessageId.Value {
					got = m
				}
			}
			require.NotNil(t, got, mode)
			if text := requireRedacted(sent, got); sent == textSent.Message {
				require.Equal(t, placeholder, text, mode)
			}
		}

		batchResp, err := e.getMessagesByIDsInChatWithMode(strangerKeys, groupID, mode, textID.Value, mediaID.Value, replyID.Value)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, batchResp.Result, mode)
		require.Len(t, batchResp.Messages.GetMessages(), 3)
		for _, m := range batchResp.Messages.GetMessages() {
			require.True(t, m.Redacted, mode)
		}

		deltaResps, err := e.getDeltaInChatWithMode(strangerKeys, groupID, 0, mode)
		require.NoError(t, err)
		require.NotEmpty(t, deltaResps)
		require.Equal(t, messagingpb.GetDeltaResponse_OK, deltaResps[0].Result, mode)
		var delivered int
		for _, resp := range deltaResps {
			for _, m := range resp.Messages.GetMessages() {
				delivered++
				require.True(t, m.Redacted, mode)
				if m.MessageId.Value == textID.Value {
					require.Equal(t, placeholder, m.Content[0].GetText().GetText(), mode)
				}
			}
		}
		require.Equal(t, 3, delivered, mode)
	}

	// The reaction reads take no mode and answer a redacted reader as they
	// answer a full one; the writes stay DENIED.
	sumResp, err := e.getReactionSummaryInChat(strangerKeys, groupID, textID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, sumResp.Result)
	require.Empty(t, sumResp.Summary.Reactions)
	sendResp, err := e.sendContentToChat(strangerKeys, groupID, textContent("intruder"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)
	addResp, err := e.addReactionInChat(strangerKeys, groupID, textID, "👍")
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_DENIED, addResp.Result)

	// Funded, the same non-member reads in full under the modes that allow it,
	// and still gets the placeholder — the same one — under REDACTED.
	_, err = e.accounts.Bind(e.ctx, stranger, strangerKeys.Proto())
	require.NoError(t, err)
	e.ocpBalance.setBalance(strangerKeys.Proto(), ocp_common.ToCoreMintQuarks(requirement))
	for _, mode := range every[:2] {
		getResp, err := e.getMessageInChatWithMode(strangerKeys, groupID, textID, mode)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result, mode)
		requireFull(getResp.Message)
	}
	getResp, err = e.getMessageInChatWithMode(strangerKeys, groupID, textID, messagingpb.ViewMode_REDACTED)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)
	require.Equal(t, placeholder, requireRedacted(textSent.Message, getResp.Message))

	// So does a member: the placeholder is the message's, not the viewer's.
	getResp, err = e.getMessageInChatWithMode(e.keysA, groupID, textID, messagingpb.ViewMode_REDACTED)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)
	require.Equal(t, placeholder, requireRedacted(textSent.Message, getResp.Message))
	listResp, err := e.getMessagesByOptionsInChatWithMode(e.keysA, groupID, &commonpb.QueryOptions{}, messagingpb.ViewMode_REDACTED)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, listResp.Result)
	for _, m := range listResp.Messages.GetMessages() {
		require.True(t, m.Redacted)
	}
	getResp, err = e.getMessageInChat(e.keysA, groupID, textID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)
	requireFull(getResp.Message)

	// A group with no listener rules is open: a non-member, funded or not,
	// reads it in full under FULL and FULL_OR_REDACTED and redacted under
	// REDACTED, as a qualifying non-member reads a gated group. Its member may
	// ask for a placeholder too.
	openID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           openID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA},
		Title:        "Legacy",
		LastActivity: at(1),
	}))
	openSent, err := e.sendContentToChat(e.keysA, openID, textContent("open to all"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, openSent.Result)
	for _, mode := range every {
		redacted := mode == messagingpb.ViewMode_REDACTED
		getResp, err := e.getMessageInChatWithMode(strangerKeys, openID, openSent.Message.MessageId, mode)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result, mode)
		require.Equal(t, redacted, getResp.Message.Redacted, mode)
		require.Equal(t, !redacted, getResp.Message.Content[0].GetText().GetText() == "open to all", mode)
		listResp, err := e.getMessagesByOptionsInChatWithMode(strangerKeys, openID, &commonpb.QueryOptions{}, mode)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, listResp.Result, mode)
		require.Len(t, listResp.Messages.GetMessages(), 1, mode)
		require.Equal(t, redacted, listResp.Messages.GetMessages()[0].Redacted, mode)
		deltaResps, err := e.getDeltaInChatWithMode(strangerKeys, openID, 0, mode)
		require.NoError(t, err)
		require.NotEmpty(t, deltaResps)
		require.Equal(t, messagingpb.GetDeltaResponse_OK, deltaResps[0].Result, mode)
	}
	getResp, err = e.getMessageInChatWithMode(e.keysA, openID, openSent.Message.MessageId, messagingpb.ViewMode_REDACTED)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)
	require.True(t, getResp.Message.Redacted)
	require.NotEqual(t, "open to all", getResp.Message.Content[0].GetText().GetText())

	// A DM is its members' alone under every mode, and a member may ask for a
	// redacted read there too, which passes its encrypted content through.
	dmSent, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, dmSent.Result)
	for _, mode := range every {
		getResp, err := e.getMessageInChatWithMode(strangerKeys, e.chatID, dmSent.Message.MessageId, mode)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_DENIED, getResp.Result, mode)
	}
	getResp, err = e.getMessageInChatWithMode(e.keysB, e.chatID, dmSent.Message.MessageId, messagingpb.ViewMode_REDACTED)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)
	require.True(t, getResp.Message.Redacted)
	require.True(t, proto.Equal(encryptedContent(1)[0], getResp.Message.Content[0]))

	// A mode this server does not know is refused at the door, not guessed at.
	req := &messagingpb.GetMessageRequest{ChatId: groupID, MessageId: textID, ViewMode: messagingpb.ViewMode(99)}
	require.NoError(t, e.keysA.Auth(req, &req.Auth))
	_, err = e.client.GetMessage(e.ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// testServer_RedactedTextLimits pins that a redacted read of a batch
// validates whenever the full read of it does (see redact.Content): text
// that displays nothing, in a message, a reply body, a caption or a preview
// title, still gets a placeholder, and a text whose line breaks cross its
// field's last length bucket still fits, so one such message never fails the
// whole response. The batch puts them after a run of ordinary messages, as a
// real page would, and the same batch read in full carries every text
// unchanged.
func testServer_RedactedTextLimits(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)
	const link = "https://news.example/story"
	twoLines := strings.Repeat("a", 1750) + "\n" + strings.Repeat("b", 1750)

	var sent [][]*messagingpb.Content
	for i := range 17 {
		sent = append(sent, textContent(fmt.Sprintf("ordinary message %d", i)))
	}
	sent = append(sent,
		textContent(" "),
		textContent("\u200b\u200d"),
		textContent(twoLines),
		textContent(strings.Repeat("c", 2000)+"\n\n\n\n"+strings.Repeat("d", 1500)),
		replyContent(1, " "),
		replyContent(1, twoLines),
	)
	for _, caption := range []string{"\u200b", twoLines} {
		media := mediaContent(e.putReadyBlob(e.userA))
		media[0].GetMedia().Caption = &messagingpb.TextContent{Text: caption}
		sent = append(sent, media)
	}
	for _, p := range []*messagingpb.LinkPreview{
		{Url: link, Title: "\u0301"},
		{Url: link, Title: strings.Repeat("e", 256), Description: strings.Repeat("f", 300) + "\n\n" + strings.Repeat("g", 200)},
		{Url: link, Title: "A title", Description: "\u0301"},
	} {
		sent = append(sent, []*messagingpb.Content{{Type: &messagingpb.Content_Text{Text: &messagingpb.TextContent{
			Text:         "read " + link,
			LinkPreviews: []*messagingpb.LinkPreview{p},
		}}}})
	}
	for i, content := range sent {
		resp, err := e.sendContent(e.keysA, content, generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result, "send %d", i)
	}

	opts := &commonpb.QueryOptions{PageSize: 100, Order: commonpb.QueryOptions_ASC}
	full, err := e.getMessagesByOptionsInChatWithMode(e.keysB, e.chatID, opts, messagingpb.ViewMode_FULL)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, full.Result)
	require.NoError(t, full.ValidateAll())
	require.Len(t, full.Messages.GetMessages(), len(sent))
	redacted, err := e.getMessagesByOptionsInChatWithMode(e.keysB, e.chatID, opts, messagingpb.ViewMode_REDACTED)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, redacted.Result)
	require.NoError(t, redacted.ValidateAll())
	require.Len(t, redacted.Messages.GetMessages(), len(sent))

	// texts lists a message's text fields in order: each text, a reply's
	// body, a caption, and each preview's title and description.
	texts := func(content []*messagingpb.Content) []string {
		var out []string
		var walk func([]*messagingpb.Content)
		walk = func(content []*messagingpb.Content) {
			for _, c := range content {
				switch {
				case c.GetText() != nil:
					out = append(out, c.GetText().GetText())
					for _, p := range c.GetText().GetLinkPreviews() {
						out = append(out, p.GetTitle(), p.GetDescription())
					}
				case c.GetReply() != nil:
					walk(c.GetReply().GetContent())
				case c.GetMedia() != nil:
					out = append(out, c.GetMedia().GetCaption().GetText())
				}
			}
		}
		walk(content)
		return out
	}
	for i, content := range sent {
		f, r := full.Messages.Messages[i], redacted.Messages.Messages[i]
		require.False(t, f.Redacted)
		require.True(t, r.Redacted)
		require.Equal(t, f.MessageId.Value, r.MessageId.Value)
		require.Equal(t, texts(content), texts(f.Content), "the full read carries every text unchanged")
		want, got := texts(content), texts(r.Content)
		require.Len(t, got, len(want))
		for j := range want {
			if want[j] != "" {
				require.NotEqual(t, want[j], got[j], "message %d text %d", i, j)
			}
		}
	}

	// The same batch by ID validates too, and reads the same placeholders.
	ids := make([]uint64, len(sent))
	for i, m := range full.Messages.Messages {
		ids[i] = m.MessageId.Value
	}
	byID, err := e.getMessagesByIDsInChatWithMode(e.keysB, e.chatID, messagingpb.ViewMode_REDACTED, ids...)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, byID.Result)
	require.NoError(t, byID.ValidateAll())
	require.Len(t, byID.Messages.GetMessages(), len(sent))
	for i, m := range byID.Messages.Messages {
		require.True(t, proto.Equal(redacted.Messages.Messages[i], m), "message %d", i)
	}
}

// testServer_StaffOnlyGroup_Rules pins that a staff-only group's listener rule
// is enforced on the send paths, on top of membership — a member who is not
// staff cannot speak, exactly as a non-member cannot — and that the rule
// tracks the flag's current value rather than the state at join time. A
// member's reads gate on membership alone, so the same member still reads.
func testServer_StaffOnlyGroup_Rules(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const emoji = "👍"

	// userA is staff; userB is a member who is not (added by hand — no path
	// checks the rule on membership yet).
	e.accounts.setStaff(e.userA, true)
	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		Title:        "Staff",
		IsStaffOnly:  true,
		LastActivity: at(1),
	}))

	// The staff member participates freely.
	sent, err := e.sendContentToChat(e.keysA, groupID, textContent("staff only"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	msgID := sent.Message.MessageId

	// The non-staff member cannot speak — send, or signal typing — as a
	// non-member cannot...
	deniedToSpeak := func(keys model.KeyPair) {
		t.Helper()

		sendResp, err := e.sendContentToChat(keys, groupID, textContent("intruder"), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)

		typingReq := &messagingpb.NotifyIsTypingRequest{ChatId: groupID, State: messagingpb.IsTypingNotification_STARTED_TYPING}
		require.NoError(t, keys.Auth(typingReq, &typingReq.Auth))
		typingResp, err := e.client.NotifyIsTyping(e.ctx, typingReq)
		require.NoError(t, err)
		require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, typingResp.Result)
	}
	deniedToSpeak(e.keysB)

	// ...but, still a member, reads freely: a member's reads gate on
	// membership alone, and a member the rule no longer admits is meant to be
	// removed from the group rather than re-checked on every read (see
	// messaging.canListen).
	canListen := func(keys model.KeyPair) {
		t.Helper()

		getReq := &messagingpb.GetMessageRequest{ChatId: groupID, MessageId: msgID}
		require.NoError(t, keys.Auth(getReq, &getReq.Auth))
		getResp, err := e.client.GetMessage(e.ctx, getReq)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)

		listReq := &messagingpb.GetMessagesRequest{ChatId: groupID, Query: &messagingpb.GetMessagesRequest_Options{Options: &commonpb.QueryOptions{}}}
		require.NoError(t, keys.Auth(listReq, &listReq.Auth))
		listResp, err := e.client.GetMessages(e.ctx, listReq)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, listResp.Result)

		deltaReq := &messagingpb.GetDeltaRequest{ChatId: groupID}
		require.NoError(t, keys.Auth(deltaReq, &deltaReq.Auth))
		deltaStream, err := e.client.GetDelta(e.ctx, deltaReq)
		require.NoError(t, err)
		deltaResp, err := deltaStream.Recv()
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetDeltaResponse_OK, deltaResp.Result)

		advResp, err := e.advancePointerInChat(keys, groupID, messagingpb.Pointer_READ, msgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AdvancePointerResponse_OK, advResp.Result)

		sumResp, err := e.getReactionSummaryInChat(keys, groupID, msgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, sumResp.Result)

		sumsResp, err := e.getReactionSummariesByIDsInChat(keys, groupID, msgID.Value)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, sumsResp.Result)
	}
	canListen(e.keysB)

	// Staff status alone is not membership: a staff non-member satisfies the
	// listener rule and so may read, but may neither speak nor react (see
	// testServer_NonMember_Group_Reads).
	outsider, outsiderKeys := e.addUser()
	e.accounts.setStaff(outsider, true)
	deniedToSpeak(outsiderKeys)
	outsiderResp, err := e.getMessageInChat(outsiderKeys, groupID, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, outsiderResp.Result)
	addResp, err := e.addReactionInChat(outsiderKeys, groupID, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_DENIED, addResp.Result)

	// The rule tracks the flag: promoted, the member is admitted...
	e.accounts.setStaff(e.userB, true)
	resp, err := e.sendContentToChat(e.keysB, groupID, textContent("promoted"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

	// ...and revoked, the founding staff member is silenced on the next call
	// (in production, once their remembered admission lapses; see
	// chat.DefaultSpeakerAdmissionTTL), though they still read.
	e.accounts.setStaff(e.userA, false)
	deniedToSpeak(e.keysA)
	canListen(e.keysA)

	// A DM in the same env is untouched by any of this: DMs carry no rules.
	dmResp, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, dmResp.Result)
}

// testServer_PollWidget pins sending a poll in a public group: only its
// creator, only in its chat, only while it is open, and only once: the send
// that makes it live is the only one, and only its retries pass again. A poll
// is never a reply's body or an edit, and its message, which is its
// creator's, may be deleted without touching the poll.
func testServer_PollWidget(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	// The env's chat is the other chat a poll is not sent in, a group, since a
	// DM refuses a poll as the plaintext it is before the poll is looked at.
	e.useOpenGroup(chats)

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		CreatorID:    e.userA,
		LastActivity: at(1),
	}))

	unsent := e.putPoll(groupID, e.userA, false, time.Now().Add(time.Hour))

	// Not the creator's to send, not this chat's, not a poll at all.
	for name, tc := range map[string]struct {
		keys   model.KeyPair
		chatID *commonpb.ChatId
		pollID *pollpb.PollId
	}{
		"not the creator": {e.keysB, groupID, unsent.ID},
		"another chat":    {e.keysA, e.chatID, unsent.ID},
		"unknown poll":    {e.keysA, groupID, poll.MustDerivePollID(e.userA, &pollpb.IdempotencyKey{Value: model.MustGenerateUserID().Value})},
	} {
		resp, err := e.sendContentToChat(tc.keys, tc.chatID, pollWidgetContent(tc.pollID), generateClientID())
		require.NoError(t, err, name)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, resp.Result, name)
	}

	// Nor a reply's body.
	original, err := e.sendContentToChat(e.keysA, groupID, textContent("original"), generateClientID())
	require.NoError(t, err)
	replyPoll := []*messagingpb.Content{{Type: &messagingpb.Content_Reply{Reply: &messagingpb.ReplyContent{
		RepliedMessageId: original.Message.MessageId,
		Content:          pollWidgetContent(unsent.ID),
	}}}}
	replyResp, err := e.sendContentToChat(e.keysA, groupID, replyPoll, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, replyResp.Result)

	stored, err := e.polls.GetPoll(e.ctx, unsent.ID)
	require.NoError(t, err)
	require.False(t, stored.Live)

	// The creator's send goes through, and makes the poll live as sent by it.
	clientMessageID := generateClientID()
	sent, err := e.sendContentToChat(e.keysA, groupID, pollWidgetContent(unsent.ID), clientMessageID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	require.True(t, proto.Equal(pollWidgetContent(unsent.ID)[0], sent.Message.Content[0]))

	stored, err = e.polls.GetPoll(e.ctx, unsent.ID)
	require.NoError(t, err)
	require.True(t, stored.Live)
	require.True(t, proto.Equal(clientMessageID, stored.ClientMessageID))

	// A retry of that send is answered with the original message.
	retried, err := e.sendContentToChat(e.keysA, groupID, pollWidgetContent(unsent.ID), clientMessageID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, retried.Result)
	require.Equal(t, sent.Message.MessageId.Value, retried.Message.MessageId.Value)

	// Any other send of it is refused: a poll is sent once.
	again, err := e.sendContentToChat(e.keysA, groupID, pollWidgetContent(unsent.ID), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, again.Result)

	// It is a message like any other to read, reply to and react to.
	read, err := e.getMessageInChat(e.keysB, groupID, sent.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, read.Result)
	require.True(t, proto.Equal(sent.Message.Content[0], read.Message.Content[0]))

	reply, err := e.sendContentToChat(e.keysB, groupID, replyContent(sent.Message.MessageId.Value, "voted"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, reply.Result)

	reacted, err := e.addReactionInChat(e.keysB, groupID, sent.Message.MessageId, "👍")
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, reacted.Result)

	// A message is never edited into a poll, and a poll's message is not
	// edited.
	editToPoll, err := e.editMessageInChat(e.keysA, groupID, original.Message.MessageId, pollWidgetContent(unsent.ID), original.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_DENIED, editToPoll.Result)

	editPoll, err := e.editMessageInChat(e.keysA, groupID, sent.Message.MessageId, textContent("edited"), sent.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_CANNOT_EDIT, editPoll.Result)

	// Its creator may delete its message, which leaves the poll as it was, and
	// does not let it be sent again.
	read, err = e.getMessageInChat(e.keysA, groupID, sent.Message.MessageId)
	require.NoError(t, err)
	deleted, err := e.deleteMessageInChat(e.keysA, groupID, sent.Message.MessageId, read.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_OK, deleted.Result)

	stored, err = e.polls.GetPoll(e.ctx, unsent.ID)
	require.NoError(t, err)
	require.True(t, stored.Live)
	require.Equal(t, poll.StatusOpen, stored.Status)

	resent, err := e.sendContentToChat(e.keysA, groupID, pollWidgetContent(unsent.ID), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, resent.Result)

	// A send that made its poll live but failed before its message was
	// written is retried after the poll has ended: the retry writes the one
	// message, and a retry of that is answered with it.
	lost := e.putPoll(groupID, e.userA, false, time.Now().Add(-time.Second))
	lostClientMessageID := generateClientID()
	_, err = e.polls.MarkLive(e.ctx, lost.ID, lostClientMessageID, lost.EndsAt().Add(-time.Minute))
	require.NoError(t, err)
	recovered, err := e.sendContentToChat(e.keysA, groupID, pollWidgetContent(lost.ID), lostClientMessageID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, recovered.Result)
	replayed, err := e.sendContentToChat(e.keysA, groupID, pollWidgetContent(lost.ID), lostClientMessageID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, replayed.Result)
	require.Equal(t, recovered.Message.MessageId.Value, replayed.Message.MessageId.Value)

	// A poll that is no longer open is not sent: one past its end, and one
	// closed with its results.
	ended := e.putPoll(groupID, e.userA, true, time.Now().Add(-time.Second))
	closed := e.putPoll(groupID, e.userA, true, time.Now().Add(time.Hour))
	_, err = e.polls.Close(e.ctx, closed.ID, &pollpb.Results{Type: &pollpb.Results_Withheld{Withheld: &pollpb.WithheldResults{}}})
	require.NoError(t, err)
	for _, p := range []*poll.Poll{ended, closed} {
		resp, err := e.sendContentToChat(e.keysA, groupID, pollWidgetContent(p.ID), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, resp.Result)
	}
}

// testServer_PollWidget_PrivateGroup pins that a private group takes no
// plaintext poll widget: its polls are sent inside encrypted content.
func testServer_PollWidget_PrivateGroup(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	groupID := e.putPrivateGroup(chats, e.userB)
	e.storeChatKey(chats, groupID, e.userA)
	p := e.putPoll(groupID, e.userA, true, time.Now().Add(time.Hour))

	resp, err := e.sendContentToChat(e.keysA, groupID, pollWidgetContent(p.ID), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_ENCRYPTION_REQUIRED, resp.Result)
}

// testServer_PaymentRequestWidget pins sending a payment request in a public
// group: only its creator, only in its chat, but whatever its status and any
// number of times, with nothing written on the request. A request is never a
// reply's body or an edit, and its message, which is its creator's, may be
// deleted without touching the request.
func testServer_PaymentRequestWidget(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	groupID := chat.MustGenerateGroupChatID()
	otherGroupID := chat.MustGenerateGroupChatID()
	for _, id := range []*commonpb.ChatId{groupID, otherGroupID} {
		require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
			ID:           id,
			Type:         chatpb.ChatType_GROUP,
			Members:      []*commonpb.UserId{e.userA, e.userB},
			CreatorID:    e.userA,
			LastActivity: at(1),
		}))
	}

	request := e.putPaymentRequest(groupID, e.userA, e.userB)

	// Not the creator's to send, not this chat's, not a request at all.
	for name, tc := range map[string]struct {
		keys      model.KeyPair
		chatID    *commonpb.ChatId
		requestID *paymentrequestpb.PaymentRequestId
	}{
		"not the creator": {e.keysB, groupID, request.ID},
		"another group":   {e.keysA, otherGroupID, request.ID},
		"unknown request": {e.keysA, groupID, paymentrequest.MustDeriveID(e.userA, &paymentrequestpb.IdempotencyKey{Value: model.MustGenerateUserID().Value})},
	} {
		resp, err := e.sendContentToChat(tc.keys, tc.chatID, paymentRequestWidgetContent(tc.requestID), generateClientID())
		require.NoError(t, err, name)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, resp.Result, name)
	}

	// Nor a reply's body.
	original, err := e.sendContentToChat(e.keysA, groupID, textContent("original"), generateClientID())
	require.NoError(t, err)
	replyRequest := []*messagingpb.Content{{Type: &messagingpb.Content_Reply{Reply: &messagingpb.ReplyContent{
		RepliedMessageId: original.Message.MessageId,
		Content:          paymentRequestWidgetContent(request.ID),
	}}}}
	replyResp, err := e.sendContentToChat(e.keysA, groupID, replyRequest, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, replyResp.Result)

	// The creator's send goes through, and so does another: every message
	// carrying the request shows the same request.
	sent, err := e.sendContentToChat(e.keysA, groupID, paymentRequestWidgetContent(request.ID), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	require.True(t, proto.Equal(paymentRequestWidgetContent(request.ID)[0], sent.Message.Content[0]))

	again, err := e.sendContentToChat(e.keysA, groupID, paymentRequestWidgetContent(request.ID), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, again.Result)
	require.NotEqual(t, sent.Message.MessageId.Value, again.Message.MessageId.Value)

	// Sending writes nothing on the request.
	stored, err := e.requests.Get(e.ctx, request.ID)
	require.NoError(t, err)
	require.Equal(t, request.Version, stored.Version)
	require.Equal(t, paymentrequest.StatusOpen, stored.Status)

	// It is a message like any other to read, reply to and react to.
	read, err := e.getMessageInChat(e.keysB, groupID, sent.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, read.Result)
	require.True(t, proto.Equal(sent.Message.Content[0], read.Message.Content[0]))

	reply, err := e.sendContentToChat(e.keysB, groupID, replyContent(sent.Message.MessageId.Value, "paying"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, reply.Result)

	reacted, err := e.addReactionInChat(e.keysB, groupID, sent.Message.MessageId, "👍")
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, reacted.Result)

	// A message is never edited into a request, and a request's message is
	// not edited.
	editToRequest, err := e.editMessageInChat(e.keysA, groupID, original.Message.MessageId, paymentRequestWidgetContent(request.ID), original.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_DENIED, editToRequest.Result)

	editRequest, err := e.editMessageInChat(e.keysA, groupID, sent.Message.MessageId, textContent("edited"), sent.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_CANNOT_EDIT, editRequest.Result)

	// Only its creator may delete its message, which leaves the request as
	// it was, and it may still be sent.
	read, err = e.getMessageInChat(e.keysA, groupID, sent.Message.MessageId)
	require.NoError(t, err)
	notTheirs, err := e.deleteMessageInChat(e.keysB, groupID, sent.Message.MessageId, read.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_DENIED, notTheirs.Result)
	deleted, err := e.deleteMessageInChat(e.keysA, groupID, sent.Message.MessageId, read.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_OK, deleted.Result)

	afterDelete, err := e.requests.Get(e.ctx, request.ID)
	require.NoError(t, err)
	require.Equal(t, stored.Version, afterDelete.Version)
	require.Equal(t, stored.Status, afterDelete.Status)
	require.True(t, proto.Equal(stored.ToProto(time.Now()), afterDelete.ToProto(time.Now())))

	resent, err := e.sendContentToChat(e.keysA, groupID, paymentRequestWidgetContent(request.ID), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resent.Result)

	// Whatever its status: a closed request is still sent.
	_, changed, err := e.requests.Close(e.ctx, request.ID, time.Now())
	require.NoError(t, err)
	require.True(t, changed)
	closed, err := e.sendContentToChat(e.keysA, groupID, paymentRequestWidgetContent(request.ID), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, closed.Result)
}

// testServer_PaymentRequestWidget_PrivateGroup pins that a private group takes
// no plaintext payment request widget: its requests are sent inside encrypted
// content.
func testServer_PaymentRequestWidget_PrivateGroup(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	groupID := e.putPrivateGroup(chats, e.userB)
	e.storeChatKey(chats, groupID, e.userA)
	request := e.putPaymentRequest(groupID, e.userA, e.userB)

	resp, err := e.sendContentToChat(e.keysA, groupID, paymentRequestWidgetContent(request.ID), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_ENCRYPTION_REQUIRED, resp.Result)
}

// putPaymentRequest stores an open split request in chatID by creatorID,
// asking debtorID for a dollar, straight into the payment request store, as
// the payment request service would create it.
func (e *serverEnv) putPaymentRequest(chatID *commonpb.ChatId, creatorID, debtorID *commonpb.UserId) *paymentrequest.PaymentRequest {
	r, err := paymentrequest.NewSplitRequest(
		paymentrequest.MustDeriveID(creatorID, &paymentrequestpb.IdempotencyKey{Value: model.MustGenerateUserID().Value}),
		creatorID,
		chatID,
		&paymentrequestpb.Split{
			Text: &paymentrequestpb.Split_Plaintext{Plaintext: &paymentrequestpb.PaymentRequestText{
				Title: "Dinner",
			}},
			Currency: "usd",
			EndsAt:   timestamppb.New(time.Now().Add(time.Hour)),
			Shares:   []*paymentrequestpb.Share{{UserId: debtorID, NativeAmount: 1}},
		},
		time.Now(),
	)
	require.NoError(e.t, err)
	require.NoError(e.t, e.requests.Create(e.ctx, r))
	return r
}

// paymentRequestWidgetContent builds a message body sending the payment
// request requestID.
func paymentRequestWidgetContent(requestID *paymentrequestpb.PaymentRequestId) []*messagingpb.Content {
	return []*messagingpb.Content{{
		Type: &messagingpb.Content_Widget{Widget: &messagingpb.WidgetContent{
			Type: &messagingpb.WidgetContent_PaymentRequest{PaymentRequest: &messagingpb.PaymentRequestWidget{PaymentRequestId: requestID}},
		}},
	}}
}

// putPoll stores a COUNT poll in chatID by creatorID, live or not, ending at
// endsAt, straight into the poll store, as the poll service would create it.
func (e *serverEnv) putPoll(chatID *commonpb.ChatId, creatorID *commonpb.UserId, live bool, endsAt time.Time) *poll.Poll {
	p := &poll.Poll{
		ID:        poll.MustDerivePollID(creatorID, &pollpb.IdempotencyKey{Value: model.MustGenerateUserID().Value}),
		ChatID:    chatID,
		CreatorID: creatorID,
		Definition: &pollpb.PollDefinition{
			OptionCount: 2,
			Mode:        pollpb.Mode_COUNT,
			EndsAt:      timestamppb.New(endsAt),
			Text: &pollpb.PollDefinition_Plaintext{Plaintext: &pollpb.PollText{
				Question: "Which?",
				Options:  []*pollpb.Option{{Text: "a"}, {Text: "b"}},
			}},
		},
		CreatedAt: time.Now(),
		Live:      live,
		Status:    poll.StatusOpen,
	}
	require.NoError(e.t, e.polls.CreatePoll(e.ctx, p))
	return p
}

// putPrivateGroup persists a private group created by userA, titled
// "Private", whose members are userA and the given others.
func (e *serverEnv) putPrivateGroup(chats chat.Store, others ...*commonpb.UserId) *commonpb.ChatId {
	groupID := chat.MustGenerateGroupChatID()
	require.NoError(e.t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      append([]*commonpb.UserId{e.userA}, others...),
		Title:        "Private",
		IsPrivate:    true,
		CreatorID:    e.userA,
		LastActivity: at(1),
	}))
	return groupID
}

// storeChatKey stores userID's key envelope for the group straight into the
// store, as the chat service would on their SetKeyEnvelope. The creator's is
// what makes the group keyed (see chat.Access.SpeakerStanding).
func (e *serverEnv) storeChatKey(chats chat.Store, groupID *commonpb.ChatId, userID *commonpb.UserId) {
	_, err := chats.SetKeyEnvelope(e.ctx, groupID, userID, chat.KeyEnvelope{
		Scheme:     chatpb.KeyEnvelope_X25519_XCHACHA20POLY1305,
		Nonce:      bytes.Repeat([]byte{1}, 24),
		Ciphertext: bytes.Repeat([]byte{1}, 48),
		WrappedBy:  userID,
	})
	require.NoError(e.t, err)
}

// testServer_OpenVersusPrivate_NonMember pins, side by side, what a
// registered non-member with nothing to their name gets from a public group
// with no listener rules and from a keyed private group, through every
// message and reaction read under every view mode, and every write. The open
// group is open: every read answers, in full unless REDACTED is asked for. The
// private group answers none of them, under any mode, even when its record
// carries a listener rule the non-member satisfies. Neither takes a write
// from a non-member.
func testServer_OpenVersusPrivate_NonMember(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const emoji = "👍"
	every := []messagingpb.ViewMode{messagingpb.ViewMode_FULL, messagingpb.ViewMode_FULL_OR_REDACTED, messagingpb.ViewMode_REDACTED}

	openID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           openID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA},
		Title:        "Open",
		LastActivity: at(1),
	}))
	openSent, err := e.sendContentToChat(e.keysA, openID, textContent("open to all"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, openSent.Result)

	privateID := e.putPrivateGroup(chats)
	e.storeChatKey(chats, privateID, e.userA)
	privateSent, err := e.sendContentToChat(e.keysA, privateID, chatKeyEncryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, privateSent.Result)

	// A private group whose record carries a staff rule, read by a staff
	// non-member below: the rule governs nothing in it.
	ruledID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           ruledID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA},
		Title:        "Private",
		IsStaffOnly:  true,
		IsPrivate:    true,
		CreatorID:    e.userA,
		LastActivity: at(1),
	}))
	e.storeChatKey(chats, ruledID, e.userA)
	ruledSent, err := e.sendContentToChat(e.keysA, ruledID, chatKeyEncryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, ruledSent.Result)

	for _, sent := range []struct {
		chatID *commonpb.ChatId
		msgID  *messagingpb.MessageId
	}{{openID, openSent.Message.MessageId}, {privateID, privateSent.Message.MessageId}, {ruledID, ruledSent.Message.MessageId}} {
		resp, err := e.addReactionInChat(e.keysA, sent.chatID, sent.msgID, emoji)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AddReactionResponse_OK, resp.Result)
	}

	strangerID, strangerKeys := e.addUser()
	staffID, staffKeys := e.addUser()
	e.accounts.setStaff(staffID, true)

	// The open group: every read answers, for anyone.
	openMsgID := openSent.Message.MessageId
	for _, keys := range []model.KeyPair{strangerKeys, staffKeys} {
		for _, mode := range every {
			redacted := mode == messagingpb.ViewMode_REDACTED
			getResp, err := e.getMessageInChatWithMode(keys, openID, openMsgID, mode)
			require.NoError(t, err)
			require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result, mode)
			require.Equal(t, redacted, getResp.Message.Redacted, mode)
			require.Equal(t, !redacted, getResp.Message.Content[0].GetText().GetText() == "open to all", mode)
			listResp, err := e.getMessagesByOptionsInChatWithMode(keys, openID, &commonpb.QueryOptions{}, mode)
			require.NoError(t, err)
			require.Equal(t, messagingpb.GetMessagesResponse_OK, listResp.Result, mode)
			deltaResps, err := e.getDeltaInChatWithMode(keys, openID, 0, mode)
			require.NoError(t, err)
			require.NotEmpty(t, deltaResps)
			require.Equal(t, messagingpb.GetDeltaResponse_OK, deltaResps[0].Result, mode)
		}
		sumResp, err := e.getReactionSummaryInChat(keys, openID, openMsgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, sumResp.Result)
		sumsResp, err := e.getReactionSummariesByIDsInChat(keys, openID, openMsgID.Value)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, sumsResp.Result)
		reactorsResp, err := e.getReactorsInChat(keys, openID, openMsgID, emoji, &commonpb.QueryOptions{})
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactorsResponse_OK, reactorsResp.Result)
	}

	// The private groups: no read answers, for anyone, under any mode.
	for _, sent := range []struct {
		chatID *commonpb.ChatId
		msgID  *messagingpb.MessageId
	}{{privateID, privateSent.Message.MessageId}, {ruledID, ruledSent.Message.MessageId}} {
		for _, keys := range []model.KeyPair{strangerKeys, staffKeys} {
			for _, mode := range every {
				getResp, err := e.getMessageInChatWithMode(keys, sent.chatID, sent.msgID, mode)
				require.NoError(t, err)
				require.Equal(t, messagingpb.GetMessageResponse_DENIED, getResp.Result, mode)
				require.Nil(t, getResp.Message, mode)
				listResp, err := e.getMessagesByOptionsInChatWithMode(keys, sent.chatID, &commonpb.QueryOptions{}, mode)
				require.NoError(t, err)
				require.Equal(t, messagingpb.GetMessagesResponse_DENIED, listResp.Result, mode)
				deltaResps, err := e.getDeltaInChatWithMode(keys, sent.chatID, 0, mode)
				require.NoError(t, err)
				require.Len(t, deltaResps, 1)
				require.Equal(t, messagingpb.GetDeltaResponse_DENIED, deltaResps[0].Result, mode)
			}
			sumResp, err := e.getReactionSummaryInChat(keys, sent.chatID, sent.msgID)
			require.NoError(t, err)
			require.Equal(t, messagingpb.GetReactionSummaryResponse_DENIED, sumResp.Result)
			sumsResp, err := e.getReactionSummariesByIDsInChat(keys, sent.chatID, sent.msgID.Value)
			require.NoError(t, err)
			require.Equal(t, messagingpb.GetReactionSummariesResponse_DENIED, sumsResp.Result)
			reactorsResp, err := e.getReactorsInChat(keys, sent.chatID, sent.msgID, emoji, &commonpb.QueryOptions{})
			require.NoError(t, err)
			require.Equal(t, messagingpb.GetReactorsResponse_DENIED, reactorsResp.Result)
		}
	}

	// Neither takes a write from a non-member: open to read is not open to
	// write, which is a member's.
	for _, sent := range []struct {
		chatID  *commonpb.ChatId
		msgID   *messagingpb.MessageId
		content []*messagingpb.Content
	}{
		{openID, openMsgID, textContent("intruder")},
		{privateID, privateSent.Message.MessageId, chatKeyEncryptedContent(2)},
	} {
		sendResp, err := e.sendContentToChat(strangerKeys, sent.chatID, sent.content, generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)
		typingResp, err := e.notifyIsTypingInChat(strangerKeys, sent.chatID, messagingpb.IsTypingNotification_STARTED_TYPING)
		require.NoError(t, err)
		require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, typingResp.Result)
		advResp, err := e.advancePointerInChat(strangerKeys, sent.chatID, messagingpb.Pointer_READ, sent.msgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AdvancePointerResponse_DENIED, advResp.Result)
		addResp, err := e.addReactionInChat(strangerKeys, sent.chatID, sent.msgID, emoji)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AddReactionResponse_DENIED, addResp.Result)
		isMember, err := chats.IsMember(e.ctx, sent.chatID, strangerID)
		require.NoError(t, err)
		require.False(t, isMember)
	}
}

// testServer_PrivateGroup_Keyless pins that nothing is sent in a private
// group before its creator has stored their key envelope: a member's send is
// DENIED whatever it carries, encrypted content under the group's own scheme
// included, as is their typing notification, and nothing is written. Another
// member's envelope is not the group's key. The member still reads it, and a
// non-member reads nothing of it.
func testServer_PrivateGroup_Keyless(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	groupID := e.putPrivateGroup(chats, e.userB)
	e.storeChatKey(chats, groupID, e.userB)

	for _, keys := range []model.KeyPair{e.keysA, e.keysB} {
		for _, content := range [][]*messagingpb.Content{
			textContent("plaintext"),
			encryptedContent(1),
			chatKeyEncryptedContent(1),
		} {
			resp, err := e.sendContentToChat(keys, groupID, content, generateClientID())
			require.NoError(t, err)
			require.Equal(t, messagingpb.SendMessageResponse_DENIED, resp.Result)
			require.Nil(t, resp.Message)
		}
		typingResp, err := e.notifyIsTypingInChat(keys, groupID, messagingpb.IsTypingNotification_STARTED_TYPING)
		require.NoError(t, err)
		require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, typingResp.Result)
	}

	// The members still read it, and find it empty.
	got, err := e.getMessagesByOptionsInChat(e.keysA, groupID, nil)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_NOT_FOUND, got.Result)

	// A non-member reads nothing of it under any mode.
	_, strangerKeys := e.addUser()
	for _, mode := range []messagingpb.ViewMode{messagingpb.ViewMode_FULL, messagingpb.ViewMode_FULL_OR_REDACTED, messagingpb.ViewMode_REDACTED} {
		denied, err := e.getMessagesByOptionsInChatWithMode(strangerKeys, groupID, nil, mode)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_DENIED, denied.Result, mode)
	}
}

// putTeamPrivateGroup creates, through the store, a private group in the
// shape the server creates for a user with the team account as creator:
// creator and userA as members, and userA's envelope, wrapped by creator,
// written with it. creator stores no envelope of its own, which the store
// allows only of a creator it excludes from the feed (see TeamUserID).
func (e *serverEnv) putTeamPrivateGroup(chats chat.Store, creator *commonpb.UserId) *commonpb.ChatId {
	groupID := chat.MustGenerateGroupChatID()
	require.NoError(e.t, chats.PutPrivateGroup(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{creator, e.userA},
		Title:        "Welcome",
		IsPrivate:    true,
		CreatorID:    creator,
		LastActivity: at(1),
	}, []chat.MemberKeyEnvelope{{
		UserID: e.userA,
		Envelope: chat.KeyEnvelope{
			Scheme:     chatpb.KeyEnvelope_X25519_XCHACHA20POLY1305,
			Nonce:      bytes.Repeat([]byte{1}, 24),
			Ciphertext: bytes.Repeat([]byte{1}, 48),
			WrappedBy:  creator,
		},
	}}))
	return groupID
}

// testServer_PrivateGroup_TeamCreated pins that a private group the team
// account created for a user is keyed from its creation, though the team
// stores no envelope of its own: the user sends, edits, deletes and types
// there under the chat key's scheme alone, as in any keyed private group,
// and a silence still takes their speech. The exception is the team's
// alone: the same group under a server that knows no team account is
// keyless, and the store refuses it by any other creator, who must store an
// envelope of their own with it (see chat.Store.PutPrivateGroup).
func testServer_PrivateGroup_TeamCreated(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	team := TeamUserID
	e := newServerEnvWithTeam(t, badges, blocklists, chats, messages, profiles, team)
	groupID := e.putTeamPrivateGroup(chats, team)
	_, err := chats.GetKeyEnvelope(e.ctx, groupID, team)
	require.ErrorIs(t, err, chat.ErrKeyEnvelopeNotFound)

	// Nothing but the group's scheme goes in.
	for _, refused := range []struct {
		content []*messagingpb.Content
		result  messagingpb.SendMessageResponse_Result
	}{
		{textContent("plaintext"), messagingpb.SendMessageResponse_ENCRYPTION_REQUIRED},
		{encryptedContent(1), messagingpb.SendMessageResponse_ENCRYPTION_NOT_ALLOWED},
	} {
		resp, err := e.sendContentToChat(e.keysA, groupID, refused.content, generateClientID())
		require.NoError(t, err)
		require.Equal(t, refused.result, resp.Result)
		require.Nil(t, resp.Message)
	}

	// The user sends under the chat key, edits and deletes their own
	// message, and types.
	var sent []*messagingpb.Message
	for i := byte(1); i <= 2; i++ {
		resp, err := e.sendContentToChat(e.keysA, groupID, chatKeyEncryptedContent(i), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)
		require.True(t, proto.Equal(chatKeyEncryptedContent(i)[0], resp.Message.Content[0]))
		sent = append(sent, resp.Message)
	}
	plainEdit, err := e.editMessageInChat(e.keysA, groupID, sent[0].MessageId, textContent("plaintext"), sent[0].EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_ENCRYPTION_REQUIRED, plainEdit.Result)
	edited, err := e.editMessageInChat(e.keysA, groupID, sent[0].MessageId, chatKeyEncryptedContent(3), sent[0].EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_OK, edited.Result)
	typing, err := e.notifyIsTypingInChat(e.keysA, groupID, messagingpb.IsTypingNotification_STARTED_TYPING)
	require.NoError(t, err)
	require.Equal(t, messagingpb.NotifyIsTypingResponse_OK, typing.Result)
	deleted, err := e.deleteMessageInChat(e.keysA, groupID, sent[0].MessageId, edited.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_OK, deleted.Result)

	// A non-member is DENIED as in any private group.
	_, strangerKeys := e.addUser()
	strangerSend, err := e.sendContentToChat(strangerKeys, groupID, chatKeyEncryptedContent(4), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, strangerSend.Result)

	// A silence, set as the creator would set it, takes speech and leaves
	// deletion.
	_, _, err = chats.SetSilence(e.ctx, groupID, e.userA, chat.Silence{Forever: true}, time.Now())
	require.NoError(t, err)
	silencedSend, err := e.sendContentToChat(e.keysA, groupID, chatKeyEncryptedContent(5), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, silencedSend.Result)
	silencedTyping, err := e.notifyIsTypingInChat(e.keysA, groupID, messagingpb.IsTypingNotification_STARTED_TYPING)
	require.NoError(t, err)
	require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, silencedTyping.Result)
	silencedDelete, err := e.deleteMessageInChat(e.keysA, groupID, sent[1].MessageId, sent[1].EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_OK, silencedDelete.Result)

	// A server that knows no team account finds the same group keyless.
	noTeam := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	keyless := noTeam.putTeamPrivateGroup(chats, team)
	resp, err := noTeam.sendContentToChat(noTeam.keysA, keyless, chatKeyEncryptedContent(6), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, resp.Result)
	typing, err = noTeam.notifyIsTypingInChat(noTeam.keysA, keyless, messagingpb.IsTypingNotification_STARTED_TYPING)
	require.NoError(t, err)
	require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, typing.Result)

	// Any other creator is refused the same group, with nothing written.
	other := model.MustGenerateUserID()
	otherGroup := &chat.Chat{
		ID:           chat.MustGenerateGroupChatID(),
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{other, e.userA},
		Title:        "Welcome",
		IsPrivate:    true,
		CreatorID:    other,
		LastActivity: at(1),
	}
	require.Error(t, chats.PutPrivateGroup(e.ctx, otherGroup, []chat.MemberKeyEnvelope{{
		UserID: e.userA,
		Envelope: chat.KeyEnvelope{
			Scheme:     chatpb.KeyEnvelope_X25519_XCHACHA20POLY1305,
			Nonce:      bytes.Repeat([]byte{1}, 24),
			Ciphertext: bytes.Repeat([]byte{1}, 48),
			WrappedBy:  other,
		},
	}}))
	_, err = chats.GetChatByID(e.ctx, otherGroup.ID)
	require.ErrorIs(t, err, chat.ErrChatNotFound)
}

// testServer_SendMessage_TeamNotPushedInGroups pins that the team account is
// never pushed to in a group, as in a DM. In the private group the team
// created for a user, the user's message pushes nobody, the team's devices
// getting nothing and its badge unmoved, while the team's message, sent
// through the Sender as the server sends it, pushes the user. In an ordinary
// group the team happens to be a member of, a message pushes every other
// member but the team.
func testServer_SendMessage_TeamNotPushedInGroups(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	team := TeamUserID
	e := newServerEnvWithTeam(t, badges, blocklists, chats, messages, profiles, team)
	e.pusher.setResolveBadges()

	// Everyone has a display name, which a group push renders, so a push that
	// is missing is missing because of the team account, not the name.
	require.NoError(t, profiles.SetDisplayName(e.ctx, team, "Flipcash"))
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Alice"))
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userB, "Bob"))

	// pushedTo reports how many pushes so far were addressed to the user.
	pushedTo := func(userID *commonpb.UserId) int {
		var n int
		for _, p := range e.pusher.snapshot() {
			for _, u := range p.users {
				if bytes.Equal(u.Value, userID.Value) {
					n++
				}
			}
		}
		return n
	}
	badgeOf := func(userID *commonpb.UserId) uint64 {
		t.Helper()
		count, err := badges.Get(e.ctx, userID)
		require.NoError(t, err)
		return count
	}

	// The user's message in the team's group: the team is the only one to
	// push, and is not. The window gives the asynchronous push room to (not)
	// fire.
	groupID := e.putTeamPrivateGroup(chats, team)
	own, err := e.sendContentToChat(e.keysA, groupID, chatKeyEncryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, own.Result)
	require.Never(t, func() bool { return len(e.pusher.snapshot()) > 0 }, 500*time.Millisecond, 20*time.Millisecond)

	// The team's message there pushes the user, and only the user.
	_, err = e.sender.Send(e.ctx, groupID, team, textContent("welcome"), generateClientID(), true)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return pushedTo(e.userA) == 1 }, time.Second, 20*time.Millisecond)
	require.Never(t, func() bool { return len(e.pusher.snapshot()) > 1 }, 300*time.Millisecond, 20*time.Millisecond)
	require.Zero(t, pushedTo(team))
	require.EqualValues(t, 1, badgeOf(e.userA))
	require.Zero(t, badgeOf(team))

	// In an ordinary group the team is a member of, a message pushes the
	// other members, and still not the team.
	ordinary := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           ordinary,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB, team},
		LastActivity: at(1),
	}))
	sent, err := e.sendContentToChat(e.keysA, ordinary, textContent("hello"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	require.Eventually(t, func() bool { return pushedTo(e.userB) == 1 }, time.Second, 20*time.Millisecond)
	require.Never(t, func() bool { return len(e.pusher.snapshot()) > 2 }, 300*time.Millisecond, 20*time.Millisecond)
	require.Zero(t, pushedTo(team))
	require.EqualValues(t, 1, badgeOf(e.userB))
	require.Zero(t, badgeOf(team))
}

// testServer_PrivateGroup_Keyed pins what a private group takes once its
// creator has stored their envelope: encrypted content under the chat key's
// scheme, from any member — one holding no envelope of their own included —
// and nothing else. Plaintext, a reply included, is ENCRYPTION_REQUIRED and
// the DM scheme ENCRYPTION_NOT_ALLOWED, on a send and on an edit alike, with
// nothing written; a non-member is DENIED as before. The message's push names
// the sender with a generic body, and the group's title.
func testServer_PrivateGroup_Keyed(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Alice"))
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userB, "Bob"))
	groupID := e.putPrivateGroup(chats, e.userB)
	e.storeChatKey(chats, groupID, e.userA)

	// Nothing but the group's scheme goes in.
	for _, refused := range []struct {
		content []*messagingpb.Content
		result  messagingpb.SendMessageResponse_Result
	}{
		{textContent("plaintext"), messagingpb.SendMessageResponse_ENCRYPTION_REQUIRED},
		{replyContent(1, "plaintext reply"), messagingpb.SendMessageResponse_ENCRYPTION_REQUIRED},
		{encryptedContent(1), messagingpb.SendMessageResponse_ENCRYPTION_NOT_ALLOWED},
	} {
		resp, err := e.sendContentToChat(e.keysA, groupID, refused.content, generateClientID())
		require.NoError(t, err)
		require.Equal(t, refused.result, resp.Result)
		require.Nil(t, resp.Message)
	}
	empty, err := e.getMessagesByOptionsInChat(e.keysA, groupID, nil)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_NOT_FOUND, empty.Result)

	// The creator sends, and so does a member who has stored no envelope.
	sent, err := e.sendContentToChat(e.keysA, groupID, chatKeyEncryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	require.True(t, proto.Equal(chatKeyEncryptedContent(1)[0], sent.Message.Content[0]))
	e.waitForNewMessage(e.userB, sent.Message.MessageId.Value)
	sentB, err := e.sendContentToChat(e.keysB, groupID, chatKeyEncryptedContent(2), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sentB.Result)
	e.waitForNewMessage(e.userA, sentB.Message.MessageId.Value)

	// Both read the ciphertext back as sent; a non-member reads nothing.
	for _, keys := range []model.KeyPair{e.keysA, e.keysB} {
		got, err := e.getMessagesByOptionsInChat(keys, groupID, nil)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, got.Result)
		require.Len(t, got.Messages.Messages, 2)
		require.True(t, proto.Equal(chatKeyEncryptedContent(1)[0], got.Messages.Messages[0].Content[0]))
		require.True(t, proto.Equal(chatKeyEncryptedContent(2)[0], got.Messages.Messages[1].Content[0]))
	}
	_, strangerKeys := e.addUser()
	for _, mode := range []messagingpb.ViewMode{messagingpb.ViewMode_FULL, messagingpb.ViewMode_FULL_OR_REDACTED, messagingpb.ViewMode_REDACTED} {
		denied, err := e.getMessagesByOptionsInChatWithMode(strangerKeys, groupID, nil, mode)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_DENIED, denied.Result, mode)
	}
	strangerSend, err := e.sendContentToChat(strangerKeys, groupID, chatKeyEncryptedContent(3), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, strangerSend.Result)
	strangerTyping, err := e.notifyIsTypingInChat(strangerKeys, groupID, messagingpb.IsTypingNotification_STARTED_TYPING)
	require.NoError(t, err)
	require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, strangerTyping.Result)

	// An edit is held to the same rule, and a refused one changes nothing.
	msgID := sent.Message.MessageId
	for _, refused := range []struct {
		content []*messagingpb.Content
		result  messagingpb.EditMessageResponse_Result
	}{
		{textContent("plaintext"), messagingpb.EditMessageResponse_ENCRYPTION_REQUIRED},
		{encryptedContent(4), messagingpb.EditMessageResponse_ENCRYPTION_NOT_ALLOWED},
	} {
		resp, err := e.editMessageInChat(e.keysA, groupID, msgID, refused.content, sent.Message.EventSequence)
		require.NoError(t, err)
		require.Equal(t, refused.result, resp.Result)
	}
	unchanged, err := e.getMessageInChat(e.keysA, groupID, msgID)
	require.NoError(t, err)
	require.True(t, proto.Equal(chatKeyEncryptedContent(1)[0], unchanged.Message.Content[0]))
	require.Equal(t, sent.Message.EventSequence, unchanged.Message.EventSequence)
	edited, err := e.editMessageInChat(e.keysA, groupID, msgID, chatKeyEncryptedContent(5), sent.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.EditMessageResponse_OK, edited.Result)
	require.True(t, proto.Equal(chatKeyEncryptedContent(5)[0], edited.Message.Content[0]))

	// Typing and deleting are a member's as in any group.
	typing, err := e.notifyIsTypingInChat(e.keysB, groupID, messagingpb.IsTypingNotification_STARTED_TYPING)
	require.NoError(t, err)
	require.Equal(t, messagingpb.NotifyIsTypingResponse_OK, typing.Result)
	deleted, err := e.deleteMessageInChat(e.keysA, groupID, msgID, edited.Message.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_OK, deleted.Result)
	require.NotNil(t, deleted.Message.Content[0].GetDeleted())

	// The push for the creator's message reached the other member with the
	// group's title, a body that names the sender and nothing of the content,
	// and the message in the payload for a client that can decrypt it.
	var groupPush capturedPush
	require.Eventually(t, func() bool {
		for _, p := range e.pusher.snapshot() {
			if proto.Equal(sent.Message.MessageId, p.payload.GetChatMetadata().GetMessage().GetMessageId()) {
				groupPush = p
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, "Private", groupPush.title)
	require.Equal(t, "Alice sent a message", groupPush.body)
	require.True(t, proto.Equal(sent.Message, groupPush.payload.ChatMetadata.GetMessage()))
	require.Len(t, groupPush.users, 1)
	require.True(t, proto.Equal(e.userB, groupPush.users[0]))
}

// testServer_CreatorOnlyGroup_Rules pins that a creator-only group's speaker
// rule is enforced on the send paths: its creator speaks, and every other
// member is refused as a non-member is, while still reading and reacting,
// which gate on membership alone.
func testServer_CreatorOnlyGroup_Rules(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const emoji = "👍"

	// userA created the group; userB is a member who did not. No RPC makes a
	// group creator-only, so it is written by hand.
	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:                   groupID,
		Type:                 chatpb.ChatType_GROUP,
		Members:              []*commonpb.UserId{e.userA, e.userB},
		Title:                "Announcements",
		IsCreatorOnlySpeaker: true,
		CreatorID:            e.userA,
		LastActivity:         at(1),
	}))

	// The creator speaks.
	sent, err := e.sendContentToChat(e.keysA, groupID, textContent("announcement"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	msgID := sent.Message.MessageId

	// The other member can neither send nor signal typing...
	sendResp, err := e.sendContentToChat(e.keysB, groupID, textContent("reply"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)

	typingReq := &messagingpb.NotifyIsTypingRequest{ChatId: groupID, State: messagingpb.IsTypingNotification_STARTED_TYPING}
	require.NoError(t, e.keysB.Auth(typingReq, &typingReq.Auth))
	typingResp, err := e.client.NotifyIsTyping(e.ctx, typingReq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, typingResp.Result)

	// ...but reads and reacts, which gate on membership alone.
	getResp, err := e.getMessageInChat(e.keysB, groupID, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)

	addResp, err := e.addReactionInChat(e.keysB, groupID, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, addResp.Result)

	// Being the creator is not membership: a creator who is not a member
	// speaks no more than anyone else outside the group.
	otherID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:                   otherID,
		Type:                 chatpb.ChatType_GROUP,
		Members:              []*commonpb.UserId{e.userB},
		Title:                "Elsewhere",
		IsCreatorOnlySpeaker: true,
		CreatorID:            e.userA,
		LastActivity:         at(1),
	}))
	outsideResp, err := e.sendContentToChat(e.keysA, otherID, textContent("hello?"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, outsideResp.Result)
	memberResp, err := e.sendContentToChat(e.keysB, otherID, textContent("hello?"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, memberResp.Result)
}

// testServer_BalanceGatedGroup_Rules pins that a group's minimum listener
// balance is enforced on the send paths, on top of membership, against the
// member's balance as the balance service reports it now: a member under the
// requirement cannot speak, as a non-member cannot, and a balance that cannot
// be read fails the send rather than waving it through. A member's reads gate
// on membership alone and never consult the balance.
func testServer_BalanceGatedGroup_Rules(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	// Both members have owner accounts; userA holds the requirement exactly,
	// userB is a cent short.
	const requirement = 100
	_, err := e.accounts.Bind(e.ctx, e.userA, e.keysA.Proto())
	require.NoError(t, err)
	_, err = e.accounts.Bind(e.ctx, e.userB, e.keysB.Proto())
	require.NoError(t, err)
	e.ocpBalance.setBalance(e.keysA.Proto(), ocp_common.ToCoreMintQuarks(requirement))
	e.ocpBalance.setBalance(e.keysB.Proto(), ocp_common.ToCoreMintQuarks(requirement)-ocp_common.CoreMintQuarksPerUnit/100)

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:                     groupID,
		Type:                   chatpb.ChatType_GROUP,
		Members:                []*commonpb.UserId{e.userA, e.userB},
		Title:                  "Whales",
		MinimumListenerBalance: &chat.MinimumBalance{Currency: "usd", NativeAmount: requirement},
		LastActivity:           at(1),
	}))

	// The member at the requirement participates freely.
	sent, err := e.sendContentToChat(e.keysA, groupID, textContent("whales only"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	msgID := sent.Message.MessageId

	// The member under it cannot speak, but still reads: a member's reads gate
	// on membership alone (see messaging.canListen).
	deniedToSpeak := func(keys model.KeyPair) {
		t.Helper()

		sendResp, err := e.sendContentToChat(keys, groupID, textContent("intruder"), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)
	}
	canListen := func(keys model.KeyPair) {
		t.Helper()

		getReq := &messagingpb.GetMessageRequest{ChatId: groupID, MessageId: msgID}
		require.NoError(t, keys.Auth(getReq, &getReq.Auth))
		getResp, err := e.client.GetMessage(e.ctx, getReq)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)

		advResp, err := e.advancePointerInChat(keys, groupID, messagingpb.Pointer_READ, msgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AdvancePointerResponse_OK, advResp.Result)
	}
	deniedToSpeak(e.keysB)
	canListen(e.keysB)

	// A member with no owner account at all holds nothing, and is silenced the
	// same way — not failed.
	unfunded, unfundedKeys := e.addUser()
	_, _, err = chats.AddGroupMembers(e.ctx, groupID, []*commonpb.UserId{unfunded})
	require.NoError(t, err)
	deniedToSpeak(unfundedKeys)
	canListen(unfundedKeys)

	// The rule tracks the balance: topped up, the member is admitted...
	e.ocpBalance.setBalance(e.keysB.Proto(), ocp_common.ToCoreMintQuarks(requirement))
	resp, err := e.sendContentToChat(e.keysB, groupID, textContent("topped up"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

	// ...and drained, the founding member is silenced on the next call.
	e.ocpBalance.setBalance(e.keysA.Proto(), 0)
	deniedToSpeak(e.keysA)
	canListen(e.keysA)

	// A balance that cannot be read fails a send outright, and is never
	// consulted by a member's read.
	e.ocpBalance.setErr(errors.New("ocp is down"))
	_, err = e.sendContentToChat(e.keysB, groupID, textContent("blind"), generateClientID())
	require.Equal(t, codes.Internal, status.Code(err))
	canListen(e.keysB)
	e.ocpBalance.setErr(nil)

	// A DM in the same env is untouched by any of this: DMs carry no rules.
	dmResp, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, dmResp.Result)
}

// testServer_SpeakerBalanceGroup_Rules pins that a group's minimum speaker
// balance, raised above its listener balance as StartChat requires (see
// chat.RulesFromProto), gates the send paths on top of the listener balance: a
// member who holds the listener balance alone reads but cannot speak, and
// speaks once they hold the speaker balance.
func testServer_SpeakerBalanceGroup_Rules(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	// userA holds the speaker requirement exactly; userB the listener
	// requirement and a cent short of the speaker one.
	const (
		listenerRequirement = 100
		speakerRequirement  = 200
	)
	_, err := e.accounts.Bind(e.ctx, e.userA, e.keysA.Proto())
	require.NoError(t, err)
	_, err = e.accounts.Bind(e.ctx, e.userB, e.keysB.Proto())
	require.NoError(t, err)
	e.ocpBalance.setBalance(e.keysA.Proto(), ocp_common.ToCoreMintQuarks(speakerRequirement))
	e.ocpBalance.setBalance(e.keysB.Proto(), ocp_common.ToCoreMintQuarks(speakerRequirement)-ocp_common.CoreMintQuarksPerUnit/100)

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:                     groupID,
		Type:                   chatpb.ChatType_GROUP,
		Members:                []*commonpb.UserId{e.userA, e.userB},
		Title:                  "Loud Whales",
		MinimumListenerBalance: &chat.MinimumBalance{Currency: "usd", NativeAmount: listenerRequirement},
		MinimumSpeakerBalance:  &chat.MinimumBalance{Currency: "usd", NativeAmount: speakerRequirement},
		CreatorID:              e.userA,
		LastActivity:           at(1),
	}))

	// The member at the speaker requirement speaks.
	sent, err := e.sendContentToChat(e.keysA, groupID, textContent("loud whales only"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	msgID := sent.Message.MessageId

	// The member under it cannot send or type...
	sendResp, err := e.sendContentToChat(e.keysB, groupID, textContent("quiet whale"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)
	typingReq := &messagingpb.NotifyIsTypingRequest{ChatId: groupID, State: messagingpb.IsTypingNotification_STARTED_TYPING}
	require.NoError(t, e.keysB.Auth(typingReq, &typingReq.Auth))
	typingResp, err := e.client.NotifyIsTyping(e.ctx, typingReq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, typingResp.Result)

	// ...but reads, as a member of the group's audience.
	getReq := &messagingpb.GetMessageRequest{ChatId: groupID, MessageId: msgID}
	require.NoError(t, e.keysB.Auth(getReq, &getReq.Auth))
	getResp, err := e.client.GetMessage(e.ctx, getReq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)

	// Topped up to the speaker requirement, the member speaks...
	e.ocpBalance.setBalance(e.keysB.Proto(), ocp_common.ToCoreMintQuarks(speakerRequirement))
	sendResp, err = e.sendContentToChat(e.keysB, groupID, textContent("loud now"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sendResp.Result)

	// ...and drained below the listener requirement, the creator is silenced
	// with the rest, still reading.
	e.ocpBalance.setBalance(e.keysA.Proto(), ocp_common.ToCoreMintQuarks(listenerRequirement)-ocp_common.CoreMintQuarksPerUnit/100)
	sendResp, err = e.sendContentToChat(e.keysA, groupID, textContent("drained"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)
	getReq = &messagingpb.GetMessageRequest{ChatId: groupID, MessageId: msgID}
	require.NoError(t, e.keysA.Auth(getReq, &getReq.Auth))
	getResp, err = e.client.GetMessage(e.ctx, getReq)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_OK, getResp.Result)
}

// testServer_SilencedMember pins what a silence takes from a group member,
// public or private: every send, edit and typing notification, refused on the
// very next ask; and what it leaves them: reading, reacting, and deleting
// their own messages. Lifted, they speak again at once.
func testServer_SilencedMember(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)
	public := e.chatID
	private := e.putPrivateGroup(chats, e.userB)
	e.storeChatKey(chats, private, e.userA)

	for _, tc := range []struct {
		chatID  *commonpb.ChatId
		content func(byte) []*messagingpb.Content
	}{
		{public, func(b byte) []*messagingpb.Content { return textContent(string('a' + rune(b))) }},
		{private, chatKeyEncryptedContent},
	} {
		chatID := tc.chatID

		// Two messages from B before the silence.
		var sent []*messagingpb.Message
		for i := byte(1); i <= 2; i++ {
			resp, err := e.sendContentToChat(e.keysB, chatID, tc.content(i), generateClientID())
			require.NoError(t, err)
			require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)
			sent = append(sent, resp.Message)
		}

		_, _, err := chats.SetSilence(e.ctx, chatID, e.userB, chat.Silence{Forever: true}, time.Now())
		require.NoError(t, err)

		// No send, edit or typing.
		sendResp, err := e.sendContentToChat(e.keysB, chatID, tc.content(3), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)
		editResp, err := e.editMessageInChat(e.keysB, chatID, sent[0].MessageId, tc.content(4), sent[1].EventSequence)
		require.NoError(t, err)
		require.Equal(t, messagingpb.EditMessageResponse_DENIED, editResp.Result)
		typingResp, err := e.notifyIsTypingInChat(e.keysB, chatID, messagingpb.IsTypingNotification_STARTED_TYPING)
		require.NoError(t, err)
		require.Equal(t, messagingpb.NotifyIsTypingResponse_DENIED, typingResp.Result)

		// Reading, reacting and deleting their own message stand.
		getResp, err := e.getMessagesByOptionsInChat(e.keysB, chatID, nil)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, getResp.Result)
		reactResp, err := e.addReactionInChat(e.keysB, chatID, sent[0].MessageId, "👍")
		require.NoError(t, err)
		require.Equal(t, messagingpb.AddReactionResponse_OK, reactResp.Result)
		deleteResp, err := e.deleteMessageInChat(e.keysB, chatID, sent[1].MessageId, sent[1].EventSequence)
		require.NoError(t, err)
		require.Equal(t, messagingpb.DeleteMessageResponse_OK, deleteResp.Result)
		// Not someone else's: the carve-out is for their own messages.
		other, err := e.sendContentToChat(e.keysA, chatID, tc.content(5), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_OK, other.Result)
		deleteResp, err = e.deleteMessageInChat(e.keysB, chatID, other.Message.MessageId, other.Message.EventSequence)
		require.NoError(t, err)
		require.Equal(t, messagingpb.DeleteMessageResponse_DENIED, deleteResp.Result)

		// A silence that has lapsed takes nothing.
		_, _, err = chats.SetSilence(e.ctx, chatID, e.userB, chat.Silence{Until: time.Now().Add(-time.Minute).Truncate(time.Second)}, time.Now())
		require.NoError(t, err)
		sendResp, err = e.sendContentToChat(e.keysB, chatID, tc.content(6), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_OK, sendResp.Result)

		// Silenced again, then lifted: they speak at once.
		_, _, err = chats.SetSilence(e.ctx, chatID, e.userB, chat.Silence{Forever: true}, time.Now())
		require.NoError(t, err)
		sendResp, err = e.sendContentToChat(e.keysB, chatID, tc.content(7), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_DENIED, sendResp.Result)
		_, _, err = chats.ClearSilence(e.ctx, chatID, e.userB)
		require.NoError(t, err)
		sendResp, err = e.sendContentToChat(e.keysB, chatID, tc.content(8), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_OK, sendResp.Result)
	}
}

// testServer_BannedNonMember_Reads pins what a banned non-member reads of an
// open public group: no full read, the redacted one anyone has, and the
// reaction overlay a redacted reader sees. Lifted, the full read is back.
func testServer_BannedNonMember_Reads(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.useOpenGroup(chats)
	sent, err := e.send(e.keysA, "hello", generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)

	stranger, strangerKeys := e.addUser()
	full, err := e.getMessagesByOptionsInChatWithMode(strangerKeys, e.chatID, nil, messagingpb.ViewMode_FULL)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, full.Result)
	require.False(t, full.Messages.Messages[0].Redacted)

	_, err = chats.BanUser(e.ctx, e.chatID, stranger, time.Now(), false)
	require.NoError(t, err)

	full, err = e.getMessagesByOptionsInChatWithMode(strangerKeys, e.chatID, nil, messagingpb.ViewMode_FULL)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_DENIED, full.Result)
	one, err := e.getMessageInChatWithMode(strangerKeys, e.chatID, sent.Message.MessageId, messagingpb.ViewMode_FULL)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessageResponse_DENIED, one.Result)
	for _, mode := range []messagingpb.ViewMode{messagingpb.ViewMode_FULL_OR_REDACTED, messagingpb.ViewMode_REDACTED} {
		redacted, err := e.getMessagesByOptionsInChatWithMode(strangerKeys, e.chatID, nil, mode)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, redacted.Result, mode)
		require.True(t, redacted.Messages.Messages[0].Redacted, mode)
	}
	summary, err := e.getReactionSummaryInChat(strangerKeys, e.chatID, sent.Message.MessageId)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, summary.Result)

	_, _, err = chats.UnbanUser(e.ctx, e.chatID, stranger)
	require.NoError(t, err)
	full, err = e.getMessagesByOptionsInChatWithMode(strangerKeys, e.chatID, nil, messagingpb.ViewMode_FULL)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, full.Result)
	require.False(t, full.Messages.Messages[0].Redacted)
}

func testServer_Broadcast_IncludesActor(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const emoji = "👍"

	sent, err := e.sendEncrypted(e.keysA, generateClientID())
	require.NoError(t, err)
	msgID := sent.Message.MessageId

	// userB advances their own READ pointer: the update is broadcast back to userB.
	advResp, err := e.advancePointer(e.keysB, messagingpb.Pointer_READ, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AdvancePointerResponse_OK, advResp.Result)
	e.waitForPointerUpdate(e.userB, messagingpb.Pointer_READ, e.userB, msgID.Value)

	// userB reacts: the ADDED update is broadcast back to userB.
	addResp, err := e.addReaction(e.keysB, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, addResp.Result)
	e.waitForReactionUpdate(e.userB, messagingpb.ReactionUpdate_ADDED, msgID.Value, emoji, e.userB)

	// userB removes it: the REMOVED update is likewise broadcast back to userB.
	rmResp, err := e.removeReaction(e.keysB, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_OK, rmResp.Result)
	e.waitForReactionUpdate(e.userB, messagingpb.ReactionUpdate_REMOVED, msgID.Value, emoji, e.userB)
}

func testServer_SendMessage_PushPerChatType(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	// The sender has both a display name and a phone number, so each chat type
	// must actively pick the right identifier.
	const senderPhone = "+15551234567"
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Sender Name"))
	require.NoError(t, profiles.LinkPhoneNumber(e.ctx, e.userA, senderPhone, &commonpb.Hash{Value: make([]byte, 32)}))

	// The push path recovers the chat type from the canonical DM derivation,
	// so the chats must live at their derived IDs (unlike the env's default
	// random-ID chat).
	send := func(chatType chatpb.ChatType, ciphertext byte) *messagingpb.Message {
		chatID := chat.MustDeriveDmChatID(chatType, e.userA, e.userB)
		require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
			ID:           chatID,
			Type:         chatType,
			Members:      []*commonpb.UserId{e.userA, e.userB},
			LastActivity: at(1),
		}))
		resp, err := e.sendContentToChat(e.keysA, chatID, encryptedContent(ciphertext), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)
		return resp.Message
	}

	// Pushes are sent asynchronously after the send returns.
	waitForPushes := func(n int) []capturedPush {
		require.Eventually(t, func() bool {
			return len(e.pusher.snapshot()) >= n
		}, 5*time.Second, 10*time.Millisecond)
		pushes := e.pusher.snapshot()
		require.Len(t, pushes, n)
		return pushes
	}

	dmMessage := send(chatpb.ChatType_DM, 1)
	pushes := waitForPushes(1)

	dmPush := pushes[0]
	require.Equal(t, "Sender Name", dmPush.title)
	require.Equal(t, "Sent you a message", dmPush.body)
	require.Empty(t, dmPush.payload.TitleSubstitutions)
	require.Len(t, dmPush.users, 1)
	require.Equal(t, e.userB.Value, dmPush.users[0].Value)
	// The chat metadata carries the entire sent message, so a client can
	// render the notification from it without a round trip to the server.
	require.Equal(t, chatpb.ChatType_DM, dmPush.payload.ChatMetadata.Type)
	require.Equal(t, e.userA.Value, dmPush.payload.ChatMetadata.SendingUserId.Value)
	require.True(t, proto.Equal(dmMessage, dmPush.payload.ChatMetadata.GetMessage()))
	// Nothing in the push may carry the sender's phone number.
	require.NotContains(t, dmPush.title, senderPhone)
	require.NotContains(t, dmPush.body, senderPhone)
	require.NotContains(t, dmPush.payload.String(), strings.TrimPrefix(senderPhone, "+"))

	contactMessage := send(chatpb.ChatType_CONTACT_DM, 2)
	pushes = waitForPushes(2)

	contactPush := pushes[1]
	require.Equal(t, "{0}", contactPush.title)
	require.Equal(t, "Sent you a message", contactPush.body)
	require.Len(t, contactPush.payload.TitleSubstitutions, 1)
	require.Equal(t, senderPhone, contactPush.payload.TitleSubstitutions[0].GetPhoneNumberToContactName().GetValue())
	require.Len(t, contactPush.users, 1)
	require.Equal(t, e.userB.Value, contactPush.users[0].Value)
	require.Equal(t, chatpb.ChatType_CONTACT_DM, contactPush.payload.ChatMetadata.Type)
	require.Equal(t, e.userA.Value, contactPush.payload.ChatMetadata.SendingUserId.Value)
	require.True(t, proto.Equal(contactMessage, contactPush.payload.ChatMetadata.GetMessage()))
}

// testServer_Reactions_GroupSelfReaction pins self_reactor in a group, where
// an emoji's reactor set outgrows the sample surfaced on its aggregate. The
// viewer reacts first and is then pushed out of that sample by later reactors:
// the flag must still come back true, resolved against the per-reactor records
// rather than inferred from the sample the way a DM's is.
func testServer_Reactions_GroupSelfReaction(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	const emoji = "👍"

	// Enough later reactors to bury the viewer several positions below the
	// surfaced sample, so the assertion doesn't rest on a single boundary case.
	others := make([]model.KeyPair, messaging.MaxSampleReactors+3)
	members := []*commonpb.UserId{e.userA}
	for i := range others {
		userID, keys := e.addUser()
		others[i] = keys
		members = append(members, userID)
	}
	// A member who reacts to nothing: proof the flag isn't simply always set.
	bystander, bystanderKeys := e.addUser()
	members = append(members, bystander)

	chatID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           chatID,
		Type:         chatpb.ChatType_GROUP,
		Members:      members,
		Title:        "Reactions",
		LastActivity: at(1),
	}))

	sent, err := e.sendContentToChat(e.keysA, chatID, textContent("react to me"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	msgID := sent.Message.MessageId

	// The viewer reacts first, so every other reactor is strictly more recent and
	// outranks them in the most-recent-first sample.
	addResp, err := e.addReactionInChat(e.keysA, chatID, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, addResp.Result)
	// The add's own view carries the reactor's entry at the aggregate's version.
	require.NotNil(t, addResp.Reaction.SelfReactor)
	require.Equal(t, e.userA.Value, addResp.Reaction.SelfReactor.UserId.Value)
	require.Equal(t, addResp.Reaction.Version, addResp.Reaction.SelfReactor.Version)
	require.NotNil(t, addResp.Reaction.SelfReactor.ReactedTs)

	for _, keys := range others {
		resp, err := e.addReactionInChat(keys, chatID, msgID, emoji)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AddReactionResponse_OK, resp.Result)
	}

	assertViewerReacted := func(reaction *messagingpb.EmojiReaction) {
		t.Helper()
		require.EqualValues(t, len(others)+1, reaction.Count)
		// The viewer really is absent from the sample — a scan of it would answer
		// false — and the flag is true regardless.
		require.Len(t, reaction.SampleReactors, messaging.MaxSampleReactors)
		for _, reactor := range reaction.SampleReactors {
			require.NotEqual(t, e.userA.Value, reactor.UserId.Value)
		}
		// The entry is the viewer's own reactor row: first to react, so version 1,
		// stamped with the add's time.
		require.NotNil(t, reaction.SelfReactor)
		require.Equal(t, e.userA.Value, reaction.SelfReactor.UserId.Value)
		require.Equal(t, uint64(1), reaction.SelfReactor.Version)
		require.True(t, proto.Equal(addResp.Reaction.SelfReactor.ReactedTs, reaction.SelfReactor.ReactedTs))
	}

	sum, err := e.getReactionSummaryInChat(e.keysA, chatID, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, sum.Result)
	require.Len(t, sum.Summary.Reactions, 1)
	assertViewerReacted(sum.Summary.Reactions[0])

	// The batched read resolves it the same way.
	batch, err := e.getReactionSummariesByIDsInChat(e.keysA, chatID, msgID.Value)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, batch.Result)
	require.Len(t, batch.Summaries, 1)
	require.Len(t, batch.Summaries[0].Reactions, 1)
	assertViewerReacted(batch.Summaries[0].Reactions[0])

	// The same aggregate, read by a member who never reacted.
	bystanderSum, err := e.getReactionSummaryInChat(bystanderKeys, chatID, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, bystanderSum.Result)
	require.Len(t, bystanderSum.Summary.Reactions, 1)
	require.Nil(t, bystanderSum.Summary.Reactions[0].SelfReactor)

	// A reactor who is inside the sample is unaffected by the group path.
	recentSum, err := e.getReactionSummaryInChat(others[len(others)-1], chatID, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, recentSum.Result)
	require.Len(t, recentSum.Summary.Reactions, 1)
	require.NotNil(t, recentSum.Summary.Reactions[0].SelfReactor)
}

func testServer_SendMessage_GroupChatPush(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	// The sender has both a display name and a phone number: a group push must
	// use only the display name.
	const senderPhone = "+15551234567"
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Sender Name"))
	require.NoError(t, profiles.LinkPhoneNumber(e.ctx, e.userA, senderPhone, &commonpb.Hash{Value: make([]byte, 32)}))

	userC, _ := e.addUser()

	chatID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           chatID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB, userC},
		Title:        "Trip Planning",
		LastActivity: at(1),
	}))

	resp, err := e.sendContentToChat(e.keysA, chatID, textContent("group hello"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

	// Every other member receives the message on the event stream — the group
	// broadcast set comes from membership records, not an inline member list.
	e.waitForNewMessage(e.userB, resp.Message.MessageId.Value)
	e.waitForNewMessage(userC, resp.Message.MessageId.Value)

	require.Eventually(t, func() bool {
		return len(e.pusher.snapshot()) >= 1
	}, 5*time.Second, 10*time.Millisecond)
	pushes := e.pusher.snapshot()
	require.Len(t, pushes, 1)

	// Titled by the group, sender named in the body, addressed to every member
	// but the sender — and never the sender's phone number.
	groupPush := pushes[0]
	require.Equal(t, "Trip Planning", groupPush.title)
	require.Equal(t, "Sender Name: group hello", groupPush.body)
	require.Empty(t, groupPush.payload.TitleSubstitutions)
	require.Equal(t, chatpb.ChatType_GROUP, groupPush.payload.ChatMetadata.Type)
	require.Equal(t, e.userA.Value, groupPush.payload.ChatMetadata.SendingUserId.Value)
	require.True(t, proto.Equal(resp.Message, groupPush.payload.ChatMetadata.GetMessage()))
	require.NotContains(t, groupPush.payload.String(), strings.TrimPrefix(senderPhone, "+"))
	recipients := make([][]byte, len(groupPush.users))
	for i, u := range groupPush.users {
		recipients[i] = u.Value
	}
	require.ElementsMatch(t, [][]byte{e.userB.Value, userC.Value}, recipients)

	// An untitled group is pushed under the fallback title.
	untitledID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           untitledID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))
	resp, err = e.sendContentToChat(e.keysA, untitledID, textContent("untitled hello"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

	require.Eventually(t, func() bool {
		return len(e.pusher.snapshot()) >= 2
	}, 5*time.Second, 10*time.Millisecond)
	untitledPush := e.pusher.snapshot()[1]
	require.Equal(t, "Untitled Group", untitledPush.title)
	require.Equal(t, "Sender Name: untitled hello", untitledPush.body)
}

// testServer_SendMessage_GroupPaymentPush: a group cash message pushes its
// receiver a push of their own, addressed to them, and every other member but
// the sender one that names both parties. The receiver's push goes through the
// same pipeline as any page: a muted receiver gets it flagged and unbadged, a
// receiver who blocked the sender gets none, one who archived the group gets
// none, muted or not, until they unarchive, and one who has left gets none.
func testServer_SendMessage_GroupPaymentPush(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Alice"))
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userB, "Bob"))

	userC, _ := e.addUser()

	chatID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           chatID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB, userC},
		Title:        "Trip Planning",
		LastActivity: at(1),
	}))

	amount := "$2.50"
	pay := func() *messagingpb.Message {
		sent, err := e.sender.Send(e.ctx, chatID, e.userA, []*messagingpb.Content{{Type: &messagingpb.Content_Cash{Cash: &messagingpb.CashContent{
			IntentId: &commonpb.IntentId{Value: model.MustGenerateKeyPair().Public()},
			TotalAmount: &commonpb.CryptoPaymentAmount{
				Currency:     "usd",
				NativeAmount: 2.5,
				Quarks:       2_500_000,
				Mint:         &commonpb.PublicKey{Value: ocp_common.CoreMintAccount.PublicKey().ToBytes()},
			},
			Recipient: &messagingpb.CashContent_SingleReceiver{SingleReceiver: e.userB},
		}}}}, generateClientID(), true)
		require.NoError(t, err)
		return sent
	}
	// pushesFor waits for the payment's pushes, want of them, and returns them
	// keyed by body.
	seen := 0
	pushesFor := func(sent *messagingpb.Message, want int) map[string]capturedPush {
		require.Eventually(t, func() bool {
			return len(e.pusher.snapshot()) >= seen+want
		}, 5*time.Second, 10*time.Millisecond)
		// Nothing more arrives for the payment.
		require.Never(t, func() bool {
			return len(e.pusher.snapshot()) > seen+want
		}, 200*time.Millisecond, 20*time.Millisecond)
		pushes := e.pusher.snapshot()[seen:]
		seen += len(pushes)

		byBody := make(map[string]capturedPush, len(pushes))
		for _, p := range pushes {
			require.Equal(t, "Trip Planning", p.title)
			require.True(t, proto.Equal(sent, p.payload.ChatMetadata.GetMessage()))
			byBody[p.body] = p
		}
		require.Len(t, byBody, len(pushes))
		return byBody
	}
	requireUsers := func(p capturedPush, users ...*commonpb.UserId) {
		got := make([][]byte, len(p.users))
		for i, u := range p.users {
			got[i] = u.Value
		}
		want := make([][]byte, len(users))
		for i, u := range users {
			want[i] = u.Value
		}
		require.ElementsMatch(t, want, got)
	}

	// The receiver hears it addressed to them, everyone else names both, and
	// the sender hears nothing.
	sent := pay()
	pushes := pushesFor(sent, 2)
	receiverPush, ok := pushes["Alice sent you "+amount]
	require.True(t, ok)
	requireUsers(receiverPush, e.userB)
	require.True(t, receiverPush.badged)
	require.False(t, receiverPush.payload.ChatMetadata.GetMuted())
	groupPush, ok := pushes["Alice sent Bob "+amount]
	require.True(t, ok)
	requireUsers(groupPush, userC)
	require.True(t, groupPush.badged)

	// A receiver who muted the group gets theirs flagged and unbadged, as any
	// muted member does.
	_, _, err := chats.SetMute(e.ctx, chatID, e.userB, chat.Mute{Forever: true})
	require.NoError(t, err)
	pushes = pushesFor(pay(), 2)
	receiverPush = pushes["Alice sent you "+amount]
	requireUsers(receiverPush, e.userB)
	require.False(t, receiverPush.badged)
	require.True(t, receiverPush.payload.ChatMetadata.GetMuted())
	requireUsers(pushes["Alice sent Bob "+amount], userC)
	_, _, err = chats.ClearMute(e.ctx, chatID, e.userB)
	require.NoError(t, err)

	// A receiver who blocked the sender gets nothing; everyone else still
	// hears of the payment.
	_, err = e.blocklist.Block(e.ctx, e.userB, e.userA, time.Now())
	require.NoError(t, err)
	pushes = pushesFor(pay(), 1)
	requireUsers(pushes["Alice sent Bob "+amount], userC)
	_, err = e.blocklist.Unblock(e.ctx, e.userB, e.userA)
	require.NoError(t, err)

	// A receiver who archived the group gets nothing, flagged or not;
	// everyone else still hears of the payment. Unarchived, they are pushed
	// again.
	c, err := chats.GetChatByID(e.ctx, chatID)
	require.NoError(t, err)
	_, _, err = chats.SetArchived(e.ctx, c, e.userB, true, time.Now())
	require.NoError(t, err)
	pushes = pushesFor(pay(), 1)
	requireUsers(pushes["Alice sent Bob "+amount], userC)
	_, _, err = chats.SetMute(e.ctx, chatID, e.userB, chat.Mute{Forever: true})
	require.NoError(t, err)
	pushes = pushesFor(pay(), 1)
	requireUsers(pushes["Alice sent Bob "+amount], userC)
	_, _, err = chats.ClearMute(e.ctx, chatID, e.userB)
	require.NoError(t, err)
	_, _, err = chats.SetArchived(e.ctx, c, e.userB, false, time.Now())
	require.NoError(t, err)
	pushes = pushesFor(pay(), 2)
	requireUsers(pushes["Alice sent you "+amount], e.userB)
	requireUsers(pushes["Alice sent Bob "+amount], userC)

	// A receiver who has left the group is not pushed into it.
	_, _, err = chats.RemoveGroupMember(e.ctx, chatID, e.userB, false)
	require.NoError(t, err)
	pushes = pushesFor(pay(), 1)
	requireUsers(pushes["Alice sent Bob "+amount], userC)
}

// testServer_SendMessage_GroupMultiPaymentPush: a group cash message paying
// several members pushes each receiver their own part, addressed to them, and
// every other member but the sender one that counts the receivers and names
// none of them. Receivers whose part reads the same share one push. Each
// receiver goes through the same pipeline as any page: one who blocked the
// sender gets none, and one who has left gets none, without costing the
// others theirs.
func testServer_SendMessage_GroupMultiPaymentPush(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Alice"))
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userB, "Bob"))

	userC, _ := e.addUser()
	userD, _ := e.addUser()
	bystander, _ := e.addUser()

	chatID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           chatID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB, userC, userD, bystander},
		Title:        "Trip Planning",
		LastActivity: at(1),
	}))

	// $1.50 to Bob and D, $1.00 to C: $4.00 in all.
	pay := func() *messagingpb.Message {
		sent, err := e.sender.Send(e.ctx, chatID, e.userA, []*messagingpb.Content{{Type: &messagingpb.Content_Cash{Cash: &messagingpb.CashContent{
			IntentId: &commonpb.IntentId{Value: model.MustGenerateKeyPair().Public()},
			TotalAmount: &commonpb.CryptoPaymentAmount{
				Currency:     "usd",
				NativeAmount: 4.0,
				Quarks:       4_000_000,
				Mint:         &commonpb.PublicKey{Value: ocp_common.CoreMintAccount.PublicKey().ToBytes()},
			},
			Recipient: &messagingpb.CashContent_MultiReceiver{MultiReceiver: &messagingpb.CashContent_Payments{
				Items: []*messagingpb.CashContent_Payment{
					{Receiver: e.userB, NativeAmount: 1.5, Quarks: 1_500_000},
					{Receiver: userC, NativeAmount: 1.0, Quarks: 1_000_000},
					{Receiver: userD, NativeAmount: 1.5, Quarks: 1_500_000},
				},
			}},
		}}}}, generateClientID(), true)
		require.NoError(t, err)
		return sent
	}
	// pushesFor waits for the payment's pushes, want of them, and returns them
	// keyed by body.
	seen := 0
	pushesFor := func(sent *messagingpb.Message, want int) map[string]capturedPush {
		require.Eventually(t, func() bool {
			return len(e.pusher.snapshot()) >= seen+want
		}, 5*time.Second, 10*time.Millisecond)
		// Nothing more arrives for the payment.
		require.Never(t, func() bool {
			return len(e.pusher.snapshot()) > seen+want
		}, 200*time.Millisecond, 20*time.Millisecond)
		pushes := e.pusher.snapshot()[seen:]
		seen += len(pushes)

		byBody := make(map[string]capturedPush, len(pushes))
		for _, p := range pushes {
			require.Equal(t, "Trip Planning", p.title)
			require.True(t, proto.Equal(sent, p.payload.ChatMetadata.GetMessage()))
			require.True(t, p.badged)
			byBody[p.body] = p
		}
		require.Len(t, byBody, len(pushes))
		return byBody
	}
	requireUsers := func(p capturedPush, users ...*commonpb.UserId) {
		got := make([][]byte, len(p.users))
		for i, u := range p.users {
			got[i] = u.Value
		}
		want := make([][]byte, len(users))
		for i, u := range users {
			want[i] = u.Value
		}
		require.ElementsMatch(t, want, got)
	}
	requirePush := func(pushes map[string]capturedPush, body string, users ...*commonpb.UserId) {
		p, ok := pushes[body]
		require.True(t, ok, body)
		requireUsers(p, users...)
	}

	// Each receiver hears their own part, the two paid the same in one push;
	// the bystander hears the total and the count, Bob's name included
	// nowhere; the sender hears nothing.
	pushes := pushesFor(pay(), 3)
	requirePush(pushes, "Alice sent you $1.50", e.userB, userD)
	requirePush(pushes, "Alice sent you $1.00", userC)
	requirePush(pushes, "Alice sent $4.00 to 3 people", bystander)

	// A receiver who blocked the sender gets nothing, and the one who shares
	// their part still gets theirs.
	_, err := e.blocklist.Block(e.ctx, e.userB, e.userA, time.Now())
	require.NoError(t, err)
	pushes = pushesFor(pay(), 3)
	requirePush(pushes, "Alice sent you $1.50", userD)
	requirePush(pushes, "Alice sent you $1.00", userC)
	requirePush(pushes, "Alice sent $4.00 to 3 people", bystander)
	_, err = e.blocklist.Unblock(e.ctx, e.userB, e.userA)
	require.NoError(t, err)

	// A receiver who has left the group is not pushed into it, and the count
	// is still of everyone paid.
	_, _, err = chats.RemoveGroupMember(e.ctx, chatID, userC, false)
	require.NoError(t, err)
	pushes = pushesFor(pay(), 2)
	requirePush(pushes, "Alice sent you $1.50", e.userB, userD)
	requirePush(pushes, "Alice sent $4.00 to 3 people", bystander)
}

// testServer_GroupCashMessage: a group payment's cash message is a message
// like a DM's. Only the server writes one, so no client may send cash, naming
// a receiver or not; once written, its payer cannot delete it, members can
// reply and react to it, and a non-member previewing the group sees it whole,
// receiver included, since a payment is public on chain.
func testServer_GroupCashMessage(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	_, strangerKeys := e.addUser()

	chatID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           chatID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		Title:        "Trip Planning",
		CreatorID:    e.userA,
		LastActivity: at(1),
	}))

	cash := func() []*messagingpb.Content {
		return []*messagingpb.Content{{Type: &messagingpb.Content_Cash{Cash: &messagingpb.CashContent{
			IntentId: &commonpb.IntentId{Value: model.MustGenerateKeyPair().Public()},
			TotalAmount: &commonpb.CryptoPaymentAmount{
				Currency:     "usd",
				NativeAmount: 2.5,
				Quarks:       2_500_000,
				Mint:         &commonpb.PublicKey{Value: ocp_common.CoreMintAccount.PublicKey().ToBytes()},
			},
			Recipient: &messagingpb.CashContent_SingleReceiver{SingleReceiver: e.userB},
		}}}}
	}

	clientResp, err := e.sendContentToChat(e.keysA, chatID, cash(), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_DENIED, clientResp.Result)

	sent, err := e.sender.Send(e.ctx, chatID, e.userA, cash(), generateClientID(), true)
	require.NoError(t, err)

	deleted, err := e.deleteMessageInChat(e.keysA, chatID, sent.MessageId, sent.EventSequence)
	require.NoError(t, err)
	require.Equal(t, messagingpb.DeleteMessageResponse_CANNOT_DELETE, deleted.Result)

	reply, err := e.sendContentToChat(e.keysB, chatID, []*messagingpb.Content{{Type: &messagingpb.Content_Reply{Reply: &messagingpb.ReplyContent{
		RepliedMessageId: sent.MessageId,
		Content:          textContent("thanks!"),
	}}}}, generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, reply.Result)

	reacted, err := e.addReactionInChat(e.keysB, chatID, sent.MessageId, "🙏")
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, reacted.Result)

	preview, err := e.getMessagesByIDsInChatWithMode(strangerKeys, chatID, messagingpb.ViewMode_REDACTED, sent.MessageId.Value)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetMessagesResponse_OK, preview.Result)
	require.Len(t, preview.Messages.Messages, 1)
	previewed := preview.Messages.Messages[0]
	require.True(t, proto.Equal(sent.Content[0], previewed.Content[0]))
	require.True(t, proto.Equal(e.userB, previewed.Content[0].GetCash().GetSingleReceiver()))
}

func testServer_SendMessage_SuppressedForBlockedSender(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	// A display name is what a DM push renders, so its presence rules out a
	// missing-name early return as the reason no push is sent.
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Sender Name"))

	// The push path recovers the chat type from the canonical DM derivation, so
	// the chat must live at its derived ID (unlike the env's default random-ID chat).
	chatID := chat.MustDeriveDmChatID(chatpb.ChatType_DM, e.userA, e.userB)
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           chatID,
		Type:         chatpb.ChatType_DM,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))

	// userB blocks userA: userB must no longer be pushed for userA's messages.
	added, err := e.blocklist.Block(e.ctx, e.userB, e.userA, time.Now())
	require.NoError(t, err)
	require.True(t, added)

	resp, err := e.sendContentToChat(e.keysA, chatID, encryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

	// The message still reaches userB on the event stream — only the push is
	// suppressed.
	e.waitForNewMessage(e.userB, resp.Message.MessageId.Value)

	// No push is ever emitted while the block stands. The window gives the
	// asynchronous push path ample room to (not) fire.
	require.Never(t, func() bool {
		return len(e.pusher.snapshot()) > 0
	}, 500*time.Millisecond, 20*time.Millisecond)

	// Unblocking restores pushes: an identical send now reaches userB, proving the
	// suppression was the block and not some unrelated gate.
	removed, err := e.blocklist.Unblock(e.ctx, e.userB, e.userA)
	require.NoError(t, err)
	require.True(t, removed)

	resp, err = e.sendContentToChat(e.keysA, chatID, encryptedContent(2), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

	require.Eventually(t, func() bool {
		return len(e.pusher.snapshot()) >= 1
	}, 5*time.Second, 10*time.Millisecond)
	pushes := e.pusher.snapshot()
	require.Len(t, pushes, 1)
	require.True(t, proto.Equal(resp.Message, pushes[0].payload.ChatMetadata.GetMessage()))
	require.Len(t, pushes[0].users, 1)
	require.Equal(t, e.userB.Value, pushes[0].users[0].Value)
}

// testServer_SendMessage_GroupPushPaged walks a group's roster in pages of
// two and checks the pipeline holds across page boundaries: the sender, a
// member who blocked the sender, a departed member with a mute still
// recorded and a muted non-member are all left out; the one muted member
// lands in a flagged, unbadged batch; every other member gets the badged
// push; and no page ever carries more than its size. The same scenario runs
// under both mute shapes — the whole set read once, and the per-page key
// range — which must agree, and with pages sent one at a time as well as
// concurrently (the default).
func testServer_SendMessage_GroupPushPaged(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	for _, tc := range []struct {
		name string
		opts []messaging.SenderOption
	}{
		{name: "muted set read whole", opts: []messaging.SenderOption{messaging.WithPushPageSize(2)}},
		{name: "muted set read per page", opts: []messaging.SenderOption{messaging.WithPushPageSize(2), messaging.WithPushMutedWholeSetCap(0)}},
		{name: "pages sent one at a time", opts: []messaging.SenderOption{messaging.WithPushPageSize(2), messaging.WithPushPageConcurrency(1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newServerEnv(t, badges, blocklists, chats, messages, profiles, tc.opts...)
			require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Sender Name"))

			// Seven members: the sender and six others, so a page of two walks
			// four pages whatever order the IDs sort in.
			var others []*commonpb.UserId
			for range 6 {
				user, _ := e.addUser()
				others = append(others, user)
			}
			blocker, mutedMember, departed := others[0], others[1], others[2]
			plain := others[3:]

			groupID := chat.MustGenerateGroupChatID()
			require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
				ID:           groupID,
				Type:         chatpb.ChatType_GROUP,
				Members:      append([]*commonpb.UserId{e.userA}, others...),
				Title:        "Paged",
				LastActivity: at(1),
			}))

			added, err := blocklists.Block(e.ctx, blocker, e.userA, time.Now())
			require.NoError(t, err)
			require.True(t, added)
			_, _, err = chats.SetMute(e.ctx, groupID, mutedMember, chat.Mute{Forever: true})
			require.NoError(t, err)
			// A mute recorded by someone who then left the group (the store
			// alone, so nothing clears it) and one by a user who was never a
			// member both sit in the chat's mute range and must not become
			// recipients.
			_, _, err = chats.SetMute(e.ctx, groupID, departed, chat.Mute{Forever: true})
			require.NoError(t, err)
			changed, _, err := chats.RemoveGroupMember(e.ctx, groupID, departed, false)
			require.NoError(t, err)
			require.True(t, changed)
			_, _, err = chats.SetMute(e.ctx, groupID, model.MustGenerateUserID(), chat.Mute{Forever: true})
			require.NoError(t, err)

			resp, err := e.sendContentToChat(e.keysA, groupID, textContent("paged hello"), generateClientID())
			require.NoError(t, err)
			require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

			// The walk is asynchronous and its page count depends on where the
			// excluded users fall, so wait for the audience rather than a
			// number of pushes.
			audience := func() (unmuted, muted [][]byte) {
				for _, p := range e.pusher.snapshot() {
					for _, u := range p.users {
						if p.payload.ChatMetadata.Muted {
							muted = append(muted, u.Value)
						} else {
							unmuted = append(unmuted, u.Value)
						}
					}
				}
				return unmuted, muted
			}
			require.Eventually(t, func() bool {
				unmuted, muted := audience()
				return len(unmuted) == len(plain) && len(muted) == 1
			}, 5*time.Second, 10*time.Millisecond)
			unmuted, muted := audience()
			wantUnmuted := make([][]byte, len(plain))
			for i, u := range plain {
				wantUnmuted[i] = u.Value
			}
			require.ElementsMatch(t, wantUnmuted, unmuted)
			require.Equal(t, [][]byte{mutedMember.Value}, muted)

			// Every push is one page's half: at most the page size, rendered
			// identically, badged only for the unmuted.
			for _, p := range e.pusher.snapshot() {
				require.LessOrEqual(t, len(p.users), 2)
				require.Equal(t, "Paged", p.title)
				require.Equal(t, "Sender Name: paged hello", p.body)
				require.Equal(t, !p.payload.ChatMetadata.Muted, p.badged)
				require.True(t, proto.Equal(resp.Message, p.payload.ChatMetadata.GetMessage()))
			}
		})
	}
}

// testServer_SendMessage_GroupPushPagesConcurrent holds every send open at
// the pusher and checks a walk keeps exactly its concurrency in pages in
// flight: with pages of one member and two slots, two sends are in flight
// and the third waits, and once released every page still lands.
func testServer_SendMessage_GroupPushPagesConcurrent(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles, messaging.WithPushPageSize(1), messaging.WithPushPageConcurrency(2))
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Sender Name"))

	var others []*commonpb.UserId
	for range 5 {
		user, _ := e.addUser()
		others = append(others, user)
	}
	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      append([]*commonpb.UserId{e.userA}, others...),
		Title:        "Concurrent",
		LastActivity: at(1),
	}))

	hold := make(chan struct{})
	e.pusher.hold = hold

	resp, err := e.sendContentToChat(e.keysA, groupID, textContent("concurrent hello"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

	require.Eventually(t, func() bool {
		current, _ := e.pusher.inFlightCounts()
		return current == 2
	}, 5*time.Second, 10*time.Millisecond)
	// The third page has been read but is waiting on a slot: nothing joins
	// the two already in flight while they are held.
	require.Never(t, func() bool {
		current, _ := e.pusher.inFlightCounts()
		return current > 2
	}, 200*time.Millisecond, 10*time.Millisecond)

	close(hold)

	require.Eventually(t, func() bool {
		return len(e.pusher.snapshot()) == len(others)
	}, 5*time.Second, 10*time.Millisecond)
	_, most := e.pusher.inFlightCounts()
	require.Equal(t, 2, most)

	var recipients [][]byte
	for _, p := range e.pusher.snapshot() {
		require.Len(t, p.users, 1)
		require.Equal(t, "Concurrent", p.title)
		recipients = append(recipients, p.users[0].Value)
	}
	want := make([][]byte, len(others))
	for i, u := range others {
		want[i] = u.Value
	}
	require.ElementsMatch(t, want, recipients)
}

// testServer_SendMessage_MutedRecipientsFlagged sends into a DM and a group
// where some recipients have the chat muted: muted ones get the push in a
// batch of their own, flagged and without a badge (which the FCM pusher then
// delivers to Android devices only), while a mute that has lapsed counts for
// nothing.
func testServer_SendMessage_MutedRecipientsFlagged(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Sender Name"))

	waitForPushes := func(n int) []capturedPush {
		require.Eventually(t, func() bool {
			return len(e.pusher.snapshot()) >= n
		}, 5*time.Second, 10*time.Millisecond)
		pushes := e.pusher.snapshot()
		require.Len(t, pushes, n)
		return pushes
	}
	userValues := func(users []*commonpb.UserId) [][]byte {
		out := make([][]byte, len(users))
		for i, u := range users {
			out[i] = u.Value
		}
		return out
	}

	// A DM whose recipient has it muted: one push, flagged, unbadged.
	dmID := chat.MustDeriveDmChatID(chatpb.ChatType_DM, e.userA, e.userB)
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           dmID,
		Type:         chatpb.ChatType_DM,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))
	_, _, err := chats.SetMute(e.ctx, dmID, e.userB, chat.Mute{Forever: true})
	require.NoError(t, err)

	resp, err := e.sendContentToChat(e.keysA, dmID, encryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

	pushes := waitForPushes(1)
	require.Equal(t, [][]byte{e.userB.Value}, userValues(pushes[0].users))
	require.True(t, pushes[0].payload.ChatMetadata.Muted)
	require.False(t, pushes[0].badged)
	require.True(t, proto.Equal(resp.Message, pushes[0].payload.ChatMetadata.GetMessage()))

	// A group with one muted member: two pushes, one per half, with the same
	// message in each and only the muted half flagged.
	userC, _ := e.addUser()
	userD, _ := e.addUser()
	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB, userC, userD},
		Title:        "Mixed",
		LastActivity: at(1),
	}))
	_, _, err = chats.SetMute(e.ctx, groupID, userC, chat.Mute{Until: time.Now().Add(time.Hour)})
	require.NoError(t, err)

	resp, err = e.sendContentToChat(e.keysA, groupID, textContent("group hello"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

	pushes = waitForPushes(3)
	var unmuted, muted *capturedPush
	for i := range pushes[1:] {
		p := &pushes[1+i]
		if p.payload.ChatMetadata.Muted {
			muted = p
		} else {
			unmuted = p
		}
	}
	require.NotNil(t, unmuted)
	require.NotNil(t, muted)
	require.ElementsMatch(t, [][]byte{e.userB.Value, userD.Value}, userValues(unmuted.users))
	require.True(t, unmuted.badged)
	require.Equal(t, [][]byte{userC.Value}, userValues(muted.users))
	require.False(t, muted.badged)
	require.Equal(t, unmuted.title, muted.title)
	require.Equal(t, unmuted.body, muted.body)
	require.True(t, proto.Equal(resp.Message, muted.payload.ChatMetadata.GetMessage()))
	// The flag is set on a copy: the unmuted payload is untouched.
	require.False(t, unmuted.payload.ChatMetadata.Muted)

	// A lapsed mute is no mute: the recipient is in the plain batch.
	lapsedID := chat.MustDeriveDmChatID(chatpb.ChatType_CONTACT_DM, e.userA, e.userB)
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           lapsedID,
		Type:         chatpb.ChatType_CONTACT_DM,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))
	require.NoError(t, profiles.LinkPhoneNumber(e.ctx, e.userA, "+15551234567", &commonpb.Hash{Value: make([]byte, 32)}))
	_, _, err = chats.SetMute(e.ctx, lapsedID, e.userB, chat.Mute{Until: at(1)})
	require.NoError(t, err)

	resp, err = e.sendContentToChat(e.keysA, lapsedID, encryptedContent(2), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)

	pushes = waitForPushes(4)
	require.Equal(t, [][]byte{e.userB.Value}, userValues(pushes[3].users))
	require.False(t, pushes[3].payload.ChatMetadata.Muted)
	require.True(t, pushes[3].badged)
}

// testServer_SendMessage_ArchivedGroupMembersNotPushed walks a group's roster
// in pages of two, where some members have archived the group: an archived
// member gets no push at all, neither the badged one nor, when they have
// also muted the group, the flagged one, and their badge does not move,
// while every other member is pushed as usual on whichever page they fall.
// Unarchiving restores their pushes, subject to the mute. It runs under both
// mute shapes, which must agree.
func testServer_SendMessage_ArchivedGroupMembersNotPushed(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	for _, tc := range []struct {
		name string
		opts []messaging.SenderOption
	}{
		{name: "muted set read whole", opts: []messaging.SenderOption{messaging.WithPushPageSize(2)}},
		{name: "muted set read per page", opts: []messaging.SenderOption{messaging.WithPushPageSize(2), messaging.WithPushMutedWholeSetCap(0)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newServerEnv(t, badges, blocklists, chats, messages, profiles, tc.opts...)
			e.pusher.setResolveBadges()
			require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Sender Name"))

			// Seven others, so a page of two walks four pages or more
			// whatever order the IDs sort in.
			var others []*commonpb.UserId
			for range 7 {
				user, _ := e.addUser()
				others = append(others, user)
			}
			archived, archivedMuted, muted := others[0], others[1], others[2]
			plain := others[3:]

			groupID := chat.MustGenerateGroupChatID()
			require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
				ID:           groupID,
				Type:         chatpb.ChatType_GROUP,
				Members:      append([]*commonpb.UserId{e.userA}, others...),
				Title:        "Archived",
				LastActivity: at(1),
			}))
			c, err := chats.GetChatByID(e.ctx, groupID)
			require.NoError(t, err)
			setArchived := func(userID *commonpb.UserId, archive bool) {
				_, changed, err := chats.SetArchived(e.ctx, c, userID, archive, time.Now())
				require.NoError(t, err)
				require.True(t, changed)
			}
			setArchived(archived, true)
			setArchived(archivedMuted, true)
			for _, userID := range []*commonpb.UserId{archivedMuted, muted} {
				_, _, err = chats.SetMute(e.ctx, groupID, userID, chat.Mute{Forever: true})
				require.NoError(t, err)
			}

			// audience waits for a message's pushes, want of them in each
			// half, and returns who each half reached.
			audience := func(sent *messagingpb.Message, wantUnmuted, wantMuted int) (unmuted, muted [][]byte) {
				collect := func() (unmuted, muted [][]byte) {
					for _, p := range e.pusher.snapshot() {
						if p.payload.ChatMetadata.GetMessage().GetMessageId().GetValue() != sent.MessageId.Value {
							continue
						}
						require.LessOrEqual(t, len(p.users), 2)
						require.Equal(t, !p.payload.ChatMetadata.Muted, p.badged)
						for _, u := range p.users {
							if p.payload.ChatMetadata.Muted {
								muted = append(muted, u.Value)
							} else {
								unmuted = append(unmuted, u.Value)
							}
						}
					}
					return unmuted, muted
				}
				require.Eventually(t, func() bool {
					unmuted, muted := collect()
					return len(unmuted) >= wantUnmuted && len(muted) >= wantMuted
				}, 5*time.Second, 10*time.Millisecond)
				// Nothing more arrives for the message.
				require.Never(t, func() bool {
					unmuted, muted := collect()
					return len(unmuted) > wantUnmuted || len(muted) > wantMuted
				}, 300*time.Millisecond, 20*time.Millisecond)
				return collect()
			}
			values := func(users ...*commonpb.UserId) [][]byte {
				out := make([][]byte, len(users))
				for i, u := range users {
					out[i] = u.Value
				}
				return out
			}
			badgeOf := func(userID *commonpb.UserId) uint64 {
				t.Helper()
				count, err := badges.Get(e.ctx, userID)
				require.NoError(t, err)
				return count
			}

			// The archived members hear nothing, the muted one alone gets the
			// flagged copy, and every plain member the badged push.
			resp, err := e.sendContentToChat(e.keysA, groupID, textContent("first"), generateClientID())
			require.NoError(t, err)
			require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)
			unmutedTo, mutedTo := audience(resp.Message, len(plain), 1)
			require.ElementsMatch(t, values(plain...), unmutedTo)
			require.Equal(t, values(muted), mutedTo)
			require.Zero(t, badgeOf(archived))
			require.Zero(t, badgeOf(archivedMuted))
			require.Zero(t, badgeOf(muted))
			for _, userID := range plain {
				require.EqualValues(t, 1, badgeOf(userID))
			}

			// Unarchived, they are pushed again: the unmuted one badged, the
			// muted one flagged, as any member.
			setArchived(archived, false)
			setArchived(archivedMuted, false)
			resp, err = e.sendContentToChat(e.keysA, groupID, textContent("second"), generateClientID())
			require.NoError(t, err)
			require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)
			unmutedTo, mutedTo = audience(resp.Message, len(plain)+1, 2)
			require.ElementsMatch(t, values(append([]*commonpb.UserId{archived}, plain...)...), unmutedTo)
			require.ElementsMatch(t, values(muted, archivedMuted), mutedTo)
			require.EqualValues(t, 1, badgeOf(archived))
			require.Zero(t, badgeOf(archivedMuted))
			for _, userID := range plain {
				require.EqualValues(t, 2, badgeOf(userID))
			}
		})
	}
}

// testServer_SendMessage_ArchivedDmRecipientNotPushed sends into a DM whose
// recipient has archived it: no push reaches them and their badge does not
// move, nor the flagged copy once they have muted it too. Unarchiving
// restores the push, flagged while the mute stands and badged once it is
// cleared.
func testServer_SendMessage_ArchivedDmRecipientNotPushed(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	e.pusher.setResolveBadges()
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Sender Name"))

	dmID := chat.MustDeriveDmChatID(chatpb.ChatType_DM, e.userA, e.userB)
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           dmID,
		Type:         chatpb.ChatType_DM,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))
	c, err := chats.GetChatByID(e.ctx, dmID)
	require.NoError(t, err)
	_, changed, err := chats.SetArchived(e.ctx, c, e.userB, true, time.Now())
	require.NoError(t, err)
	require.True(t, changed)

	send := func(ciphertext byte) {
		t.Helper()
		resp, err := e.sendContentToChat(e.keysA, dmID, encryptedContent(ciphertext), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)
	}
	requireNoPush := func() {
		t.Helper()
		require.Never(t, func() bool {
			return len(e.pusher.snapshot()) > 0
		}, 500*time.Millisecond, 20*time.Millisecond)
	}
	badgeOfB := func() uint64 {
		t.Helper()
		count, err := badges.Get(e.ctx, e.userB)
		require.NoError(t, err)
		return count
	}

	send(1)
	requireNoPush()
	require.Zero(t, badgeOfB())

	// Muted as well as archived: not even the flagged copy.
	_, _, err = chats.SetMute(e.ctx, dmID, e.userB, chat.Mute{Forever: true})
	require.NoError(t, err)
	send(2)
	requireNoPush()

	// Unarchived, the mute decides again: the flagged copy, unbadged.
	_, changed, err = chats.SetArchived(e.ctx, c, e.userB, false, time.Now())
	require.NoError(t, err)
	require.True(t, changed)
	send(3)
	require.Eventually(t, func() bool {
		return len(e.pusher.snapshot()) == 1
	}, 5*time.Second, 10*time.Millisecond)
	pushes := e.pusher.snapshot()
	require.Len(t, pushes[0].users, 1)
	require.Equal(t, e.userB.Value, pushes[0].users[0].Value)
	require.True(t, pushes[0].payload.ChatMetadata.Muted)
	require.False(t, pushes[0].badged)

	// And with the mute cleared, the badged push.
	_, _, err = chats.ClearMute(e.ctx, dmID, e.userB)
	require.NoError(t, err)
	send(4)
	require.Eventually(t, func() bool {
		return len(e.pusher.snapshot()) == 2
	}, 5*time.Second, 10*time.Millisecond)
	pushes = e.pusher.snapshot()
	require.Equal(t, e.userB.Value, pushes[1].users[0].Value)
	require.False(t, pushes[1].payload.ChatMetadata.Muted)
	require.True(t, pushes[1].badged)
	require.EqualValues(t, 1, badgeOfB())
}

// failingViewerStatesStore is a chat store whose GetViewerStatesForUsers
// always fails, for the push fan-out's reads of who has archived a DM or a
// group cash message's receivers.
type failingViewerStatesStore struct {
	chat.Store
}

func (failingViewerStatesStore) GetViewerStatesForUsers(context.Context, *commonpb.ChatId, []*commonpb.UserId) (map[string]chat.ViewerState, error) {
	return nil, errors.New("viewer states unavailable")
}

// testServer_SendMessage_ArchiveReadFailsOpen pins that a failed read of who
// has archived a chat sends the push anyway: a DM recipient and a group cash
// message's receiver who have both archived are pushed as though they had
// not, when the server cannot read their states.
func testServer_SendMessage_ArchiveReadFailsOpen(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, failingViewerStatesStore{Store: chats}, messages, profiles)
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userA, "Alice"))
	require.NoError(t, profiles.SetDisplayName(e.ctx, e.userB, "Bob"))

	dmID := chat.MustDeriveDmChatID(chatpb.ChatType_DM, e.userA, e.userB)
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           dmID,
		Type:         chatpb.ChatType_DM,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		LastActivity: at(1),
	}))
	dm, err := chats.GetChatByID(e.ctx, dmID)
	require.NoError(t, err)
	_, _, err = chats.SetArchived(e.ctx, dm, e.userB, true, time.Now())
	require.NoError(t, err)

	resp, err := e.sendContentToChat(e.keysA, dmID, encryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, resp.Result)
	require.Eventually(t, func() bool {
		return len(e.pusher.snapshot()) == 1
	}, 5*time.Second, 10*time.Millisecond)
	pushes := e.pusher.snapshot()
	require.Len(t, pushes[0].users, 1)
	require.Equal(t, e.userB.Value, pushes[0].users[0].Value)
	require.True(t, pushes[0].badged)

	// A group payment to a receiver who archived the group: the receiver's
	// own push goes out on the failed read. The walk's own pages still drop
	// them, as they read the archive with the roster, and the other member
	// is pushed as usual.
	userC, _ := e.addUser()
	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB, userC},
		Title:        "Trip Planning",
		LastActivity: at(1),
	}))
	group, err := chats.GetChatByID(e.ctx, groupID)
	require.NoError(t, err)
	_, _, err = chats.SetArchived(e.ctx, group, e.userB, true, time.Now())
	require.NoError(t, err)

	_, err = e.sender.Send(e.ctx, groupID, e.userA, []*messagingpb.Content{{Type: &messagingpb.Content_Cash{Cash: &messagingpb.CashContent{
		IntentId: &commonpb.IntentId{Value: model.MustGenerateKeyPair().Public()},
		TotalAmount: &commonpb.CryptoPaymentAmount{
			Currency:     "usd",
			NativeAmount: 2.5,
			Quarks:       2_500_000,
			Mint:         &commonpb.PublicKey{Value: ocp_common.CoreMintAccount.PublicKey().ToBytes()},
		},
		Recipient: &messagingpb.CashContent_SingleReceiver{SingleReceiver: e.userB},
	}}}}, generateClientID(), true)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return len(e.pusher.snapshot()) == 3
	}, 5*time.Second, 10*time.Millisecond)
	amount := "$2.50"
	byBody := make(map[string][]byte)
	for _, p := range e.pusher.snapshot()[1:] {
		require.Len(t, p.users, 1)
		byBody[p.body] = p.users[0].Value
	}
	require.Equal(t, e.userB.Value, byBody["Alice sent you "+amount])
	require.Equal(t, userC.Value, byBody["Alice sent Bob "+amount])
}

// testServer_Reactions_OnMessageReads pins that a read of the Messaging
// service carries each message's reactions (Message.reactions): GetMessage,
// GetMessages by page and by ID, and GetDelta each attach, for the viewer, the
// very summary GetReactionSummaries answers them for that message, and an
// empty one for a message no one reacts to. It holds in a DM and in a group,
// where a member's own reaction is found past the sample; for a non-member
// reading a public group, who has none of their own; and on a redacted read,
// whose placeholder carries the same reactions the full message does.
func testServer_Reactions_OnMessageReads(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)

	// requireReads reads the chat's three messages every way the service
	// offers, as the viewer and under the mode, and requires each copy to
	// carry what GetReactionSummaries answers the same viewer. It returns
	// those summaries by message ID.
	requireReads := func(name string, keys model.KeyPair, chatID *commonpb.ChatId, mode messagingpb.ViewMode) map[uint64]*messagingpb.ReactionSummary {
		t.Helper()
		summaries, err := e.getReactionSummariesByIDsInChat(keys, chatID, 1, 2, 3)
		require.NoError(t, err, name)
		require.Equal(t, messagingpb.GetReactionSummariesResponse_OK, summaries.Result, name)
		require.Len(t, summaries.Summaries, 3, name)
		want := make(map[uint64]*messagingpb.ReactionSummary)
		for _, summary := range summaries.Summaries {
			want[summary.MessageId.Value] = summary
		}

		requireCarried := func(read string, msgs []*messagingpb.Message) {
			t.Helper()
			require.Equal(t, []uint64{1, 2, 3}, protoMessageIDs(msgs), "%s: %s", name, read)
			for _, msg := range msgs {
				require.NotNil(t, msg.Reactions, "%s: %s: message %d", name, read, msg.MessageId.Value)
				require.True(t, proto.Equal(want[msg.MessageId.Value], msg.Reactions), "%s: %s: message %d carries %v, want %v", name, read, msg.MessageId.Value, msg.Reactions, want[msg.MessageId.Value])
				require.Equal(t, mode == messagingpb.ViewMode_REDACTED, msg.Redacted, "%s: %s: message %d", name, read, msg.MessageId.Value)
			}
		}

		var single []*messagingpb.Message
		for id := uint64(1); id <= 3; id++ {
			resp, err := e.getMessageInChatWithMode(keys, chatID, &messagingpb.MessageId{Value: id}, mode)
			require.NoError(t, err, name)
			require.Equal(t, messagingpb.GetMessageResponse_OK, resp.Result, name)
			single = append(single, resp.Message)
		}
		requireCarried("GetMessage", single)

		page, err := e.getMessagesByOptionsInChatWithMode(keys, chatID, &commonpb.QueryOptions{}, mode)
		require.NoError(t, err, name)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, page.Result, name)
		requireCarried("GetMessages by page", page.Messages.Messages)

		byID, err := e.getMessagesByIDsInChatWithMode(keys, chatID, mode, 1, 2, 3)
		require.NoError(t, err, name)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, byID.Result, name)
		requireCarried("GetMessages by ID", byID.Messages.Messages)

		delta, err := e.getDeltaInChatWithMode(keys, chatID, 0, mode)
		require.NoError(t, err, name)
		deltaMsgs, _, _ := collectDelta(delta)
		requireCarried("GetDelta", deltaMsgs)

		return want
	}

	// The DM: B reacts to the first message, both react to the third, no one
	// to the second.
	for i := 0; i < 3; i++ {
		sent, err := e.sendEncrypted(e.keysA, generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
		// A send's response is not a read, and says nothing of reactions.
		require.Nil(t, sent.Message.Reactions)
	}
	for _, add := range []struct {
		keys  model.KeyPair
		id    uint64
		emoji string
	}{{e.keysB, 1, "👍"}, {e.keysA, 3, "🔥"}, {e.keysB, 3, "🔥"}, {e.keysB, 3, "👍"}} {
		resp, err := e.addReaction(add.keys, &messagingpb.MessageId{Value: add.id}, add.emoji)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AddReactionResponse_OK, resp.Result)
	}

	asA := requireReads("dm as A", e.keysA, e.chatID, messagingpb.ViewMode_FULL)
	require.Len(t, asA[1].Reactions, 1)
	require.EqualValues(t, 1, asA[1].Reactions[0].Count)
	require.Nil(t, asA[1].Reactions[0].SelfReactor, "A does not react to the first message")
	require.Equal(t, uint64(2), asA[2].MessageId.Value)
	require.Empty(t, asA[2].Reactions, "no one reacts to the second message")
	require.Len(t, asA[3].Reactions, 2)

	asB := requireReads("dm as B", e.keysB, e.chatID, messagingpb.ViewMode_FULL)
	require.NotNil(t, asB[1].Reactions[0].SelfReactor, "B reacts to the first message")
	require.Equal(t, e.userB.Value, asB[1].Reactions[0].SelfReactor.UserId.Value)

	requireReads("dm as B, redacted", e.keysB, e.chatID, messagingpb.ViewMode_REDACTED)

	// A public group: A reacts to the first message and is then buried under
	// more reactors than the sample holds, so A's own reaction is found only
	// by the per-viewer read.
	others := make([]model.KeyPair, messaging.MaxSampleReactors+1)
	members := []*commonpb.UserId{e.userA, e.userB}
	for i := range others {
		userID, keys := e.addUser()
		others[i] = keys
		members = append(members, userID)
	}
	_, strangerKeys := e.addUser()

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      members,
		Title:        "Reactions on reads",
		LastActivity: at(1),
	}))
	for i := 0; i < 3; i++ {
		sent, err := e.sendContentToChat(e.keysB, groupID, textContent("react to me"), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	}
	first := &messagingpb.MessageId{Value: 1}
	for _, keys := range append([]model.KeyPair{e.keysA}, others...) {
		resp, err := e.addReactionInChat(keys, groupID, first, "👍")
		require.NoError(t, err)
		require.Equal(t, messagingpb.AddReactionResponse_OK, resp.Result)
	}

	requireBuried := func(name string, summaries map[uint64]*messagingpb.ReactionSummary, wantSelf bool) {
		t.Helper()
		require.Len(t, summaries[1].Reactions, 1, name)
		reaction := summaries[1].Reactions[0]
		require.EqualValues(t, len(others)+1, reaction.Count, name)
		for _, reactor := range reaction.SampleReactors {
			require.NotEqual(t, e.userA.Value, reactor.UserId.Value, name)
		}
		if wantSelf {
			require.NotNil(t, reaction.SelfReactor, name)
			require.Equal(t, e.userA.Value, reaction.SelfReactor.UserId.Value, name)
		} else {
			require.Nil(t, reaction.SelfReactor, name)
		}
		require.Empty(t, summaries[2].Reactions, name)
		require.Empty(t, summaries[3].Reactions, name)
	}
	requireBuried("group as A", requireReads("group as A", e.keysA, groupID, messagingpb.ViewMode_FULL), true)
	requireBuried("group as A, redacted", requireReads("group as A, redacted", e.keysA, groupID, messagingpb.ViewMode_REDACTED), true)
	requireBuried("group as B", requireReads("group as B", e.keysB, groupID, messagingpb.ViewMode_FULL), false)

	// A non-member reads the group in full, as its rules (none) allow, and
	// redacted; neither view has a reaction of their own to mark.
	requireBuried("group as a stranger", requireReads("group as a stranger", strangerKeys, groupID, messagingpb.ViewMode_FULL), false)
	requireBuried("group as a stranger, redacted", requireReads("group as a stranger, redacted", strangerKeys, groupID, messagingpb.ViewMode_REDACTED), false)
}

// testServer_Reactions_OnMessageReads_Unavailable pins that a read whose
// reactions cannot be read still answers with its messages, none of them
// carrying reactions: unset, which says nothing, never an empty summary,
// which would say no one reacts. It is all or nothing, so aggregates are
// never served when the viewer's own reactions could not be resolved.
func testServer_Reactions_OnMessageReads_Unavailable(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	failing := &failingReactions{Store: messages}
	e := newServerEnv(t, badges, blocklists, chats, failing, profiles)

	groupID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           groupID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		Title:        "Reactions unavailable",
		LastActivity: at(1),
	}))
	for i := 0; i < 2; i++ {
		sent, err := e.sendContentToChat(e.keysA, groupID, textContent("react to me"), generateClientID())
		require.NoError(t, err)
		require.Equal(t, messagingpb.SendMessageResponse_OK, sent.Result)
	}
	resp, err := e.addReactionInChat(e.keysB, groupID, &messagingpb.MessageId{Value: 1}, "👍")
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, resp.Result)

	// read reads the group's two messages every way the service offers and
	// returns every copy.
	read := func() []*messagingpb.Message {
		t.Helper()
		var out []*messagingpb.Message
		single, err := e.getMessageInChat(e.keysB, groupID, &messagingpb.MessageId{Value: 1})
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessageResponse_OK, single.Result)
		out = append(out, single.Message)

		page, err := e.getMessagesByOptionsInChat(e.keysB, groupID, &commonpb.QueryOptions{})
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetMessagesResponse_OK, page.Result)
		require.Len(t, page.Messages.Messages, 2)
		out = append(out, page.Messages.Messages...)

		delta, err := e.getDeltaInChat(e.keysB, groupID, 0)
		require.NoError(t, err)
		deltaMsgs, _, _ := collectDelta(delta)
		require.Len(t, deltaMsgs, 2)
		return append(out, deltaMsgs...)
	}

	for _, msg := range read() {
		require.NotNil(t, msg.Reactions, "message %d", msg.MessageId.Value)
	}

	// The aggregates cannot be read.
	failing.summaries.Store(true)
	for _, msg := range read() {
		require.Nil(t, msg.Reactions, "message %d", msg.MessageId.Value)
		require.NotEmpty(t, msg.Content, "message %d", msg.MessageId.Value)
	}
	failing.summaries.Store(false)

	// The aggregates can, the viewer's own reactions cannot: no message
	// carries any, not even the one no one reacts to.
	failing.self.Store(true)
	for _, msg := range read() {
		require.Nil(t, msg.Reactions, "message %d", msg.MessageId.Value)
	}
	failing.self.Store(false)

	for _, msg := range read() {
		require.NotNil(t, msg.Reactions, "message %d", msg.MessageId.Value)
	}
}

// failingReactions is a messaging.Store whose reaction reads behind a message
// read can be made to fail: the aggregates (GetReactionSummariesByRefs), or
// a group viewer's own reactions (GetSelfReactions).
type failingReactions struct {
	messaging.Store

	summaries atomic.Bool
	self      atomic.Bool
}

func (f *failingReactions) GetReactionSummariesByRefs(ctx context.Context, chatID *commonpb.ChatId, messageIDs []*messagingpb.MessageId) ([]*messaging.ReactionSummary, error) {
	if f.summaries.Load() {
		return nil, errors.New("reaction summaries unavailable")
	}
	return f.Store.GetReactionSummariesByRefs(ctx, chatID, messageIDs)
}

func (f *failingReactions) GetSelfReactions(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, messageIDs []*messagingpb.MessageId) ([]messaging.SelfReaction, error) {
	if f.self.Load() {
		return nil, errors.New("self reactions unavailable")
	}
	return f.Store.GetSelfReactions(ctx, chatID, userID, messageIDs)
}

// testServer_Reactions_RemoveBoosted pins that a boosted reaction is
// permanent at the RPC: removing it is CANNOT_REMOVE_BOOSTED, nothing moves,
// and the same user's other, plain reaction is still removable.
func testServer_Reactions_RemoveBoosted(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const fire, thumbsUp = "🔥", "👍"

	// A group (a DM's boosts are pinned by testServer_Reactions_BoostDm).
	chatID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           chatID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		Title:        "Boosts",
		LastActivity: at(1),
	}))

	m, err := e.sendContentToChat(e.keysA, chatID, textContent("boosted"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, m.Result)
	msgID := m.Message.MessageId

	// B reacts with both; the 🔥 is then boosted, which no RPC does, so it is
	// recorded through the store as the payment task will.
	for _, emoji := range []string{fire, thumbsUp} {
		added, err := e.addReactionInChat(e.keysB, chatID, msgID, emoji)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AddReactionResponse_OK, added.Result)
	}
	_, credited, _, err := messages.AddBoost(e.ctx, chatID, msgID, e.userB, fire, boostInput(1_000_000, time.Now()))
	require.NoError(t, err)
	require.True(t, credited)

	removed, err := e.removeReactionInChat(e.keysB, chatID, msgID, fire)
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_CANNOT_REMOVE_BOOSTED, removed.Result)
	require.Nil(t, removed.Reaction)

	summary, err := e.getReactionSummaryInChat(e.keysB, chatID, msgID)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, summary.Result)
	require.Len(t, summary.Summary.Reactions, 2)
	require.Equal(t, fire, summary.Summary.Reactions[0].Emoji.Value, "the boosted emoji leads")
	require.EqualValues(t, 1, summary.Summary.Reactions[0].Count)
	require.EqualValues(t, 2, summary.Summary.Reactions[0].Version, "the add then the boost; the refused removal moved nothing")
	require.InDelta(t, 1.0, summary.Summary.Reactions[0].BoostUsd, 1e-9)
	require.NotNil(t, summary.Summary.Reactions[0].SelfReactor)
	require.InDelta(t, 1.0, summary.Summary.Reactions[0].SelfReactor.BoostUsd, 1e-9)

	// The plain 👍 goes as ever.
	removed, err = e.removeReactionInChat(e.keysB, chatID, msgID, thumbsUp)
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_OK, removed.Result)
	require.EqualValues(t, 0, removed.Reaction.Count)

	// Someone who never reacted with 🔥 removing it is still the idempotent
	// no-op, boost or not.
	removed, err = e.removeReactionInChat(e.keysA, chatID, msgID, fire)
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_OK, removed.Result)
	require.EqualValues(t, 1, removed.Reaction.Count)
}

// testServer_Reactions_BoostDm pins a boost in a DM from the RPCs and the
// stream: both members get one BOOSTED update on their user streams, the
// summary carries the totals, the booster's self overlay (read off the
// sample in a DM) carries their own total, and the reaction is permanent.
func testServer_Reactions_BoostDm(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const fire = "🔥"

	m, err := e.sendContentToChat(e.keysA, e.chatID, encryptedContent(1), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, m.Result)
	msgID := m.Message.MessageId

	// B reacts to A's message, then pays A to boost it.
	added, err := e.addReactionInChat(e.keysB, e.chatID, msgID, fire)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, added.Result)

	reaction, credited, err := e.sender.RecordBoost(e.ctx, e.chatID, msgID, e.userB, fire, boostInput(3_000_000, time.Now()))
	require.NoError(t, err)
	require.True(t, credited)
	require.EqualValues(t, 1, reaction.Count)
	require.EqualValues(t, 3_000_000, reaction.BoostUsdMicros)

	for _, recipient := range []*commonpb.UserId{e.userA, e.userB} {
		e.waitForReactionUpdate(recipient, messagingpb.ReactionUpdate_BOOSTED, msgID.Value, fire, e.userB)
	}

	for _, keys := range []model.KeyPair{e.keysA, e.keysB} {
		summary, err := e.getReactionSummaryInChat(keys, e.chatID, msgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, summary.Result)
		require.Len(t, summary.Summary.Reactions, 1)
		require.InDelta(t, 3.0, summary.Summary.Reactions[0].BoostUsd, 1e-9)
		require.Len(t, summary.Summary.Reactions[0].SampleReactors, 1)
		require.InDelta(t, 3.0, summary.Summary.Reactions[0].SampleReactors[0].BoostUsd, 1e-9)
	}
	summaryB, err := e.getReactionSummaryInChat(e.keysB, e.chatID, msgID)
	require.NoError(t, err)
	require.NotNil(t, summaryB.Summary.Reactions[0].SelfReactor)
	require.InDelta(t, 3.0, summaryB.Summary.Reactions[0].SelfReactor.BoostUsd, 1e-9)
	summaryA, err := e.getReactionSummaryInChat(e.keysA, e.chatID, msgID)
	require.NoError(t, err)
	require.Nil(t, summaryA.Summary.Reactions[0].SelfReactor)

	removed, err := e.removeReactionInChat(e.keysB, e.chatID, msgID, fire)
	require.NoError(t, err)
	require.Equal(t, messagingpb.RemoveReactionResponse_CANNOT_REMOVE_BOOSTED, removed.Result)
}

// testServer_Reactions_Boost pins what a recorded boost looks like from the
// RPCs and the stream: the summary leads with the boosted emoji and carries
// the totals, the sample and the reactor list put boosters first, the
// booster's self overlay carries their own total, every member's stream gets
// one BOOSTED update with the new totals, and a replay of the payment is
// silent.
func testServer_Reactions_Boost(t *testing.T, badges badge.Store, blocklists blocklist.Store, chats chat.Store, messages messaging.Store, profiles profile.Store) {
	e := newServerEnv(t, badges, blocklists, chats, messages, profiles)
	const fire, thumbsUp = "🔥", "👍"

	// A group, since a group's self overlay is read off the viewer-keyed
	// row rather than the sample: the test must go through that path (a
	// DM's is testServer_Reactions_BoostDm).
	chatID := chat.MustGenerateGroupChatID()
	require.NoError(t, chats.PutChat(e.ctx, &chat.Chat{
		ID:           chatID,
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{e.userA, e.userB},
		Title:        "Boosts",
		LastActivity: at(1),
	}))

	m, err := e.sendContentToChat(e.keysA, chatID, textContent("boost me"), generateClientID())
	require.NoError(t, err)
	require.Equal(t, messagingpb.SendMessageResponse_OK, m.Result)
	msgID := m.Message.MessageId

	// Two plain 👍 and a plain 🔥 by A, then B boosts 🔥 without having
	// reacted, and A boosts it too, for less.
	for _, keys := range []model.KeyPair{e.keysA, e.keysB} {
		added, err := e.addReactionInChat(keys, chatID, msgID, thumbsUp)
		require.NoError(t, err)
		require.Equal(t, messagingpb.AddReactionResponse_OK, added.Result)
		require.Zero(t, added.Reaction.BoostUsd)
	}
	added, err := e.addReactionInChat(e.keysA, chatID, msgID, fire)
	require.NoError(t, err)
	require.Equal(t, messagingpb.AddReactionResponse_OK, added.Result)
	e.waitForReactionUpdate(e.userB, messagingpb.ReactionUpdate_ADDED, msgID.Value, fire, e.userA)

	payment := boostInput(5_000_000, time.Now())
	reaction, credited, err := e.sender.RecordBoost(e.ctx, chatID, msgID, e.userB, fire, payment)
	require.NoError(t, err)
	require.True(t, credited)
	require.EqualValues(t, 2, reaction.Count)
	require.EqualValues(t, 5_000_000, reaction.BoostUsdMicros)
	_, credited, err = e.sender.RecordBoost(e.ctx, chatID, msgID, e.userA, fire, boostInput(2_000_000, time.Now()))
	require.NoError(t, err)
	require.True(t, credited)

	// Both members see each boost once on the stream, with the totals after
	// it: the emoji's and the actor's. The two publishes race on the bus, so
	// wait for both and read them by version, as a client applies them.
	for _, recipient := range []*commonpb.UserId{e.userA, e.userB} {
		e.waitForReactionUpdate(recipient, messagingpb.ReactionUpdate_BOOSTED, msgID.Value, fire, e.userB)
		e.waitForReactionUpdate(recipient, messagingpb.ReactionUpdate_BOOSTED, msgID.Value, fire, e.userA)
		var boosts []*messagingpb.ReactionUpdate
		for _, u := range e.chatUpdatesFor(recipient) {
			if u.ReactionUpdates == nil {
				continue
			}
			for _, ru := range u.ReactionUpdates.ReactionUpdates {
				if ru.Action == messagingpb.ReactionUpdate_BOOSTED {
					boosts = append(boosts, ru)
				}
			}
		}
		require.Len(t, boosts, 2)
		slices.SortStableFunc(boosts, func(a, b *messagingpb.ReactionUpdate) int { return cmp.Compare(a.Version, b.Version) })
		require.Equal(t, e.userB.Value, boosts[0].Actor.Value)
		require.EqualValues(t, 2, boosts[0].Count, "B's boost added B's reaction")
		require.InDelta(t, 5.0, boosts[0].BoostUsd, 1e-9)
		require.InDelta(t, 5.0, boosts[0].ActorBoostUsd, 1e-9)
		require.Equal(t, e.userA.Value, boosts[1].Actor.Value)
		require.EqualValues(t, 2, boosts[1].Count, "A had already reacted")
		require.InDelta(t, 7.0, boosts[1].BoostUsd, 1e-9)
		require.InDelta(t, 2.0, boosts[1].ActorBoostUsd, 1e-9)
		require.Greater(t, boosts[1].Version, boosts[0].Version)
		require.True(t, boosts[1].ReactedTs.AsTime().Before(boosts[0].ReactedTs.AsTime()), "A's reacted_ts is their add's, before B's boost")
	}

	// The summary leads with 🔥 on money though 👍 has as many reactors, and
	// carries the totals; the sample lists B (more money) ahead of A.
	for _, keys := range []model.KeyPair{e.keysA, e.keysB} {
		summary, err := e.getReactionSummaryInChat(keys, chatID, msgID)
		require.NoError(t, err)
		require.Equal(t, messagingpb.GetReactionSummaryResponse_OK, summary.Result)
		require.Len(t, summary.Summary.Reactions, 2)
		boosted, plain := summary.Summary.Reactions[0], summary.Summary.Reactions[1]
		require.Equal(t, fire, boosted.Emoji.Value)
		require.InDelta(t, 7.0, boosted.BoostUsd, 1e-9)
		require.Equal(t, thumbsUp, plain.Emoji.Value)
		require.Zero(t, plain.BoostUsd)
		require.Len(t, boosted.SampleReactors, 2)
		require.Equal(t, e.userB.Value, boosted.SampleReactors[0].UserId.Value)
		require.InDelta(t, 5.0, boosted.SampleReactors[0].BoostUsd, 1e-9)
		require.Equal(t, e.userA.Value, boosted.SampleReactors[1].UserId.Value)
		require.InDelta(t, 2.0, boosted.SampleReactors[1].BoostUsd, 1e-9)
	}
	// The self overlay is the viewer's own total on the boosted emoji, and
	// their plain reaction on the other: in a group, both off the
	// viewer-keyed self row, not the sample.
	summaryA, err := e.getReactionSummaryInChat(e.keysA, chatID, msgID)
	require.NoError(t, err)
	require.NotNil(t, summaryA.Summary.Reactions[0].SelfReactor)
	require.InDelta(t, 2.0, summaryA.Summary.Reactions[0].SelfReactor.BoostUsd, 1e-9)
	require.NotNil(t, summaryA.Summary.Reactions[1].SelfReactor)
	require.Zero(t, summaryA.Summary.Reactions[1].SelfReactor.BoostUsd)
	summaryB, err := e.getReactionSummaryInChat(e.keysB, chatID, msgID)
	require.NoError(t, err)
	require.NotNil(t, summaryB.Summary.Reactions[0].SelfReactor)
	require.InDelta(t, 5.0, summaryB.Summary.Reactions[0].SelfReactor.BoostUsd, 1e-9)

	// The reactor list is boosters by amount, with their totals.
	reactors, err := e.getReactorsInChat(e.keysA, chatID, msgID, fire, nil)
	require.NoError(t, err)
	require.Equal(t, messagingpb.GetReactorsResponse_OK, reactors.Result)
	require.Len(t, reactors.Reactors, 2)
	require.Equal(t, e.userB.Value, reactors.Reactors[0].UserId.Value)
	require.InDelta(t, 5.0, reactors.Reactors[0].BoostUsd, 1e-9)
	require.Equal(t, e.userA.Value, reactors.Reactors[1].UserId.Value)
	require.InDelta(t, 2.0, reactors.Reactors[1].BoostUsd, 1e-9)

	// A replay of B's payment credits nothing and announces nothing.
	before := len(e.chatUpdatesFor(e.userA))
	again, credited, err := e.sender.RecordBoost(e.ctx, chatID, msgID, e.userB, fire, payment)
	require.NoError(t, err)
	require.False(t, credited)
	require.EqualValues(t, 7_000_000, again.BoostUsdMicros)
	time.Sleep(100 * time.Millisecond)
	require.Len(t, e.chatUpdatesFor(e.userA), before)

	// A value no reaction RPC would accept is refused before the store sees
	// it, by the same rule (ValidateEmoji: exactly one emoji): nothing
	// recorded, nothing announced.
	for _, bad := range []string{"", "\xff", "not an emoji", "🔥🔥", " 🔥"} {
		_, _, err := e.sender.RecordBoost(e.ctx, chatID, msgID, e.userB, bad, boostInput(1_000_000, time.Now()))
		require.ErrorIs(t, err, messaging.ErrInvalidEmoji, "%q", bad)
	}
	time.Sleep(100 * time.Millisecond)
	require.Len(t, e.chatUpdatesFor(e.userA), before)
	summary, err := e.getReactionSummaryInChat(e.keysA, chatID, msgID)
	require.NoError(t, err)
	require.Len(t, summary.Summary.Reactions, 2)
}
