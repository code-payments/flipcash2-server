package paymentrequest

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"strings"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	eventpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/event/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"
	moderationpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/moderation/v1"
	paymentrequestpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/paymentrequest/v1"

	currency_lib "github.com/code-payments/ocp-server/currency"

	"github.com/code-payments/flipcash2-server/auth"
	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/event"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/moderation"
	"github.com/code-payments/flipcash2-server/send"
)

const (
	// maxPageSize bounds a single GetChatPaymentRequests or GetPayers page and
	// is its default. It matches the max_items on
	// GetChatPaymentRequestsResponse.payment_requests and
	// GetPayersResponse.payers.
	maxPageSize = 100

	pageTokenVersion = 1

	// pageTokenHeaderLen and pageTokenCursorLen frame a
	// GetChatPaymentRequests paging token: the version byte and the section
	// byte, then the chat ID the token is bound to at its own length (a
	// group's 16 bytes or a DM's 32), then the position it resumes after (see
	// PageCursor): the sort time as nanoseconds and the request ID. A group's
	// token is laid out exactly as it was before DMs had requests, so tokens
	// already issued still parse.
	pageTokenHeaderLen = 1 + 1
	pageTokenCursorLen = 8 + IDSize

	payerPageTokenVersion = 1

	// payerPageTokenUnpaidLen and payerPageTokenPaidLen are the fixed sizes of
	// a GetPayers paging token in each section: the version byte, the section
	// byte and the request ID the token is bound to, then the position it
	// resumes after (see PayerCursor): in the unpaid section the share's
	// position, and in the paid section paid_at as seconds and nanoseconds and
	// the user ID.
	payerPageTokenUnpaidLen = 1 + 1 + IDSize + 4
	payerPageTokenPaidLen   = 1 + 1 + IDSize + 8 + 4 + model.UserIDSize
)

// Server implements paymentrequestpb.PaymentRequestServer.
//
// Who may do what in a request, in a group chat or a DM, is the chat's to
// say, through the shared chat.Access, except where the request itself names
// who:
//
//   - Creating a request, a split or a collection, is speaking in the chat
//     (Access.SpeakerStanding), and the standing also says whether the chat
//     takes the request's text in plaintext (a public group) or encrypted
//     under the chat's scheme (a keyed private group's chat key, or a DM's
//     pairwise key). For now a public group takes a collection alone: a
//     split there is refused (see CreatePaymentRequest), a transitional
//     gate. In a DM, the standing admits its two members alone, and no one
//     in a DM with the team account, so a request is never made there.
//   - Seeing a request, alone or in its chat's listing, or its Payers
//     (GetPayers), is reading the chat in full (Access.CanListen): its
//     members, and a non-member of a public group who satisfies its listener
//     rules; a DM's two members alone. So is getting, as a split's debtor,
//     the intent ID to pay a share with (GetPaymentIntentId); getting one to
//     contribute to a collection also takes being a member of the chat,
//     since a collection asks its members: in a DM, the other member.
//   - Closing a request and marking a split's share paid by hand are its
//     creator's alone, whatever their standing in the chat now: the request
//     is theirs, and they are the one who is paid.
//
// Paying into a request with a Flipcash payment, a share or a contribution,
// is not this service's: it is an intent, validated and recorded elsewhere
// (see Store.PayShare and Store.RecordContribution). This service only hands
// a payer the intent ID that payment must use (GetPaymentIntentId, and
// GetPaymentRequest for a split's debtor on older clients), never logging it.
//
// A split's Payers and PayerSummary are computed from its shares on every read
// (see PaymentRequest.Payer), so GetPayers pages them from one read of the
// request, at its version. A collection's Payers are stored, one per
// contribution, and read from the store; its summary is computed from the
// count the request holds, so every read of a request of either type carries
// its summary.
//
// Every change the service makes, a creation, a close or a share marked paid
// by hand, is announced through the Publisher, on a group's chat topic or a
// DM's members' user topics (see Publisher.Created, SharePaid and Closed); a
// no-op is not, and nor is issuing a collection payer's intent ID, which is
// not a change to the request.
type Server struct {
	log *zap.Logger

	authz auth.Authorizer

	requests  Store
	chats     chat.Store
	access    *chat.Access
	moderator moderation.Client

	publisher *Publisher

	// teamUserID is the Flipcash team account (see NewServer), nil when there
	// is none.
	teamUserID *commonpb.UserId

	now func() time.Time

	// allowPublicGroupSplits lifts the refusal of splits in public groups on
	// creation (see CreatePaymentRequest). Only tests set it (see
	// WithPublicGroupSplits).
	allowPublicGroupSplits bool

	paymentrequestpb.UnimplementedPaymentRequestServer
}

// ServerOption configures a Server at construction beyond its required
// dependencies.
type ServerOption func(*Server)

// WithClock overrides the clock the server decides a request's status and
// deadlines by, for tests.
func WithClock(now func() time.Time) ServerOption {
	return func(s *Server) {
		s.now = now
	}
}

// WithPublicGroupSplits lifts the transitional refusal of splits in public
// groups (see CreatePaymentRequest), so a split's plaintext path stays built
// and tested while it is closed. A collection in a public group is taken
// without it. It is for tests only: no production server sets it, and opening
// public groups to splits is deleting the check, not setting this.
func WithPublicGroupSplits() ServerOption {
	return func(s *Server) {
		s.allowPublicGroupSplits = true
	}
}

// NewServer returns a PaymentRequest service over requests. access is the
// chat.Access the chat and messaging servers share, so a request is gated by
// exactly what gates the chat it belongs to; chats is read for what Access
// does not answer (a group's existence, and whether a split's debtors are its
// members, and a DM's members, to announce a change to). chatEventBus is the
// chat-keyed event bus a group's changes are announced on, and userEventBus
// the user-keyed one a DM's are announced on, to each member (see
// Publisher). Both are required, so no parent builds a Server without
// deciding where a DM's updates go.
//
// teamUserID is the Flipcash team account (see flipcashteam), nil when there
// is none, in which case no split is refused for billing it. It is an
// argument rather than an option so that a parent cannot build a Server
// without deciding it. The team is a member of the private groups it creates
// for users, but it never pays (intent validation refuses a requested payment
// with it), so a split naming it as a debtor is refused at creation (see
// validateShares) rather than left with a share no one can pay. It is never
// delivered an update either (see Publisher).
func NewServer(
	log *zap.Logger,

	authz auth.Authorizer,

	requests Store,
	chats chat.Store,
	access *chat.Access,
	moderator moderation.Client,

	chatEventBus *event.Bus[*commonpb.ChatId, *eventpb.ChatEvent],
	userEventBus *event.Bus[*commonpb.UserId, *eventpb.Event],

	teamUserID *commonpb.UserId,

	opts ...ServerOption,
) *Server {
	s := &Server{
		log: log,

		authz: authz,

		requests:  requests,
		chats:     chats,
		access:    access,
		moderator: moderator,

		publisher: NewPublisher(chats, chatEventBus, userEventBus, teamUserID),

		teamUserID: teamUserID,

		now: time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// CreatePaymentRequest creates a payment request: a split or a collection in
// a group chat (the group_chat kind), or a collection in a DM (the dm kind).
//
// A request's text is optional, whatever its type. A request with none leaves
// it unset, so a plaintext with neither a title nor a description is refused
// as InvalidArgument: it is validated, never normalized to none.
//
// The request is checked in the order a client can act on, local checks
// first, the store and chat reads next, and moderation, a call out, last:
// the chat must be the kind's, a group's ID for the group_chat kind and a
// DM's for the dm kind, told by its length (CHAT_NOT_SUPPORTED); the caller
// must be able to speak in it (DENIED); a split must not be in a public group
// (CHAT_NOT_SUPPORTED, transitional, see below); the text, when set, must be
// in the form the chat takes, plaintext in a public group and encrypted under
// the chat's own scheme in a private group or a DM (ENCRYPTION_NOT_ALLOWED,
// ENCRYPTION_REQUIRED; see textVerdict), and a request with no text fits
// either; ends_at, when set, must be in the future and at
// most MaxDuration away (INVALID_ENDS_AT; a split's is always set, which the
// proto's validation requires, and a collection's may be unset, leaving it
// open until its creator closes it); the currency must be one the server
// values (INVALID_CURRENCY); a split's shares must be valid, every debtor a
// member of the chat and none of them the team account (INVALID_SHARES, see
// validateShares), and a collection's fixed amount a whole number, at
// least one, of the currency's minimum transfer value (INVALID_AMOUNT, see
// NewCollectionRequest); and plaintext, when set, must pass moderation
// (TEXT_MODERATED, see moderate). Only then is anything written.
//
// A chat that does not exist is DENIED, not reported: the proto has no
// NOT_FOUND for creation, and Access.SpeakerStanding admits no one to a chat
// nothing is stored under, so a missing group is refused exactly as a group
// the caller is not in, and a DM that does not exist exactly as one the
// caller is not in: a request never opens a DM. Nor is one made in a DM with
// the team account, whose rules admit no speaker, so the team is never a
// request's creator nor the member it asks.
//
// A DM request is a collection, which the proto's oneof already insists on,
// and its text, when set, is encrypted under the DM's scheme, so it is never
// moderated: plaintext text in a DM is ENCRYPTION_REQUIRED before moderation
// is reached.
//
// The proto supports both types in public groups. A collection is taken
// there; a split is refused for now, a transitional gate removed by deleting
// this check (see WithPublicGroupSplits). A split's plaintext path below is
// built and tested, as a collection's is, so lifting it changes nothing else.
//
// The RPC is retry-safe. The request's ID is derived from the caller and the
// request's idempotency key (see MustDeriveID), so a retry names the same
// request, and one that already exists is answered from the store before any
// check runs, whatever the retry carries, a different type included: a
// member since departed or a text the moderator has since learned to flag are
// facts about a new request, not this one. A retry that loses a race with its
// twin is caught by the store's uniqueness condition and answered the same
// way.
//
// Only the write that creates the request announces it (see
// Publisher.Created); a retry answered from the store announces nothing, its
// twin having done so.
func (s *Server) CreatePaymentRequest(ctx context.Context, req *paymentrequestpb.CreatePaymentRequestRequest) (*paymentrequestpb.CreatePaymentRequestResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	// Validation requires the key at its fixed width, which MustDeriveID
	// relies on.
	id := MustDeriveID(userID, req.IdempotencyKey)

	log := s.log.With(
		zap.String("user_id", model.UserIDString(userID)),
		zap.String("payment_request_id", hex.EncodeToString(id.Value)),
	)

	existing, err := s.requests.Get(ctx, id)
	switch {
	case err == nil:
		return createdResponse(existing, s.now()), nil
	case !errors.Is(err, ErrNotFound):
		log.With(zap.Error(err)).Warn("Failure getting payment request")
		return nil, status.Error(codes.Internal, "")
	}

	// The kind names the chat and carries the type; a DM's carries a
	// collection alone.
	var (
		chatID     *commonpb.ChatId
		isDM       bool
		split      *paymentrequestpb.Split
		collection *paymentrequestpb.Collection
	)
	switch kind := req.Kind.(type) {
	case *paymentrequestpb.CreatePaymentRequestRequest_GroupChat:
		chatID = kind.GroupChat.GetChatId()
		switch typ := kind.GroupChat.GetType().(type) {
		case *paymentrequestpb.GroupChatPaymentRequest_Split:
			split = typ.Split
		case *paymentrequestpb.GroupChatPaymentRequest_Collection:
			collection = typ.Collection
		default:
			return nil, status.Error(codes.InvalidArgument, "unsupported payment request type")
		}
	case *paymentrequestpb.CreatePaymentRequestRequest_Dm:
		chatID = kind.Dm.GetChatId()
		isDM = true
		switch typ := kind.Dm.GetType().(type) {
		case *paymentrequestpb.DmPaymentRequest_Collection:
			collection = typ.Collection
		default:
			return nil, status.Error(codes.InvalidArgument, "unsupported payment request type")
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "unsupported payment request kind")
	}
	log = log.With(zap.String("chat_id", hex.EncodeToString(chatID.GetValue())))

	// What every type shares is read off it once, so the checks below are the
	// same for each.
	var (
		text     requestText
		endsAt   *timestamppb.Timestamp
		currency string
	)
	if split != nil {
		text = requestText{plaintext: split.GetPlaintext(), encrypted: split.GetEncrypted()}
		endsAt = split.GetEndsAt()
		currency = split.GetCurrency()
	} else {
		text = requestText{plaintext: collection.GetPlaintext(), encrypted: collection.GetEncrypted()}
		endsAt = collection.GetEndsAt()
		currency = collection.GetCurrency()
	}

	// Text is optional, and a request with none leaves it unset: a set
	// plaintext with neither a title nor a description is refused, not taken
	// as none.
	if t := text.plaintext; t != nil && t.Title == "" && t.Description == "" {
		return nil, status.Error(codes.InvalidArgument, "plaintext text is empty")
	}

	// A DM is told apart from a group by its ID's length, before anything is
	// read, and the kind must name the chat it is for: the group_chat kind a
	// group, and the dm kind a DM.
	if !kindFitsChat(isDM, chatID) {
		return &paymentrequestpb.CreatePaymentRequestResponse{Result: paymentrequestpb.CreatePaymentRequestResponse_CHAT_NOT_SUPPORTED}, nil
	}

	speaker, err := s.access.SpeakerStanding(ctx, chatID, userID)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure determining speaker standing")
		return nil, status.Error(codes.Internal, "")
	}
	if !speaker.CanSpeak {
		return &paymentrequestpb.CreatePaymentRequestResponse{Result: paymentrequestpb.CreatePaymentRequestResponse_DENIED}, nil
	}

	// A public group takes a collection alone for now, whoever asks (see
	// above): a split there is refused, and a collection goes on to the
	// checks below. Only a public group takes plaintext alone. The check
	// admits a collection rather than refusing a split, so it fails closed.
	if speaker.Encryption == chat.EncryptionNone && collection == nil && !s.allowPublicGroupSplits {
		return &paymentrequestpb.CreatePaymentRequestResponse{Result: paymentrequestpb.CreatePaymentRequestResponse_CHAT_NOT_SUPPORTED}, nil
	}

	if result, ok := textVerdict(speaker, text); !ok {
		return &paymentrequestpb.CreatePaymentRequestResponse{Result: result}, nil
	}

	// A split's ends_at is required by the proto's validation, so only a
	// collection's is ever unset here.
	now := s.now()
	if endsAt != nil {
		if untilEnd := endsAt.AsTime().Sub(now); untilEnd <= 0 || untilEnd > MaxDuration {
			return &paymentrequestpb.CreatePaymentRequestResponse{Result: paymentrequestpb.CreatePaymentRequestResponse_INVALID_ENDS_AT}, nil
		}
	}

	if !isSupportedCurrency(currency) {
		return &paymentrequestpb.CreatePaymentRequestResponse{Result: paymentrequestpb.CreatePaymentRequestResponse_INVALID_CURRENCY}, nil
	}

	var r *PaymentRequest
	if split != nil {
		r, err = NewSplitRequest(id, userID, chatID, split, now)
		if errors.Is(err, ErrInvalidShares) {
			return &paymentrequestpb.CreatePaymentRequestResponse{Result: paymentrequestpb.CreatePaymentRequestResponse_INVALID_SHARES}, nil
		}
		if err != nil {
			log.With(zap.Error(err)).Warn("Failure building payment request")
			return nil, status.Error(codes.Internal, "")
		}

		validShares, err := s.validateShares(ctx, r)
		if err != nil {
			log.With(zap.Error(err)).Warn("Failure validating shares")
			return nil, status.Error(codes.Internal, "")
		}
		if !validShares {
			return &paymentrequestpb.CreatePaymentRequestResponse{Result: paymentrequestpb.CreatePaymentRequestResponse_INVALID_SHARES}, nil
		}
	} else {
		r, err = NewCollectionRequest(id, userID, chatID, collection, now)
		if errors.Is(err, ErrInvalidAmount) {
			return &paymentrequestpb.CreatePaymentRequestResponse{Result: paymentrequestpb.CreatePaymentRequestResponse_INVALID_AMOUNT}, nil
		}
		if err != nil {
			log.With(zap.Error(err)).Warn("Failure building payment request")
			return nil, status.Error(codes.Internal, "")
		}
	}

	if t := text.plaintext; t != nil {
		result, category, err := s.moderate(ctx, log, t)
		if err != nil {
			return nil, status.Error(codes.Internal, "")
		}
		if result != paymentrequestpb.CreatePaymentRequestResponse_OK {
			return &paymentrequestpb.CreatePaymentRequestResponse{
				Result:          result,
				FlaggedCategory: category,
			}, nil
		}
	}

	err = s.requests.Create(ctx, r)
	switch {
	case errors.Is(err, ErrExists):
		// A concurrent retry won the write since the read above. Its request is
		// this request's request, so answer with it.
		existing, err := s.requests.Get(ctx, id)
		if err != nil {
			log.With(zap.Error(err)).Warn("Failure getting payment request created by concurrent request")
			return nil, status.Error(codes.Internal, "")
		}
		return createdResponse(existing, s.now()), nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure creating payment request")
		return nil, status.Error(codes.Internal, "")
	}

	if err := s.publisher.Created(ctx, r, now); err != nil {
		log.With(zap.Error(err)).Warn("Failure announcing payment request creation")
	}

	return createdResponse(r, now), nil
}

// kindFitsChat reports whether chatID is the chat a request's kind is for,
// told by its length (see chat.IsGroupChatID): a DM's for the dm kind (isDM),
// and a group's for the group_chat kind.
func kindFitsChat(isDM bool, chatID *commonpb.ChatId) bool {
	if isDM {
		return len(chatID.GetValue()) == chat.DmChatIDSize
	}
	return chat.IsGroupChatID(chatID)
}

// createdResponse answers a CreatePaymentRequest OK with r as a reader sees it
// at now.
func createdResponse(r *PaymentRequest, now time.Time) *paymentrequestpb.CreatePaymentRequestResponse {
	return &paymentrequestpb.CreatePaymentRequestResponse{
		Result:         paymentrequestpb.CreatePaymentRequestResponse_OK,
		PaymentRequest: r.ToProto(now),
	}
}

// requestText is a request's text as its type carries it (Split.text or
// Collection.text, each its own oneof): at most one of the two is set, and
// neither when the request has no text.
type requestText struct {
	plaintext *paymentrequestpb.PaymentRequestText
	encrypted *paymentrequestpb.EncryptedPaymentRequestText
}

// textVerdict judges a request's text against what the chat takes, as the
// speaker's standing says (see chat.SpeakerStanding): a public group takes
// plaintext alone, and a keyed private group or a DM text encrypted under its
// own scheme alone (see textScheme), so plaintext there is
// ENCRYPTION_REQUIRED, and a private group's scheme in a DM, or a DM's in a
// private group, is ENCRYPTION_NOT_ALLOWED. A request with no text fits
// either, so it is never refused for its form. ok is false, with the result
// to answer, when the chat does not take the text.
func textVerdict(speaker chat.SpeakerStanding, text requestText) (result paymentrequestpb.CreatePaymentRequestResponse_Result, ok bool) {
	noText := text.plaintext == nil && text.encrypted == nil
	switch speaker.Encryption {
	case chat.EncryptionNone:
		if noText {
			return paymentrequestpb.CreatePaymentRequestResponse_OK, true
		}
		if text.plaintext == nil {
			return paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_NOT_ALLOWED, false
		}
		return paymentrequestpb.CreatePaymentRequestResponse_OK, true
	case chat.EncryptionRequired:
		if noText {
			return paymentrequestpb.CreatePaymentRequestResponse_OK, true
		}
		encrypted := text.encrypted
		if encrypted == nil {
			return paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_REQUIRED, false
		}
		if scheme, ok := textScheme(speaker.Scheme); !ok || encrypted.Scheme != scheme {
			return paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_NOT_ALLOWED, false
		}
		return paymentrequestpb.CreatePaymentRequestResponse_OK, true
	default:
		// No other mode exists.
		return paymentrequestpb.CreatePaymentRequestResponse_CHAT_NOT_SUPPORTED, false
	}
}

// textScheme is the EncryptedPaymentRequestText scheme that corresponds to a
// chat's content scheme: a request's text is encrypted with the same key as
// the chat's messages, a private group's chat key or a DM's pairwise key.
func textScheme(scheme messagingpb.EncryptedContent_Scheme) (paymentrequestpb.EncryptedPaymentRequestText_Scheme, bool) {
	switch scheme {
	case messagingpb.EncryptedContent_CHAT_KEY_XCHACHA20POLY1305:
		return paymentrequestpb.EncryptedPaymentRequestText_CHAT_KEY_XCHACHA20POLY1305, true
	case messagingpb.EncryptedContent_X25519_XCHACHA20POLY1305:
		return paymentrequestpb.EncryptedPaymentRequestText_X25519_XCHACHA20POLY1305, true
	default:
		return paymentrequestpb.EncryptedPaymentRequestText_UNKNOWN, false
	}
}

// isSupportedCurrency reports whether the server can value amounts in code:
// when Flipcash offers it for payments (see send.PresetsFor). Those are the
// currencies clients pay in, and so ones OCP prices; a payment into a
// request, a share or a contribution, is in the request's currency. The list is deterministic, unlike
// asking OCP to value an amount. It repeats poll's check rather than import
// it.
func isSupportedCurrency(code string) bool {
	_, ok := send.PresetsFor(currency_lib.Code(code))
	return ok
}

// validateShares checks what NewSplitRequest cannot judge alone of r's shares
// (it has already refused a share with paid set, a repeated user, and shares
// naming no one but the creator): that every amount is a whole number, at
// least one, of the currency's minimum transfer value (its minor unit), that
// no debtor is the team account, and that every debtor is a member of the
// chat.
//
// A share must be an amount a payment can pay exactly. A payment of it is
// accepted within half a minor unit of the share (see intent's
// validateRequestedPaymentAppMetadata), so a share on a whole minor unit
// leaves exactly one whole-unit payment in that window, the share itself,
// where a share between units (1.004, or 0.005) would accept a payment short of
// it. A client dividing a bill rounds each share to the unit itself. Only float
// error is forgiven: an amount within a few ulps of a whole number of units
// (0.1 + 0.2 for 0.30, say) passes. An amount that is not finite is refused.
//
// Membership is read for every debtor at once with Store.GetGroupMembersByID,
// which is eventually consistent. That is accepted for a validation: the
// proto already lets a share name someone who was a member when the request
// was created and has since left, and a member who has just joined but is
// refused by a stale read is a retry away from being accepted. The creator's
// own share needs no read: their standing to speak has proved them a member.
//
// The team account is a member of the private groups it creates for users,
// so membership alone would admit a share billing it, yet that share could
// never be paid: the team never pays, and intent validation refuses a
// requested payment with it. The request would sit unpaid until it expired,
// so a split naming the team as a debtor is refused, in any group, as
// INVALID_SHARES like a share naming a non-member, which is what it is in
// every way that matters to the creator: someone who cannot pay it. It is
// told from the share list alone, before the membership read. A collection
// names no debtors and needs nothing: the team simply never contributes.
func (s *Server) validateShares(ctx context.Context, r *PaymentRequest) (bool, error) {
	minimum := send.MinimumTransferValue(currency_lib.Code(r.Split.Currency))
	debtors := make([]*commonpb.UserId, 0, len(r.Shares()))
	for _, share := range r.Shares() {
		if !isWholeMinorUnits(share.NativeAmount, minimum) {
			return false, nil
		}
		if proto.Equal(share.UserId, r.Creator) {
			continue
		}
		if s.teamUserID != nil && bytes.Equal(share.UserId.Value, s.teamUserID.Value) {
			return false, nil
		}
		debtors = append(debtors, share.UserId)
	}

	members, err := s.chats.GetGroupMembersByID(ctx, r.ChatID, debtors)
	if err != nil {
		return false, err
	}
	for _, debtor := range debtors {
		if _, ok := members[string(debtor.Value)]; !ok {
			return false, nil
		}
	}
	return true, nil
}

// isWholeMinorUnits reports whether amount is a whole number, at least one, of
// the minor unit minimum, to within a few ulps of amount (see validateShares).
func isWholeMinorUnits(amount, minimum float64) bool {
	if math.IsNaN(amount) || math.IsInf(amount, 0) {
		return false
	}
	units := math.Round(amount / minimum)
	if units < 1 {
		return false
	}
	return math.Abs(amount-units*minimum) <= 4*(math.Nextafter(amount, math.Inf(1))-amount)
}

// moderate runs a request's plaintext through the general text classifier as
// one text, the title and then the description on a line of its own, and returns
// the result to answer: OK, or TEXT_MODERATED and the best-fit category.
//
// Any failure to classify is an error, and nothing is created. That includes
// ErrUnsupportedLanguage, as for a poll (see poll.Server.CreatePoll): there is
// no second classifier to cover the text, so a language the classifier cannot
// score is refused rather than posted unmoderated.
func (s *Server) moderate(ctx context.Context, log *zap.Logger, text *paymentrequestpb.PaymentRequestText) (paymentrequestpb.CreatePaymentRequestResponse_Result, moderationpb.FlaggedCategory, error) {
	result, err := s.moderator.ClassifyText(ctx, moderationText(text))
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure classifying payment request text")
		return paymentrequestpb.CreatePaymentRequestResponse_OK, moderationpb.FlaggedCategory_NONE, err
	}
	if result == nil || !result.Flagged {
		return paymentrequestpb.CreatePaymentRequestResponse_OK, moderationpb.FlaggedCategory_NONE, nil
	}
	log.With(zap.String("text", moderationText(text)), zap.Strings("categories", result.FlaggedCategories)).Info("Payment request text is flagged")
	return paymentrequestpb.CreatePaymentRequestResponse_TEXT_MODERATED, moderation.HighestFlaggedCategory(result), nil
}

// moderationText is the one text a request's plaintext is moderated as: the
// title, then the description on its own line, each when there is one. A
// plaintext with neither is refused before moderation (see
// CreatePaymentRequest).
func moderationText(text *paymentrequestpb.PaymentRequestText) string {
	var lines []string
	if text.Title != "" {
		lines = append(lines, text.Title)
	}
	if text.Description != "" {
		lines = append(lines, text.Description)
	}
	return strings.Join(lines, "\n")
}

// GetPaymentRequest returns a request as a reader sees it now.
//
// A request that does not exist is NOT_FOUND, checked before the caller's
// standing; a request ID is derived from its creator and a key only they
// hold, so the distinction leaks nothing. Otherwise the caller must be able to
// read the request's chat in full (DENIED), asked through chat.Access.Reads,
// which remembers a group member briefly (see chat.Access). The legacy
// intent ID below is the one drawn for the caller's share at creation, so a
// member who left within that window is shown only what they already held;
// nothing is issued here.
//
// A caller with a part in the request is given it as their Payer
// (caller_payer), exactly as GetPayers lists it, so a client knows whether to
// offer to pay without walking GetPayers: in a split, a caller holding a
// share, the creator's own included (see PaymentRequest.Payer); in a
// collection, a caller who has contributed (Store.GetCollectionPayer, a
// second, strongly consistent read). A collection's caller who has not
// contributed, holding an intent ID or not, has no Payer and none is set.
//
// A caller holding an unpaid share of a split is also given the intent ID
// their payment of it must use (PaymentRequest.PaymentIntentIDs), whatever
// the request's status: a payment's validation judges that. It is kept for
// clients that predate GetPaymentIntentId, which new clients call instead. No
// one else is ever given it, the creator included, and it is never given for
// a collection, whose payers get theirs from GetPaymentIntentId alone.
func (s *Server) GetPaymentRequest(ctx context.Context, req *paymentrequestpb.GetPaymentRequestRequest) (*paymentrequestpb.GetPaymentRequestResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(
		zap.String("user_id", model.UserIDString(userID)),
		zap.String("payment_request_id", hex.EncodeToString(req.GetPaymentRequestId().GetValue())),
	)

	r, err := s.requests.Get(ctx, req.PaymentRequestId)
	switch {
	case errors.Is(err, ErrNotFound):
		return &paymentrequestpb.GetPaymentRequestResponse{Result: paymentrequestpb.GetPaymentRequestResponse_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure getting payment request")
		return nil, status.Error(codes.Internal, "")
	}

	canListen, err := s.access.Reads().CanListen(ctx, r.ChatID, userID)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure determining listener standing")
		return nil, status.Error(codes.Internal, "")
	}
	if !canListen {
		return &paymentrequestpb.GetPaymentRequestResponse{Result: paymentrequestpb.GetPaymentRequestResponse_DENIED}, nil
	}

	resp := &paymentrequestpb.GetPaymentRequestResponse{
		Result:         paymentrequestpb.GetPaymentRequestResponse_OK,
		PaymentRequest: r.ToProto(s.now()),
	}
	if r.IsCollection() {
		payer, err := s.requests.GetCollectionPayer(ctx, r.ID, userID)
		switch {
		case err == nil:
			resp.CallerPayer = payer
		case !errors.Is(err, ErrNotFound):
			log.With(zap.Error(err)).Warn("Failure getting caller's payer")
			return nil, status.Error(codes.Internal, "")
		}
		return resp, nil
	}

	resp.CallerPayer = r.Payer(userID)
	if share := r.Share(userID); share != nil && share.GetPaid() == nil {
		if intentID := r.PaymentIntentID(userID); intentID != nil {
			resp.PaymentIntentId = &commonpb.IntentId{Value: append([]byte(nil), intentID...)}
		}
	}
	return resp, nil
}

// GetChatPaymentRequests pages one section of a chat's requests, a group
// chat's or a DM's (see Store.GetChatPage for each section's order). A
// collection with no ends_at is in neither section while it is open, and in
// the resolved one once its creator closes it, which is the only way it
// resolves.
//
// A token that is malformed or bound to another chat or section is
// InvalidArgument. Then, for a group, a group that does not exist is
// NOT_FOUND, and the caller must be able to read it in full (DENIED). The
// group's existence is told apart by reading its rules (Store.GetGroupRules,
// which a store caches for the private groups requests live in) and then
// asking Access with them (through chat.Access.Reads, as every read of a
// request is), since Access alone admits no one to a missing chat without
// saying so. A DM is read by membership alone, its two members (Access.Reads
// CanListen, which admits no one else to a DM): anyone else is DENIED, and so
// is a DM that does not exist, which has no members. It is never NOT_FOUND,
// which would tell anyone whether two users have a DM, since its ID is
// derived from them.
//
// The open section is by stored status, so it can hold a request past its
// ends_at that the expiry worker has not yet stored expired. Such a request is
// EXPIRED to every reader and is dropped from the page, and the store is read
// on until the page is full or it runs dry, so a backlog of them never yields
// an empty page that claims more.
func (s *Server) GetChatPaymentRequests(ctx context.Context, req *paymentrequestpb.GetChatPaymentRequestsRequest) (*paymentrequestpb.GetChatPaymentRequestsResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(
		zap.String("user_id", model.UserIDString(userID)),
		zap.String("chat_id", hex.EncodeToString(req.GetChatId().GetValue())),
	)

	isDM := len(req.ChatId.GetValue()) == chat.DmChatIDSize
	if !isDM && !chat.IsGroupChatID(req.ChatId) {
		return &paymentrequestpb.GetChatPaymentRequestsResponse{Result: paymentrequestpb.GetChatPaymentRequestsResponse_DENIED}, nil
	}

	section, ok := sectionFromProto(req.Section)
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "invalid section")
	}

	limit := maxPageSize
	if pageSize := req.GetQueryOptions().GetPageSize(); pageSize > 0 && int(pageSize) < limit {
		limit = int(pageSize)
	}

	// A token names the chat and section it was minted for: one replayed into
	// another would be a valid position there, so it is refused rather than
	// resumed.
	var after *PageCursor
	if token := req.GetQueryOptions().GetPagingToken(); token != nil {
		cursor, ok := decodePageToken(token, req.ChatId, section)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid paging token")
		}
		after = cursor
	}

	var canListen bool
	if isDM {
		canListen, err = s.access.Reads().CanListen(ctx, req.ChatId, userID)
	} else {
		var rules chat.ChatRules
		rules, err = s.chats.GetGroupRules(ctx, req.ChatId)
		switch {
		case errors.Is(err, chat.ErrChatNotFound):
			return &paymentrequestpb.GetChatPaymentRequestsResponse{Result: paymentrequestpb.GetChatPaymentRequestsResponse_NOT_FOUND}, nil
		case err != nil:
			log.With(zap.Error(err)).Warn("Failure getting chat rules")
			return nil, status.Error(codes.Internal, "")
		}
		canListen, err = s.access.Reads().CanListenWithRules(ctx, req.ChatId, rules, userID)
	}
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure determining listener standing")
		return nil, status.Error(codes.Internal, "")
	}
	if !canListen {
		return &paymentrequestpb.GetChatPaymentRequestsResponse{Result: paymentrequestpb.GetChatPaymentRequestsResponse_DENIED}, nil
	}

	now := s.now()
	page, hasMore, err := s.chatPage(ctx, req.ChatId, section, after, limit, now)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure reading payment request page")
		return nil, status.Error(codes.Internal, "")
	}

	resp := &paymentrequestpb.GetChatPaymentRequestsResponse{
		Result:  paymentrequestpb.GetChatPaymentRequestsResponse_OK,
		HasMore: hasMore,
	}
	for _, r := range page {
		resp.PaymentRequests = append(resp.PaymentRequests, r.ToProto(now))
	}
	if hasMore {
		resp.PagingToken = encodePageToken(req.ChatId, section, CursorOf(page[len(page)-1], section))
	}
	return resp, nil
}

// chatPage reads up to limit of chatID's requests in section strictly after
// the cursor, as shown at now, and reports whether more follow. It asks the
// store for one more than it shows, so has_more is exact, and in the open
// section drops each request no longer open at now (see StatusAt) and reads
// on from the last request read until it has that many or the store runs dry.
func (s *Server) chatPage(ctx context.Context, chatID *commonpb.ChatId, section Section, after *PageCursor, limit int, now time.Time) ([]*PaymentRequest, bool, error) {
	var shown []*PaymentRequest
	cursor := after
	for len(shown) <= limit {
		want := limit + 1 - len(shown)
		batch, err := s.requests.GetChatPage(ctx, chatID, section, cursor, want)
		if err != nil {
			return nil, false, err
		}
		for _, r := range batch {
			if section == SectionOpen && !r.IsOpenAt(now) {
				continue
			}
			shown = append(shown, r)
		}
		if len(batch) < want {
			break
		}
		cursor = CursorOf(batch[len(batch)-1], section)
	}

	if len(shown) > limit {
		return shown[:limit], true, nil
	}
	return shown, false, nil
}

// sectionFromProto maps a request's section onto Section.
func sectionFromProto(section paymentrequestpb.GetChatPaymentRequestsRequest_Section) (Section, bool) {
	switch section {
	case paymentrequestpb.GetChatPaymentRequestsRequest_OPEN:
		return SectionOpen, true
	case paymentrequestpb.GetChatPaymentRequestsRequest_RESOLVED:
		return SectionResolved, true
	default:
		return 0, false
	}
}

// encodePageToken serializes a page's resume position, bound to the chat and
// section it pages: the version byte, the section, the chat ID at its own
// length, the cursor's sort time as big-endian nanoseconds and the request
// ID. A group's token is the same 42 bytes it always was.
func encodePageToken(chatID *commonpb.ChatId, section Section, cursor *PageCursor) *commonpb.PagingToken {
	chatLen := len(chatID.Value)
	buf := make([]byte, pageTokenHeaderLen+chatLen+pageTokenCursorLen)
	buf[0] = pageTokenVersion
	buf[1] = byte(section)
	copy(buf[pageTokenHeaderLen:pageTokenHeaderLen+chatLen], chatID.Value)
	binary.BigEndian.PutUint64(buf[pageTokenHeaderLen+chatLen:], uint64(cursor.At.UnixNano()))
	copy(buf[pageTokenHeaderLen+chatLen+8:], cursor.ID)
	return &commonpb.PagingToken{Value: buf}
}

// decodePageToken parses a token minted for chatID and section; a malformed
// token, or one bound to another chat or section, is refused. The chat ID it
// carries is read at chatID's length, which is what the token's length must
// then be, so a group's token never parses for a DM nor a DM's for a group.
func decodePageToken(token *commonpb.PagingToken, chatID *commonpb.ChatId, section Section) (*PageCursor, bool) {
	b := token.GetValue()
	chatLen := len(chatID.GetValue())
	if len(b) != pageTokenHeaderLen+chatLen+pageTokenCursorLen || b[0] != pageTokenVersion || b[1] != byte(section) {
		return nil, false
	}
	if !bytes.Equal(b[pageTokenHeaderLen:pageTokenHeaderLen+chatLen], chatID.GetValue()) {
		return nil, false
	}
	cursor := b[pageTokenHeaderLen+chatLen:]
	return &PageCursor{
		At: time.Unix(0, int64(binary.BigEndian.Uint64(cursor[:8]))).UTC(),
		ID: append([]byte(nil), cursor[8:]...),
	}, true
}

// GetPaymentIntentId gives the caller the intent ID their payment into a
// request must use, the same on every call until a payment uses it: for a
// split, the one drawn for the caller's share when the request was created
// (see PaymentRequest.PaymentIntentIDs); for a collection, the one issued to
// the caller by their first call (see Store.GetOrCreatePayerIntent).
//
// For a split, the result is decided in this order: a request that does not
// exist is NOT_FOUND, as for GetPaymentRequest; the caller must be able to
// read its chat in full (DENIED); the caller must hold a share a payment
// pays, which neither the creator nor a member with no share does
// (NOT_A_PAYER); the share must be unpaid, by payment or by hand
// (ALREADY_PAID), whatever the request's status; and the request must be open
// as of now (NOT_OPEN, see PaymentRequest.IsOpenAt), since a payment's
// validation refuses one into a request that is not.
//
// For a collection (see collectionIntentID), in this order: NOT_FOUND; the
// caller must be able to read the chat in full and be a member of it
// (DENIED: a non-member who satisfies a public group's listener rules reads
// it but does not pay into it); the creator never pays into their own request
// (NOT_A_PAYER); a caller who has contributed has nothing left to pay
// (ALREADY_PAID), whatever the request's status; and the request must be open
// as of now (NOT_OPEN). Only then is an ID issued, so no ID is ever stored for
// a request a caller cannot pay into.
//
// The caller's standing is asked of chat.Access itself, never its Reads
// view, so membership is read from the store: an ID is a credential, and a
// member who has just left is never handed one on a remembered membership.
//
// The ID is a secret until used and is never logged.
func (s *Server) GetPaymentIntentId(ctx context.Context, req *paymentrequestpb.GetPaymentIntentIdRequest) (*paymentrequestpb.GetPaymentIntentIdResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(
		zap.String("user_id", model.UserIDString(userID)),
		zap.String("payment_request_id", hex.EncodeToString(req.GetPaymentRequestId().GetValue())),
	)

	r, err := s.requests.Get(ctx, req.PaymentRequestId)
	switch {
	case errors.Is(err, ErrNotFound):
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure getting payment request")
		return nil, status.Error(codes.Internal, "")
	}

	if r.IsCollection() {
		return s.collectionIntentID(ctx, log, r, userID)
	}

	canListen, err := s.access.CanListen(ctx, r.ChatID, userID)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure determining listener standing")
		return nil, status.Error(codes.Internal, "")
	}
	if !canListen {
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_DENIED}, nil
	}

	share := r.Share(userID)
	if share == nil || proto.Equal(userID, r.Creator) {
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_NOT_A_PAYER}, nil
	}
	if share.GetPaid() != nil {
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_ALREADY_PAID}, nil
	}
	if !r.IsOpenAt(s.now()) {
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_NOT_OPEN}, nil
	}

	intentID := r.PaymentIntentID(userID)
	if intentID == nil {
		// Validate guarantees every debtor's share one.
		log.Warn("Debtor's share has no payment intent id")
		return nil, status.Error(codes.Internal, "")
	}
	return &paymentrequestpb.GetPaymentIntentIdResponse{
		Result:          paymentrequestpb.GetPaymentIntentIdResponse_OK,
		PaymentIntentId: &commonpb.IntentId{Value: append([]byte(nil), intentID...)},
	}, nil
}

// collectionIntentID answers GetPaymentIntentId for the collection r, read
// already (see GetPaymentIntentId for the order its results are decided in).
//
// Membership is asked for as well as full reading, in one standing: a
// collection asks the members of its chat, and a non-member who satisfies a
// public group's listener rules may see it but not pay into it. The caller's
// record is read before anything is issued, so a caller who has contributed
// is ALREADY_PAID whatever the request's status, and a request that is not
// open issues nothing. The issue itself (Store.GetOrCreatePayerIntent) is
// idempotent and agrees on one ID under concurrent first calls; a
// contribution recorded between the read and the issue shows as Paid on what
// it returns, and is ALREADY_PAID too. Issuing an ID moves no version and
// announces nothing: it is not a change to the request.
func (s *Server) collectionIntentID(ctx context.Context, log *zap.Logger, r *PaymentRequest, userID *commonpb.UserId) (*paymentrequestpb.GetPaymentIntentIdResponse, error) {
	standing, err := s.access.ListenerStanding(ctx, r.ChatID, userID, messagingpb.ViewMode_FULL)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure determining listener standing")
		return nil, status.Error(codes.Internal, "")
	}
	if !standing.CanListen || !standing.IsMember {
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_DENIED}, nil
	}

	if proto.Equal(userID, r.Creator) {
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_NOT_A_PAYER}, nil
	}

	held, err := s.requests.GetPayerIntent(ctx, r.ID, userID)
	switch {
	case errors.Is(err, ErrNotFound):
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure getting payer intent")
		return nil, status.Error(codes.Internal, "")
	case held.Paid != nil:
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_ALREADY_PAID}, nil
	}

	if !r.IsOpenAt(s.now()) {
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_NOT_OPEN}, nil
	}

	candidate, err := NewPaymentIntentID()
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure drawing payment intent id")
		return nil, status.Error(codes.Internal, "")
	}
	issued, err := s.requests.GetOrCreatePayerIntent(ctx, r.ID, userID, candidate)
	switch {
	case errors.Is(err, ErrNotFound):
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_NOT_FOUND}, nil
	case errors.Is(err, ErrNotAPayer):
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_NOT_A_PAYER}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure issuing payment intent id")
		return nil, status.Error(codes.Internal, "")
	}
	if issued.Paid != nil {
		return &paymentrequestpb.GetPaymentIntentIdResponse{Result: paymentrequestpb.GetPaymentIntentIdResponse_ALREADY_PAID}, nil
	}
	return &paymentrequestpb.GetPaymentIntentIdResponse{
		Result:          paymentrequestpb.GetPaymentIntentIdResponse_OK,
		PaymentIntentId: &commonpb.IntentId{Value: append([]byte(nil), issued.IntentID...)},
	}, nil
}

// GetPayers pages one section of a request's Payers, each section in the
// order PayerSection gives it, and carries the request's version as of the
// read.
//
// A split's Payers are computed from the request as one read of it (see
// PaymentRequest.PayersPage), whose version the page carries. A collection's
// are its contributions, all paid: its UNPAID section is always an empty page,
// and its PAID section is read from the store (Store.GetCollectionPayersPage)
// after the request, whose version the page carries (see collectionPayers).
// Paging tokens are the same for both types.
//
// A token that is malformed or bound to another request or section is
// InvalidArgument, checked before anything is read. Then, as for
// GetPaymentRequest, a request that does not exist is NOT_FOUND and the caller
// must be able to read its chat in full (DENIED), asked through
// chat.Access.Reads.
func (s *Server) GetPayers(ctx context.Context, req *paymentrequestpb.GetPayersRequest) (*paymentrequestpb.GetPayersResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(
		zap.String("user_id", model.UserIDString(userID)),
		zap.String("payment_request_id", hex.EncodeToString(req.GetPaymentRequestId().GetValue())),
	)

	section, ok := payerSectionFromProto(req.Section)
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "invalid section")
	}

	limit := maxPageSize
	if pageSize := req.GetQueryOptions().GetPageSize(); pageSize > 0 && int(pageSize) < limit {
		limit = int(pageSize)
	}

	// A token names the request and section it was minted for: one replayed
	// into another would be a valid position there, so it is refused rather
	// than resumed.
	var after *PayerCursor
	if token := req.GetQueryOptions().GetPagingToken(); token != nil {
		cursor, ok := decodePayerPageToken(token, req.PaymentRequestId, section)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid paging token")
		}
		after = cursor
	}

	r, err := s.requests.Get(ctx, req.PaymentRequestId)
	switch {
	case errors.Is(err, ErrNotFound):
		return &paymentrequestpb.GetPayersResponse{Result: paymentrequestpb.GetPayersResponse_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure getting payment request")
		return nil, status.Error(codes.Internal, "")
	}

	canListen, err := s.access.Reads().CanListen(ctx, r.ChatID, userID)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure determining listener standing")
		return nil, status.Error(codes.Internal, "")
	}
	if !canListen {
		return &paymentrequestpb.GetPayersResponse{Result: paymentrequestpb.GetPayersResponse_DENIED}, nil
	}

	var (
		page []*paymentrequestpb.Payer
		next *PayerCursor
	)
	if r.IsCollection() {
		page, next, err = s.collectionPayers(ctx, r, section, after, limit)
		if err != nil {
			log.With(zap.Error(err)).Warn("Failure reading collection payers page")
			return nil, status.Error(codes.Internal, "")
		}
	} else {
		page, next = r.PayersPage(section, after, limit)
	}
	resp := &paymentrequestpb.GetPayersResponse{
		Result:  paymentrequestpb.GetPayersResponse_OK,
		Payers:  page,
		HasMore: next != nil,
		Version: r.Version,
	}
	if next != nil {
		resp.PagingToken = encodePayerPageToken(req.PaymentRequestId, section, next)
	}
	return resp, nil
}

// collectionPayers reads up to limit of the collection r's Payers in section,
// strictly after the cursor, and the cursor to resume from when more follow
// (nil otherwise). The unpaid section is always empty: nothing is owed a
// collection, and a member who holds an intent ID they have not contributed
// with is not a Payer. The paid section is read from the store, asking for
// one more than it shows so has_more is exact.
//
// r was read before the page, and its version is the one the page carries.
// A contribution recorded between the two reads may already be on the page
// while the version predates it; that is harmless, since a client applies
// every update past the page's version on top, replacing a Payer by user_id
// (see the GetPayers RPC), so the contribution's update changes nothing the
// page already shows. Reading the request after the page instead could carry
// a version whose change the page lacks, and that update would then never be
// applied.
func (s *Server) collectionPayers(ctx context.Context, r *PaymentRequest, section PayerSection, after *PayerCursor, limit int) ([]*paymentrequestpb.Payer, *PayerCursor, error) {
	if section != PayerSectionPaid {
		return nil, nil, nil
	}
	page, err := s.requests.GetCollectionPayersPage(ctx, r.ID, after, limit+1)
	if err != nil {
		return nil, nil, err
	}
	if len(page) <= limit {
		return page, nil, nil
	}
	page = page[:limit]
	return page, PaidPayerCursor(page[limit-1]), nil
}

// payerSectionFromProto maps a request's Payer section onto PayerSection.
func payerSectionFromProto(section paymentrequestpb.GetPayersRequest_Section) (PayerSection, bool) {
	switch section {
	case paymentrequestpb.GetPayersRequest_UNPAID:
		return PayerSectionUnpaid, true
	case paymentrequestpb.GetPayersRequest_PAID:
		return PayerSectionPaid, true
	default:
		return 0, false
	}
}

// encodePayerPageToken serializes a GetPayers page's resume position, bound to
// the request and section it pages: the version byte, the section and the
// request ID, then the cursor (see PayerCursor): in the unpaid section the
// share's position as a big-endian uint32, and in the paid section paid_at as
// big-endian Unix seconds and nanoseconds, then the user ID.
func encodePayerPageToken(id *paymentrequestpb.PaymentRequestId, section PayerSection, cursor *PayerCursor) *commonpb.PagingToken {
	buf := make([]byte, 0, payerPageTokenPaidLen)
	buf = append(buf, payerPageTokenVersion, byte(section))
	buf = append(buf, id.Value...)
	switch section {
	case PayerSectionUnpaid:
		buf = binary.BigEndian.AppendUint32(buf, cursor.Position)
	case PayerSectionPaid:
		buf = binary.BigEndian.AppendUint64(buf, uint64(cursor.PaidAt.Unix()))
		buf = binary.BigEndian.AppendUint32(buf, uint32(cursor.PaidAt.Nanosecond()))
		buf = append(buf, cursor.UserID...)
	}
	return &commonpb.PagingToken{Value: buf}
}

// decodePayerPageToken parses a token minted for id and section; a malformed
// token, or one bound to another request or section, is refused.
func decodePayerPageToken(token *commonpb.PagingToken, id *paymentrequestpb.PaymentRequestId, section PayerSection) (*PayerCursor, bool) {
	b := token.GetValue()
	const header = 2 + IDSize
	if len(b) < header || b[0] != payerPageTokenVersion || b[1] != byte(section) {
		return nil, false
	}
	if !bytes.Equal(b[2:header], id.GetValue()) {
		return nil, false
	}
	rest := b[header:]
	switch section {
	case PayerSectionUnpaid:
		if len(b) != payerPageTokenUnpaidLen {
			return nil, false
		}
		return &PayerCursor{Position: binary.BigEndian.Uint32(rest)}, true
	case PayerSectionPaid:
		if len(b) != payerPageTokenPaidLen {
			return nil, false
		}
		nanos := binary.BigEndian.Uint32(rest[8:12])
		if nanos >= uint32(time.Second) {
			return nil, false
		}
		return &PayerCursor{
			PaidAt: time.Unix(int64(binary.BigEndian.Uint64(rest[:8])), int64(nanos)).UTC(),
			UserID: append([]byte(nil), rest[12:]...),
		}, true
	default:
		return nil, false
	}
}

// ClosePaymentRequest closes an open request. A request that does not exist is
// NOT_FOUND, and only its creator may close it (DENIED), whatever their
// standing in its chat now. Closing a request that is not open, stored final
// or past its ends_at, is the no-op OK (see Store.Close), answered with the
// request as it is. A real close is announced (see Publisher.Closed).
func (s *Server) ClosePaymentRequest(ctx context.Context, req *paymentrequestpb.ClosePaymentRequestRequest) (*paymentrequestpb.ClosePaymentRequestResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(
		zap.String("user_id", model.UserIDString(userID)),
		zap.String("payment_request_id", hex.EncodeToString(req.GetPaymentRequestId().GetValue())),
	)

	r, err := s.requests.Get(ctx, req.PaymentRequestId)
	switch {
	case errors.Is(err, ErrNotFound):
		return &paymentrequestpb.ClosePaymentRequestResponse{Result: paymentrequestpb.ClosePaymentRequestResponse_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure getting payment request")
		return nil, status.Error(codes.Internal, "")
	}
	if !proto.Equal(r.Creator, userID) {
		return &paymentrequestpb.ClosePaymentRequestResponse{Result: paymentrequestpb.ClosePaymentRequestResponse_DENIED}, nil
	}

	now := s.now()
	r, changed, err := s.requests.Close(ctx, req.PaymentRequestId, now)
	switch {
	case errors.Is(err, ErrNotFound):
		return &paymentrequestpb.ClosePaymentRequestResponse{Result: paymentrequestpb.ClosePaymentRequestResponse_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure closing payment request")
		return nil, status.Error(codes.Internal, "")
	}
	if changed {
		if err := s.publisher.Closed(ctx, r, now); err != nil {
			log.With(zap.Error(err)).Warn("Failure announcing payment request close")
		}
	}

	return &paymentrequestpb.ClosePaymentRequestResponse{
		Result:         paymentrequestpb.ClosePaymentRequestResponse_OK,
		PaymentRequest: r.ToProto(now),
	}, nil
}

// MarkPaid marks a debtor's share paid by hand (Paid.Manual). A request
// that does not exist is NOT_FOUND, only its creator may mark a share
// (DENIED), and the request must have a share for the user (NOT_A_SHARE),
// which a collection never does: nothing in one is marked paid by hand. A
// share already paid, by payment, by hand or from creation, is the no-op OK
// whatever the request's status; an unpaid share of a request that is not
// open is NOT_OPEN (see Store.PayShare). No message is posted; a real change
// is announced (see Publisher.SharePaid).
func (s *Server) MarkPaid(ctx context.Context, req *paymentrequestpb.MarkPaidRequest) (*paymentrequestpb.MarkPaidResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}

	log := s.log.With(
		zap.String("user_id", model.UserIDString(userID)),
		zap.String("payment_request_id", hex.EncodeToString(req.GetPaymentRequestId().GetValue())),
		zap.String("debtor_id", model.UserIDString(req.GetUserId())),
	)

	r, err := s.requests.Get(ctx, req.PaymentRequestId)
	switch {
	case errors.Is(err, ErrNotFound):
		return &paymentrequestpb.MarkPaidResponse{Result: paymentrequestpb.MarkPaidResponse_NOT_FOUND}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure getting payment request")
		return nil, status.Error(codes.Internal, "")
	}
	if !proto.Equal(r.Creator, userID) {
		return &paymentrequestpb.MarkPaidResponse{Result: paymentrequestpb.MarkPaidResponse_DENIED}, nil
	}
	if r.IsCollection() || r.Share(req.UserId) == nil {
		return &paymentrequestpb.MarkPaidResponse{Result: paymentrequestpb.MarkPaidResponse_NOT_A_SHARE}, nil
	}

	now := s.now()
	paid := &paymentrequestpb.Paid{
		PaidAt: timestamppb.New(now),
		How:    &paymentrequestpb.Paid_Manual_{Manual: &paymentrequestpb.Paid_Manual{}},
	}
	r, changed, completed, err := s.requests.PayShare(ctx, req.PaymentRequestId, req.UserId, paid, now)
	switch {
	case errors.Is(err, ErrNotFound):
		return &paymentrequestpb.MarkPaidResponse{Result: paymentrequestpb.MarkPaidResponse_NOT_FOUND}, nil
	case errors.Is(err, ErrNotAShare):
		return &paymentrequestpb.MarkPaidResponse{Result: paymentrequestpb.MarkPaidResponse_NOT_A_SHARE}, nil
	case errors.Is(err, ErrNotOpen):
		return &paymentrequestpb.MarkPaidResponse{Result: paymentrequestpb.MarkPaidResponse_NOT_OPEN}, nil
	case err != nil:
		log.With(zap.Error(err)).Warn("Failure marking share paid")
		return nil, status.Error(codes.Internal, "")
	}
	if changed {
		if err := s.publisher.SharePaid(ctx, r, req.UserId, completed, now); err != nil {
			log.With(zap.Error(err)).Warn("Failure announcing share paid")
		}
	}

	return &paymentrequestpb.MarkPaidResponse{
		Result:         paymentrequestpb.MarkPaidResponse_OK,
		PaymentRequest: r.ToProto(now),
	}, nil
}
