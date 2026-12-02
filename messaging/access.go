package messaging

import (
	"context"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"

	"github.com/code-payments/flipcash2-server/chat"
)

// The gates every Messaging RPC passes through before touching a chat, each a
// thin projection of the chat domain's Access (see chat.Access for the
// definitions and the reasoning) onto this server's logging and error
// conventions. The read gates (reading, overlayStanding and isMemberForRead)
// ask through chat.Access.Reads, which remembers a group member's membership
// for a few seconds, since a client reads one group in bursts; every other
// gate asks the Access itself and reads membership from the store, so a
// member who left is refused a write or a send at once on every server,
// while their reads through another server may lag by that window (see
// chat.Access for the window). Which RPC sits behind which gate:
//
//   - reading: every read that returns messages — GetMessage, GetMessages,
//     GetDelta. It answers not just whether the caller may read but how the
//     read is answered, full or redacted (see chat.ListenerStanding.Reading), from the
//     caller's standing and the ViewMode they asked for. A member always
//     reads in full; a non-member reads a group in full if they satisfy its
//     listener rules, so a qualifying user can preview a group before joining,
//     and every non-member does when the group carries none, and redacted
//     otherwise, so any registered user can see a gated group's shape (see
//     present). A user the group's creator has banned reads it redacted
//     whatever its rules say of them (see chat.Access). Whoever is answered
//     at all, in full or redacted, is answered with the messages' reactions
//     attached (see present): it is the same set of users overlayStanding
//     answers, since any reading but a denial implies CanPreview.
//   - overlayStanding: the reaction summaries and reactor lists. They carry
//     no ViewMode, since they return no message, and are answered for anyone
//     who may read the chat at all — a member, or any non-member of a public
//     group, whatever its rules say of them (see
//     chat.ListenerStanding.CanPreview). Reactions are an overlay: who reacted, with
//     what, on which message is the conversation's movement, which a
//     redacted view shows, not its words, and the event stream delivers the
//     same overlay to a redacted preview (see redact.ChatUpdate). The gate is
//     found without evaluating a rule, the way a REDACTED read is, so it
//     costs a membership read and the group's rules, never a valuation.
//   - isMember: every write that is not a send but is still a member's alone.
//     A pointer advance leaves a per-user item in the chat's partition, and a
//     reaction is something other members see, so neither is open to a
//     non-member however well they satisfy the rules.
//   - isMemberForRead: a read only a member is answered, which writes
//     nothing — a cash message's return status
//     (GetCashMessageReturnStatus).
//   - canSpeak and speakerStanding: every send — a message, an edit, a
//     typing notification. Members who satisfy the listener and speaker
//     rules, which in a DM with the Flipcash team account include a Never
//     rule no one satisfies (see chat.RuleEvaluator); in a private group,
//     members of one that has its chat key, with no rule asked (see
//     chat.Access.SpeakerStanding); and in any group, only while its creator
//     has not silenced them (see chat.Silence), which is read on every ask
//     and never remembered. A send or edit asks for the whole standing,
//     since it also says what the chat takes — plaintext, or encrypted
//     content under which scheme — which encryptionVerdict applies to the
//     content; a typing notification carries nothing to judge and asks the
//     boolean.
//   - canDelete: a deletion. The speaker gate, except that a silence does not
//     refuse it (see chat.Access.CanDelete): a silenced member may still
//     delete their own messages, while a non-member, a member a rule
//     excludes, or a member of a keyless private group may not.
//
// A member's read is answered on membership alone, without evaluating a rule,
// even though a listener rule is what admitted them: reads are the hot path,
// and a listener rule can be costly to evaluate (a minimum balance is a
// valuation by the OCP server). The membership record stands for the rules on
// a member — someone the rules admitted, who remains admitted until they
// leave or are removed. Membership does not track the rules, by decision (see
// chat.RuleEvaluator): a member who no longer satisfies a listener rule
// (their balance drops, their staff flag is revoked, the group raises its
// minimum balance) is grandfathered, keeps reading, and is denied only on the
// send paths, where the rules are evaluated. A non-member's read does
// evaluate the rules, since nothing else can admit them; Access bounds what
// that costs.

// messageRead is a read of a chat's messages as the reading gate resolved it:
// how it is answered (see chat.Reading) and for whom. The messages are
// presented under it (see present), which needs more than the verdict: their
// reactions are attached for the viewer, and only a member can have reactions
// of their own to mark (see applySelfReactions).
type messageRead struct {
	chatID   *commonpb.ChatId
	userID   *commonpb.UserId
	isMember bool
	reading  chat.Reading
}

func (s *Server) reading(ctx context.Context, log *zap.Logger, chatID *commonpb.ChatId, userID *commonpb.UserId, mode messagingpb.ViewMode) (messageRead, error) {
	standing, err := s.access.Reads().ListenerStanding(ctx, chatID, userID, mode)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure determining chat standing")
		return messageRead{reading: chat.ReadingDenied}, status.Error(codes.Internal, "")
	}
	return messageRead{
		chatID:   chatID,
		userID:   userID,
		isMember: standing.IsMember,
		reading:  standing.Reading(mode),
	}, nil
}

// overlayStanding is the caller's standing in the chat as needed to answer a
// read of its reaction overlay: CanPreview says whether they are answered at
// all, IsMember whether they can have an overlay entry of their own (see
// applySelfReactions). It is found under ViewMode REDACTED so that no rule is
// evaluated and no admission remembered (see chat.Access.ListenerStanding): a
// redacted reader and a full one see the same overlay, so its verdict is
// never needed.
func (s *Server) overlayStanding(ctx context.Context, log *zap.Logger, chatID *commonpb.ChatId, userID *commonpb.UserId) (chat.ListenerStanding, error) {
	standing, err := s.access.Reads().ListenerStanding(ctx, chatID, userID, messagingpb.ViewMode_REDACTED)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure determining chat standing")
		return chat.ListenerStanding{}, status.Error(codes.Internal, "")
	}
	return standing, nil
}

func (s *Server) isMember(ctx context.Context, log *zap.Logger, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	ok, err := s.access.IsMember(ctx, chatID, userID)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure checking chat membership")
		return false, status.Error(codes.Internal, "")
	}
	return ok, nil
}

// isMemberForRead is isMember for a read that returns something only a member
// sees and writes nothing, answered through the Reads view (see above).
func (s *Server) isMemberForRead(ctx context.Context, log *zap.Logger, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	ok, err := s.access.Reads().IsMember(ctx, chatID, userID)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure checking chat membership")
		return false, status.Error(codes.Internal, "")
	}
	return ok, nil
}

func (s *Server) canSpeak(ctx context.Context, log *zap.Logger, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	ok, err := s.access.CanSpeak(ctx, chatID, userID)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure checking chat speak access")
		return false, status.Error(codes.Internal, "")
	}
	return ok, nil
}

func (s *Server) canDelete(ctx context.Context, log *zap.Logger, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	ok, err := s.access.CanDelete(ctx, chatID, userID)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure checking chat delete access")
		return false, status.Error(codes.Internal, "")
	}
	return ok, nil
}

func (s *Server) speakerStanding(ctx context.Context, log *zap.Logger, chatID *commonpb.ChatId, userID *commonpb.UserId) (chat.SpeakerStanding, error) {
	speaker, err := s.access.SpeakerStanding(ctx, chatID, userID)
	if err != nil {
		log.With(zap.Error(err)).Warn("Failure checking chat speak access")
		return chat.SpeakerStanding{}, status.Error(codes.Internal, "")
	}
	return speaker, nil
}
