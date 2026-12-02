package chat

import (
	"context"
	"errors"
	"time"

	"github.com/ReneKroon/ttlcache"
	"golang.org/x/sync/errgroup"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"

	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

// DefaultListenerAdmissionTTL is how long Access remembers that a non-member
// satisfied a group's listener rules (see Access.CanListen). It bounds how long a
// reader whose balance has since dropped, or whose staff flag was since
// revoked, keeps reading before the rules are asked again.
const DefaultListenerAdmissionTTL = 30 * time.Second

// DefaultSpeakerAdmissionTTL is how long Access remembers that a member of a
// public group satisfied its listener and speaker rules (see
// Access.SpeakerStanding). It bounds how long a member whose balance has
// since dropped, or whose staff flag was since revoked, keeps speaking before
// the rules are asked again.
const DefaultSpeakerAdmissionTTL = 30 * time.Second

// DefaultMemberReadTTL is how long the Reads view of Access remembers that a
// user is a member of a group (see Access.Reads). It bounds how long a member
// who left or was banned through another server keeps reading the group's
// content through that view.
const DefaultMemberReadTTL = 5 * time.Second

// keyedIdleTTL is how long Access remembers that a private group has its key
// after it last asked (see hasKey). The answer never goes stale; the window
// only bounds the cache by the groups in use.
const keyedIdleTTL = time.Hour

// Access answers the questions every chat and messaging RPC asks before acting
// on behalf of a user, so the chat and messaging services — and any other
// domain that gates on a chat, such as a blob granted to a chat's audience —
// enforce one definition of who may do what in a chat:
//
//   - IsMember: is the user on the chat's roster. The gate on every write that
//     is not a send but still belongs to a member alone — a pointer advance, a
//     reaction — and on anything that would leave a record in the chat on the
//     user's behalf.
//   - CanListen: may the user see the chat — its metadata, its messages, its
//     pointers and reactions. A member always may. A non-member may read a
//     public group, and only a public group, if they satisfy its listener
//     rules right now, which every non-member does when it carries none.
//   - CanSpeak: may the user produce something other members see — a message,
//     an edit, a typing notification. Members only, only as the chat's
//     governance allows, and in a group only while its creator has not
//     silenced them (see Silence).
//   - CanDelete: may the user delete their own message. CanSpeak, except that
//     a silence does not take it away: a silenced member may still take back
//     what they said.
//   - SharePrivateGroup: is a given group proof that two users share a
//     private group, so that one may open a DM with the other without paying
//     the recipient's fee. Unlike the others it is a question about two
//     users, asked of a chat neither will act in.
//
// Membership is always checked first: it is the cheaper check (a keyed read,
// cached for a DM, and remembered briefly for a group on the Reads view, see
// below), and it answers for a member without evaluating a rule — a
// member whose balance has since dipped under the group's requirement is still
// a member and still reads (see messaging/access.go for why membership stands
// for the rules on a member's reads). Past membership, each gate switches on
// how the chat is governed (see governance): a DM, a public group governed by
// its rules, or a private group governed by its creator and key. Rules are
// evaluated only where they decide the answer: for a non-member's read of a
// public group, and for a send in a DM or a public group.
//
// Evaluating a group's listener rules on behalf of a non-member is what lets
// someone who satisfies them preview the group before joining. It is also a
// cost the RuleEvaluator was designed to avoid: a minimum balance is a
// valuation by the OCP server, and a non-member browsing a group would pay it
// on every page. So a non-member's admission is remembered for
// listenerAdmissionTTL, and only an admission — a refusal is never cached, so a
// user who tops up their balance is admitted on their very next read. The
// window is the same kind of lag a member already has indefinitely: for its
// duration a reader who no longer satisfies the rules keeps reading. A hit
// does not extend the window, so a reader who keeps reading is re-evaluated
// once per window, not never.
//
// A member's speech in a public group is remembered the same way, for
// speakerAdmissionTTL, since every send, edit, deletion and typing
// notification asks the rules again and a balance rule makes each one a
// valuation. The cache stands in for the rules' verdict only, never for
// membership, which every speaker ask reads from the store, on the Reads view
// too (see below): a member who leaves is refused speech at once (leaving
// does not forget the admission, so one who rejoins within the window speaks
// on it, having passed JoinChat's own rules). Only an admission is
// remembered, so a member who tops up speaks on
// their next send, and a hit does not extend the window. Only a verdict that
// read something is remembered: a public group with no rules, or whose only
// rule is that its creator speaks, is decided off the rules alone, as
// cheaply as a remembered verdict is found, so nothing is kept for it (see
// RuleSet.speakingReadsState). A group with listener rules and no speaker
// rules is remembered, since a speak check evaluates its listener rules.
// DMs and private groups are not remembered: neither values a balance to
// speak (see dmSpeaker and privateGroupSpeaker).
//
// A group's membership is remembered for reads of its content, on one view of
// Access alone (see Reads). The view shares everything with the Access it
// came from, its store, its evaluator and every cache, except that its group
// membership reads (IsMember, IsMemberWithChat, and the membership every
// listener standing starts from: ListenerStanding, ListenerStandingWithRules,
// ListenerStandingWithChat, CanListen, CanListenWithRules) remember a
// positive answer for memberReadTTL. The Access itself always reads
// membership from the store. The view is for reads that return a chat's
// content and nothing more: its messages, their reactions and a cash
// message's return status (see messaging/access.go), its pinned messages
// (Server.GetPinnedMessages), its roster (Server.GetRoster), its payment
// requests and their payers, and its polls. A client's reads of one group come
// in bursts, several within a couple of seconds when it opens the chat or
// reconnects, so five seconds takes the repeats in a burst off the store while
// keeping the lag short; the reads an active group draws every few seconds
// are left to the store past that.
//
// Nothing that acts on membership goes through the view: no write (a pointer
// advance, a reaction, a vote, a pin, an edit, an invite, a key envelope, a
// mute, a moderation action, a lobby admission), nothing that issues a
// credential (a payment request's intent ID through GetPaymentIntentId),
// nothing that reports membership back to the client (Server.GetChat's
// viewer state, a StartChat replay), and no group preview stream, which a
// stale positive would deny to a user who just left. Speech never does
// either: SpeakerStanding, CanSpeak and CanDelete read membership from the
// store on the view too, as SharePrivateGroup does.
//
// Only a group's membership is remembered, and only a positive: a DM's
// membership is fixed at its creation and costs no read past the store's own
// cache or the DM's record, and a negative or an error is never kept, so a
// user who joins reads at once. A hit does not extend the window. The window
// is the lag a removal has on the view: a member who left or was banned
// through another server keeps reading the group in full through the view on
// this one for up to memberReadTTL after the read that remembered them. The
// server that made the removal forgets the entry at once (see ForgetMember),
// so the removed member's next read there is refused, unless a read that
// found them a member before the removal fills the entry again after it was
// forgotten; that entry lives out the window, as it would on another server.
// Speech and writes are never affected, since they read the store.
//
// A DM admits its two members and no one else (see governanceDm). A public
// group without listener rules is open: an empty set is satisfied by
// everyone, as the RuleEvaluator says of it, so every registered non-member
// reads it in full and anyone may join it (see Server.JoinChat), and its
// public view is shown (see PublicListenerStanding). Reads and joins agree on
// this, since gating a read that a join, open to all, would grant protects
// nothing. Every group created through StartChat carries a minimum listener
// balance (see RulesFromProto), but the store does not require one, so a
// group written before that rule existed, or by an operator, may carry none
// and is open. A group meant to be its members' alone carries a listener
// rule; one with speaker rules alone (see Chat.MinimumSpeakerBalance) is
// open to read and join, and gated only to speak.
//
// A non-member of a group whose listener rules they do not satisfy is not
// nothing to the group: they may read it redacted (see ListenerStanding.CanPreview and
// redact.Message) — that the messages exist and their shape, never what they
// say. Every non-member of a public group may, whatever its rules. What a read is answered
// with — full, redacted, or nothing — is the viewer's standing combined with
// what the client asked for (see ListenerStanding.Reading and messagingpb.ViewMode):
// a client that wants a group blurred asks for REDACTED, and is answered from
// membership and the rules' existence without the rules being evaluated.
//
// A private group (see Chat.IsPrivate) is its members' alone in every form:
// no non-member listens to it or previews it, whatever mode they ask under,
// and it has no public view. That is decided by its governance
// (governancePrivateGroup), on the flag itself, and never by its rules: it
// has no RuleSet, so a record written with rules cannot open it. Its record is still
// shown to any registered user (see Server.GetChat), which is how a user sees
// what they would ask to join. Its members speak in it on membership and the
// group's key alone (see privateGroupSpeaker), which it has once its creator
// stores their envelope or, for a group the team account created for a user,
// from its creation, which wrote its members' envelopes (see hasKey). The team
// is its creator in name only: it has no client, so nothing a creator alone
// may do (admit, invite, pin, edit, moderate) is done in such a group through
// an RPC, and nothing here makes an exception for its members to do it.
//
// A group's creator moderates it (see Server.SilenceUser and Server.BanUser),
// and both restrictions are answered here, read from the user's ViewerState
// in the group, strongly consistent, on every ask that turns on one — never
// remembered, so a restriction takes effect on the very next ask on every
// server:
//
//   - A silence takes speech from a member: CanSpeak is false while it is
//     active (see ViewerState.ActiveSilence), whatever the chat's governance
//     would say. It is read alongside membership on every speaker ask in a
//     group, public or private, and judged after the governance's verdict, so
//     a remembered admission to speak (see above) answers the rules alone and
//     never hides a silence. Deletion of one's own messages is carved out
//     (see CanDelete); everything else a silence leaves alone — reading,
//     reacting, voting, paying into a payment request, boosting — gates on
//     membership or reading and never asks.
//   - A ban takes a full read from a non-member of a public group, whatever
//     its listener rules say of them: a banned user previews it, redacted, as
//     anyone may (see publicGroupNonMember). It is read only once the rules or
//     a remembered admission would grant a full read, since that is all a ban
//     takes away, and then on every such ask, so an admission from before the
//     ban never outlives it. A REDACTED read reads no ban, since it is
//     answered without the rules either way, and anyone may see a public
//     group's public view.
//     A banned user is never a member (see ErrBanned), so no member's gate
//     reads one, and a private group gives a non-member nothing already.
//
// A DM has no creator to moderate it, so no DM ask reads a restriction.
//
// A chat that does not exist admits no one: IsMember, CanListen and CanSpeak all
// report false, not ErrChatNotFound, for a chat ID nothing is stored under. A
// caller that must tell NOT_FOUND from DENIED reads the canonical record itself
// and asks with CanListenWithRules or ListenerStandingWithRules.
type Access struct {
	chats Store
	rules *RuleEvaluator

	// admitted remembers, by (group, user), that a non-member satisfied the
	// group's listener rules. Positive entries only (see above). A nil cache
	// means admissions are not remembered (see WithListenerAdmissionTTL).
	admitted    *ttlcache.Cache
	admittedTTL time.Duration

	// speakers remembers, by (group, user), that a member satisfied a public
	// group's listener and speaker rules. Positive entries only (see above). A
	// nil cache means speech is not remembered (see WithSpeakerAdmissionTTL).
	speakers    *ttlcache.Cache
	speakersTTL time.Duration

	// keyed remembers, by group, that a private group has its key (see
	// hasKey). Positive entries only, each held until it goes unread for
	// keyedIdleTTL: a group that has its key has it for good, so an entry is
	// never stale, and dropping an idle one only bounds the cache by the
	// groups in use. A group the team account created is never entered,
	// since its key is known without a read.
	keyed *ttlcache.Cache

	// members remembers, by (group, user), that a user is a member of a
	// group, for the Reads view alone. Positive entries only (see above). A
	// nil cache means membership is never remembered (see
	// WithMemberReadTTL).
	members    *ttlcache.Cache
	membersTTL time.Duration

	// forReads is set on the Reads view alone, and is what makes its group
	// membership reads consult members. reads is that view, built once at
	// construction, so asking for it allocates nothing; the view's own reads
	// is itself.
	forReads bool
	reads    *Access
}

// AccessOption configures an Access at construction.
type AccessOption func(*Access)

// WithListenerAdmissionTTL overrides DefaultListenerAdmissionTTL: how long a
// non-member's satisfied listener rules stand before they are evaluated again.
// A zero or negative TTL remembers nothing, so every non-member read evaluates
// the rules — for tests, or for a deployment that would rather pay the
// valuation than tolerate the window.
func WithListenerAdmissionTTL(ttl time.Duration) AccessOption {
	return func(a *Access) {
		a.admittedTTL = ttl
	}
}

// WithSpeakerAdmissionTTL overrides DefaultSpeakerAdmissionTTL: how long a
// member's satisfied rules in a public group stand before they are evaluated
// again for a send. A zero or negative TTL remembers nothing, so every send
// evaluates the rules — for tests, or for a deployment that would rather pay
// the valuation than tolerate the window.
func WithSpeakerAdmissionTTL(ttl time.Duration) AccessOption {
	return func(a *Access) {
		a.speakersTTL = ttl
	}
}

// WithMemberReadTTL overrides DefaultMemberReadTTL: how long the Reads view
// remembers that a user is a member of a group (see Access.Reads). A zero or
// negative TTL remembers nothing, so the Reads view reads membership from the
// store on every ask, as the Access itself does — for tests, or for a
// deployment that would rather pay the read than tolerate the window.
func WithMemberReadTTL(ttl time.Duration) AccessOption {
	return func(a *Access) {
		a.membersTTL = ttl
	}
}

// NewAccess constructs an Access over the chat store the servers read
// membership from and the RuleEvaluator they evaluate rules with. The store
// should be the caching store in production, so a DM's membership and a
// group's rules cost no read in steady state.
//
// One Access is meant to serve every server that gates on a chat: the chat
// and messaging servers take it at construction rather than building their
// own, so a non-member's admission is evaluated and remembered once, in one
// window, whichever service they read through — and so the window is
// configured in one place.
func NewAccess(chats Store, rules *RuleEvaluator, opts ...AccessOption) *Access {
	a := &Access{
		chats:       chats,
		rules:       rules,
		admittedTTL: DefaultListenerAdmissionTTL,
		speakersTTL: DefaultSpeakerAdmissionTTL,
		membersTTL:  DefaultMemberReadTTL,
		keyed:       ttlcache.NewCache(),
	}
	a.keyed.SetTTL(keyedIdleTTL)
	for _, opt := range opts {
		opt(a)
	}
	if a.admittedTTL > 0 {
		a.admitted = ttlcache.NewCache()
		// A hit must not extend the entry, or a reader who keeps reading is
		// never re-evaluated.
		a.admitted.SkipTtlExtensionOnHit(true)
	}
	if a.speakersTTL > 0 {
		a.speakers = ttlcache.NewCache()
		a.speakers.SkipTtlExtensionOnHit(true)
	}
	if a.membersTTL > 0 {
		a.members = ttlcache.NewCache()
		// A hit must not extend the entry, or a member who keeps reading is
		// never read again, and a removal on another server never reaches
		// them.
		a.members.SkipTtlExtensionOnHit(true)
	}
	reads := *a
	reads.forReads = true
	reads.reads = &reads
	a.reads = &reads
	return a
}

// Reads is the view of Access for reads that return a chat's content and
// nothing more: it shares every cache and dependency with a, and remembers a
// positive group membership for memberReadTTL (see Access for what it is used
// for, what must never use it, and the window it opens). Its speaker gates
// and SharePrivateGroup read membership from the store as a's do. The view's
// own Reads is itself.
func (a *Access) Reads() *Access {
	return a.reads
}

// ForgetMember drops whatever the Reads view remembers of userID's membership
// in chatID, for a caller that has just removed them (see Server.LeaveChat
// and Server.BanUser), so their next read through the view on this server is
// refused. A read that fetched their membership before the removal may
// remember it again after this; it lives out memberReadTTL, as on another
// server (see Access). It does nothing when membership is not remembered.
func (a *Access) ForgetMember(chatID *commonpb.ChatId, userID *commonpb.UserId) {
	if a.members == nil {
		return
	}
	a.members.Remove(admissionKey(chatID, userID))
}

// Rules is the RuleEvaluator the Access evaluates rules with, for a caller
// that must evaluate rules outside of a standing — a join, which the rules
// admit to membership, or a creation, whose rules are not stored yet.
func (a *Access) Rules() *RuleEvaluator {
	return a.rules
}

// IsMember reports whether userID is on chatID's roster. It is false, not an
// error, for a chat that does not exist and for a group member since removed
// (on the Reads view, once a remembered membership has lapsed or been
// forgotten, see Access).
func (a *Access) IsMember(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	return a.membership(ctx, chatID, userID)
}

// membership is the store's membership read, strongly consistent, except on
// the Reads view for a group, where a positive answer is remembered for
// memberReadTTL and answered from memory within it (see Access). A DM is
// always read from the store, which answers it from its own cache.
func (a *Access) membership(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	if !a.forReads || a.members == nil || !IsGroupChatID(chatID) {
		return a.chats.IsMember(ctx, chatID, userID)
	}
	key := admissionKey(chatID, userID)
	if _, ok := a.members.Get(key); ok {
		return true, nil
	}
	isMember, err := a.chats.IsMember(ctx, chatID, userID)
	if err != nil || !isMember {
		return isMember, err
	}
	a.members.SetWithTTL(key, struct{}{}, a.membersTTL)
	return true, nil
}

// SharePrivateGroup reports whether groupID proves that userA and userB are
// on each other's roster: groupID is a private group (see Chat.IsPrivate) and
// both are members of it now. A user's roster is everyone they share a
// private group with. It is never stored; a caller that needs it is handed a
// group as proof and asks this. It is what lets one user open a DM with
// another without paying the recipient's DM chat initialization fee (see
// Server.StartChat).
//
// Membership alone counts, as IsMember answers it: a member who does not hold
// the group's key yet counts, and so does one the creator has silenced, while
// a user in the lobby, a member who has left and a banned user do not. Any
// private group counts, a team-created one included (see teamCreated). Who
// the two users are is not judged here: the caller refuses whatever a proof
// must never open, such as a DM with the team account.
//
// It is false, not an error, for a chat ID that is not a group's, a group
// that does not exist, and a public group. The group's privacy is read first
// through GetGroupRules, which the production cache answers for a private
// group without a store read (see chat/cache); membership is read from the
// store, never remembered, on the Reads view too, since a proof opens a DM,
// and both memberships are read concurrently.
//
// A proof is asked for once, to open the DM, and the DM stays open whatever
// happens to the group or either user's membership after. Because private
// group invites are links that may be passed on, anyone who joins a group
// through one shares it with every member; that widening of the roster is
// accepted.
func (a *Access) SharePrivateGroup(ctx context.Context, groupID *commonpb.ChatId, userA, userB *commonpb.UserId) (bool, error) {
	if !IsGroupChatID(groupID) {
		return false, nil
	}

	rules, err := a.chats.GetGroupRules(ctx, groupID)
	if errors.Is(err, ErrChatNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !rules.IsPrivate {
		return false, nil
	}

	var aIsMember, bIsMember bool
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() (err error) {
		aIsMember, err = a.chats.IsMember(ocp_metrics.NewGoroutineContext(gctx), groupID, userA)
		return err
	})
	g.Go(func() (err error) {
		bIsMember, err = a.chats.IsMember(ocp_metrics.NewGoroutineContext(gctx), groupID, userB)
		return err
	})
	if err := g.Wait(); err != nil {
		return false, err
	}
	return aIsMember && bIsMember, nil
}

// ListenerStanding is a user's relation to a chat as Access sees it: whether they are
// on its roster, whether they may read it in full (see Access.CanListen), and
// whether they may read it redacted (see Access). A member may always read; a
// non-member with CanListen is a group's qualifying non-member, admitted by
// its listener rules (every non-member, when the group carries none); a
// non-member with CanPreview alone is a non-member of a public group whose
// listener rules they do not satisfy, or who asked under REDACTED, who may
// see that it has messages and their shape. CanListen implies CanPreview: whoever may read in full may
// read redacted (see Reading).
//
// A standing found under ViewMode REDACTED (see Access.ListenerStanding) never
// evaluates the rules, so its CanListen is false for a non-member whether or
// not they satisfy them. Such a standing answers only the question it was
// asked; a caller that needs CanListen asks under a mode that evaluates it.
type ListenerStanding struct {
	IsMember   bool
	CanListen  bool
	CanPreview bool
}

// memberListenerStanding is a member's standing, for a caller that has established
// membership by other means — a feed built from the viewer's own memberships, a
// join that just landed.
var memberListenerStanding = ListenerStanding{IsMember: true, CanListen: true, CanPreview: true}

// Reading is what a read of a chat is answered with: nothing, the messages in
// full, or the messages redacted (see redact.Message). It is the viewer's
// standing combined with the client's ViewMode (see ListenerStanding.Reading).
type Reading uint8

const (
	// ReadingDenied: the viewer may not read the chat under the mode asked.
	ReadingDenied Reading = iota
	// ReadingFull: the messages as sent.
	ReadingFull
	// ReadingRedacted: the messages redacted, with Message.redacted set.
	ReadingRedacted
)

// Reading resolves the standing against what the client asked for (see
// messagingpb.ViewMode for the contract): FULL is full content or nothing,
// FULL_OR_REDACTED the most the standing allows, REDACTED a placeholder for
// anyone who may read the chat at all — including a member. A mode this
// version does not know denies, on the same footing as an unknown rule: what
// the client wants is not understood, so nothing is shown. The mode never
// widens the standing: a redacted reader is never answered in full.
func (s ListenerStanding) Reading(mode messagingpb.ViewMode) Reading {
	switch mode {
	case messagingpb.ViewMode_FULL:
		if s.CanListen {
			return ReadingFull
		}
	case messagingpb.ViewMode_FULL_OR_REDACTED:
		if s.CanListen {
			return ReadingFull
		}
		if s.CanPreview {
			return ReadingRedacted
		}
	case messagingpb.ViewMode_REDACTED:
		if s.CanPreview {
			return ReadingRedacted
		}
	}
	return ReadingDenied
}

// CanListen reports whether userID may read chatID in full: they are a member,
// or chatID is a group whose listener rules they satisfy (see Access). It is
// false, not an error, for a chat that does not exist.
func (a *Access) CanListen(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	standing, err := a.ListenerStanding(ctx, chatID, userID, messagingpb.ViewMode_FULL)
	return standing.CanListen, err
}

// CanListenWithRules is CanListen for a caller already holding the chat's rules
// (see ListenerStandingWithRules).
func (a *Access) CanListenWithRules(ctx context.Context, chatID *commonpb.ChatId, rules ChatRules, userID *commonpb.UserId) (bool, error) {
	standing, err := a.ListenerStandingWithRules(ctx, chatID, rules, userID, messagingpb.ViewMode_FULL)
	return standing.CanListen, err
}

// ListenerStanding is userID's standing in chatID (see ListenerStanding) as needed to answer
// a read under mode: membership, then for a non-member of a group only, the
// group's listener rules — unless mode is REDACTED, whether userID satisfies
// them, which everyone does when there are none. Under REDACTED the rules are not evaluated,
// since a placeholder is the answer either way, so a client that wants a group
// blurred never pays a valuation for it. The standing is zero, not an error,
// for a chat that does not exist.
func (a *Access) ListenerStanding(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, mode messagingpb.ViewMode) (ListenerStanding, error) {
	return a.standing(ctx, chatID, userID, mode, a.storedMembership(chatID, userID), func(ctx context.Context) (ChatRules, error) {
		return a.rules.rulesFor(ctx, chatID, userID)
	})
}

// ListenerStandingWithRules is ListenerStanding for a caller already holding the chat's rules
// (read off a canonical record it loaded for its own purposes, see
// Chat.ChatRules), so they are not read a second time. The chat is taken as
// existing: a caller that has its rules has already told NOT_FOUND from
// everything else. A public group whose rules carry no listener rule admits
// every non-member, and a private group none whatever its rules (see
// Access). On error the standing is zero.
func (a *Access) ListenerStandingWithRules(ctx context.Context, chatID *commonpb.ChatId, rules ChatRules, userID *commonpb.UserId, mode messagingpb.ViewMode) (ListenerStanding, error) {
	return a.standing(ctx, chatID, userID, mode, a.storedMembership(chatID, userID), func(context.Context) (ChatRules, error) {
		return rules, nil
	})
}

// ListenerStandingWithChat is ListenerStanding for a caller already holding the chat's
// canonical record, which decides all it can before the store is asked
// again: a DM's membership is read off the record's inline members (see
// Chat.HasMember), so a DM costs no membership read at all, and a group's
// rules come off the record as for ListenerStandingWithRules. A group's membership
// is not on its record and is read from the store, strongly consistent, as
// every gate reads it, or on the Reads view remembered (see Access). The
// chat is taken as existing, as a caller holding its record has established.
func (a *Access) ListenerStandingWithChat(ctx context.Context, c *Chat, userID *commonpb.UserId, mode messagingpb.ViewMode) (ListenerStanding, error) {
	return a.standing(ctx, c.ID, userID, mode, a.recordMembership(c, userID), func(context.Context) (ChatRules, error) {
		return c.ChatRules(), nil
	})
}

// PublicListenerStanding is the standing of a viewer who is no one — an
// unauthenticated read of a chat's public view (see chat.Server.GetChat) —
// towards the chat whose canonical record the caller holds. They are on no
// roster and are evaluated against no rule, so they stand exactly where a
// registered non-member reading under REDACTED does: a public group, with or
// without listener rules, may be previewed, and nothing else admits them in
// any form. Nothing is read: the governance comes off the record.
func (a *Access) PublicListenerStanding(c *Chat) ListenerStanding {
	if gov, _ := governanceOf(c.ID, c.ChatRules()); gov != governancePublicGroup {
		return ListenerStanding{}
	}
	return ListenerStanding{CanPreview: true}
}

// IsMemberWithChat is IsMember for a caller already holding the chat's
// canonical record: a DM is answered off the record, a group from the store,
// or on the Reads view remembered (see ListenerStandingWithChat).
func (a *Access) IsMemberWithChat(ctx context.Context, c *Chat, userID *commonpb.UserId) (bool, error) {
	return a.recordMembership(c, userID)(ctx)
}

// storedMembership is the membership read every standing makes unless the
// caller can answer it itself: the store's, strongly consistent, or on the
// Reads view remembered for a group (see membership).
func (a *Access) storedMembership(chatID *commonpb.ChatId, userID *commonpb.UserId) func(context.Context) (bool, error) {
	return func(ctx context.Context) (bool, error) {
		return a.membership(ctx, chatID, userID)
	}
}

// recordMembership is the membership read for a caller holding the chat's
// canonical record: a DM's off the record's inline members, a group's as
// storedMembership reads it, since a group's record carries none.
func (a *Access) recordMembership(c *Chat, userID *commonpb.UserId) func(context.Context) (bool, error) {
	if IsGroupChatID(c.ID) {
		return a.storedMembership(c.ID, userID)
	}
	return func(context.Context) (bool, error) { return c.HasMember(userID), nil }
}

// governance is how a chat decides who reads and speaks in it beyond its
// roster. Every gate that looks past membership switches on it, so each kind
// of chat is answered in one named place rather than by exceptions to the
// others:
//
//   - governanceDm: a DM. Its two members are its audience, fixed by its ID;
//     no one else is admitted in any form. Its members are evaluated against
//     the rules derived for it (a Never speaker rule in a DM with the team
//     account, see RuleEvaluator.RulesOf), and speak under the pairwise
//     scheme alone.
//   - governancePublicGroup: a public group. A non-member reads it in full
//     when they satisfy its listener rules (everyone does when it carries
//     none) and redacted otherwise; its members speak plaintext when they
//     satisfy its listener and speaker rules.
//   - governancePrivateGroup: a private group (see Chat.IsPrivate). Its
//     creator admits its members, so no non-member is admitted in any form,
//     and whether its members speak is decided by its key; rules are never
//     evaluated for it, whatever its record carries (see RuleSet).
type governance uint8

const (
	governanceDm governance = iota
	governancePublicGroup
	governancePrivateGroup
)

// governanceOf returns how chatID is governed (see governance) and, for a chat
// governed by rules — a DM's derived ones included — the rule set to evaluate.
// The rule set is zero for a private group, which has none. Privacy is a
// group's alone (see Chat.IsPrivate), so it is decided first.
func governanceOf(chatID *commonpb.ChatId, rules ChatRules) (governance, RuleSet) {
	ruleSet, ruled := rules.RuleSet()
	switch {
	case !ruled:
		return governancePrivateGroup, RuleSet{}
	case !IsGroupChatID(chatID):
		return governanceDm, ruleSet
	default:
		return governancePublicGroup, ruleSet
	}
}

// standing is the shared shape of ListenerStanding, ListenerStandingWithRules and
// ListenerStandingWithChat: membership, which answers for a member of any chat
// without the rules being read, then for a non-member, what the chat's
// governance admits them to. membership answers the membership question —
// from the store, or off a record the caller holds — and loadRules supplies
// the chat's rules likewise, called only for a non-member; ErrChatNotFound
// from it is a plain refusal.
func (a *Access) standing(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, mode messagingpb.ViewMode, membership func(context.Context) (bool, error), loadRules func(context.Context) (ChatRules, error)) (ListenerStanding, error) {
	isMember, err := membership(ctx)
	if err != nil {
		return ListenerStanding{}, err
	}
	if isMember {
		return memberListenerStanding, nil
	}

	// The rules are read before a remembered admission is consulted, since
	// only a public group's non-member is remembered, and a remembered one
	// still has their ban read (see publicGroupNonMember). The read is the
	// one a store caches for a private group, so it costs nothing there in
	// steady state.
	rules, err := loadRules(ctx)
	if errors.Is(err, ErrChatNotFound) {
		return ListenerStanding{}, nil
	}
	if err != nil {
		return ListenerStanding{}, err
	}
	switch gov, ruleSet := governanceOf(chatID, rules); gov {
	case governanceDm:
		// Its two members are its audience; its rules, derived for them, say
		// nothing of anyone else.
		return ListenerStanding{}, nil
	case governancePublicGroup:
		return a.publicGroupNonMember(ctx, chatID, ruleSet, userID, mode)
	default:
		// Its creator admits its audience, so no non-member reads it in any
		// form, whatever rules its record carries.
		return ListenerStanding{}, nil
	}
}

// publicGroupNonMember is a non-member's standing in a group governed by its rules
// (see Access): under REDACTED a preview, with nothing read; otherwise a full
// read for whoever satisfies the listener rules — everyone, when the group
// carries none — unless the group's creator has banned them (see
// Store.BanUser), and a preview for everyone else. A ban only ever takes a
// full read away, so it is read, strongly consistent, only once the rules or
// a remembered admission would grant one, and then on every such ask: a ban
// made since the admission takes effect at once, and a user the rules refuse
// costs no ban read. The admission itself says nothing of a ban, so one is
// remembered for a banned user like anyone, for listenerAdmissionTTL, and
// only when a listener rule was evaluated for it: an open group's costs
// nothing to find again.
func (a *Access) publicGroupNonMember(ctx context.Context, chatID *commonpb.ChatId, rules RuleSet, userID *commonpb.UserId, mode messagingpb.ViewMode) (ListenerStanding, error) {
	if mode == messagingpb.ViewMode_REDACTED {
		return ListenerStanding{CanPreview: true}, nil
	}
	admitted := false
	if a.admitted != nil {
		_, admitted = a.admitted.Get(admissionKey(chatID, userID))
	}
	if !admitted {
		ok, err := a.rules.CanListenWithRules(ctx, rules, userID)
		if err != nil {
			return ListenerStanding{}, err
		}
		if !ok {
			return ListenerStanding{CanPreview: true}, nil
		}
		if a.admitted != nil && rules.hasListenerRules() {
			a.admitted.SetWithTTL(admissionKey(chatID, userID), struct{}{}, a.admittedTTL)
		}
	}
	state, err := a.viewerState(ctx, chatID, userID)
	if err != nil {
		return ListenerStanding{}, err
	}
	if state.IsBanned() {
		return ListenerStanding{CanPreview: true}, nil
	}
	return ListenerStanding{CanListen: true, CanPreview: true}, nil
}

// Encryption is what a chat says of encrypted content in it (see SpeakerStanding):
// whether it takes any, and whether it takes anything else.
type Encryption uint8

const (
	// EncryptionNone: the chat takes plaintext alone. A public group.
	EncryptionNone Encryption = iota
	// EncryptionRequired: the chat takes encrypted content under
	// SpeakerStanding.Scheme and nothing else. A DM, whose pairwise key either
	// member's client derives on its own, or a private group with its key (see
	// Chat.IsPrivate), whose key is the group's definition. A DM from before
	// E2EE reached everyone may still hold plaintext messages, but no client
	// adds one.
	EncryptionRequired
)

// SpeakerStanding is a user's standing to speak in a chat, the way ListenerStanding is their
// standing to read it: whether they may send in it at all (see CanSpeak), and
// if so what the chat takes from them as far as encryption goes, which is the
// chat's and the same for every speaker in it. Who may speak and what a chat
// takes are decided together so that nothing outside this package has to know
// what makes a chat take encrypted content — a DM's pairwise key, a private
// group's stored chat key — only that it does. A refused speaker is the zero
// value: CanSpeak false and nothing about the chat — except for Silenced.
type SpeakerStanding struct {
	CanSpeak bool

	// Silenced reports that the user was refused only because the group's
	// creator has silenced them (see Silence): a member whom the chat's
	// governance would otherwise let speak. It is set only with CanSpeak
	// false, and is what lets a deletion be carved out of the silence (see
	// Access.CanDelete) without a second gate.
	Silenced bool

	// Encryption is how the chat takes encrypted content (see Encryption).
	Encryption Encryption

	// Scheme is the scheme encrypted content in the chat must carry, the one
	// thing in it the server reads. Unset when Encryption is EncryptionNone.
	Scheme messagingpb.EncryptedContent_Scheme
}

// takesEncrypted reports whether the chat takes encrypted content from the
// speaker at all: they may speak, and the chat takes some. It is the second
// half of the gate on an end-to-end encrypted blob upload for the chat (see
// NewBlobEncryptedUploadGate), which is sent as encrypted content.
func (s SpeakerStanding) takesEncrypted() bool {
	return s.CanSpeak && s.Encryption != EncryptionNone
}

// CanSpeak reports whether userID may send in chatID (see SpeakerStanding), for a
// caller that sends nothing the chat could judge: a typing notification, a
// mention suggestion.
func (a *Access) CanSpeak(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	speaker, err := a.SpeakerStanding(ctx, chatID, userID)
	return speaker.CanSpeak, err
}

// CanDelete reports whether userID may delete their own messages in chatID:
// they may speak there, or would but for a silence (see
// SpeakerStanding.Silenced). A silence stops a member adding to the
// conversation, never taking back what they added; every other refusal —
// not a member, a rule unmet, a keyless private group — refuses a deletion as
// it refuses a send. Whose message it is, is the caller's to check.
func (a *Access) CanDelete(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	speaker, err := a.SpeakerStanding(ctx, chatID, userID)
	return speaker.CanSpeak || speaker.Silenced, err
}

// SpeakerStanding is userID's standing to speak in chatID (see SpeakerStanding): a
// non-member never speaks, and a member speaks as the chat's governance
// decides (see governance), and in a group only while not silenced (see
// Access). Membership is checked first, so a chat's rules are never evaluated
// for a send on behalf of a non-member. In a group the user's ViewerState is
// read, strongly consistent, concurrently with membership, so a silence costs
// a send no extra round trip; it is judged after the governance's verdict,
// which a silenced member is still given (as Silenced) for CanDelete. A DM
// reads nothing more. It is the zero value, not an error, for a chat that
// does not exist.
//
// Membership is read from the store directly, never through membership, so
// that the Reads view's speaker gates are as fresh as the Access's: a member
// who left or was banned is refused speech at once on every server (see
// Access). CanSpeak and CanDelete answer from here.
func (a *Access) SpeakerStanding(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (SpeakerStanding, error) {
	var (
		isMember bool
		state    ViewerState
	)
	if IsGroupChatID(chatID) {
		g, gctx := errgroup.WithContext(ctx)
		g.Go(func() (err error) {
			isMember, err = a.chats.IsMember(ocp_metrics.NewGoroutineContext(gctx), chatID, userID)
			return err
		})
		g.Go(func() (err error) {
			state, err = a.viewerState(ocp_metrics.NewGoroutineContext(gctx), chatID, userID)
			return err
		})
		if err := g.Wait(); err != nil {
			return SpeakerStanding{}, err
		}
	} else {
		var err error
		if isMember, err = a.chats.IsMember(ctx, chatID, userID); err != nil {
			return SpeakerStanding{}, err
		}
	}
	if !isMember {
		return SpeakerStanding{}, nil
	}

	rules, err := a.rules.rulesFor(ctx, chatID, userID)
	if errors.Is(err, ErrChatNotFound) {
		// Membership just confirmed the chat; a not-found here is a chat deleted
		// between the two reads, which admits no one.
		return SpeakerStanding{}, nil
	}
	if err != nil {
		return SpeakerStanding{}, err
	}
	var speaker SpeakerStanding
	switch gov, ruleSet := governanceOf(chatID, rules); gov {
	case governanceDm:
		speaker, err = a.dmSpeaker(ctx, ruleSet, userID)
	case governancePublicGroup:
		speaker, err = a.publicGroupSpeaker(ctx, chatID, ruleSet, userID)
	default:
		speaker, err = a.privateGroupSpeaker(ctx, chatID, rules)
	}
	if err != nil {
		return SpeakerStanding{}, err
	}
	if speaker.CanSpeak && state.ActiveSilence(time.Now()) != nil {
		return SpeakerStanding{Silenced: true}, nil
	}
	return speaker, nil
}

// dmSpeaker is a DM member's standing to speak: they speak when they satisfy
// the DM's derived rules — always, except in a DM with the team account, whose
// Never rule no one satisfies — and the DM takes content under its pairwise
// scheme alone, which either member's client derives on its own. The team's
// DMs are plaintext, written by the server alone (see messaging.Sender), which
// no speaker gate stands behind.
func (a *Access) dmSpeaker(ctx context.Context, rules RuleSet, userID *commonpb.UserId) (SpeakerStanding, error) {
	ok, err := a.rules.CanSpeakWithRules(ctx, rules, userID)
	if err != nil || !ok {
		return SpeakerStanding{}, err
	}
	return SpeakerStanding{
		CanSpeak:   true,
		Encryption: EncryptionRequired,
		Scheme:     messagingpb.EncryptedContent_X25519_XCHACHA20POLY1305,
	}, nil
}

// publicGroupSpeaker is a public group member's standing to speak: they speak when
// they satisfy its listener and speaker rules, evaluated against their state
// now or remembered from the last speakerAdmissionTTL (see Access), and the
// group takes plaintext alone. The cache is neither consulted nor written for
// a group whose verdict reads nothing beyond its rules (see
// RuleSet.speakingReadsState).
func (a *Access) publicGroupSpeaker(ctx context.Context, chatID *commonpb.ChatId, rules RuleSet, userID *commonpb.UserId) (SpeakerStanding, error) {
	key := admissionKey(chatID, userID)
	remember := a.speakers != nil && rules.speakingReadsState()
	if remember {
		if _, ok := a.speakers.Get(key); ok {
			return SpeakerStanding{CanSpeak: true}, nil
		}
	}
	ok, err := a.rules.CanSpeakWithRules(ctx, rules, userID)
	if err != nil || !ok {
		return SpeakerStanding{}, err
	}
	if remember {
		a.speakers.SetWithTTL(key, struct{}{}, a.speakersTTL)
	}
	return SpeakerStanding{CanSpeak: true}, nil
}

// privateGroupSpeaker is a private group member's standing to speak: they speak
// exactly when the group has its key (see hasKey) and no rule is evaluated,
// since none admitted them. A keyless group's members are refused, and it is
// every gate CanSpeak stands behind at once that refuses them: a send, an
// edit, a deletion, a typing notification, and mention suggestions. A keyed
// group's members speak with EncryptionRequired under the chat key's scheme,
// so messaging admits nothing but encrypted content there (see
// messaging.Server.SendMessage). Whether a member holds an envelope of their
// own is not asked: the key is the group's, and a member without one cannot
// read what they would write, which is their client's to notice. A group the
// team account created is keyed from its creation (see hasKey), so its
// members speak in it as in any keyed group, silence included.
func (a *Access) privateGroupSpeaker(ctx context.Context, chatID *commonpb.ChatId, rules ChatRules) (SpeakerStanding, error) {
	keyed, err := a.hasKey(ctx, chatID, rules)
	if err != nil || !keyed {
		return SpeakerStanding{}, err
	}
	return SpeakerStanding{
		CanSpeak:   true,
		Encryption: EncryptionRequired,
		Scheme:     messagingpb.EncryptedContent_CHAT_KEY_XCHACHA20POLY1305,
	}, nil
}

// viewerState is userID's ViewerState in the group chatID — the zero state
// when they have no record — read strongly consistent, as every gate reads
// what it acts on: a restriction set a moment ago must hold on the next ask.
func (a *Access) viewerState(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (ViewerState, error) {
	states, err := a.chats.GetViewerStates(ctx, userID, []*commonpb.ChatId{chatID})
	if err != nil {
		return ViewerState{}, err
	}
	return states[string(chatID.Value)], nil
}

// hasKey reports whether the private group whose rules the caller holds has
// its chat key (see privateGroupSpeaker). It is false for a public group.
//
// A group the team account created (see teamCreated) has its key, decided
// off its rules with nothing read: it is keyed by construction, since
// Store.PutPrivateGroup writes its members' envelopes in the same write that
// creates it, and the team, having no client, never stores an envelope of its
// own (the store refuses one, see ValidatePrivateGroupCreation), so asking
// for the creator's would find it keyless forever. Nothing is remembered for
// it either, since the answer costs no read, and these groups, one for each
// user, would grow the cache without bound.
//
// Any other private group has its key exactly when its creator has stored a
// key envelope (see KeyEnvelope): one created through StartChat once they
// store it, and one created through Store.PutPrivateGroup from its creation,
// since that write requires it. It is found with the rules read every gate
// makes, which a store caches with the rules, and then one strongly
// consistent point read of the creator's envelope. A group found keyed is
// remembered, and not read again until it has gone unread for keyedIdleTTL:
// the creator's envelope is never deleted (see Store.RemoveGroupMember), so a
// group that has its key has it for good. A group found keyless is not
// remembered, so its first message after the creator stores the key is
// admitted at once, and until then each of its members' refused sends costs
// that one read. A private group with no recorded creator can have no key,
// since its creator's envelope is the only possible first one and it was not
// created with its members' envelopes.
func (a *Access) hasKey(ctx context.Context, chatID *commonpb.ChatId, rules ChatRules) (bool, error) {
	if !rules.IsPrivate {
		return false, nil
	}
	if a.teamCreated(rules) {
		return true, nil
	}
	key := string(chatID.Value)
	if _, ok := a.keyed.Get(key); ok {
		return true, nil
	}
	if rules.CreatorID == nil {
		return false, nil
	}
	_, err := a.chats.GetKeyEnvelope(ctx, chatID, rules.CreatorID)
	if errors.Is(err, ErrKeyEnvelopeNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	a.keyed.Set(key, struct{}{})
	return true, nil
}

// teamCreated reports whether rules are a private group's whose recorded
// creator is the Flipcash team account (see RuleEvaluator), which the server
// creates for a user through the store, with the members' envelopes in the
// creating write (see Store.PutPrivateGroup). Such a group is keyed from its
// creation (see hasKey) and has no lobby (see Server.EnterLobby). It is false
// when there is no team account.
func (a *Access) teamCreated(rules ChatRules) bool {
	team := a.rules.teamUserID
	return rules.IsPrivate && team != nil && rules.isCreator(team)
}

// admissionKey keys the caches held by (group, user): admissions, speech and
// membership. Group IDs are fixed width (GroupChatIDSize), so concatenating
// the raw bytes is unambiguous.
func admissionKey(chatID *commonpb.ChatId, userID *commonpb.UserId) string {
	return string(chatID.Value) + string(userID.Value)
}
