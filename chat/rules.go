package chat

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	chatpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/chat/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	currency_lib "github.com/code-payments/ocp-server/currency"
	ocp_common "github.com/code-payments/ocp-server/ocp/common"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/balance"
	"github.com/code-payments/flipcash2-server/send"
)

// Rules projects the chat's stored participation requirements onto a
// chatpb.Rules, or nil when the chat has none — which is every DM, and every
// group not created with a requirement. The proto is the single vocabulary for
// rules: what the client is shown (Metadata.rules) is exactly what the server
// evaluates (RuleEvaluator), so the two can never disagree about what a chat
// requires.
//
// A group's listener rules are a StaffRequirement for a staff-only group, a
// MinimumBalanceRequirement for a group with a minimum listener balance, or
// both. Listener rules gate reading and joining, and a member must be able to
// listen before they can speak, so restricting the audience restricts the
// speakers too without repeating a rule in the speaker class. The rules are
// listed cheapest to evaluate first, since an evaluator stops at the first
// one a user fails: a staff check is a flag read, a balance check a
// valuation.
//
// A group's speaker rules are a CreatorRequirement for a group only its
// creator may speak in (see Chat.IsCreatorOnlySpeaker), a
// MinimumBalanceRequirement for a group with a minimum speaker balance (see
// Chat.MinimumSpeakerBalance), or both, again cheapest first. The
// CreatorRequirement names no user: it is evaluated against the creator the
// group recorded, which is read with the rules (see ChatRules).
//
// A DM's record carries none, but a DM with the Flipcash team account carries
// a Never speaker rule, which only the RuleEvaluator, knowing the team, can
// add (see RuleEvaluator.RulesOf): a chat's rules for display or evaluation
// come from there, not from here.
func (c *Chat) Rules() *chatpb.Rules {
	if c.Type != chatpb.ChatType_GROUP {
		return nil
	}
	var listener []*chatpb.ListenerRules
	if c.IsStaffOnly {
		listener = append(listener, &chatpb.ListenerRules{
			Kind: &chatpb.ListenerRules_Staff{Staff: &chatpb.StaffRequirement{}},
		})
	}
	if c.MinimumListenerBalance != nil {
		listener = append(listener, &chatpb.ListenerRules{
			Kind: &chatpb.ListenerRules_MinimumBalance{MinimumBalance: c.MinimumListenerBalance.ToProto()},
		})
	}
	var speaker []*chatpb.SpeakerRules
	if c.IsCreatorOnlySpeaker {
		speaker = append(speaker, &chatpb.SpeakerRules{
			Kind: &chatpb.SpeakerRules_Creator{Creator: &chatpb.CreatorRequirement{}},
		})
	}
	if c.MinimumSpeakerBalance != nil {
		speaker = append(speaker, &chatpb.SpeakerRules{
			Kind: &chatpb.SpeakerRules_MinimumBalance{MinimumBalance: c.MinimumSpeakerBalance.ToProto()},
		})
	}
	if len(listener) == 0 && len(speaker) == 0 {
		return nil
	}
	return &chatpb.Rules{Listener: listener, Speaker: speaker}
}

// ChatRules is what a chat's rules are evaluated against: the rules, the
// creator a CreatorRequirement names, since the rule itself names no one, and
// whether the group is private, which decides who speaks in it before any
// rule does (see Access.CanSpeak). All are read together (see
// Store.GetGroupRules), so a store that caches one caches the others with
// it, and evaluating a creator-only group, or refusing a send in a private
// one, costs no read beyond its rules. All are fixed at creation but a public
// group's minimum balances, which an edit may change (see
// RulesEditFromProto), so only a private group's may be cached.
//
// Everything beside Rules is metadata carried only so that evaluation is
// efficient: it is what a rule is relative to, read with the rules rather
// than looked up per evaluation. It is not part of what a client is shown
// (Metadata.rules is Rules alone), and a field belongs here only if it never
// changes on a private group, whose read is cached with it (see chat/cache).
//
// Every chat has one, DMs included: a DM's is built rather than read (see
// RuleEvaluator.rulesFor, Chat.ChatRules), and carries no rules but the
// Never speaker rule of a DM with the Flipcash team account, no creator and
// no privacy, which are a group's alone. Only a group's is stored (see
// Store.GetGroupRules).
type ChatRules struct {
	// Rules are the chat's rules, nil when it has none (see Chat.Rules).
	Rules *chatpb.Rules

	// CreatorID is the group's creator, nil when it has none recorded (see
	// Chat.CreatorID), in which case a CreatorRequirement admits no one.
	CreatorID *commonpb.UserId

	// IsPrivate is whether the group is private (see Chat.IsPrivate). It is
	// not a rule, and it overrides them: a private group is governed by its
	// creator and its key, not by rules, so it has no RuleSet whatever rules
	// its record carries (see RuleSet).
	IsPrivate bool
}

// ChatRules returns the chat's rules, creator and privacy as they are
// evaluated (see ChatRules).
func (c *Chat) ChatRules() ChatRules {
	return ChatRules{Rules: c.Rules(), CreatorID: c.CreatorID, IsPrivate: c.IsPrivate}
}

// isCreator reports whether userID is the recorded creator; false when none
// is recorded.
func (r ChatRules) isCreator(userID *commonpb.UserId) bool {
	return isCreator(r.CreatorID, userID)
}

// RuleSet returns the rules the chat is governed by, and false for a private
// group, which is governed by none (see RuleSet).
func (r ChatRules) RuleSet() (RuleSet, bool) {
	if r.IsPrivate {
		return RuleSet{}, false
	}
	return NewRuleSet(r.Rules, r.CreatorID), true
}

// RuleSet is the rules of a chat that is governed by its rules, which is what
// the RuleEvaluator evaluates. A public group is governed by its stored rules,
// and a DM by the rules derived for it (see RuleEvaluator.RulesOf). A private
// group is not governed by rules at all: its creator admits its members and
// its key decides whether they speak (see Access), so ChatRules.RuleSet
// returns none for one, and nothing that holds a private group's ChatRules
// can ask the evaluator about it. Without that, a private group, which
// carries no rules, would read as an empty rule set, and an empty rule set
// admits everyone.
//
// A RuleSet carries the creator a CreatorRequirement is answered by, since
// the rule itself names no one.
type RuleSet struct {
	rules     *chatpb.Rules
	creatorID *commonpb.UserId
}

// NewRuleSet returns the rule set of rules no record holds yet: those a
// public group is being created with, with the caller as the creator they
// will record. Every other RuleSet comes from ChatRules.RuleSet.
func NewRuleSet(rules *chatpb.Rules, creatorID *commonpb.UserId) RuleSet {
	return RuleSet{rules: rules, creatorID: creatorID}
}

// hasListenerRules reports whether the set carries a listener rule. A public
// group without one is open: every non-member satisfies it (see Access).
func (r RuleSet) hasListenerRules() bool {
	return len(r.rules.GetListener()) > 0
}

// speakingReadsState reports whether evaluating a speak check under the set
// reads anything beyond the set itself: a listener rule, which a speak check
// evaluates too, or a speaker rule other than a CreatorRequirement, answered
// off the creator the set carries, or a Never, answered by no one. A set for
// which it is false — a public group with no rules, or one whose only rule
// is that the creator speaks — is decided as cheaply as it is remembered.
func (r RuleSet) speakingReadsState() bool {
	if r.hasListenerRules() {
		return true
	}
	for _, rule := range r.rules.GetSpeaker() {
		switch rule.GetKind().(type) {
		case *chatpb.SpeakerRules_Creator, *chatpb.SpeakerRules_Never:
		default:
			return true
		}
	}
	return false
}

func isCreator(creatorID, userID *commonpb.UserId) bool {
	return creatorID != nil && bytes.Equal(creatorID.Value, userID.GetValue())
}

// ErrInvalidRules is returned by RulesFromProto for a rule set a group cannot
// carry (see RulesFromProto for what one can).
var ErrInvalidRules = errors.New("invalid chat rules")

// StoredRules are the stored fields a group's rules project onto (see
// RulesFromProto and RulesEditFromProto), which Chat.Rules projects back
// from. IsCreatorOnlySpeaker is never set by RulesFromProto, which refuses
// the rule (see Chat.IsCreatorOnlySpeaker).
type StoredRules struct {
	IsStaffOnly            bool
	MinimumListenerBalance *MinimumBalance
	IsCreatorOnlySpeaker   bool
	// MinimumSpeakerBalance is nil when the group asks for none.
	MinimumSpeakerBalance *MinimumBalance
}

// RulesFromProto validates a rule set a client asked a new group to carry and
// projects it onto the stored fields Rules projects back from, so that a group
// created with rules shows exactly the rules it was asked for.
//
// It accepts what a group can be created with today, and nothing more, so
// that a rule is never accepted and then silently dropped: listener rules of
// a staff requirement and a minimum balance, and a single speaker rule of a
// minimum balance (a creator-only group is made by writing its record, see
// Chat.IsCreatorOnlySpeaker, and an edit names one only to keep it, see
// RulesEditFromProto); each kind at most once, since the record holds one of
// each; and a minimum balance, listener or speaker, of at least the
// currency's minimum transfer value — one unit at its last decimal place, a
// penny for USD, a yen for JPY, the smallest amount OCP lets anyone hold or
// move in that currency (see send.MinimumTransferValue). A requirement below it
// asks for a balance no one can distinguish from nothing, so the rule would
// admit everyone, or no one, on rounding alone. The currency is any ISO 4217
// code: the proto bounds its shape, and whether OCP can value a balance in it
// is OCP's to say, which it does the first time the rule is evaluated — for a
// new group, against its creator, before anything is written (see
// Server.StartChat). The requirement's mints are taken as given: the proto
// bounds how many, and validation bounds their shape. Anything else is
// ErrInvalidRules — a rule the server cannot enforce is refused up front
// rather than stored and failed on every evaluation.
//
// It also requires what every group must carry today: a minimum listener
// balance. A set without one — nil, empty, or staff-only — is ErrInvalidRules,
// so no group is created that a holder of nothing could join.
//
// A minimum speaker balance is optional, and must raise the listener balance:
// the same currency, the same mints, and an amount larger by at least the
// currency's minimum transfer value (see exceedsByMinimumTransferValue). A
// speaker requirement in another currency or mint asks for a second holding
// beside the one that admits a listener, and one no larger than the
// listener's asks for nothing a member does not already hold. One larger by
// less than a minor unit asks for a difference no one can move, and that a
// valuation with half a minor unit of slack (see satisfiesMinimumBalance)
// cannot tell apart, for the same reason a requirement must meet the floor.
// A pair that passes is one the speaker requirement covers (see
// coversBalance), so every speak check in a group created this way values
// the user's balance once.
func RulesFromProto(rules *chatpb.Rules) (StoredRules, error) {
	return parseRules(rules, false)
}

// parseRules validates rules and projects them onto the stored fields, as
// RulesFromProto describes. allowCreator admits a CreatorRequirement speaker
// rule, which no new group may ask for (see RulesFromProto) but an edit must
// name to keep (see RulesEditFromProto); without it, one is ErrInvalidRules
// like any rule a group cannot carry.
func parseRules(rules *chatpb.Rules, allowCreator bool) (StoredRules, error) {
	var out StoredRules
	for _, rule := range rules.GetListener() {
		switch k := rule.GetKind().(type) {
		case *chatpb.ListenerRules_Staff:
			if out.IsStaffOnly {
				return StoredRules{}, fmt.Errorf("%w: duplicate staff requirement", ErrInvalidRules)
			}
			out.IsStaffOnly = true
		case *chatpb.ListenerRules_MinimumBalance:
			if out.MinimumListenerBalance != nil {
				return StoredRules{}, fmt.Errorf("%w: duplicate minimum listener balance requirement", ErrInvalidRules)
			}
			minimum, err := minimumBalanceFromProto(k.MinimumBalance)
			if err != nil {
				return StoredRules{}, err
			}
			out.MinimumListenerBalance = minimum
		default:
			return StoredRules{}, fmt.Errorf("%w: unsupported listener rule %T", ErrInvalidRules, k)
		}
	}
	for _, rule := range rules.GetSpeaker() {
		switch k := rule.GetKind().(type) {
		case *chatpb.SpeakerRules_MinimumBalance:
			if out.MinimumSpeakerBalance != nil {
				return StoredRules{}, fmt.Errorf("%w: duplicate minimum speaker balance requirement", ErrInvalidRules)
			}
			minimum, err := minimumBalanceFromProto(k.MinimumBalance)
			if err != nil {
				return StoredRules{}, err
			}
			out.MinimumSpeakerBalance = minimum
		case *chatpb.SpeakerRules_Creator:
			if !allowCreator {
				return StoredRules{}, fmt.Errorf("%w: unsupported speaker rule %T", ErrInvalidRules, k)
			}
			if out.IsCreatorOnlySpeaker {
				return StoredRules{}, fmt.Errorf("%w: duplicate creator requirement", ErrInvalidRules)
			}
			out.IsCreatorOnlySpeaker = true
		default:
			return StoredRules{}, fmt.Errorf("%w: unsupported speaker rule %T", ErrInvalidRules, k)
		}
	}
	if out.MinimumListenerBalance == nil {
		return StoredRules{}, fmt.Errorf("%w: a minimum listener balance is required", ErrInvalidRules)
	}
	if speaker, listener := out.MinimumSpeakerBalance, out.MinimumListenerBalance; speaker != nil {
		switch {
		case speaker.Currency != listener.Currency:
			return StoredRules{}, fmt.Errorf("%w: minimum speaker balance must be in the listener balance's currency", ErrInvalidRules)
		case !sameMints(speaker.Mints, listener.Mints):
			return StoredRules{}, fmt.Errorf("%w: minimum speaker balance must be in the listener balance's mints", ErrInvalidRules)
		case !exceedsByMinimumTransferValue(speaker.NativeAmount, listener.NativeAmount, currency_lib.Code(speaker.Currency)):
			minimum := send.MinimumTransferValue(currency_lib.Code(speaker.Currency))
			return StoredRules{}, fmt.Errorf("%w: minimum speaker balance must exceed the listener balance by at least %s %s", ErrInvalidRules, strconv.FormatFloat(minimum, 'f', -1, 64), strings.ToUpper(speaker.Currency))
		}
	}
	return out, nil
}

// RulesEditFromProto validates the rules an edit asks the group c to carry
// (see Server.EditChat) against c's record, and returns the minimum balances
// they set, or nil when they are the ones c already carries.
//
// The rules are the group's in full, as Metadata.rules shows them, not a
// change, and what may change is narrow: the amount of the minimum listener
// balance, and a minimum speaker balance added, removed or set to another
// amount. Every other rule must be in the set exactly when c carries it, in
// any order: the StaffRequirement of a staff-only group, and the
// CreatorRequirement of a creator-only one (see Chat.IsCreatorOnlySpeaker),
// which no new group may ask for but an edit must name to keep. The listener
// balance must stay, in c's currency and mints, which never change: they are
// what the group is gated on, and what its holdings are counted in (see
// GatedMint). The speaker balance, if set, is held to RulesFromProto's rule
// against the new listener balance, so it is in c's currency and mints too,
// and every balance to the same floor as at creation.
//
// Anything else is ErrInvalidRules, as is a c that is not a public group
// carrying a minimum listener balance: a private group is governed by no
// rules, so it has none to edit (Server.EditChat refuses one before asking),
// and a group created without a listener balance, which only an older or
// operator-written record can be, has no currency to keep.
//
// Whether the editor satisfies the new rules is not checked here: that is an
// evaluation (see RuleEvaluator.CanSpeakWithRules), and Server.EditChat makes
// it.
func RulesEditFromProto(c *Chat, rules *chatpb.Rules) (*GroupMinimumBalances, error) {
	if c.Type != chatpb.ChatType_GROUP || c.IsPrivate || c.MinimumListenerBalance == nil {
		return nil, fmt.Errorf("%w: only a public group with a minimum listener balance can have its rules edited", ErrInvalidRules)
	}
	parsed, err := parseRules(rules, true)
	if err != nil {
		return nil, err
	}
	switch listener := parsed.MinimumListenerBalance; {
	case parsed.IsStaffOnly != c.IsStaffOnly:
		return nil, fmt.Errorf("%w: the staff requirement cannot be added or removed", ErrInvalidRules)
	case parsed.IsCreatorOnlySpeaker != c.IsCreatorOnlySpeaker:
		return nil, fmt.Errorf("%w: the creator requirement cannot be added or removed", ErrInvalidRules)
	case listener.Currency != c.MinimumListenerBalance.Currency:
		return nil, fmt.Errorf("%w: the minimum listener balance's currency cannot change", ErrInvalidRules)
	case !sameMints(listener.Mints, c.MinimumListenerBalance.Mints):
		return nil, fmt.Errorf("%w: the minimum listener balance's mints cannot change", ErrInvalidRules)
	}
	if sameMinimumBalance(parsed.MinimumListenerBalance, c.MinimumListenerBalance) &&
		sameMinimumBalance(parsed.MinimumSpeakerBalance, c.MinimumSpeakerBalance) {
		return nil, nil
	}
	return &GroupMinimumBalances{
		Listener: parsed.MinimumListenerBalance,
		Speaker:  parsed.MinimumSpeakerBalance,
	}, nil
}

// sameMinimumBalance reports whether a and b are the same requirement: both
// nil, or the same currency, the same set of mints and exactly the same
// amount, so an edit to an amount a hair away from the stored one is a
// change, not a no-op.
func sameMinimumBalance(a, b *MinimumBalance) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Currency == b.Currency && a.NativeAmount == b.NativeAmount && sameMints(a.Mints, b.Mints)
}

// minimumBalanceFromProto validates one minimum balance requirement a new
// group or an edit asked for, listener or speaker, and copies it into a
// MinimumBalance (see RulesFromProto for what is valid).
func minimumBalanceFromProto(req *chatpb.MinimumBalanceRequirement) (*MinimumBalance, error) {
	currency := currency_lib.Code(req.GetAmount().GetCurrency())
	if currency == "" {
		return nil, fmt.Errorf("%w: minimum balance currency is required", ErrInvalidRules)
	}
	amount := req.GetAmount().GetNativeAmount()
	if minimum := send.MinimumTransferValue(currency); math.IsNaN(amount) || math.IsInf(amount, 0) || amount < minimum {
		return nil, fmt.Errorf("%w: minimum balance amount must be at least %s %s", ErrInvalidRules, strconv.FormatFloat(minimum, 'f', -1, 64), strings.ToUpper(string(currency)))
	}
	mints := make([]*commonpb.PublicKey, len(req.GetMints()))
	for i, mint := range req.GetMints() {
		mints[i] = &commonpb.PublicKey{Value: append([]byte(nil), mint.GetValue()...)}
	}
	return &MinimumBalance{
		Currency:     string(currency),
		NativeAmount: amount,
		Mints:        mints,
	}, nil
}

// exceedsByMinimumTransferValue reports whether amount exceeds base by at
// least the currency's minimum transfer value, the gap RulesFromProto
// requires between a speaker and a listener balance. Both are finite amounts
// a client chose as decimals and the proto carries as float64, so neither is
// exact, nor is their difference: 0.11 - 0.1 is a hair under 0.01. The
// comparison forgives a few ulps of amount, more than converting two decimals
// and subtracting them can lose, and far less than any gap a client could
// mean, so a gap of exactly one minor unit passes at every magnitude and one
// short of it by anything a client can express does not.
func exceedsByMinimumTransferValue(amount, base float64, code currency_lib.Code) bool {
	tolerance := 4 * (math.Nextafter(amount, math.Inf(1)) - amount)
	return amount-base+tolerance >= send.MinimumTransferValue(code)
}

// RuleEvaluator decides whether a user satisfies a chat's participation rules
// (see Chat.Rules). It evaluates rules only: membership is a separate, cheaper
// check the caller makes first, so a chat's rules are evaluated on behalf of a
// non-member only where the rules are what admits them — a join, or a
// qualifying non-member's read of a group (see Access). Only a group stores
// rules; a DM's evaluation never touches the store.
//
// A DM with the Flipcash team account carries one rule no record stores: a
// Never speaker rule, since nobody sends in one (see teamDmRules). The team
// writes through the messaging Sender, which no rule gates, and nobody reads
// as it, so a message to it would be read by no one. The rule is decided per
// read off the team account the evaluator is built with, like use_e2ee, so
// that the rule a client is shown (RulesOf, through Metadata.rules) and the
// rule a send is refused by (CanSpeak) are one decision.
//
// A private group (see Chat.IsPrivate) is not governed by rules, so it has
// no RuleSet and is never evaluated: the methods that take one cannot be
// given one for it, and those that read a chat's rules themselves return
// ErrNotGovernedByRules for it. Who reads and speaks in a private group is
// decided on membership and its key, by Access.
//
// Rules are read through Store.GetGroupRules — in production the caching
// store, which holds a private group's read forever and reads a public
// group's every time (see chat/cache), so an edit of its minimum balances is
// evaluated everywhere from the next read. A
// StaffRequirement is answered by the account store's staff flag, a
// MinimumBalanceRequirement by the balance client's valuation of the user's
// holdings (see satisfiesMinimumBalance), and a CreatorRequirement by the
// creator read and cached with the rules (see ChatRules), so it costs no
// read of its own.
//
// Rules are evaluated against the current state of their subject and the
// current rules, not the state at join time: a member who no longer satisfies
// a listener rule (a staff member whose flag was revoked, a holder whose
// balance dropped, or one whose group raised its minimum balance) keeps
// their membership record but is denied on every path that evaluates the
// rules until they satisfy it again. Not every path does: a member's read is
// gated on membership alone, so that it never pays for an evaluation; rules
// are evaluated on sends, and on a non-member's read of a group, each verdict
// remembered for a short window when it admits (see Access).
//
// Membership does not track the rules, by decision: a member is admitted
// once, by the rules as they stood at their join, and is grandfathered from
// then on — nothing removes a member who stops satisfying a listener rule,
// whatever changed, so they keep reading and stay a member, and lose only
// speech until they satisfy it again. Leaving ends it: a rejoin is judged on
// the rules as they stand. Enforcing rules on membership changes, a join
// gated by listener rules included, is the job of whatever path mutates
// membership.
type RuleEvaluator struct {
	accounts account.Store
	balances *balance.Client
	chats    Store

	// teamUserID is the Flipcash team account, nil when there is none.
	teamUserID *commonpb.UserId
}

// ErrNotGovernedByRules is returned by a RuleEvaluator asked about a chat
// whose rules do not govern it: a private group (see RuleSet). It is an
// error, never an answer, so the caller that should have asked Access finds
// out rather than being told no one, or everyone, is admitted.
var ErrNotGovernedByRules = errors.New("chat is not governed by rules")

// NewRuleEvaluator returns a RuleEvaluator. teamUserID is the Flipcash team
// account (see flipcashteam), nil when there is none; it is an argument rather
// than an option so that a parent cannot build an evaluator without deciding
// it, since an evaluator that does not know the team lets users message it.
func NewRuleEvaluator(accounts account.Store, balances *balance.Client, chats Store, teamUserID *commonpb.UserId) *RuleEvaluator {
	var team *commonpb.UserId
	if teamUserID != nil {
		team = &commonpb.UserId{Value: bytes.Clone(teamUserID.Value)}
	}
	return &RuleEvaluator{accounts: accounts, balances: balances, chats: chats, teamUserID: team}
}

// RulesOf returns c's rules as the evaluator evaluates them, nil when it has
// none: a group's stored rules (see Chat.Rules), and for a DM, the Never
// speaker rule when the team account is one of its members (see
// teamDmRules). It is what a client is shown as Metadata.rules.
func (e *RuleEvaluator) RulesOf(c *Chat) *chatpb.Rules {
	if IsGroupChatID(c.ID) {
		return c.Rules()
	}
	if e.teamUserID != nil && c.HasMember(e.teamUserID) {
		return teamDmRules()
	}
	return nil
}

// CanListen reports whether userID satisfies every listener rule of chatID —
// the requirements to read (and join) the chat. A chat with no listener rules
// admits everyone. It returns ErrChatNotFound if a group chat does not exist,
// and ErrNotGovernedByRules for a private group.
func (e *RuleEvaluator) CanListen(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	rules, err := e.ruleSetFor(ctx, chatID, userID)
	if err != nil {
		return false, err
	}
	return e.CanListenWithRules(ctx, rules, userID)
}

// CanListenWithRules is CanListen for a caller that already holds the chat's
// rule set — read off a canonical record it loaded for its own purposes, or
// taken from a request for a chat that does not exist yet — so the rules are
// not read a second time. A set with no listener rules admits everyone.
func (e *RuleEvaluator) CanListenWithRules(ctx context.Context, rules RuleSet, userID *commonpb.UserId) (bool, error) {
	for _, rule := range rules.rules.GetListener() {
		ok, err := e.satisfies(ctx, rules, rule.GetKind(), userID)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

// CanSpeak reports whether userID satisfies every listener and speaker rule of
// chatID — the requirements to send messages in the chat. Speaker rules apply
// on top of listener rules: a user who cannot listen cannot speak, whatever the
// speaker rules say. It returns ErrChatNotFound if a group chat does not exist,
// and ErrNotGovernedByRules for a private group.
func (e *RuleEvaluator) CanSpeak(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	rules, err := e.ruleSetFor(ctx, chatID, userID)
	if err != nil {
		return false, err
	}
	return e.CanSpeakWithRules(ctx, rules, userID)
}

// CanSpeakWithRules is CanSpeak for a caller that already holds the chat's
// rule set (see CanListenWithRules). A set with no rules admits everyone.
//
// A listener minimum balance that a speaker minimum balance covers (see
// coversBalance) is not evaluated: whoever meets the speaker's meets it, and
// whoever does not is refused by the speaker's anyway, so a speak check
// values the user's balance once rather than twice. The covering speaker rule
// is evaluated after any cheaper speaker rule, so a non-creator in a
// creator-only group is refused before any valuation. A listener balance
// that is not covered is evaluated as a listen check would.
func (e *RuleEvaluator) CanSpeakWithRules(ctx context.Context, rules RuleSet, userID *commonpb.UserId) (bool, error) {
	var speakerBalances []*chatpb.MinimumBalanceRequirement
	for _, rule := range rules.rules.GetSpeaker() {
		if b := rule.GetMinimumBalance(); b != nil {
			speakerBalances = append(speakerBalances, b)
		}
	}
	for _, rule := range rules.rules.GetListener() {
		if b := rule.GetMinimumBalance(); b != nil && slices.ContainsFunc(speakerBalances, func(s *chatpb.MinimumBalanceRequirement) bool {
			return coversBalance(s, b)
		}) {
			continue
		}
		ok, err := e.satisfies(ctx, rules, rule.GetKind(), userID)
		if err != nil || !ok {
			return false, err
		}
	}
	for _, rule := range rules.rules.GetSpeaker() {
		ok, err := e.satisfies(ctx, rules, rule.GetKind(), userID)
		if err != nil || !ok {
			return false, err
		}
	}
	return true, nil
}

// ruleSetFor returns the rule set chatID is governed by, as userID is
// evaluated against it, or ErrNotGovernedByRules for a private group.
func (e *RuleEvaluator) ruleSetFor(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (RuleSet, error) {
	rules, err := e.rulesFor(ctx, chatID, userID)
	if err != nil {
		return RuleSet{}, err
	}
	set, ok := rules.RuleSet()
	if !ok {
		return RuleSet{}, ErrNotGovernedByRules
	}
	return set, nil
}

// rulesFor returns chatID's rules as userID is evaluated against them, with a
// nil Rules when it has none. A DM is answered without a read: a DM stores no rules, and
// whether it is one with the team account is decided off the IDs (see
// inTeamDm). That is exact for a member, which every caller has established
// first, since a DM's members are userID and one other.
func (e *RuleEvaluator) rulesFor(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (ChatRules, error) {
	if !IsGroupChatID(chatID) {
		if e.inTeamDm(chatID, userID) {
			return ChatRules{Rules: teamDmRules()}, nil
		}
		return ChatRules{}, nil
	}
	return e.chats.GetGroupRules(ctx, chatID)
}

// isTeam reports whether userID is the Flipcash team account. It is false
// when there is no team account.
func (e *RuleEvaluator) isTeam(userID *commonpb.UserId) bool {
	return e.teamUserID != nil && bytes.Equal(userID.GetValue(), e.teamUserID.Value)
}

// inTeamDm reports whether chatID is a DM that userID shares with the team
// account, or, when userID is the team account itself, any DM. It is decided
// off the IDs alone, with no read: a DM's ID is derived from its members, so
// it is a DM with the team exactly when it derives from the team and userID
// under one of the DM types. It says nothing of whether the chat exists or
// userID is in it.
func (e *RuleEvaluator) inTeamDm(chatID *commonpb.ChatId, userID *commonpb.UserId) bool {
	if e.teamUserID == nil || IsGroupChatID(chatID) {
		return false
	}
	if bytes.Equal(userID.GetValue(), e.teamUserID.Value) {
		return true
	}
	return DeriveDmChatType(chatID, []*commonpb.UserId{e.teamUserID, userID}) != chatpb.ChatType_UNKNOWN
}

// teamDmRules are the rules of a DM with the Flipcash team account (see
// RuleEvaluator): a Never speaker rule, which no one satisfies, the team
// included. A client shown it leaves the composer out.
func teamDmRules() *chatpb.Rules {
	return &chatpb.Rules{
		Speaker: []*chatpb.SpeakerRules{{
			Kind: &chatpb.SpeakerRules_Never{Never: &chatpb.Never{}},
		}},
	}
}

// satisfies evaluates one rule, of either class, for userID. The two classes
// share a vocabulary of requirement kinds, so a single switch covers both.
// rules is the set the kind was taken from, whose creator a
// CreatorRequirement is answered by.
//
// A kind the evaluator does not know how to answer is an error, not a pass:
// a rule is a restriction, and the safe failure for a restriction the server
// cannot evaluate is to admit no one. The Server projects such an error as an
// Internal failure, never as an OK.
func (e *RuleEvaluator) satisfies(ctx context.Context, rules RuleSet, kind any, userID *commonpb.UserId) (bool, error) {
	switch k := kind.(type) {
	case *chatpb.ListenerRules_Staff, *chatpb.SpeakerRules_Staff:
		return e.accounts.IsStaff(ctx, userID)
	case *chatpb.ListenerRules_MinimumBalance:
		return e.satisfiesMinimumBalance(ctx, k.MinimumBalance, userID)
	case *chatpb.SpeakerRules_MinimumBalance:
		return e.satisfiesMinimumBalance(ctx, k.MinimumBalance, userID)
	case *chatpb.SpeakerRules_Never:
		// No one satisfies it. Only a DM with the Flipcash team account
		// carries one, never from its record (see teamDmRules), and this is
		// what refuses every send in one.
		return false, nil
	case *chatpb.SpeakerRules_Creator:
		// Only a group written as creator-only carries the rule (see
		// Chat.IsCreatorOnlySpeaker), and one with no recorded creator admits
		// no one. Membership is the caller's check, so a creator who has left
		// speaks no more than any other non-member.
		return isCreator(rules.creatorID, userID), nil
	default:
		return false, fmt.Errorf("unsupported chat rule %T", k)
	}
}

// coversBalance reports whether whoever satisfies the speaker requirement
// satisfies the listener one: the same currency, the same set of mints (in
// any order; none is any mint, and covers only none), and at least the
// amount. satisfiesMinimumBalance compares either in a way that keeps the
// order of the amounts — in quarks for USD, against OCP's valuation
// otherwise, with the same slack either way — so a balance that clears the
// larger requirement clears the smaller.
func coversBalance(speaker, listener *chatpb.MinimumBalanceRequirement) bool {
	return speaker.GetAmount().GetCurrency() == listener.GetAmount().GetCurrency() &&
		speaker.GetAmount().GetNativeAmount() >= listener.GetAmount().GetNativeAmount() &&
		sameMints(speaker.GetMints(), listener.GetMints())
}

// sameMints reports whether a and b name the same set of mints.
func sameMints(a, b []*commonpb.PublicKey) bool {
	inA := make(map[string]struct{}, len(a))
	for _, mint := range a {
		inA[string(mint.GetValue())] = struct{}{}
	}
	inB := make(map[string]struct{}, len(b))
	for _, mint := range b {
		if _, ok := inA[string(mint.GetValue())]; !ok {
			return false
		}
		inB[string(mint.GetValue())] = struct{}{}
	}
	return len(inA) == len(inB)
}

// satisfiesMinimumBalance reports whether userID holds at least the required
// amount, in the required mints, right now.
//
// Every currency is compared with half of its smallest transferable unit of
// slack (half a cent for USD), as intent validation allows on a rate-derived
// payment, so a balance a fraction of a minor unit under the requirement
// satisfies it.
//
// A USD requirement is answered in quarks: the balance client's core mint
// total is USDF, a USD stablecoin, so the requirement compares directly
// against it with no exchange rate in between, the requirement and the slack
// each rounded to the nearest quark. The path asks OCP for no valuation, so a
// USD group is unaffected by what OCP can price.
//
// Any other currency is answered by OCP's valuation of the same holdings in
// that currency (see balance.Client.GetTotalFiatValue). The value is a quoted
// rate applied to a quark total, so it can land a fraction of a minor unit
// under a requirement it meets through rounding alone, which the slack
// absorbs. A currency OCP cannot value is, like an unknown rule kind, an error
// and never a pass.
//
// A user with no owner account holds nothing, and fails as a zero balance would;
// a balance that cannot be read is an error, so the gate is never left
// unenforced.
func (e *RuleEvaluator) satisfiesMinimumBalance(ctx context.Context, req *chatpb.MinimumBalanceRequirement, userID *commonpb.UserId) (bool, error) {
	currency := currency_lib.Code(req.GetAmount().GetCurrency())
	tolerance := 0.5 * send.MinimumTransferValue(currency)
	if currency == currency_lib.USD {
		required := uint64(math.Round(req.GetAmount().GetNativeAmount() * float64(ocp_common.CoreMintQuarksPerUnit)))
		slack := uint64(math.Round(tolerance * float64(ocp_common.CoreMintQuarksPerUnit)))

		held, err := e.balances.GetTotalUsdfBalance(ctx, userID, req.GetMints()...)
		if errors.Is(err, balance.ErrNotFound) {
			held = 0
		} else if err != nil {
			return false, err
		}
		return held+slack >= required, nil
	}

	held, err := e.balances.GetTotalFiatValue(ctx, userID, currency, req.GetMints()...)
	if errors.Is(err, balance.ErrNotFound) {
		held = 0
	} else if err != nil {
		return false, err
	}
	return held >= req.GetAmount().GetNativeAmount()-tolerance, nil
}
