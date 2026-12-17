package plaid

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
)

const (
	// MaxBankLinks is how many banks a user may have linked. The store
	// enforces it atomically with saving a link.
	MaxBankLinks = 5

	// MaxAccountsPerLink is how many accounts a link holds. Accounts shared
	// beyond it are not held (see ReconcileAccounts).
	MaxAccountsPerLink = 16

	// MaxRecentLinks is how many times a user may link a bank within
	// RecentLinkWindow, counted by the connections made (see
	// Usage.RecentLinks).
	MaxRecentLinks   = 10
	RecentLinkWindow = 24 * time.Hour

	// AttemptRetention is how long an answered attempt is remembered, at
	// least. An unanswered one is kept until something answers it.
	AttemptRetention = 48 * time.Hour

	// PendingCleanupDelay is how long after it is claimed a connection still
	// pending is due for cleanup. It is no shorter than AttemptRetention, so
	// an attempt is not given up on while its retries are still promised an
	// answer.
	PendingCleanupDelay = AttemptRetention

	// The longest texts the API can carry, in characters. A longer one is
	// refused rather than stored, since no answer holding it could be sent:
	// the caller shortens what Plaid gives.
	MaxInstitutionIDLength   = 64
	MaxInstitutionNameLength = 256
	MaxAccountNameLength     = 256
	MaxAccountMaskLength     = 4
)

// ErrInvalidRecord is wrapped, with what is wrong, by every refusal to store
// something malformed. Nothing is written.
var ErrInvalidRecord = errors.New("invalid bank link record")

// LinkID identifies a BankLink. It is drawn at random when the bank is
// linked, kept when the link is carried over to a new connection, and never
// reused.
type LinkID [16]byte

// AccountID identifies a BankAccount. It is drawn at random when the account
// is linked and never reused (see ReconcileAccounts for when it is kept).
type AccountID [16]byte

// IdempotencyKey is the client's key for one CompleteBankLink, unique within
// the user.
type IdempotencyKey [16]byte

func NewLinkID() LinkID       { return LinkID(uuid.New()) }
func NewAccountID() AccountID { return AccountID(uuid.New()) }

func (id LinkID) String() string        { return hex.EncodeToString(id[:]) }
func (id AccountID) String() string     { return hex.EncodeToString(id[:]) }
func (k IdempotencyKey) String() string { return hex.EncodeToString(k[:]) }

// EncryptedToken is an access token as TokenCipher encrypted it. The store
// neither reads nor checks it beyond its being there.
type EncryptedToken []byte

// AccountType is the kind of account a BankAccount is. Its values are
// Plaid's subtypes, and are stored as they are.
type AccountType string

const (
	AccountTypeChecking AccountType = plaid.AccountSubtypeChecking
	AccountTypeSavings  AccountType = plaid.AccountSubtypeSavings
)

// SharedAccount is an account the user shares, as Plaid reports it. Only
// accounts Flipcash links are given to this package as one: the caller has
// already dropped every other type, subtype and currency (see plaid.Account).
type SharedAccount struct {
	// PlaidAccountID is Plaid's account_id. It belongs to one connection,
	// and Plaid occasionally replaces it.
	PlaidAccountID string
	// PersistentAccountID is Plaid's persistent_account_id, the same on
	// every connection; empty at the many banks that give none.
	PersistentAccountID string
	// Name is at most MaxAccountNameLength characters, and may be empty.
	Name string
	// Mask is at most MaxAccountMaskLength characters, and may be empty.
	Mask string
	Type AccountType
}

func (a SharedAccount) validate() error {
	switch {
	case a.PlaidAccountID == "":
		return fmt.Errorf("%w: account with no plaid account id", ErrInvalidRecord)
	case a.Type != AccountTypeChecking && a.Type != AccountTypeSavings:
		return fmt.Errorf("%w: account type %q cannot be linked", ErrInvalidRecord, a.Type)
	case utf8.RuneCountInString(a.Name) > MaxAccountNameLength:
		return fmt.Errorf("%w: account name over %d characters", ErrInvalidRecord, MaxAccountNameLength)
	case utf8.RuneCountInString(a.Mask) > MaxAccountMaskLength:
		return fmt.Errorf("%w: account mask over %d characters", ErrInvalidRecord, MaxAccountMaskLength)
	}
	return nil
}

// BankAccount is one account a link holds: the account as Plaid last reported
// it, and Flipcash's own ID for it.
type BankAccount struct {
	ID AccountID
	SharedAccount
	// LinkedAt is when Flipcash first held the account under this ID.
	LinkedAt time.Time
}

// BankLink is one bank a user has linked.
//
// It holds what Plaid last reported rather than the next action a client is
// shown, which is worked out from it on each read, so what calls for which
// action can change without rewriting a link.
type BankLink struct {
	ID     LinkID
	UserID *commonpb.UserId

	// InstitutionID is the bank as Plaid identifies it. It is the link's
	// identity within the user: there is never a second link with it.
	InstitutionID   string
	InstitutionName string

	// ItemID is the connection the link runs on. It changes, and only then,
	// when the link is carried over (see Store.CompleteLink).
	ItemID string

	// LinkedAt is when the user linked the bank. A carry-over keeps it.
	LinkedAt time.Time

	// Accounts are oldest linked first, at most MaxAccountsPerLink. A link
	// may hold none.
	Accounts []*BankAccount

	// ItemError is the problem Plaid last reported with the connection; nil
	// when it last reported none.
	ItemError *plaid.ItemError

	// ConsentExpiresAt is when the user's consent at the bank ends; nil when
	// Plaid gives no end.
	ConsentExpiresAt *time.Time

	// DisconnectsAt is when Plaid will disconnect the connection, as a webhook
	// announced; nil when none did. Unlike the rest, no read tells of it (see
	// "Plaid's webhooks" in the package comment for what clears it).
	DisconnectsAt *time.Time

	// Unreachable is set when Plaid has not answered about the link since the
	// last read that failed to get an answer, so everything else here is from
	// before that one.
	Unreachable bool

	// ReadAt is when the last read of the link that Plaid answered was
	// started, which is how recent everything here is. A read that got no
	// answer does not move it. A problem Plaid reported when the link was
	// otherwise used counts as such a read (see LinkRead).
	ReadAt time.Time

	// Version counts the writes of the link. It is the store's, to detect a
	// concurrent write, and is not shown to clients.
	Version uint64
}

// ChangedFrom reports whether l holds anything before did not, before being the
// link as it was read for the write that made l. When it was last read (ReadAt)
// and Version are not counted: a read that finds what the link holds is
// written, for its time, and changes nothing.
//
// It is what a Store reports as a write that changed a link (see LinkObserver),
// and the one place that is decided, for every Store.
func (l *BankLink) ChangedFrom(before *BankLink) bool {
	switch {
	case l.ID != before.ID,
		!bytes.Equal(l.UserID.GetValue(), before.UserID.GetValue()),
		l.InstitutionID != before.InstitutionID,
		l.InstitutionName != before.InstitutionName,
		l.ItemID != before.ItemID,
		!l.LinkedAt.Equal(before.LinkedAt),
		!sameItemError(l.ItemError, before.ItemError),
		!sameTime(l.ConsentExpiresAt, before.ConsentExpiresAt),
		!sameTime(l.DisconnectsAt, before.DisconnectsAt),
		l.Unreachable != before.Unreachable:
		return true
	}
	return !slices.EqualFunc(l.Accounts, before.Accounts, func(a, b *BankAccount) bool {
		return a.ID == b.ID && a.SharedAccount == b.SharedAccount && a.LinkedAt.Equal(b.LinkedAt)
	})
}

// Clone returns a deep copy of l, or nil for a nil l.
func (l *BankLink) Clone() *BankLink {
	if l == nil {
		return nil
	}
	c := *l
	c.UserID = proto.Clone(l.UserID).(*commonpb.UserId)
	c.Accounts = cloneAccounts(l.Accounts)
	if l.ItemError != nil {
		e := *l.ItemError
		c.ItemError = &e
	}
	c.ConsentExpiresAt = cloneTime(l.ConsentExpiresAt)
	c.DisconnectsAt = cloneTime(l.DisconnectsAt)
	return &c
}

// ConnectionState is where a Connection is in its life.
type ConnectionState string

const (
	// ConnectionPending is a connection an attempt has claimed and not yet
	// finished with. No link runs on it.
	ConnectionPending ConnectionState = "pending"
	// ConnectionLinked is the connection a link runs on.
	ConnectionLinked ConnectionState = "linked"
	// ConnectionRemoving is a connection nothing uses any more, still to be
	// disconnected at Plaid. Its token is kept for that.
	ConnectionRemoving ConnectionState = "removing"
)

// Connection is one connection to a bank at Plaid (an Item). It moves from
// pending to linked or removing, and from linked to removing, never back, and
// is deleted once it is disconnected at Plaid. One that an attempt could not
// take on is removing from the start (see Store.ClaimConnection).
type Connection struct {
	// ItemID is Plaid's ID for the connection. At most one Connection ever
	// has it, whichever user or attempt it came from.
	ItemID string
	UserID *commonpb.UserId

	// Attempt is the CompleteBankLink the connection came from: the one that
	// claimed it, or tried to.
	Attempt IdempotencyKey

	// InstitutionID is the bank. It is empty while the connection is
	// pending, since exchanging a public token does not tell it, and on one
	// removed without having been linked.
	InstitutionID string

	AccessToken EncryptedToken
	State       ConnectionState

	// ClaimedAt is when Flipcash recorded the connection, at
	// Store.ClaimConnection. It says when a request got that far and not when
	// the user linked the bank: an attempt that failed first, or arrived late,
	// claims long after.
	ClaimedAt time.Time
	// ItemCreatedAt is when the user linked the bank, as Plaid has it: when it
	// made the Item (plaid.Item.CreatedAt), in whole seconds. It is nil when
	// Plaid did not say, and on a connection never linked.
	ItemCreatedAt *time.Time

	// CleanupDueAt is when the connection is due for cleanup, to be finished
	// with or disconnected; nil exactly while it is linked.
	CleanupDueAt *time.Time
}

// Supersedes reports whether c, the connection a link runs on, is to be kept
// over other, one an attempt is only now finishing with. It is when the user
// made c later: c then has the accounts they picked last, and at some banks
// making it has broken other already.
//
// Which was made later is Plaid's to say (ItemCreatedAt), since an attempt may
// claim a connection long after the user made it. ClaimedAt decides only where
// Plaid does not: when it said nothing about either one, or gives both the same
// second. It is then compared for both, never with a time of Plaid's, and gets
// the order wrong for an attempt that had stopped before its claim.
func (c *Connection) Supersedes(other *Connection) bool {
	if c.ItemCreatedAt != nil && other.ItemCreatedAt != nil && !c.ItemCreatedAt.Equal(*other.ItemCreatedAt) {
		return c.ItemCreatedAt.After(*other.ItemCreatedAt)
	}
	return c.ClaimedAt.After(other.ClaimedAt)
}

// Clone returns a deep copy of c, or nil for a nil c.
func (c *Connection) Clone() *Connection {
	if c == nil {
		return nil
	}
	out := *c
	out.UserID = proto.Clone(c.UserID).(*commonpb.UserId)
	out.AccessToken = bytes.Clone(c.AccessToken)
	out.ItemCreatedAt = cloneTime(c.ItemCreatedAt)
	out.CleanupDueAt = cloneTime(c.CleanupDueAt)
	return &out
}

// Answer is the result a CompleteBankLink was given. The values are stored as
// they are.
type Answer string

const (
	// AnswerNone is an attempt that has not been answered: it failed
	// part-way, or is still under way.
	AnswerNone               Answer = ""
	AnswerOK                 Answer = "ok"
	AnswerDenied             Answer = "denied"
	AnswerKYCRequired        Answer = "kyc_required"
	AnswerLimitReached       Answer = "limit_reached"
	AnswerInvalidPublicToken Answer = "invalid_public_token"
	AnswerNoEligibleAccounts Answer = "no_eligible_accounts"
	AnswerRateLimited        Answer = "rate_limited"
)

// IsRefusal reports whether a is an answer that links nothing.
func (a Answer) IsRefusal() bool {
	switch a {
	case AnswerDenied, AnswerKYCRequired, AnswerLimitReached, AnswerInvalidPublicToken, AnswerNoEligibleAccounts, AnswerRateLimited:
		return true
	}
	return false
}

// Attempt is one CompleteBankLink, by its idempotency key: the answer it was
// given, or how far it got.
type Attempt struct {
	UserID *commonpb.UserId
	Key    IdempotencyKey

	// ItemID is the connection the attempt claimed; empty when it was
	// refused before it claimed one.
	ItemID string

	// Answer is what the attempt was answered, and never changes once given.
	Answer Answer
	// LinkID is the link an AnswerOK was given for, zero otherwise. The link
	// may have been removed since.
	LinkID LinkID

	CreatedAt time.Time
	// AnsweredAt is zero until the attempt is answered.
	AnsweredAt time.Time
}

// Clone returns a deep copy of a, or nil for a nil a.
func (a *Attempt) Clone() *Attempt {
	if a == nil {
		return nil
	}
	c := *a
	c.UserID = proto.Clone(a.UserID).(*commonpb.UserId)
	return &c
}

// Usage is how much of the limits on linking banks a user has used.
type Usage struct {
	// LinkCount is how many banks they have linked.
	LinkCount int
	// RecentLinks are when they last linked a bank, oldest first: when each
	// new connection was recorded (Store.ClaimConnection), whatever came of
	// it, since Plaid charges for a connection whether or not a link is made
	// with it. Only the last MaxRecentLinks are kept, which is all
	// IsRateLimited needs.
	RecentLinks []time.Time
}

// AtLimit reports whether the user has as many linked banks as allowed.
func (u *Usage) AtLimit() bool { return u.LinkCount >= MaxBankLinks }

// IsRateLimited reports whether the user has linked banks as often as allowed
// within the RecentLinkWindow before now.
//
// It is asked before a link is started, and again before its public token is
// exchanged for a connection. Requests that ask at the same moment may each
// find room and go past it together, which is accepted: each takes a bank sign-in
// of its own, finished within the life of a public token, and all of them
// count from then on.
func (u *Usage) IsRateLimited(now time.Time) bool {
	var n int
	for _, at := range u.RecentLinks {
		if at.After(now.Add(-RecentLinkWindow)) {
			n++
		}
	}
	return n >= MaxRecentLinks
}

// AddRecentLink returns recent with at added, keeping the last MaxRecentLinks.
// It does not change recent.
func AddRecentLink(recent []time.Time, at time.Time) []time.Time {
	out := append(slices.Clone(recent), at)
	if len(out) > MaxRecentLinks {
		out = out[len(out)-MaxRecentLinks:]
	}
	return out
}

// ReconcileAccounts returns the accounts a link holds once the user shares
// shared, given the ones it held. It changes neither.
//
// A shared account is the held one with the same Plaid account ID, or
// otherwise the one with the same persistent account ID, where the bank gives
// one. It then keeps its ID and LinkedAt and takes everything else from what
// Plaid reports now. Nothing else identifies an account: names, masks and
// types are not unique, so one that matches neither way is new, with a new ID
// and LinkedAt now, and a held account nothing matches is dropped.
//
// The accounts kept stay in their order and new ones follow in the order
// given, which is oldest linked first. Those past MaxAccountsPerLink are not
// held.
func ReconcileAccounts(held []*BankAccount, shared []SharedAccount, now time.Time) []*BankAccount {
	matched := make([]*SharedAccount, len(held)) // by index in held
	taken := make([]bool, len(shared))
	match := func(same func(h *BankAccount, s SharedAccount) bool) {
		for i, h := range held {
			for j, s := range shared {
				if matched[i] == nil && !taken[j] && same(h, s) {
					matched[i], taken[j] = &shared[j], true
				}
			}
		}
	}
	// Every match by account ID is settled before any by persistent ID, so an
	// account is never given to another that only shares its persistent ID.
	match(func(h *BankAccount, s SharedAccount) bool { return h.PlaidAccountID == s.PlaidAccountID })
	match(func(h *BankAccount, s SharedAccount) bool {
		return s.PersistentAccountID != "" && h.PersistentAccountID == s.PersistentAccountID
	})

	out := make([]*BankAccount, 0, min(len(shared), MaxAccountsPerLink))
	for i, h := range held {
		if matched[i] != nil {
			out = append(out, &BankAccount{ID: h.ID, SharedAccount: *matched[i], LinkedAt: h.LinkedAt})
		}
	}
	for j, s := range shared {
		if !taken[j] {
			out = append(out, &BankAccount{ID: NewAccountID(), SharedAccount: s, LinkedAt: now})
		}
	}
	if len(out) > MaxAccountsPerLink {
		out = out[:MaxAccountsPerLink]
	}
	return out
}

func validateUserID(userID *commonpb.UserId) error {
	if len(userID.GetValue()) != model.UserIDSize {
		return fmt.Errorf("%w: user id must be %d bytes, got %d", ErrInvalidRecord, model.UserIDSize, len(userID.GetValue()))
	}
	return nil
}

func validateShared(shared []SharedAccount) error {
	seen := make(map[string]bool, len(shared))
	for _, a := range shared {
		if err := a.validate(); err != nil {
			return err
		}
		if seen[a.PlaidAccountID] {
			return fmt.Errorf("%w: the same plaid account id twice", ErrInvalidRecord)
		}
		seen[a.PlaidAccountID] = true
	}
	return nil
}

func cloneAccounts(accounts []*BankAccount) []*BankAccount {
	if accounts == nil {
		return nil
	}
	out := make([]*BankAccount, len(accounts))
	for i, a := range accounts {
		c := *a
		out[i] = &c
	}
	return out
}

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	c := *t
	return &c
}

// sameTime reports whether a and b are both none, or the same instant.
func sameTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

// sameItemError reports whether a and b are both none, or the same error.
func sameItemError(a, b *plaid.ItemError) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
