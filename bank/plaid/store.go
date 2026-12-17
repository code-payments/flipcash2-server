package plaid

import (
	"context"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/plaid"
)

var (
	// ErrLinkNotFound is returned when the user has no such link.
	ErrLinkNotFound = errors.New("bank link not found")

	// ErrConnectionNotFound is returned when no connection has the Item ID.
	ErrConnectionNotFound = errors.New("bank connection not found")

	// ErrAttemptNotFound is returned when the user has no attempt with the
	// key: there never was one, or it has been forgotten.
	ErrAttemptNotFound = errors.New("bank link attempt not found")

	// ErrConnectionClaimed is returned by ClaimConnection for a connection
	// another attempt has claimed, the user's own or someone else's.
	ErrConnectionClaimed = errors.New("bank connection claimed by another attempt")

	// ErrAttemptConflict is returned by ClaimConnection when the attempt was
	// answered, or claimed a different connection, in the meantime. The
	// connection is then recorded as one to remove.
	ErrAttemptConflict = errors.New("bank link attempt already got further")

	// ErrAttemptAnswered is returned by CompleteLink for an attempt already
	// answered, whatever the answer.
	ErrAttemptAnswered = errors.New("bank link attempt already answered")

	// ErrLimitReached is returned by CompleteLink when the bank is a new one
	// and the user already has MaxBankLinks.
	ErrLimitReached = errors.New("bank link limit reached")

	// ErrSuperseded is returned by CompleteLink when the user has linked the
	// bank again since they made the attempt's connection, which is too late to
	// finish.
	ErrSuperseded = errors.New("bank linked again since the attempt")

	// ErrLinkChanged is returned by RemoveLink when the link runs on another
	// connection than the one named.
	ErrLinkChanged = errors.New("bank link runs on another connection")

	// ErrConnectionInUse is returned by DeleteConnection for a connection
	// that is not being removed.
	ErrConnectionInUse = errors.New("bank connection is in use")

	// ErrNotDueForCleanup is returned by ClaimForCleanup for a connection that
	// is not due, or not there.
	ErrNotDueForCleanup = errors.New("bank connection is not due for cleanup")
)

// ConnectionClaim is what ClaimConnection records: the connection a public
// token was exchanged for, and the attempt that exchanged it.
type ConnectionClaim struct {
	UserID      *commonpb.UserId
	Attempt     IdempotencyKey
	ItemID      string
	AccessToken EncryptedToken
}

// Validate reports whether c can be recorded. Every refusal wraps
// ErrInvalidRecord.
func (c *ConnectionClaim) Validate() error {
	if err := validateUserID(c.UserID); err != nil {
		return err
	}
	switch {
	case c.ItemID == "":
		return fmt.Errorf("%w: no item id", ErrInvalidRecord)
	case len(c.AccessToken) == 0:
		return fmt.Errorf("%w: no access token", ErrInvalidRecord)
	}
	return nil
}

// LinkCompletion is what CompleteLink links: what Plaid reported of the
// connection the attempt claimed.
type LinkCompletion struct {
	UserID  *commonpb.UserId
	Attempt IdempotencyKey

	InstitutionID   string
	InstitutionName string

	// Accounts are the accounts to link, at least one, in Plaid's order. An
	// attempt with none to link is refused instead (see RefuseAttempt).
	Accounts []SharedAccount

	ConsentExpiresAt *time.Time

	// ItemCreatedAt is when Plaid made the connection, nil when it did not say
	// (see Connection.ItemCreatedAt).
	ItemCreatedAt *time.Time

	// ReadAt is when the read of the connection this comes from was started.
	ReadAt time.Time
}

// Validate reports whether c can be recorded. Every refusal wraps
// ErrInvalidRecord.
func (c *LinkCompletion) Validate() error {
	if err := validateUserID(c.UserID); err != nil {
		return err
	}
	switch {
	case c.InstitutionID == "" || utf8.RuneCountInString(c.InstitutionID) > MaxInstitutionIDLength:
		return fmt.Errorf("%w: institution id must be 1 to %d characters", ErrInvalidRecord, MaxInstitutionIDLength)
	case c.InstitutionName == "" || utf8.RuneCountInString(c.InstitutionName) > MaxInstitutionNameLength:
		return fmt.Errorf("%w: institution name must be 1 to %d characters", ErrInvalidRecord, MaxInstitutionNameLength)
	case len(c.Accounts) == 0:
		return fmt.Errorf("%w: no accounts to link", ErrInvalidRecord)
	case c.ItemCreatedAt != nil && c.ItemCreatedAt.IsZero():
		return fmt.Errorf("%w: zero item creation time", ErrInvalidRecord)
	case c.ReadAt.IsZero():
		return fmt.Errorf("%w: zero read time", ErrInvalidRecord)
	}
	return validateShared(c.Accounts)
}

// Link returns the link c makes, running on the connection itemID as of now,
// given the one the user has at the bank, nil for none. It does not change
// held.
//
// A new link gets a new ID and is linked now. One carried over keeps its ID and
// LinkedAt, and the IDs of the accounts it can match (see ReconcileAccounts).
// Nothing else of held is kept, since it is what Plaid reported of another
// connection. Version is one past held's, so 1 for a new link.
//
// It is the one place a completion is turned into a link, for every Store.
func (c *LinkCompletion) Link(held *BankLink, itemID string, now time.Time) *BankLink {
	link := &BankLink{
		ID:               NewLinkID(),
		UserID:           c.UserID,
		InstitutionID:    c.InstitutionID,
		InstitutionName:  c.InstitutionName,
		ItemID:           itemID,
		LinkedAt:         now,
		ConsentExpiresAt: c.ConsentExpiresAt,
		ReadAt:           c.ReadAt,
		Version:          1,
	}
	var accounts []*BankAccount
	if held != nil {
		link.ID, link.LinkedAt, link.Version = held.ID, held.LinkedAt, held.Version+1
		accounts = held.Accounts
	}
	link.Accounts = ReconcileAccounts(accounts, c.Accounts, now)
	return link.Clone()
}

// Connection returns claimed, the connection the attempt claimed, as it is once
// c is linked on it. It does not change claimed.
//
// It is what a Store asks whether the connection a link runs on supersedes,
// since when Plaid made claimed is known only from c. It is the one place a
// connection is turned into a linked one, for every Store.
func (c *LinkCompletion) Connection(claimed *Connection) *Connection {
	out := claimed.Clone()
	out.State = ConnectionLinked
	out.InstitutionID = c.InstitutionID
	out.ItemCreatedAt = cloneTime(c.ItemCreatedAt)
	out.CleanupDueAt = nil
	return out
}

// ValidateRefusal reports whether RefuseAttempt can answer an attempt of the
// user's with answer. Every error wraps ErrInvalidRecord.
func ValidateRefusal(userID *commonpb.UserId, answer Answer) error {
	if err := validateUserID(userID); err != nil {
		return err
	}
	if !answer.IsRefusal() {
		return fmt.Errorf("%w: answer %q is not a refusal", ErrInvalidRecord, answer)
	}
	return nil
}

// CompletedLink is the outcome of CompleteLink.
type CompletedLink struct {
	Link *BankLink

	// Replaced is the connection the link ran on before, now being removed,
	// when the bank was already linked; nil for a new link. The caller
	// disconnects it at Plaid and then deletes it (see DeleteConnection).
	Replaced *Connection
}

// RefusedAttempt is the outcome of RefuseAttempt.
type RefusedAttempt struct {
	// Attempt is the attempt as it stands, whose Answer may be another than
	// the one asked for.
	Attempt *Attempt

	// Removing is the connection this call left to be removed; nil when it
	// left none, since the attempt had claimed none or was already answered.
	// The caller disconnects it at Plaid and then deletes it (see
	// DeleteConnection). It disconnects nothing otherwise: Attempt.ItemID may
	// by then be the connection a link runs on.
	Removing *Connection
}

// LinkRead is the outcome of reading a link from Plaid. It is also that of
// another call about the link that Plaid failed with a problem with the
// connection or its bank (see CreateProcessorToken), recorded as a read that
// found that problem and not which accounts the user shares.
type LinkRead struct {
	// ItemID is the connection that was read.
	ItemID string
	// StartedAt is when the read, or the call, was started.
	StartedAt time.Time

	// Unreachable is set when Plaid gave no answer about the link. Nothing
	// below is then set or looked at.
	Unreachable bool

	// ItemError is the problem Plaid reported with the connection, nil for
	// none.
	ItemError *plaid.ItemError
	// ConsentExpiresAt is when the user's consent ends, nil for no end.
	ConsentExpiresAt *time.Time

	// AccountsKnown is set when the read says which accounts the user
	// shares, and Accounts is then all of them, possibly none. Otherwise the
	// link keeps the accounts it holds.
	AccountsKnown bool
	Accounts      []SharedAccount
}

// Validate reports whether r can be recorded. Every refusal wraps
// ErrInvalidRecord.
func (r *LinkRead) Validate() error {
	switch {
	case r.ItemID == "":
		return fmt.Errorf("%w: no item id", ErrInvalidRecord)
	case r.StartedAt.IsZero():
		return fmt.Errorf("%w: zero read time", ErrInvalidRecord)
	}
	return validateShared(r.Accounts)
}

// Apply records r on l and reports whether it did. A read of a connection the
// link no longer runs on, or one started before the last read Plaid answered,
// is stale and changes nothing.
//
// Only answered reads are ordered against each other. One that got no answer
// sets Unreachable and nothing else, so an answer that took longer than a later
// read took to fail is still recorded, and clears it.
//
// A read that finds the connection working after the time Plaid announced it
// would disconnect it ends the announcement: it did not happen, and the link
// would otherwise ask the user to sign in again for good.
//
// It is the one place a read is turned into a link, for every Store. Version
// is the store's to move.
func (r *LinkRead) Apply(l *BankLink) bool {
	if r.ItemID != l.ItemID || r.StartedAt.Before(l.ReadAt) {
		return false
	}
	l.Unreachable = r.Unreachable
	if r.Unreachable {
		return true
	}
	l.ReadAt = r.StartedAt
	l.ItemError = nil
	if r.ItemError != nil {
		e := *r.ItemError
		l.ItemError = &e
	}
	l.ConsentExpiresAt = cloneTime(r.ConsentExpiresAt)
	if l.DisconnectsAt != nil && r.ItemError == nil && r.StartedAt.After(*l.DisconnectsAt) {
		l.DisconnectsAt = nil
	}
	if r.AccountsKnown {
		l.Accounts = ReconcileAccounts(l.Accounts, r.Accounts, r.StartedAt)
	}
	return true
}

// Store keeps bank links, the connections they run on, and the attempts that
// made them.
//
// A CompleteBankLink goes through it like this. GetAttempt finds an earlier
// try of the same request. A caller refused before the public token is used is
// answered with RefuseAttempt. Otherwise the public token is exchanged at
// Plaid and ClaimConnection records the connection at once, so nothing after
// it can lose the access token. The connection is then read, and the attempt
// ends in CompleteLink or RefuseAttempt, each of which records the answer in
// the same write as what it does. A connection left over, replaced or
// refused, is disconnected at Plaid and then dropped with DeleteConnection.
//
// Every method that writes does so atomically: all of it lands or none. A
// write that races another is decided again from a fresh read, so no update is
// lost. After an error that does not say what happened (a timeout, say), the
// same call may be repeated, and each method says what it then returns.
//
// Every method that can change a link says whether it did: CompleteLink always
// does when it succeeds, RemoveLink when it reports a link deleted, and
// RecordRead, RecordDisconnect and ClearDisconnect when they report it
// changed (see BankLink.ChangedFrom). Each says so of what it found when it
// wrote, so of two calls that make the same change one says it changed the
// link, and a call repeated after it did says it did not. It is what Links
// tells its LinkObserver of. A store whose write landed but whose answer was
// lost may send it again, find the change made, and say it did not change the
// link (the DynamoDB store's RecordRead, RecordDisconnect and ClearDisconnect
// can): that change is missed, as LinkObserver allows.
//
// The store never talks to Plaid. What is recorded here and what exists at
// Plaid are kept in step by order alone: a connection is recorded as soon as
// it is known, and deleted here only once it is gone there.
//
// Reads are strongly consistent, except GetConnectionsDueForCleanup. Records
// returned are the caller's to keep and change. Times are kept to the
// nanosecond.
type Store interface {
	// GetAttempt returns the user's attempt with the key, or
	// ErrAttemptNotFound.
	GetAttempt(ctx context.Context, userID *commonpb.UserId, key IdempotencyKey) (*Attempt, error)

	// ClaimConnection records, as of now, the connection a public token was
	// exchanged for, pending, and the attempt that exchanged it, and returns
	// the connection as it stands. The connection is due for cleanup
	// PendingCleanupDelay after now. In the same write it counts as a recent
	// link (see Usage), whatever becomes of it.
	//
	// A connection is claimed once. Claiming it again for the same user and
	// attempt changes nothing and returns it as it is by then, so a retry goes
	// on with it, with the token first recorded. For any other attempt it is
	// ErrConnectionClaimed, and nothing is written. That is what keeps a
	// public token sent twice, or one Link returned from an update of a link,
	// from being taken for a new connection: Plaid exchanges either for a
	// connection already in use, which must not be linked again, let alone
	// disconnected.
	//
	// ErrAttemptConflict is returned when the attempt has been answered without
	// this connection or has claimed another, which takes two requests with the
	// same key at once. The connection is then recorded as being removed, due
	// for cleanup at once, so it is not lost and no other attempt can claim it,
	// and counts as a recent link as well, unless the attempt had claimed it
	// before it was deleted, which counted it.
	// The caller disconnects it at Plaid, deletes it, and starts over from
	// GetAttempt. Claiming it again for the attempt is ErrAttemptConflict
	// again. ErrConnectionClaimed is returned instead where both are true, so
	// ErrAttemptConflict never names a connection that is in use. It is also
	// returned for the attempt that claimed the connection, once that attempt
	// has been forgotten.
	ClaimConnection(ctx context.Context, claim *ConnectionClaim, now time.Time) (*Connection, error)

	// CompleteLink links the connection the attempt claimed and answers the
	// attempt AnswerOK, as of now.
	//
	// When the user has no link at the bank, it is a new one: with a new ID,
	// the accounts given, and LinkedAt now. ErrLimitReached is returned, and
	// nothing is written, when the user already has MaxBankLinks. The check is
	// part of the write, so links completed at the same time cannot go past
	// it. The caller then answers the attempt AnswerLimitReached with
	// RefuseAttempt.
	//
	// When they have one, it is carried over whatever the limit: it keeps its
	// ID and LinkedAt, runs on the new connection, holds the accounts given
	// (see ReconcileAccounts), and forgets what Plaid had reported of the old
	// connection. The old connection is now being removed, due for cleanup at
	// once, and is returned as Replaced.
	//
	// ErrSuperseded is returned, and nothing is written, when the link runs on
	// a connection the user made after the attempt's (see
	// Connection.Supersedes): they did not wait for this attempt, and it must
	// not undo what they did since, however late it claimed its connection or
	// this call comes. The caller then answers the attempt
	// AnswerInvalidPublicToken with RefuseAttempt, on which a client lists its
	// links again and finds the bank linked. Nothing tells this apart once the
	// user has removed that link, and the attempt then links the bank.
	//
	// Either way the connection is linked, and all of it is one write with the
	// answer.
	//
	// ErrAttemptAnswered is returned, and nothing is written, for an attempt
	// already answered, including by an earlier try of this call: the caller
	// answers as GetAttempt says. ErrAttemptNotFound is returned when the
	// attempt has claimed no connection.
	CompleteLink(ctx context.Context, completion *LinkCompletion, now time.Time) (*CompletedLink, error)

	// RefuseAttempt answers the user's attempt with a refusal (see
	// Answer.IsRefusal) as of now, and returns the attempt as it stands.
	//
	// An attempt not recorded yet is recorded with its answer. One that
	// claimed a connection has it removed in the same write: the connection is
	// now being removed, due for cleanup at once, and is returned as Removing
	// for the caller to disconnect.
	//
	// An attempt already answered keeps its answer, whatever it is, and is
	// returned with nothing written. So the caller answers with what is
	// returned, not with what it asked for.
	RefuseAttempt(ctx context.Context, userID *commonpb.UserId, key IdempotencyKey, answer Answer, now time.Time) (*RefusedAttempt, error)

	// GetLinks returns the user's links, oldest linked first; none is not an
	// error.
	GetLinks(ctx context.Context, userID *commonpb.UserId) ([]*BankLink, error)

	// GetLink returns one of the user's links, or ErrLinkNotFound.
	GetLink(ctx context.Context, userID *commonpb.UserId, id LinkID) (*BankLink, error)

	// GetUsage returns how much of the limits the user has used; zero for a
	// user who never linked a bank.
	GetUsage(ctx context.Context, userID *commonpb.UserId) (*Usage, error)

	// RecordRead records what a read of one of the user's links from Plaid
	// found, or a problem Plaid reported with the link when it was otherwise
	// used (see LinkRead), and returns the link as it then stands, and whether
	// the read changed it (see BankLink.ChangedFrom). A read that finds what
	// the link holds is written, for its time, but changes nothing. A stale
	// read (see LinkRead.Apply) writes nothing and returns the link as stored,
	// so reads that finish out of order leave the newest. ErrLinkNotFound is
	// returned when the user has no such link.
	//
	// A link Plaid reports gone is not recorded but removed (see RemoveLink).
	RecordRead(ctx context.Context, userID *commonpb.UserId, id LinkID, read *LinkRead) (*BankLink, bool, error)

	// RecordDisconnect records that Plaid announced it will disconnect itemID,
	// the connection one of the user's links runs on, at at, in place of what
	// it announced before, and returns the link as it then stands, and whether
	// that changed it. It writes nothing, and returns the link as stored,
	// unchanged, when that is recorded already or the link runs on another
	// connection (see BankLink.AnnounceDisconnect). ErrLinkNotFound is returned
	// when the user has no such link.
	RecordDisconnect(ctx context.Context, userID *commonpb.UserId, id LinkID, itemID string, at time.Time) (*BankLink, bool, error)

	// ClearDisconnect forgets that Plaid announced it will disconnect itemID,
	// and returns the link as it then stands, and whether that changed it. It
	// writes nothing, and returns the link as stored, unchanged, when there is
	// nothing to forget, or the link runs on another connection by now, whose
	// announcement is its own. ErrLinkNotFound is returned when the user has no
	// such link.
	ClearDisconnect(ctx context.Context, userID *commonpb.UserId, id LinkID, itemID string) (*BankLink, bool, error)

	// RemoveLink deletes one of the user's links, its accounts and the
	// connection it runs on, once that connection is gone at Plaid, and
	// reports whether there was a link to delete. It makes room under
	// MaxBankLinks and leaves the recent links as they are.
	//
	// itemID is the connection that is gone. ErrLinkChanged is returned, and
	// nothing is written, when the link runs on another one by now: the user
	// linked the bank again meanwhile, and the link works.
	RemoveLink(ctx context.Context, userID *commonpb.UserId, id LinkID, itemID string) (bool, error)

	// GetConnection returns a connection by its Item ID, or
	// ErrConnectionNotFound.
	GetConnection(ctx context.Context, itemID string) (*Connection, error)

	// DeleteConnection deletes a connection being removed, once it is gone at
	// Plaid. Deleting one that does not exist does nothing. ErrConnectionInUse
	// is returned, and nothing is written, for one pending or linked.
	DeleteConnection(ctx context.Context, itemID string) error

	// GetConnectionsDueForCleanup returns up to limit connections whose
	// CleanupDueAt is at or before asOf, longest due first: the ones pending
	// that no attempt finished, and the ones being removed that are not yet
	// gone at Plaid. It is eventually consistent, so one may be listed for a
	// moment after it was dealt with. The Worker works through them.
	//
	// An error may come with connections, which are due all the same. One that
	// cannot be read is left out, so that it does not hide the others, and the
	// error names it.
	GetConnectionsDueForCleanup(ctx context.Context, asOf time.Time, limit int) ([]*Connection, error)

	// ClaimForCleanup takes a connection on for cleanup: it moves its
	// CleanupDueAt on to until, which is after asOf, and returns the connection
	// as it stands. Of those who ask at once only one gets it, and should they
	// not finish, it is due again at until. Nothing else about the connection
	// changes, so an attempt can still finish with one that is pending.
	//
	// ErrNotDueForCleanup is returned, and nothing is written, for one that is
	// not due at asOf, which one a link runs on never is, or does not exist.
	ClaimForCleanup(ctx context.Context, itemID string, asOf, until time.Time) (*Connection, error)
}
