package coinbase

import (
	"context"
	"errors"
	"time"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
)

var (
	// ErrUserNotFound is returned when nothing is recorded for the user, or no
	// user has the Coinbase account named.
	ErrUserNotFound = errors.New("offramp user not found")

	// ErrBankAccountNotFound is returned when nothing is recorded for the
	// user's bank account.
	ErrBankAccountNotFound = errors.New("offramp bank account not found")

	// ErrPayoutNotFound is returned when the user has no such payout, or no
	// payout has the swap or transfer named.
	ErrPayoutNotFound = errors.New("payout not found")

	// ErrStale is returned, and nothing is written, by a write that names the
	// version it read a record at, when the record has changed since. A write
	// that needs the record to hold a lease at that version is refused so too
	// when it holds none.
	ErrStale = errors.New("offramp record changed since it was read")

	// ErrAlreadySet is returned when the user's Coinbase account or deposit
	// address is set already, to another.
	ErrAlreadySet = errors.New("set already to another")

	// ErrNoCoinbaseAccount is returned by SetDepositAddress for a user whose
	// Coinbase account is not set.
	ErrNoCoinbaseAccount = errors.New("user has no coinbase account")

	// ErrCoinbaseAccountInUse is returned by SetCoinbaseAccount when another
	// user has the account.
	ErrCoinbaseAccountInUse = errors.New("coinbase account is another user's")

	// ErrLeaseHeld is returned by TakeEnableLease while another enable holds
	// the account's lease.
	ErrLeaseHeld = errors.New("bank account is being enabled")

	// ErrSwapClaimed is returned by CreatePayout when another user has
	// started a payout with the swap.
	ErrSwapClaimed = errors.New("swap is another user's payout's")

	// ErrDepositAddressMismatch is returned when a deposit address named is
	// not the user's: by CreatePayout when the payout's is not the active one
	// recorded for its user, which includes one recorded but not active yet,
	// and by MarkDepositAddressActive when it is not the one recorded, or none
	// is.
	ErrDepositAddressMismatch = errors.New("deposit address is not the user's")

	// ErrTransferInUse is returned by UpdatePayout when another payout has
	// recorded a transfer the update gives the payout.
	ErrTransferInUse = errors.New("transfer is another payout's")

	// ErrNotDue is returned by ClaimPayout and ClaimBankAccount for a record
	// that is not due, or not there.
	ErrNotDue = errors.New("not due")

	// ErrSweepHeld is returned by TakeSweep while another sweep holds the
	// lease.
	ErrSweepHeld = errors.New("transfer sweep under way")
)

// Store keeps what payouts need of a user: what is kept, and how it changes.
//
// # What is kept
//
// Four kinds of record. Three are a user's:
//
//   - a User: the user's Coinbase account and deposit address, once made, and
//     whether the address is active yet, and the ACH authorization they last
//     agreed to;
//   - a BankAccount: where one of their linked bank accounts stands for
//     payouts, from the first time it is enabled;
//   - a Payout: one payment to a bank account, from the moment it is
//     started.
//
// The fourth, the Sweep of Coinbase's transfers, is the whole service's.
//
// Beside them, three kinds of lookup find a record from what names it
// elsewhere: a swap finds the payout it is the source of, which is also what
// lets a swap be the source of one payout only, of any user; a Coinbase
// account finds its user, since a deposit webhook names the account; and each
// Coinbase transfer a payout records (its deposit, its withdrawals, the
// bank's return, and its transfers back to the wallet) finds the payout, since
// webhooks and the sweep name the transfer, which is also what keeps a
// transfer one payout's.
//
// Only Coinbase's IDs, Plaid's Item and account IDs and Flipcash's own
// records are kept, and what Coinbase requires of a user's request after the
// request is over:
//
//   - a user keeps the IP address and user agent of the request they last
//     agreed to an ACH authorization in, with that agreement (User.Ach),
//     since Coinbase's ACH authorization on a payment method describes the
//     moment they agreed, and enabling a bank account sends it as kept. They
//     are replaced only with a later agreement;
//   - a payout keeps the IP address of the request that started it
//     (Payout.RequesterIPAddress), since Coinbase requires it on the
//     transfers the worker makes later, the same on every retry. It is kept
//     for the payout's life and after.
//
// A bank account keeps neither, only which ACH authorization it was enabled
// under, and when the user agreed to it (BankAccount.Ach). Any other request's
// IP address sent to Coinbase, such as that of the request that opens the
// user's Coinbase account, is not kept. None of them is ever logged. No Plaid
// token of any kind, or anything a user submitted to verify their identity, is
// ever stored, and nothing a provider says in words: a refusal is kept as a
// short code (BankAccount.Refusal). A bank account keeps the Plaid Item its
// payment method was made on, and Plaid's ID of the account there, or, for
// one whose bank must be linked again, those it cannot be enabled with
// (BankAccount.ItemID and PlaidAccountID), identifiers bank linking keeps in
// plain text too. A bank account's name and bank are bank linking's, and are
// copied only onto a payout, as they were when it was started, so that it
// still shows them once the bank is removed.
//
// A user's Coinbase account and deposit address are set once and never change:
// a deposit address is not rotated. It is set as soon as Coinbase makes it,
// active or not, and is marked active once, when Coinbase says it is, which
// never goes back. Should Coinbase ever stop crediting one, or never make one
// active, moving a user to another is a change to this design, not something
// the store allows.
//
// # Versions
//
// Every record but a lookup has a Version, which a real change moves by
// exactly one, and nothing else moves: not a write that changes nothing, not a
// write repeated, and not the record's due time moving alone. Each write that
// depends on what was read is conditioned on the version read, so of two that
// race one is decided again from a fresh read (inside the store), or refused
// with ErrStale (to the caller, who read it).
//
// Taking and letting go of a lease is a change: a bank account's enabling
// lease and the sweep's. So the version a lease was taken at is what fences
// the holder: once the lease has ended and someone else has taken it, the
// first holder's version is stale, and its finish is refused.
//
// # The due queue
//
// Bank accounts and payouts the worker has something to do with are in a due
// queue, one for each kind, until a due time (DueAt): a payout while it is
// under way, and after that only when something brings it back, as a return
// does a PAID payout; a bank account while something about it waits on the
// worker. Neither is in it otherwise: a payout PAID, RETURNED or CANCELED, an
// account enabled with nothing wrong.
//
// The worker lists what is due (GetPayoutsDue, GetBankAccountsDue) and takes
// each on (ClaimPayout, ClaimBankAccount), which puts its due time off for as
// long as the worker may take, so of the workers that list it only one gets
// it, and should that one not finish, it is due again then. The listing is of
// an index, so eventually consistent: a record may be listed a moment after it
// was dealt with, which taking it on settles. The worker then saves what it
// did, with the record's next due time, by a version-checked update.
//
// What happens elsewhere (a webhook, the sweep, a request) brings a record
// forward with a nudge (NudgePayout, NudgeBankAccount): it is due at the time
// given unless it is due earlier already, and is put back into the queue if
// it had left it. A nudge is scheduling, so it moves no version, and so does
// not fail the write of a worker that holds the record, nor an enable under
// way. Nor is it lost to that write: each record counts its nudges, and an
// update made by a caller who read the record before a nudge keeps the nudge's
// due time if it is earlier than the one the update asks for, even when the
// update takes the record out of the queue (see Payout.Update). The record is
// then worked on once more, at worst for nothing.
//
// A nudge that lands while a worker holds a record makes it due at once, so
// another worker may take it on before the first is done. That is as for a
// claim that ran out: the two may make the same requests to Coinbase, under
// the same idempotency keys, and only the first save of the two lands.
//
// # Consistency
//
// Every read is strongly consistent but the due listings, and every write
// atomic: all of it lands or none. Records returned are the caller's to keep
// and change. Times are kept to the nanosecond.
//
// Every write that is refused writes nothing. After an error that does not say
// what happened (a timeout, say), the same call may be repeated, and each
// method says what it then returns.
type Store interface {
	// GetUser returns what is recorded for the user, or ErrUserNotFound.
	GetUser(ctx context.Context, userID *commonpb.UserId) (*User, error)

	// GetUserByCoinbaseAccount returns the user whose Coinbase account it is,
	// or ErrUserNotFound.
	GetUserByCoinbaseAccount(ctx context.Context, accountID string) (*User, error)

	// GetUserAndBankAccounts returns, in one read, what is recorded for the
	// user, nil for nothing, and their bank accounts, in the order of their
	// IDs; none is not an error. It is what the user's payout options are
	// made from.
	GetUserAndBankAccounts(ctx context.Context, userID *commonpb.UserId) (*User, []*BankAccount, error)

	// RecordAchAgreement records that the user agreed to an ACH authorization,
	// with the IP address and user agent of the request they agreed in (see
	// User.AgreeAch), the user's record made if there is none, and returns
	// the user as they then stand. An agreement later than the one recorded
	// replaces it whole; one at or before it changes nothing, so a call
	// repeated returns the user as the first left them.
	RecordAchAgreement(ctx context.Context, userID *commonpb.UserId, ach AchAgreement) (*User, error)

	// SetCoinbaseAccount sets the user's Coinbase account, the user's record
	// made if there is none, and returns the user as they then stand. In the
	// same write the account is recorded as theirs, for
	// GetUserByCoinbaseAccount.
	//
	// It is set once: the same account again changes nothing, so a call
	// repeated returns the user as the first left them, and any other is
	// ErrAlreadySet. ErrCoinbaseAccountInUse is returned when the account is
	// another user's.
	SetCoinbaseAccount(ctx context.Context, userID *commonpb.UserId, accountID string) (*User, error)

	// SetDepositAddress sets the user's deposit address and its Coinbase ID,
	// active or not, and returns the user as they then stand. It is set once,
	// as the Coinbase account is: the same address and ID again change
	// nothing, so a call repeated returns the user as the first left them,
	// unless they come active while the one recorded is not active yet, which
	// marks it active as MarkDepositAddressActive does. Any other address is
	// ErrAlreadySet. It is ErrNoCoinbaseAccount for a user whose Coinbase
	// account is not set.
	SetDepositAddress(ctx context.Context, userID *commonpb.UserId, address, addressID string, active bool) (*User, error)

	// MarkDepositAddressActive records that the user's deposit address is
	// active, once Coinbase says so, and returns the user as they then stand.
	// It is marked once: again changes nothing, its version included, so a
	// call repeated returns the user as the first left them. It is never
	// marked not active again. ErrDepositAddressMismatch is returned when the
	// address or its ID is not the one recorded for the user, or none is.
	MarkDepositAddressActive(ctx context.Context, userID *commonpb.UserId, address, addressID string) (*User, error)

	// GetBankAccount returns what is recorded for the user's bank account, or
	// ErrBankAccountNotFound.
	GetBankAccount(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID) (*BankAccount, error)

	// TakeEnableLease takes the lease of enabling the user's bank account,
	// which is on the link linkID, as of now until until, and returns the
	// account as it then stands. The first take makes the account's record,
	// not enabled.
	//
	// Of those who ask at once only one gets it, and ErrLeaseHeld is returned
	// while a lease taken before has not ended by now. Taking it counts a new
	// attempt (BankAccount.EnableAttempt), by which an enable tells that the
	// lease is still its own; a record deleted and taken again counts from 1
	// again. The version returned is the holder's: it ends the lease with
	// FinishEnable or ReleaseEnableLease, at that version, or lets it run out.
	//
	// A call repeated after its lease was taken is ErrLeaseHeld, and the lease
	// is lost to the caller until it ends.
	TakeEnableLease(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, linkID bankplaid.LinkID, now, until time.Time) (*BankAccount, error)

	// FinishEnable records what the enable holding the lease of the user's
	// bank account learned, as of now, lets go of the lease, and returns the
	// account as it then stands (see BankAccount.FinishEnable). Its due time
	// is not changed.
	//
	// version is the one TakeEnableLease returned. ErrStale is returned when
	// the account has changed since (the lease taken again after it ended, or
	// the account updated), or holds no lease, including when an earlier try
	// of this call landed: the caller reads the account again, and finishes
	// again at its version if the lease is still its own (EnableAttempt).
	// ErrBankAccountNotFound is returned when it has been deleted.
	FinishEnable(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64, outcome *EnableOutcome, now time.Time) (*BankAccount, error)

	// ReleaseEnableLease lets go of the lease of the user's bank account with
	// nothing learned, as of now, and returns the account as it then stands.
	// It is refused as FinishEnable is.
	ReleaseEnableLease(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64, now time.Time) (*BankAccount, error)

	// UpdateBankAccount writes a change to one of a user's bank accounts, as
	// of now, as BankAccount.Update makes it of the account as stored, and
	// returns the account as it then stands. ErrStale is returned when the
	// account has changed since account was read, including when an earlier
	// try of this call landed, and ErrBankAccountNotFound when it has been
	// deleted.
	UpdateBankAccount(ctx context.Context, account *BankAccount, now time.Time) (*BankAccount, error)

	// DeleteBankAccount deletes the record of one of a user's bank accounts,
	// as it was at version. Deleting one there is no record of does nothing,
	// and ErrStale is returned when it has changed since version.
	DeleteBankAccount(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64) error

	// CreatePayout records a payout just started (see Payout.Created), and
	// returns it as it then stands, and true. In the same write its swap is
	// recorded as its source, and its deposit address checked against the
	// user's: ErrDepositAddressMismatch is returned unless it is the one
	// recorded for the user and that is active, so no payout is made to an
	// address Coinbase has not said credits the user.
	//
	// A swap is the source of one payout only. When the user has started a
	// payout with it already, nothing is written, and that payout is returned
	// as it stands, and false, whatever else payout says: so a call repeated
	// returns the payout the first recorded. ErrSwapClaimed is returned when
	// another user has.
	CreatePayout(ctx context.Context, payout *Payout) (*Payout, bool, error)

	// GetPayout returns one of the user's payouts, or ErrPayoutNotFound.
	GetPayout(ctx context.Context, userID *commonpb.UserId, id PayoutID) (*Payout, error)

	// GetPayoutBySwap returns the payout the swap is the source of, of any
	// user, or ErrPayoutNotFound.
	GetPayoutBySwap(ctx context.Context, swapID SwapID) (*Payout, error)

	// GetPayoutByTransfer returns the payout that recorded the Coinbase
	// transfer, of any user, or ErrPayoutNotFound: the payout whose deposit,
	// withdrawal, return or transfer back to the wallet it is. It finds a
	// payout by any transfer it has recorded, a withdrawal or wallet transfer
	// a later attempt replaced too, so the caller compares the payout's
	// transfers with it to tell which it is.
	GetPayoutByTransfer(ctx context.Context, transferID string) (*Payout, error)

	// ListPayouts returns up to limit of the user's payouts, the latest
	// started first; none is not an error. cursor is nil for the first page,
	// and otherwise the ID of the last payout of the page before: the page
	// then starts with the payout started before it. Since a page is cut at
	// limit, a caller that needs to know whether more follow asks for one
	// more than it returns.
	ListPayouts(ctx context.Context, userID *commonpb.UserId, cursor *PayoutID, limit int) ([]*Payout, error)

	// UpdatePayout writes a change to a payout, as of now, as Payout.Update
	// makes it of the payout as stored, and returns the payout as it then
	// stands. ErrStale is returned when the payout has changed since payout
	// was read, including when an earlier try of this call landed, and
	// ErrPayoutNotFound when there is no such payout.
	//
	// Each transfer the update gives the payout (see Payout.NewTransferIDs)
	// is recorded as the payout's in the same write, for GetPayoutByTransfer,
	// and the transfers it replaces stay recorded as its own.
	// ErrTransferInUse is returned when another payout has recorded one of
	// them.
	UpdatePayout(ctx context.Context, payout *Payout, now time.Time) (*Payout, error)

	// GetPayoutsDue returns up to limit payouts due at or before asOf, the
	// longest due first. It is eventually consistent, so one may be listed for
	// a moment after it was dealt with, or not yet listed once it is due.
	//
	// An error may come with payouts, which are due all the same. One that
	// cannot be read is left out, so that it does not hide the others, and
	// the error names it.
	GetPayoutsDue(ctx context.Context, asOf time.Time, limit int) ([]*Payout, error)

	// GetBankAccountsDue is GetPayoutsDue for bank accounts.
	GetBankAccountsDue(ctx context.Context, asOf time.Time, limit int) ([]*BankAccount, error)

	// ClaimPayout takes one of the user's payouts on for the worker: it moves
	// its due time on to until, which is after asOf, and returns the payout as
	// it stands. Of those who ask at once only one gets it, and should they
	// not finish, it is due again at until. Nothing else about it changes, its
	// version included.
	//
	// ErrNotDue is returned for one that is not due at asOf, which one out of
	// the queue never is, or does not exist. A call repeated after it landed
	// finds the payout put off, and is ErrNotDue.
	ClaimPayout(ctx context.Context, userID *commonpb.UserId, id PayoutID, asOf, until time.Time) (*Payout, error)

	// ClaimBankAccount is ClaimPayout for bank accounts.
	ClaimBankAccount(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, asOf, until time.Time) (*BankAccount, error)

	// NudgePayout makes one of the user's payouts due at at, unless it is due
	// earlier already, putting it back into the queue if it had left it, and
	// counts the nudge (see "The due queue" on Store). Nothing else about it
	// changes, its version included. ErrPayoutNotFound is returned when there
	// is no such payout. A call repeated counts the nudge twice, which is
	// harmless: an update made from a read before either keeps the earlier due
	// time all the same.
	NudgePayout(ctx context.Context, userID *commonpb.UserId, id PayoutID, at time.Time) error

	// NudgeBankAccount is NudgePayout for bank accounts, and is
	// ErrBankAccountNotFound when nothing is recorded for the account.
	NudgeBankAccount(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, at time.Time) error

	// GetSweep returns where the sweep of Coinbase's transfers stands: at
	// Version 0 before the first is started.
	GetSweep(ctx context.Context) (*Sweep, error)

	// TakeSweep takes the lease of sweeping, as of now until until, and
	// returns the sweep as it then stands, whose version is the holder's. Of
	// those who ask at once only one gets it, and ErrSweepHeld is returned
	// while a lease taken before has not ended by now. A call repeated after
	// its lease was taken finds it held, and is ErrSweepHeld: the lease is
	// lost to the caller until it ends.
	TakeSweep(ctx context.Context, now, until time.Time) (*Sweep, error)

	// FinishSweep records that the sweep holding the lease, which was started
	// at startedAt, has finished, lets go of the lease, and returns the sweep
	// as it then stands. version is the one TakeSweep returned. ErrStale is
	// returned when the lease has been taken again since, after it ended, or
	// an earlier try of this call landed.
	FinishSweep(ctx context.Context, version uint64, startedAt time.Time) (*Sweep, error)
}
