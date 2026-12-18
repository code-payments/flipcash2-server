package plaid

import (
	"time"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"

	"github.com/code-payments/flipcash2-server/plaid"
)

// renewWindow is how long before the link is expected to stop working (see
// relinkBy) the user is asked to renew it.
const renewWindow = 14 * 24 * time.Hour

// nextAction is what the user does about a link as of now. It is worked out
// each time a link is returned, and never stored (see BankLink).
//
// What is wrong with the connection comes before what is wrong with the
// accounts, since the user fixes it first: a link with no accounts is
// CHOOSE_ACCOUNT only when nothing else is, a consent that has ended or a
// disconnect whose time has come included. RENEW comes last, since such a link
// still works.
func nextAction(l *BankLink, now time.Time) bankplaidpb.BankLink_NextAction {
	if l.Unreachable {
		return bankplaidpb.BankLink_TRY_LATER
	}
	// An error that is no problem of the connection's is not shown as one,
	// whatever it was recorded with.
	switch err := l.ItemError.Err(); findingOf(err) {
	case findingBankDown:
		return bankplaidpb.BankLink_TRY_LATER
	case findingProblem:
		switch {
		case plaid.IsActionRequiredAtBank(err):
			return bankplaidpb.BankLink_FIX_AT_BANK
		case plaid.IsUnsupported(err):
			return bankplaidpb.BankLink_REMOVE
		}
		return bankplaidpb.BankLink_RECONNECT
	}

	relinkBy := l.relinkBy()
	switch {
	case relinkBy != nil && !now.Before(*relinkBy):
		return bankplaidpb.BankLink_RECONNECT
	case len(l.Accounts) == 0:
		return bankplaidpb.BankLink_CHOOSE_ACCOUNT
	case relinkBy != nil && relinkBy.Sub(now) <= renewWindow:
		return bankplaidpb.BankLink_RENEW
	}
	return bankplaidpb.BankLink_NONE
}

// HasProblem reports whether Plaid last reported a problem with the link's
// connection or its bank (ItemError), which its next action then says what
// the user does about: what CreateProcessorToken answers ErrLinkNeedsAction
// for. It is for another service that reads a link (ReadLink) and judges it
// as a processor token would be judged. A link Plaid last gave no answer
// about (Unreachable) is not known to have one.
func (l *BankLink) HasProblem() bool {
	switch findingOf(l.ItemError.Err()) {
	case findingProblem, findingBankDown:
		return true
	}
	return false
}

// relinkBy is when the link is expected to stop working, nil when that is not
// known: when the user's consent ends, or when Plaid has announced it will
// disconnect the link, whichever is sooner.
func (l *BankLink) relinkBy() *time.Time {
	if l.ConsentExpiresAt == nil || l.DisconnectsAt != nil && l.DisconnectsAt.Before(*l.ConsentExpiresAt) {
		return l.DisconnectsAt
	}
	return l.ConsentExpiresAt
}
