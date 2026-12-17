package plaid

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"go.uber.org/zap"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/plaid"
)

// ProcessorToken lets a payment processor reach one of a user's bank
// accounts. Token is never logged or stored.
type ProcessorToken struct {
	Token          string
	LinkID         LinkID // the link the account is on
	ItemID         string // the Plaid connection the token was made on
	PlaidAccountID string
}

var (
	// ErrAccountNotFound is returned by GetAccount and CreateProcessorToken
	// when the user has no such account: they never had, it is no longer
	// shared, or Plaid reported it, or its whole link, gone.
	ErrAccountNotFound = errors.New("bank account not found")

	// ErrLinkNeedsAction is returned by CreateProcessorToken when Plaid
	// reported a problem with the account's link or its bank, which is
	// recorded on the link: its next action says what the user does.
	ErrLinkNeedsAction = errors.New("bank link needs action")

	// ErrAccountRefused is returned by CreateProcessorToken when Plaid will
	// not let a processor reach an account the user still shares, which is so
	// of an account that cannot move money.
	ErrAccountRefused = errors.New("bank account cannot be reached by the processor")
)

// CreateProcessorToken asks Plaid for a token that lets processor, as Plaid
// names it (such as "coinbase"), reach one of the user's linked accounts,
// through the connection its link runs on now. It is for a payout service in
// the same process, which hands the token to the processor. The token is
// never logged or stored by this package, and neither is the access token
// decrypted for the call.
//
// The caller makes sure that only one call for an account runs at a time.
// Plaid gives the same token when asked again for an account, but concurrent
// first calls for one may each get a different one, which could give the
// processor two copies of the account.
//
// What Plaid answers is judged as for a read, and a link's next action is
// learned from it (see "Making a processor token" in the package comment):
//
//   - ErrAccountNotFound: the user has no such account, or Plaid reported it,
//     or its link, gone. A link gone is removed first, and a link without the
//     account read first, so the account is no longer listed;
//   - ErrLinkNeedsAction: Plaid reported a problem with the link or its bank,
//     recorded on the link before it returns, so that its next action says
//     what the user does. When a read started after the call has found the
//     link working meanwhile, the token is asked for again instead;
//   - ErrAccountRefused: Plaid will not make a token for the account, which
//     the link still holds once read again;
//   - any other error: nothing was learned about the account. Nothing is
//     recorded of Plaid's failing to answer the call itself. When Plaid
//     refused the account, though, the link is read again, and a read that
//     gets no answer is recorded as any is (TRY_LATER). The caller may try
//     again.
//
// A link the user linked again before the call reached Plaid is gone on with
// as it now stands, on which the account usually has another ID and is not
// found. One they link again while the call is at Plaid, or after, runs on
// another connection than the token's ItemID, and the token stops working once
// that connection is removed at Plaid. The caller compares ItemID with the
// link's, as it does whenever it is told the link changed (see LinkObserver),
// and asks for a token on the new connection.
func (b *Links) CreateProcessorToken(ctx context.Context, userID *commonpb.UserId, accountID AccountID, processor string) (*ProcessorToken, error) {
	log := b.userLog(userID).With(zap.Stringer("bank_account_id", accountID))

	link, _, err := b.GetAccount(ctx, userID, accountID)
	if err != nil {
		return nil, err
	}
	token, err := onLink(ctx, b, link, func(link *BankLink) (*ProcessorToken, error) {
		return b.processorTokenOn(ctx, log, link, accountID, processor)
	})
	switch {
	case err == nil:
		return token, nil
	case errors.Is(err, ErrLinkNotFound):
		return nil, ErrAccountNotFound
	case errors.Is(err, ErrAccountNotFound), errors.Is(err, ErrLinkNeedsAction), errors.Is(err, ErrAccountRefused):
		return nil, err
	}
	return nil, fmt.Errorf("creating processor token: %w", err)
}

// processorTokenOn is CreateProcessorToken on link as given. It is
// ErrLinkChanged when that is to be done again on the link as it has become
// (see onLink), and ErrLinkNotFound when the link is no more.
func (b *Links) processorTokenOn(ctx context.Context, log *zap.Logger, link *BankLink, accountID AccountID, processor string) (*ProcessorToken, error) {
	account := link.account(accountID)
	if account == nil {
		return nil, ErrAccountNotFound
	}
	connection, err := b.linkedConnection(ctx, link)
	if err != nil {
		return nil, err
	}
	accessToken, err := b.tokens.Decrypt(ctx, connection.Owner(), connection.AccessToken)
	if err != nil {
		return nil, err
	}
	startedAt := b.now()
	token, callErr := b.plaidAPI.CreateProcessorToken(ctx, accessToken, account.PlaidAccountID, processor)
	switch {
	case callErr == nil:
		return &ProcessorToken{Token: token, LinkID: link.ID, ItemID: link.ItemID, PlaidAccountID: account.PlaidAccountID}, nil
	case ctx.Err() != nil:
		// The caller gave up, not Plaid.
		return nil, ctx.Err()
	}

	log = log.With(zap.Stringer("bank_link_id", link.ID), zap.String("item_id", link.ItemID))
	switch finding := findingOf(callErr); {
	case finding == findingGone:
		return nil, b.removeGoneLink(ctx, link)
	case finding == findingProblem, finding == findingBankDown:
		recorded, err := b.recordRead(ctx, link, newLinkRead(link, startedAt, nil, callErr))
		if err != nil {
			return nil, err
		}
		log.Info("Plaid reported a problem with a bank link when making a processor token", zap.Error(callErr))
		switch findingOf(recorded.ItemError.Err()) {
		case findingProblem, findingBankDown:
			return nil, ErrLinkNeedsAction
		}
		// A read started after this call found the link working, so what
		// Plaid said here is not recorded, and is not what the link shows:
		// the token is asked for again, on the link as it now stands.
		return nil, ErrLinkChanged
	case finding == findingNoAccounts, plaid.IsInvalidAccountID(callErr):
		log.Info("Plaid will not make a processor token for a bank account", zap.Error(callErr))
		return nil, b.refusedAccount(ctx, link, account)
	}
	// Says nothing about the link, so nothing is recorded: not even that Plaid
	// gave no answer, which a read records.
	return nil, callErr
}

// refusedAccount reads link again once Plaid refused to make a processor
// token for account, so that its accounts are the ones the user shares, and
// returns why the token is not to be had: the account is gone, the link needs
// action, or the account is refused. It is ErrLinkChanged when the account is
// to be asked for again, on the link as it has become.
func (b *Links) refusedAccount(ctx context.Context, link *BankLink, account *BankAccount) error {
	reading, err := b.readLinkOnce(ctx, link)
	switch {
	case err != nil:
		return err
	case reading.noAnswer != nil:
		// Whether the account is still shared is not known.
		return fmt.Errorf("plaid gave no answer about the bank link: %w", reading.noAnswer)
	}
	held := reading.link.account(account.ID)
	switch {
	case held == nil:
		return ErrAccountNotFound
	case held.PlaidAccountID != account.PlaidAccountID:
		// Plaid gave the account another ID, matched by its persistent ID (see
		// ReconcileAccounts): it is asked for under that one.
		return ErrLinkChanged
	}
	switch findingOf(reading.link.ItemError.Err()) {
	case findingProblem, findingBankDown:
		return ErrLinkNeedsAction
	}
	return ErrAccountRefused
}

// account returns the account the link holds with the ID, nil for none.
func (l *BankLink) account(id AccountID) *BankAccount {
	i := slices.IndexFunc(l.Accounts, func(a *BankAccount) bool { return a.ID == id })
	if i < 0 {
		return nil
	}
	return l.Accounts[i]
}
