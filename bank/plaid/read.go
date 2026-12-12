package plaid

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"

	"github.com/code-payments/flipcash2-server/plaid"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

// freshFor is how long a link is listed as Plaid last reported it before it
// is read again.
const freshFor = time.Minute

// finding is what an error says about the connection it came from.
type finding int

const (
	// findingNothing is an error that says nothing about the connection:
	// Plaid could not be reached, did not answer in time, is limiting calls
	// or failed, the request or Flipcash's setup at Plaid is wrong, or the
	// access token could not be decrypted. An error nobody here knows is one
	// too, so a user is never told to repair what may not be broken.
	findingNothing finding = iota
	// findingGone is a connection that no longer exists at Plaid.
	findingGone
	// findingNoAccounts is a working connection on which the user shares no
	// account.
	findingNoAccounts
	// findingBankDown is a bank Plaid cannot reach for the moment.
	findingBankDown
	// findingProblem is a problem with the connection itself, which stays
	// until the user does something about it (see nextAction).
	findingProblem
)

// findingOf judges an error of Plaid's, or of getting an answer from it. It is
// the one place that does, whichever RPC met it, and whether it failed a call
// or came as the error an Item is in.
//
// Plaid types what is wrong with a connection ITEM_ERROR, and adds codes
// without notice, so one not known is taken for a problem by its type. The
// exceptions are named: an ITEM_ERROR about the product asked for rather than
// the connection, and the problems Plaid types as something else.
func findingOf(err error) finding {
	e, ok := plaid.AsError(err)
	if !ok {
		return findingNothing
	}
	switch {
	case plaid.IsItemNotFound(err):
		return findingGone
	case plaid.IsNoAccounts(err):
		return findingNoAccounts
	case plaid.IsInstitutionDown(err):
		return findingBankDown
	case plaid.IsUnsupported(err), plaid.IsUserPermissionRevoked(err):
		return findingProblem
	case plaid.IsConfigError(err), plaid.IsProductUnavailable(err):
		return findingNothing
	case e.Type == plaid.ErrorTypeItemError:
		return findingProblem
	}
	return findingNothing
}

// newLinkRead is what reading link found: accounts, or the error the read,
// started at startedAt, failed with. A connection found gone is not recorded
// but removed, so it is not for this.
//
// What the link is known to hold is kept through a failed read, the end of the
// user's consent included, since nothing in the failure says otherwise.
func newLinkRead(link *BankLink, startedAt time.Time, accounts *plaid.Accounts, err error) *LinkRead {
	read := &LinkRead{ItemID: link.ItemID, StartedAt: startedAt}
	if err == nil {
		read.ItemError = accounts.Item.Error
		read.ConsentExpiresAt = accounts.Item.ConsentExpirationTime
		read.AccountsKnown = true
		read.Accounts = linkableAccounts(accounts.Accounts)
		return read
	}

	read.ConsentExpiresAt = link.ConsentExpiresAt
	switch findingOf(err) {
	case findingNoAccounts:
		read.AccountsKnown = true
	case findingBankDown, findingProblem:
		e, _ := plaid.AsError(err)
		read.ItemError = &plaid.ItemError{ErrorType: e.Type, ErrorCode: e.Code}
	default:
		read.Unreachable = true
	}
	return read
}

// needsRead reports whether a link is to be read from Plaid before it is
// listed.
func needsRead(l *BankLink, now time.Time) bool {
	return nextAction(l, now) == bankplaidpb.BankLink_TRY_LATER || now.Sub(l.ReadAt) >= freshFor
}

// linkReading is the outcome of reading a link from Plaid.
type linkReading struct {
	// link is the link as it now stands.
	link *BankLink
	// noAnswer is why Plaid gave no answer about it, nil when it did.
	noAnswer error
}

// readLink reads a link from Plaid, brings it in line with what Plaid says,
// and returns it. It is ErrLinkNotFound when the user has no such link any
// more, whether it was gone at Plaid, and so was removed here, or the user
// removed it meanwhile. Any other error is the store's, or that of ctx ending,
// and never Plaid's: what Plaid failed to say is in the outcome.
func (s *Server) readLink(ctx context.Context, link *BankLink) (linkReading, error) {
	return onLink(ctx, s, link, func(link *BankLink) (linkReading, error) {
		startedAt := s.now()
		connection, err := s.linkedConnection(ctx, link)
		if err != nil {
			return linkReading{}, err
		}
		accounts, err := s.readAccounts(ctx, connection)
		if err != nil && ctx.Err() != nil {
			// The caller gave up, not Plaid.
			return linkReading{}, ctx.Err()
		}
		if findingOf(err) == findingGone {
			return linkReading{}, s.removeGoneLink(ctx, link)
		}

		read := newLinkRead(link, startedAt, accounts, err)
		recorded, recordErr := s.store.RecordRead(ctx, link.UserID, link.ID, read)
		switch {
		case recordErr != nil:
			return linkReading{}, fmt.Errorf("recording read of bank link: %w", recordErr)
		case recorded.ItemID != link.ItemID:
			return linkReading{}, ErrLinkChanged
		case read.Unreachable:
			return linkReading{link: recorded, noAnswer: err}, nil
		}
		return linkReading{link: recorded}, nil
	})
}

// readAccounts reads the accounts on a connection, giving Plaid and the cipher
// readTimeout between them.
func (s *Server) readAccounts(ctx context.Context, connection *Connection) (*plaid.Accounts, error) {
	ctx, cancel := context.WithTimeout(ctx, s.readTimeout)
	defer cancel()

	accessToken, err := s.tokens.Decrypt(ctx, connection.Owner(), connection.AccessToken)
	if err != nil {
		return nil, err
	}
	return s.plaidAPI.GetAccounts(ctx, accessToken)
}

// readLinks returns links in their order, each one which names read from Plaid
// first, all at once. One no longer there is left out, and one Plaid gives no
// answer about is returned as it was, to be tried later. It fails only when
// the store does, or ctx ends.
func (s *Server) readLinks(ctx context.Context, log *zap.Logger, links []*BankLink, which func(*BankLink) bool) ([]*BankLink, error) {
	out := slices.Clone(links)
	g, gctx := errgroup.WithContext(ctx)
	for i, link := range links {
		if !which(link) {
			continue
		}
		g.Go(func() error {
			reading, err := s.readLink(ocp_metrics.NewGoroutineContext(gctx), link)
			if err != nil && !errors.Is(err, ErrLinkNotFound) {
				return err
			}
			if reading.noAnswer != nil {
				log.Warn("Got no answer from plaid about a bank link", zap.Stringer("bank_link_id", link.ID), zap.Error(reading.noAnswer))
			}
			out[i] = reading.link
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(out, func(l *BankLink) bool { return l == nil }), nil
}

// onLink runs do on a link, and again on the link as it has become each time
// do finds it running on another connection (ErrLinkChanged): the user linked
// the bank again meanwhile. It is ErrLinkNotFound when the link is no more.
func onLink[T any](ctx context.Context, s *Server, link *BankLink, do func(*BankLink) (T, error)) (T, error) {
	var zero T
	for range maxTries {
		out, err := do(link)
		if !errors.Is(err, ErrLinkChanged) {
			return out, err
		}
		link, err = s.store.GetLink(ctx, link.UserID, link.ID)
		if err != nil {
			return zero, err
		}
	}
	return zero, fmt.Errorf("gave up on bank link %s: %w", link.ID, ErrLinkChanged)
}

// linkedConnection returns the connection a link runs on, or ErrLinkChanged
// when that has been replaced since the link was read.
func (s *Server) linkedConnection(ctx context.Context, link *BankLink) (*Connection, error) {
	connection, err := s.store.GetConnection(ctx, link.ItemID)
	switch {
	case errors.Is(err, ErrConnectionNotFound):
		return nil, ErrLinkChanged
	case err != nil:
		return nil, fmt.Errorf("getting bank connection: %w", err)
	case connection.State != ConnectionLinked:
		return nil, ErrLinkChanged
	}
	return connection, nil
}

// removeGoneLink removes a link whose connection is gone at Plaid. It is
// ErrLinkNotFound once the link is no more, and ErrLinkChanged when it runs on
// another connection by now, which is not the one gone.
func (s *Server) removeGoneLink(ctx context.Context, link *BankLink) error {
	removed, err := s.store.RemoveLink(ctx, link.UserID, link.ID, link.ItemID)
	if err != nil {
		return fmt.Errorf("removing bank link gone at plaid: %w", err)
	}
	if removed {
		s.requestLog(link.UserID).Info("Removed a bank link gone at plaid", zap.Stringer("bank_link_id", link.ID), zap.String("item_id", link.ItemID))
	}
	return ErrLinkNotFound
}
