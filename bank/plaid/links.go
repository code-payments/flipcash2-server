package plaid

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
)

// defaultReadTimeout is how long reading a link waits for Plaid. It is short
// enough that one slow bank does not hold up a list.
const defaultReadTimeout = 10 * time.Second

// Links is how other services in the process use the banks users have linked,
// as a payout service does (see "Links for other services" in the package
// comment): what Flipcash holds of a user's links, with no call to Plaid
// (GetLinks, GetAccount), a link read from Plaid at once (ReadLink), and a
// processor token for one of its accounts (CreateProcessorToken). It is behind
// none of the Bank service's gates: whoever calls it checks what its own use
// takes.
//
// It is also what the Bank server reads and writes links through, so that the
// two read links the same way, and every write that changes a link is told to
// one LinkObserver, whichever of them made it.
type Links struct {
	log *zap.Logger

	// store is the store as given, observed (see observedStore).
	store    Store
	tokens   TokenCipher
	plaidAPI plaid.API

	now         func() time.Time
	readTimeout time.Duration

	observer atomic.Pointer[LinkObserver]
}

// LinksOption configures Links at construction.
type LinksOption func(*Links)

// WithClock sets the clock that stamps what is stored and judges how old it
// is, for Links and the Server built on them. For tests.
func WithClock(now func() time.Time) LinksOption {
	return func(b *Links) { b.now = now }
}

// WithReadTimeout sets how long reading a link waits for Plaid. For tests.
func WithReadTimeout(timeout time.Duration) LinksOption {
	return func(b *Links) { b.readTimeout = timeout }
}

// NewLinks returns Links over the store, the cipher of its access tokens, and
// the Plaid client. See "Wiring" in the package comment.
func NewLinks(log *zap.Logger, store Store, tokens TokenCipher, plaidAPI plaid.API, opts ...LinksOption) *Links {
	b := &Links{
		log:         log,
		tokens:      tokens,
		plaidAPI:    plaidAPI,
		now:         time.Now,
		readTimeout: defaultReadTimeout,
	}
	b.store = &observedStore{store: store, links: b}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

// SetObserver has observer told of every change to a link from now on (see
// LinkObserver); nil tells no one. Until it is called no one is told.
//
// It is for wiring, since an observer is built on Links and so after them: the
// parent application calls it once, before the Bank service or anything else
// is served. It is safe to call while Links are in use.
func (b *Links) SetObserver(observer LinkObserver) {
	b.observer.Store(&observer)
}

// changed tells the observer, if there is one, that a link changed.
func (b *Links) changed(ctx context.Context, userID *commonpb.UserId, linkID LinkID) {
	if observer := b.observer.Load(); observer != nil && *observer != nil {
		(*observer).LinkChanged(ctx, userID, linkID)
	}
}

// GetLinks returns the user's links and their accounts as Flipcash holds them,
// oldest linked first as ListBankLinks lists them, with no call to Plaid: each
// as Plaid last said, however long ago that was. None is not an error.
func (b *Links) GetLinks(ctx context.Context, userID *commonpb.UserId) ([]*BankLink, error) {
	links, err := b.store.GetLinks(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("getting bank links: %w", err)
	}
	return links, nil
}

// GetAccount returns one of the user's accounts, and the link it is on, as
// Flipcash holds them, with no call to Plaid. It is ErrAccountNotFound when the
// user has no such account: they never had, it is no longer shared, or its link
// was removed.
func (b *Links) GetAccount(ctx context.Context, userID *commonpb.UserId, accountID AccountID) (*BankLink, *BankAccount, error) {
	links, err := b.GetLinks(ctx, userID)
	if err != nil {
		return nil, nil, err
	}
	i := slices.IndexFunc(links, func(link *BankLink) bool { return link.account(accountID) != nil })
	if i < 0 {
		return nil, nil, ErrAccountNotFound
	}
	return links[i], links[i].account(accountID), nil
}

// ReadLink reads one of the user's links from Plaid now, however recently it
// was read, as every read is (see "Reading a link" in the package comment):
// what Plaid says is recorded, and a link Plaid reports gone is removed. It
// returns the link as it then stands.
//
// It is ErrLinkNotFound when the user has no such link: they never had, they
// removed it, or Plaid reported it gone, when this call removed it. A read
// Plaid gave no answer to is recorded as any is, so the link's next action is
// TRY_LATER, and the link is returned with no error, as GetBankLink answers OK.
// Any other error is the store's, or that of ctx ending.
func (b *Links) ReadLink(ctx context.Context, userID *commonpb.UserId, linkID LinkID) (*BankLink, error) {
	link, err := b.getLink(ctx, b.userLog(userID), userID, linkID, func(*BankLink) bool { return true })
	switch {
	case err == nil:
		return link, nil
	case errors.Is(err, ErrLinkNotFound):
		return nil, ErrLinkNotFound
	}
	return nil, fmt.Errorf("reading bank link: %w", err)
}

// getLink returns one of the user's links, read from Plaid first when which
// says so, as readLinks reads. It is ErrLinkNotFound when the user has no such
// link, or none once it is read.
func (b *Links) getLink(ctx context.Context, log *zap.Logger, userID *commonpb.UserId, linkID LinkID, which func(*BankLink) bool) (*BankLink, error) {
	link, err := b.store.GetLink(ctx, userID, linkID)
	if err != nil {
		return nil, err
	}
	links, err := b.readLinks(ctx, log, []*BankLink{link}, which)
	if err != nil {
		return nil, err
	}
	if len(links) == 0 {
		// Gone at Plaid, or removed by the user meanwhile.
		return nil, ErrLinkNotFound
	}
	return links[0], nil
}

// userLog is the logger for what is done for a user.
func (b *Links) userLog(userID *commonpb.UserId) *zap.Logger {
	return b.log.With(zap.String("user_id", model.UserIDString(userID)))
}
