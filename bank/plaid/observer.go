package plaid

import (
	"context"
	"time"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
)

// LinkObserver is told when one of a user's bank links has changed: it was
// linked, or carried over to a new connection when the user linked its bank
// again; it gained or lost accounts, or had them replaced; what Plaid last said
// of it, which its next action comes from, changed: a problem found or
// repaired, the bank down or up again, Plaid not answering or answering again,
// or a new end to the user's consent; Plaid announced that it will disconnect
// it, or that announcement was cleared; or it was removed, by the user or
// because Plaid reported it gone. It is how a payout service learns that an
// account it pays to may no longer be linked, or that a link it is waiting on
// may be repaired.
//
// It is told only by the write that made the change (see Store), whichever path
// that was: an RPC of the Bank server, a webhook, or a call to Links. It is
// told only of writes made through the Links it is attached to, so in its own
// process: where several servers share the tables, each server's observer is
// told of the changes that server made, and of no other's. It is not
// told of a write that changed nothing: a read that found what the link holds,
// or was stale, a disconnect announced again, or a request retried after it was
// done. It is told which link, and not what changed or how the link stands now:
// it gets the link for that (see Links), and finds it gone when it was removed.
//
// LinkChanged is called once the write has succeeded, in the writer's
// goroutine, with the writer's context, which may carry a trace and may end as
// soon as the call returns. So an implementation only queues work and returns
// at once, and never blocks: it must not slow the write's RPC, and cannot fail
// it, since it returns nothing. Any goroutine it starts uses
// ocp_metrics.NewGoroutineContext, of a context that does not end with the
// writer's (context.WithoutCancel).
//
// It is told at most once of a change, and on a best-effort basis: it misses
// one when the process stops right after the write, or the write landed but its
// answer was lost, so the writer did not learn that it had made the change (see
// Store). So whoever relies on it also checks the links on a schedule of its
// own. Changes made at once are told in any order, from any goroutine.
type LinkObserver interface {
	LinkChanged(ctx context.Context, userID *commonpb.UserId, linkID LinkID)
}

// observedStore is the Store Links writes through, and with it the Server and
// its webhook handler: it tells Links' observer of every write that changed a
// link (see LinkObserver), once the write has succeeded. Reads, and writes of
// attempts and connections alone, pass through.
//
// It implements every method of Store itself rather than embedding the store,
// so that a method added to Store does not compile until it is decided here
// whether it can change a link. The Worker writes through the store itself,
// since nothing it writes is a link.
type observedStore struct {
	store Store
	links *Links
}

func (s *observedStore) CompleteLink(ctx context.Context, completion *LinkCompletion, now time.Time) (*CompletedLink, error) {
	completed, err := s.store.CompleteLink(ctx, completion, now)
	if err == nil {
		// A new link, or one carried over to a new connection.
		s.links.changed(ctx, completion.UserID, completed.Link.ID)
	}
	return completed, err
}

func (s *observedStore) RecordRead(ctx context.Context, userID *commonpb.UserId, id LinkID, read *LinkRead) (*BankLink, bool, error) {
	link, changed, err := s.store.RecordRead(ctx, userID, id, read)
	if err == nil && changed {
		s.links.changed(ctx, userID, id)
	}
	return link, changed, err
}

func (s *observedStore) RecordDisconnect(ctx context.Context, userID *commonpb.UserId, id LinkID, itemID string, at time.Time) (*BankLink, bool, error) {
	link, changed, err := s.store.RecordDisconnect(ctx, userID, id, itemID, at)
	if err == nil && changed {
		s.links.changed(ctx, userID, id)
	}
	return link, changed, err
}

func (s *observedStore) ClearDisconnect(ctx context.Context, userID *commonpb.UserId, id LinkID, itemID string) (*BankLink, bool, error) {
	link, changed, err := s.store.ClearDisconnect(ctx, userID, id, itemID)
	if err == nil && changed {
		s.links.changed(ctx, userID, id)
	}
	return link, changed, err
}

func (s *observedStore) RemoveLink(ctx context.Context, userID *commonpb.UserId, id LinkID, itemID string) (bool, error) {
	removed, err := s.store.RemoveLink(ctx, userID, id, itemID)
	if err == nil && removed {
		s.links.changed(ctx, userID, id)
	}
	return removed, err
}

// What follows changes no link.

func (s *observedStore) GetAttempt(ctx context.Context, userID *commonpb.UserId, key IdempotencyKey) (*Attempt, error) {
	return s.store.GetAttempt(ctx, userID, key)
}

func (s *observedStore) ClaimConnection(ctx context.Context, claim *ConnectionClaim, now time.Time) (*Connection, error) {
	return s.store.ClaimConnection(ctx, claim, now)
}

func (s *observedStore) RefuseAttempt(ctx context.Context, userID *commonpb.UserId, key IdempotencyKey, answer Answer, now time.Time) (*RefusedAttempt, error) {
	return s.store.RefuseAttempt(ctx, userID, key, answer, now)
}

func (s *observedStore) GetLinks(ctx context.Context, userID *commonpb.UserId) ([]*BankLink, error) {
	return s.store.GetLinks(ctx, userID)
}

func (s *observedStore) GetLink(ctx context.Context, userID *commonpb.UserId, id LinkID) (*BankLink, error) {
	return s.store.GetLink(ctx, userID, id)
}

func (s *observedStore) GetUsage(ctx context.Context, userID *commonpb.UserId) (*Usage, error) {
	return s.store.GetUsage(ctx, userID)
}

func (s *observedStore) GetConnection(ctx context.Context, itemID string) (*Connection, error) {
	return s.store.GetConnection(ctx, itemID)
}

func (s *observedStore) DeleteConnection(ctx context.Context, itemID string) error {
	return s.store.DeleteConnection(ctx, itemID)
}

func (s *observedStore) GetConnectionsDueForCleanup(ctx context.Context, asOf time.Time, limit int) ([]*Connection, error) {
	return s.store.GetConnectionsDueForCleanup(ctx, asOf, limit)
}

func (s *observedStore) ClaimForCleanup(ctx context.Context, itemID string, asOf, until time.Time) (*Connection, error) {
	return s.store.ClaimForCleanup(ctx, itemID, asOf, until)
}
