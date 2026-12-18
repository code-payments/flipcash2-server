package dynamodb

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/plaid"
)

// The bank link store is two tables. Times are Unix nanos (N) and IDs raw
// bytes (B) unless said otherwise.
//
//	links        pk = "user#<user ID hex>", every item of a user in one
//	             partition, with sk one of:
//
//	  #meta                 the user's bankplaid.Usage: link_count (N) and
//	                        recent_links (L of N, oldest first), and version
//	                        (N), which every write of it moves by one. A user
//	                        who never had a connection recorded has none.
//	  bank#<institution>    one link, keyed by Plaid's institution ID, which is
//	                        what makes it one per bank: link_id, item_id (S,
//	                        the key of the connection it runs on),
//	                        institution_name (S), linked_at, accounts (L of M,
//	                        in the link's order), item_error (M, absent for
//	                        none), consent_expires_at and disconnects_at (S,
//	                        absent for none), unreachable (BOOL), read_at, and
//	                        version (N), from 1.
//	                        A link is found by its ID by reading all of the
//	                        user's, at most MaxBankLinks, so it has no index.
//	  attempt#<key hex>     one CompleteBankLink: created_at, item_id (S, absent
//	                        when it was refused before it claimed a connection),
//	                        and once it is answered, and not before, answer (S),
//	                        answered_at, link_id (for AnswerOK) and expires_at
//	                        (epoch seconds, the table's TTL attribute).
//
//	connections  pk = Plaid's Item ID, as it is, one item per connection:
//	             user_id, attempt (its idempotency key), institution_id (S,
//	             absent while there is none), access_token (B, encrypted),
//	             state (S), claimed_at, item_created_at (when Plaid made it,
//	             absent when it did not say and until it is linked), and the
//	             index attributes below.
//
// consent_expires_at and disconnects_at are RFC 3339 text because they are not
// times of ours but whatever date the bank or Plaid gives, and one far enough
// out to mean "never" does not fit in epoch nanos.
//
// An unanswered attempt never has expires_at: it is the record that something
// is left to finish, so only answering it lets it be forgotten.
//
// by_cleanup, a sparse GSI of connections, backs GetConnectionsDueForCleanup:
// hashed on cleanup_queue, a constant, and ranged on cleanup_due_at. The two
// are present exactly while a connection is pending or removing, so one a link
// runs on is never listed. It projects the whole item, since what is listed is
// a whole Connection. Its one partition takes a few writes per bank linked,
// far below what a partition can.
//
// A write that changes one record is a conditional write of that item: a read
// of a link recorded (RecordRead), a disconnect announced for one recorded or
// cleared (RecordDisconnect, ClearDisconnect), and a connection taken on for
// cleanup or deleted (ClaimForCleanup, DeleteConnection). The rest change records that must agree, across the two
// tables, and each is one TransactWriteItems:
//
//	ClaimConnection  the connection and the attempt, each put only if there is
//	                 none, and #meta, with one more recent link. A connection
//	                 its attempt could not take on is put as removing from the
//	                 start, with #meta, and leaves the attempt as it is, so it
//	                 carries the key of an attempt that names another
//	                 connection or none. One the attempt had claimed and is
//	                 done with is put so too, without #meta: it was counted.
//	CompleteLink     the link (put if there is none at the bank, or over the
//	                 version read), the new connection (pending → linked), the
//	                 attempt (answered, if it was not), for a new link #meta,
//	                 and when a link is carried over the connection it ran on
//	                 (linked → removing). #meta is conditioned on link_count
//	                 being under MaxBankLinks, so the limit holds whatever was
//	                 read before. A link is not carried over to a
//	                 connection the one it runs on supersedes (see
//	                 Connection.Supersedes). No condition says so: what decides
//	                 it never changes on a connection that is linked, or is
//	                 the caller's to give, and a link that came to run on
//	                 another has moved its version.
//	RefuseAttempt    the attempt (answered, if it was not), and the connection
//	                 it claimed if any (pending → removing).
//	RemoveLink       the link and its connection, both deleted, and #meta.
//
// What to write is decided in Go from a read, on the same model helpers the
// memory store uses (AtLimit, LinkCompletion.Link, LinkRead.Apply,
// BankLink.AnnounceDisconnect, BankLink.ClearDisconnect, AddRecentLink), as is
// whether it changed a link (BankLink.ChangedFrom), and the write is
// conditioned on what was read. A link's version starts again at 1
// when the bank is linked anew after a removal, so a link is conditioned on its
// ID too. #meta is conditioned on its version, which every link added or
// removed moves. Taking on or deleting a connection needs no read first, since
// its condition is all there is to decide.
//
// A write is lost when a condition fails, or when DynamoDB cancels it for
// overlapping another transaction (TransactionConflict), which the SDK does
// not retry. Either way it is decided again from a fresh read, after a short
// jittered, doubling wait, within a bounded number of tries. The fresh read is
// one TransactGetItems wherever the decision rests on records agreeing: read
// one by one, an attempt and its connection could be seen on either side of
// the write that answers one and moves the other, which looks like records
// that disagree. Since a snapshot cannot show that, one whose records do
// disagree is a fault, and fails with an error at once instead of being tried
// until the tries run out.
//
// A transaction the SDK sends again after losing the response is recognised by
// DynamoDB from the ClientRequestToken the SDK sets. A caller that repeats a
// call is answered from the attempt. A ClaimForCleanup sent again finds the
// connection put off already and is not given it: no one works on it, and it
// is due again at the time the first one set. A link written alone (RecordRead,
// RecordDisconnect, ClearDisconnect) is a conditional PutItem, which has no
// such token: sent again, it loses its race to itself, and is decided again
// from a read that finds the change made, so the call says it changed nothing
// (see Store). A transaction would see it, for twice the write, on what is
// written most often; the observer that misses the change is told it may.
const (
	// cleanupIndex is the sparse GSI backing GetConnectionsDueForCleanup.
	cleanupIndex = "by_cleanup"
	// cleanupQueuePK is its one partition.
	cleanupQueuePK = "queue#cleanup"

	userPKPrefix    = "user#"
	metaSK          = "#meta"
	bankSKPrefix    = "bank#"
	attemptSKPrefix = "attempt#"

	attrPK      = "pk"      // S, in both tables
	attrSK      = "sk"      // S, links only
	attrVersion = "version" // N, #meta and links

	// #meta
	attrLinkCount   = "link_count"   // N
	attrRecentLinks = "recent_links" // L of N, nanos

	// Links
	attrLinkID           = "link_id"            // B, on an attempt too
	attrItemID           = "item_id"            // S, on an attempt too
	attrInstitutionName  = "institution_name"   // S
	attrLinkedAt         = "linked_at"          // N, nanos
	attrAccounts         = "accounts"           // L of M, see the account keys
	attrItemError        = "item_error"         // M, see the item error keys
	attrConsentExpiresAt = "consent_expires_at" // S, RFC 3339
	attrDisconnectsAt    = "disconnects_at"     // S, RFC 3339
	attrUnreachable      = "unreachable"        // BOOL
	attrReadAt           = "read_at"            // N, nanos

	// Keys of an account.
	attrAccountID           = "id"                    // B
	attrPlaidAccountID      = "plaid_account_id"      // S
	attrPersistentAccountID = "persistent_account_id" // S, empty for none
	attrAccountName         = "name"                  // S
	attrAccountMask         = "mask"                  // S
	attrAccountType         = "type"                  // S
	attrAccountLinkedAt     = "linked_at"             // N, nanos

	// Keys of an item error.
	attrErrorType       = "error_type"        // S
	attrErrorCode       = "error_code"        // S
	attrErrorCodeReason = "error_code_reason" // S

	// Attempts
	attrCreatedAt  = "created_at"  // N, nanos
	attrAnswer     = "answer"      // S, absent until answered
	attrAnsweredAt = "answered_at" // N, nanos
	attrExpiresAt  = "expires_at"  // N, epoch seconds, the TTL; absent until answered

	// Connections
	attrUserID        = "user_id"         // B
	attrAttempt       = "attempt"         // B
	attrInstitutionID = "institution_id"  // S
	attrAccessToken   = "access_token"    // B, encrypted
	attrState         = "state"           // S
	attrClaimedAt     = "claimed_at"      // N, nanos
	attrItemCreatedAt = "item_created_at" // N, nanos, absent when not known
	attrCleanupQueue  = "cleanup_queue"   // S, cleanupQueuePK (GSI hash)
	attrCleanupDueAt  = "cleanup_due_at"  // N, nanos (GSI range)

	// maxWriteAttempts bounds how many times one change is tried against
	// concurrent writers before it fails, and writeBackoffBase and
	// writeBackoffMax shape the wait between tries.
	maxWriteAttempts = 32
	writeBackoffBase = 2 * time.Millisecond
	writeBackoffMax  = 100 * time.Millisecond

	codeConditionalCheckFailed = "ConditionalCheckFailed"
	codeTransactionConflict    = "TransactionConflict"
)

// errLostRace is a write lost to a concurrent one, or a read that met one, to
// be decided again from a fresh read (see untilDecided).
var errLostRace = errors.New("bank link records changed by another write")

type store struct {
	client           *dynamodb.Client
	linksTable       string
	connectionsTable string
}

// NewInDynamoDB returns a bankplaid.Store backed by the given DynamoDB tables.
// Use CreateTables to provision them.
func NewInDynamoDB(client *dynamodb.Client, linksTable, connectionsTable string) bankplaid.Store {
	return &store{
		client:           client,
		linksTable:       linksTable,
		connectionsTable: connectionsTable,
	}
}

func (s *store) GetAttempt(ctx context.Context, userID *commonpb.UserId, key bankplaid.IdempotencyKey) (*bankplaid.Attempt, error) {
	item, err := s.get(ctx, s.attemptKey(userID, key))
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, bankplaid.ErrAttemptNotFound
	}
	return attemptFromItem(item)
}

// ClaimConnection writes before it reads the connection and the attempt, since
// a claim is almost always the first of its connection.
func (s *store) ClaimConnection(ctx context.Context, claim *bankplaid.ConnectionClaim, now time.Time) (*bankplaid.Connection, error) {
	if err := claim.Validate(); err != nil {
		return nil, err
	}

	dueAt := now.Add(bankplaid.PendingCleanupDelay)
	connection := (&bankplaid.Connection{
		ItemID:       claim.ItemID,
		UserID:       claim.UserID,
		Attempt:      claim.Attempt,
		AccessToken:  claim.AccessToken,
		State:        bankplaid.ConnectionPending,
		ClaimedAt:    now,
		CleanupDueAt: &dueAt,
	}).Clone()
	attempt := &bankplaid.Attempt{
		UserID:    claim.UserID,
		Key:       claim.Attempt,
		ItemID:    claim.ItemID,
		CreatedAt: now,
	}

	return untilDecided(ctx, "claim bank connection", func() (*bankplaid.Connection, error) {
		item, err := s.get(ctx, s.metaKey(claim.UserID))
		if err != nil {
			return nil, err
		}
		meta, err := metaFromItem(item)
		if err != nil {
			return nil, err
		}
		countLink := s.putMeta(claim.UserID, bankplaid.Usage{
			LinkCount:   meta.usage.LinkCount,
			RecentLinks: bankplaid.AddRecentLink(meta.usage.RecentLinks, now),
		}, meta.version, false)

		lost := s.transact(ctx,
			types.TransactWriteItem{Put: s.putNewConnection(connection)},
			s.putAttempt(attempt, false),
			countLink,
		)
		if lost == nil {
			return connection, nil
		}
		if !errors.Is(lost, errLostRace) {
			return nil, lost
		}

		items, err := s.snapshot(ctx, s.connectionKey(claim.ItemID), s.attemptKey(claim.UserID, claim.Attempt))
		if err != nil {
			return nil, err
		}
		existing, err := decodeIfAny(items[0], connectionFromItem)
		if err != nil {
			return nil, err
		}
		earlier, err := decodeIfAny(items[1], attemptFromItem)
		if err != nil {
			return nil, err
		}
		if existing != nil {
			mine := sameUser(existing.UserID, claim.UserID) && existing.Attempt == claim.Attempt
			switch {
			case mine && earlier != nil && earlier.ItemID == claim.ItemID:
				return existing, nil
			case mine && earlier != nil && existing.State == bankplaid.ConnectionRemoving:
				return nil, bankplaid.ErrAttemptConflict // left by an earlier conflict
			default:
				// Another attempt's, or this one's from before it was
				// forgotten, when it may be what a link runs on.
				return nil, bankplaid.ErrConnectionClaimed
			}
		}
		switch {
		case earlier == nil:
			return nil, lost
		case earlier.Answer == bankplaid.AnswerNone && earlier.ItemID == claim.ItemID:
			return nil, inconsistent(claim.UserID, "attempt %s is unanswered and its connection %s is gone", claim.Attempt, claim.ItemID)
		}
		// The attempt got further without this connection, which nothing but
		// this call knows of, or is done with it, and then it was counted when
		// the attempt claimed it.
		writes := []types.TransactWriteItem{{Put: s.putNewConnection(removing(connection, now))}}
		if earlier.ItemID != claim.ItemID {
			writes = append(writes, countLink)
		}
		if err := s.transact(ctx, writes...); err != nil {
			return nil, err
		}
		return nil, bankplaid.ErrAttemptConflict
	})
}

func (s *store) CompleteLink(ctx context.Context, completion *bankplaid.LinkCompletion, now time.Time) (*bankplaid.CompletedLink, error) {
	if err := completion.Validate(); err != nil {
		return nil, err
	}

	// The connection an attempt claimed never changes, so it is learned here
	// once. Whether the attempt is still unanswered is read again for each try.
	claimed, err := s.GetAttempt(ctx, completion.UserID, completion.Attempt)
	if err != nil {
		return nil, err
	}
	if claimed.Answer != bankplaid.AnswerNone {
		return nil, bankplaid.ErrAttemptAnswered
	}

	return untilDecided(ctx, "complete bank link", func() (*bankplaid.CompletedLink, error) {
		// What a carried over link runs on is part of the snapshot, and its
		// key is known only from the link, so the link is read ahead of it.
		bankKey := s.bankKey(completion.UserID, completion.InstitutionID)
		keys := []itemKey{
			s.attemptKey(completion.UserID, completion.Attempt),
			s.connectionKey(claimed.ItemID),
			s.metaKey(completion.UserID),
			bankKey,
		}
		var runsOn string
		item, err := s.get(ctx, bankKey)
		if err != nil {
			return nil, err
		}
		ahead, err := decodeIfAny(item, linkFromItem)
		if err != nil {
			return nil, err
		}
		// One already running on the claimed connection was linked by another
		// try of this attempt, which the snapshot finds answered.
		if ahead != nil && ahead.ItemID != claimed.ItemID {
			runsOn = ahead.ItemID
			keys = append(keys, s.connectionKey(runsOn))
		}

		items, err := s.snapshot(ctx, keys...)
		if err != nil {
			return nil, err
		}
		attempt, connection, err := unanswered(items[0], items[1], completion.UserID, completion.Attempt)
		if err != nil {
			return nil, err
		}
		meta, err := metaFromItem(items[2])
		if err != nil {
			return nil, err
		}
		held, err := decodeIfAny(items[3], linkFromItem)
		if err != nil {
			return nil, err
		}

		link := completion.Link(held, attempt.ItemID, now)
		linked := completion.Connection(connection)
		var (
			writes      []types.TransactWriteItem
			replaced    *bankplaid.Connection
			readVersion uint64
		)
		switch {
		case held == nil && runsOn == "":
			if meta.usage.AtLimit() {
				return nil, bankplaid.ErrLimitReached
			}
			writes = append(writes, s.putMeta(completion.UserID, bankplaid.Usage{
				LinkCount:   meta.usage.LinkCount + 1,
				RecentLinks: meta.usage.RecentLinks,
			}, meta.version, true))
		case held != nil && held.ItemID == runsOn:
			running, err := decodeIfAny(items[4], connectionFromItem)
			if err != nil {
				return nil, err
			}
			if running == nil || running.State != bankplaid.ConnectionLinked || !sameUser(running.UserID, completion.UserID) {
				return nil, inconsistent(completion.UserID, "link %s runs on connection %s, which is not linked", held.ID, runsOn)
			}
			if running.Supersedes(linked) {
				return nil, bankplaid.ErrSuperseded
			}
			readVersion = held.Version
			replaced = removing(running, now)
			writes = append(writes, s.moveConnection(running, replaced))
		case held != nil && held.ItemID == claimed.ItemID:
			return nil, inconsistent(completion.UserID, "link %s runs on connection %s, which is pending", held.ID, held.ItemID)
		default:
			return nil, errLostRace // linked, removed or carried over since it was read ahead
		}

		putLink, err := s.putLink(link, readVersion)
		if err != nil {
			return nil, err
		}
		attempt.Answer = bankplaid.AnswerOK
		attempt.LinkID = link.ID
		attempt.AnsweredAt = now

		if err := s.transact(ctx, append(writes,
			types.TransactWriteItem{Put: putLink},
			s.moveConnection(connection, linked),
			s.putAttempt(attempt, true),
		)...); err != nil {
			return nil, err
		}
		return &bankplaid.CompletedLink{Link: link, Replaced: replaced}, nil
	})
}

func (s *store) RefuseAttempt(ctx context.Context, userID *commonpb.UserId, key bankplaid.IdempotencyKey, answer bankplaid.Answer, now time.Time) (*bankplaid.RefusedAttempt, error) {
	if err := bankplaid.ValidateRefusal(userID, answer); err != nil {
		return nil, err
	}

	return untilDecided(ctx, "refuse bank link attempt", func() (*bankplaid.RefusedAttempt, error) {
		attempt, err := s.GetAttempt(ctx, userID, key)
		if err != nil && !errors.Is(err, bankplaid.ErrAttemptNotFound) {
			return nil, err
		}
		if err == nil && attempt.Answer != bankplaid.AnswerNone {
			return &bankplaid.RefusedAttempt{Attempt: attempt}, nil
		}

		var (
			writes []types.TransactWriteItem
			left   *bankplaid.Connection
		)
		recorded := attempt != nil
		if recorded {
			items, err := s.snapshot(ctx, s.attemptKey(userID, key), s.connectionKey(attempt.ItemID))
			if err != nil {
				return nil, err
			}
			_, connection, err := unanswered(items[0], items[1], userID, key)
			if errors.Is(err, bankplaid.ErrAttemptAnswered) || errors.Is(err, bankplaid.ErrAttemptNotFound) {
				return nil, errLostRace // answered since it was read
			}
			if err != nil {
				return nil, err
			}
			left = removing(connection, now)
			writes = append(writes, s.moveConnection(connection, left))
		} else {
			attempt = (&bankplaid.Attempt{UserID: userID, Key: key, CreatedAt: now}).Clone()
		}
		attempt.Answer = answer
		attempt.AnsweredAt = now
		writes = append(writes, s.putAttempt(attempt, recorded))

		if err := s.transact(ctx, writes...); err != nil {
			return nil, err
		}
		return &bankplaid.RefusedAttempt{Attempt: attempt, Removing: left}, nil
	})
}

func (s *store) GetLinks(ctx context.Context, userID *commonpb.UserId) ([]*bankplaid.BankLink, error) {
	pages := dynamodb.NewQueryPaginator(s.client, &dynamodb.QueryInput{
		TableName:                aws.String(s.linksTable),
		KeyConditionExpression:   aws.String("#pk = :pk AND begins_with(#sk, :banks)"),
		ExpressionAttributeNames: map[string]string{"#pk": attrPK, "#sk": attrSK},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":    avS(userPK(userID)),
			":banks": avS(bankSKPrefix),
		},
		ConsistentRead: aws.Bool(true),
	})
	links := make([]*bankplaid.BankLink, 0, bankplaid.MaxBankLinks)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, item := range page.Items {
			link, err := linkFromItem(item)
			if err != nil {
				return nil, err
			}
			links = append(links, link)
		}
	}
	// They are read in the order of their institution IDs, which is left to
	// order links made at the same moment.
	slices.SortStableFunc(links, func(a, b *bankplaid.BankLink) int { return a.LinkedAt.Compare(b.LinkedAt) })
	return links, nil
}

func (s *store) GetLink(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID) (*bankplaid.BankLink, error) {
	links, err := s.GetLinks(ctx, userID)
	if err != nil {
		return nil, err
	}
	for _, link := range links {
		if link.ID == id {
			return link, nil
		}
	}
	return nil, bankplaid.ErrLinkNotFound
}

func (s *store) GetUsage(ctx context.Context, userID *commonpb.UserId) (*bankplaid.Usage, error) {
	item, err := s.get(ctx, s.metaKey(userID))
	if err != nil {
		return nil, err
	}
	meta, err := metaFromItem(item)
	if err != nil {
		return nil, err
	}
	return &meta.usage, nil
}

func (s *store) RecordRead(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID, read *bankplaid.LinkRead) (*bankplaid.BankLink, bool, error) {
	if err := read.Validate(); err != nil {
		return nil, false, err
	}
	return s.changeLink(ctx, "record bank link read", userID, id, read.Apply)
}

func (s *store) RecordDisconnect(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID, itemID string, at time.Time) (*bankplaid.BankLink, bool, error) {
	return s.changeLink(ctx, "record bank link disconnect", userID, id, func(l *bankplaid.BankLink) bool {
		return l.AnnounceDisconnect(itemID, at)
	})
}

func (s *store) ClearDisconnect(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID, itemID string) (*bankplaid.BankLink, bool, error) {
	return s.changeLink(ctx, "clear bank link disconnect", userID, id, func(l *bankplaid.BankLink) bool {
		return l.ClearDisconnect(itemID)
	})
}

// changedLink is a link as a write left it, and whether the write changed it.
type changedLink struct {
	link    *bankplaid.BankLink
	changed bool
}

// changeLink runs change on a link, which reports whether to write it, and
// writes the link if so, over the version read. It returns the link as it then
// stands, and whether that changed it from what was read for the write that
// landed (see BankLink.ChangedFrom). what names the write in an error.
func (s *store) changeLink(ctx context.Context, what string, userID *commonpb.UserId, id bankplaid.LinkID, change func(*bankplaid.BankLink) bool) (*bankplaid.BankLink, bool, error) {
	out, err := untilDecided(ctx, what, func() (changedLink, error) {
		link, err := s.GetLink(ctx, userID, id)
		if err != nil {
			return changedLink{}, err
		}
		before := link.Clone()
		if !change(link) {
			return changedLink{link: link}, nil
		}
		link.Version++

		put, err := s.putLink(link, before.Version)
		if err != nil {
			return changedLink{}, err
		}
		if err := s.put(ctx, put); err != nil {
			return changedLink{}, err
		}
		return changedLink{link: link, changed: link.ChangedFrom(before)}, nil
	})
	return out.link, out.changed, err
}

func (s *store) RemoveLink(ctx context.Context, userID *commonpb.UserId, id bankplaid.LinkID, itemID string) (bool, error) {
	return untilDecided(ctx, "remove bank link", func() (bool, error) {
		link, err := s.GetLink(ctx, userID, id)
		if errors.Is(err, bankplaid.ErrLinkNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if link.ItemID != itemID {
			return false, bankplaid.ErrLinkChanged
		}

		bankKey := s.bankKey(userID, link.InstitutionID)
		connectionKey := s.connectionKey(itemID)
		items, err := s.snapshot(ctx, bankKey, s.metaKey(userID), connectionKey)
		if err != nil {
			return false, err
		}
		current, err := decodeIfAny(items[0], linkFromItem)
		if err != nil {
			return false, err
		}
		if current == nil || current.ID != id || current.ItemID != itemID {
			return false, errLostRace // removed or carried over since it was read
		}
		meta, err := metaFromItem(items[1])
		if err != nil {
			return false, err
		}
		if meta.usage.LinkCount < 1 {
			return false, inconsistent(userID, "link %s is not counted", id)
		}
		connection, err := decodeIfAny(items[2], connectionFromItem)
		if err != nil {
			return false, err
		}
		if connection == nil || connection.State != bankplaid.ConnectionLinked || !sameUser(connection.UserID, userID) {
			return false, inconsistent(userID, "link %s runs on connection %s, which is not linked", id, itemID)
		}

		usage := meta.usage
		usage.LinkCount--
		connectionAsRead := connectionCondition(connection)
		if err := s.transact(ctx,
			types.TransactWriteItem{Delete: &types.Delete{
				TableName:           aws.String(s.linksTable),
				Key:                 bankKey.key,
				ConditionExpression: aws.String("#link = :link AND #item = :item AND #version = :version"),
				ExpressionAttributeNames: map[string]string{
					"#link":    attrLinkID,
					"#item":    attrItemID,
					"#version": attrVersion,
				},
				ExpressionAttributeValues: map[string]types.AttributeValue{
					":link":    avB(id[:]),
					":item":    avS(itemID),
					":version": avUint(current.Version),
				},
			}},
			s.putMeta(userID, usage, meta.version, false),
			types.TransactWriteItem{Delete: &types.Delete{
				TableName:                 aws.String(s.connectionsTable),
				Key:                       connectionKey.key,
				ConditionExpression:       connectionAsRead.expression,
				ExpressionAttributeNames:  connectionAsRead.names,
				ExpressionAttributeValues: connectionAsRead.values,
			}},
		); err != nil {
			return false, err
		}
		return true, nil
	})
}

func (s *store) GetConnection(ctx context.Context, itemID string) (*bankplaid.Connection, error) {
	if itemID == "" {
		return nil, bankplaid.ErrConnectionNotFound // DynamoDB refuses an empty key
	}
	item, err := s.get(ctx, s.connectionKey(itemID))
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, bankplaid.ErrConnectionNotFound
	}
	return connectionFromItem(item)
}

func (s *store) DeleteConnection(ctx context.Context, itemID string) error {
	if itemID == "" {
		return nil // DynamoDB refuses an empty key
	}
	_, err := untilDecided(ctx, "delete bank connection", func() (struct{}, error) {
		_, err := s.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName:                aws.String(s.connectionsTable),
			Key:                      s.connectionKey(itemID).key,
			ConditionExpression:      aws.String("attribute_not_exists(#pk) OR #state = :removing"),
			ExpressionAttributeNames: map[string]string{"#pk": attrPK, "#state": attrState},
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":removing": avS(string(bankplaid.ConnectionRemoving)),
			},
		})
		// The condition is the whole decision, so its failure is the answer
		// and not a race.
		var failed *types.ConditionalCheckFailedException
		if errors.As(err, &failed) {
			return struct{}{}, bankplaid.ErrConnectionInUse
		}
		return struct{}{}, asLostRace(err)
	})
	return err
}

func (s *store) GetConnectionsDueForCleanup(ctx context.Context, asOf time.Time, limit int) ([]*bankplaid.Connection, error) {
	var due []*bankplaid.Connection
	if limit <= 0 {
		return due, nil
	}
	pages := dynamodb.NewQueryPaginator(s.client, &dynamodb.QueryInput{
		TableName:                aws.String(s.connectionsTable),
		IndexName:                aws.String(cleanupIndex),
		KeyConditionExpression:   aws.String("#queue = :queue AND #due <= :asOf"),
		ExpressionAttributeNames: map[string]string{"#queue": attrCleanupQueue, "#due": attrCleanupDueAt},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":queue": avS(cleanupQueuePK),
			":asOf":  avTime(asOf),
		},
		// The range key is the due time, so the query is longest due first.
		Limit: aws.Int32(int32(min(limit, math.MaxInt32))),
	})
	var failed error
	for pages.HasMorePages() && len(due) < limit {
		page, err := pages.NextPage(ctx)
		if err != nil {
			failed = errors.Join(failed, err)
			break
		}
		for _, item := range page.Items {
			connection, err := connectionFromItem(item)
			if err != nil {
				failed = errors.Join(failed, err)
				continue
			}
			due = append(due, connection)
		}
	}
	return due[:min(len(due), limit)], failed
}

func (s *store) ClaimForCleanup(ctx context.Context, itemID string, asOf, until time.Time) (*bankplaid.Connection, error) {
	if itemID == "" {
		return nil, bankplaid.ErrNotDueForCleanup // DynamoDB refuses an empty key
	}
	return untilDecided(ctx, "claim bank connection for cleanup", func() (*bankplaid.Connection, error) {
		out, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                aws.String(s.connectionsTable),
			Key:                      s.connectionKey(itemID).key,
			UpdateExpression:         aws.String("SET #due = :until"),
			ConditionExpression:      aws.String("#due <= :asOf"),
			ExpressionAttributeNames: map[string]string{"#due": attrCleanupDueAt},
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":asOf":  avTime(asOf),
				":until": avTime(until),
			},
			ReturnValues: types.ReturnValueAllNew,
		})
		// The condition is the whole decision, and fails too where there is no
		// due time, so its failure is the answer and not a race.
		var failed *types.ConditionalCheckFailedException
		if errors.As(err, &failed) {
			return nil, bankplaid.ErrNotDueForCleanup
		} else if err != nil {
			return nil, asLostRace(err)
		}
		return connectionFromItem(out.Attributes)
	})
}

// untilDecided runs try until it returns anything but errLostRace, waiting
// between tries, or until maxWriteAttempts of them were lost. Each try reads
// afresh and decides from what it reads. what names the write in an error.
func untilDecided[T any](ctx context.Context, what string, try func() (T, error)) (T, error) {
	var (
		out     T
		err     error
		backoff = writeBackoffBase
	)
	for range maxWriteAttempts {
		if out, err = try(); !errors.Is(err, errLostRace) {
			return out, err
		}
		if err := wait(ctx, &backoff); err != nil {
			return out, err
		}
	}
	return out, fmt.Errorf("%s: exhausted retries: %w", what, err)
}

// wait sleeps for a jittered *backoff, doubling it up to writeBackoffMax for
// the next wait, or returns ctx's error should it end first.
func wait(ctx context.Context, backoff *time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(*backoff + rand.N(*backoff)):
	}
	*backoff = min(2**backoff, writeBackoffMax)
	return nil
}

// asLostRace returns err as an errLostRace when it says that a condition
// failed or that another transaction held an item, and as it is otherwise. A
// transaction cancelled for anything else (throttling, say) is not one.
func asLostRace(err error) error {
	var (
		failed   *types.ConditionalCheckFailedException
		conflict *types.TransactionConflictException
		canceled *types.TransactionCanceledException
	)
	switch {
	case errors.As(err, &failed), errors.As(err, &conflict):
		return fmt.Errorf("%w: %w", errLostRace, err)
	case errors.As(err, &canceled):
		for _, reason := range canceled.CancellationReasons {
			switch aws.ToString(reason.Code) {
			case codeConditionalCheckFailed, codeTransactionConflict:
				return fmt.Errorf("%w: %w", errLostRace, err)
			}
		}
	}
	return err
}

// inconsistent is the error for records of the user's, read in one snapshot,
// that no sequence of this store's writes leaves.
func inconsistent(userID *commonpb.UserId, format string, args ...any) error {
	return fmt.Errorf("inconsistent bank link records of user %s: %s", hex.EncodeToString(userID.GetValue()), fmt.Sprintf(format, args...))
}

// itemKey is the key of one item in one of the two tables.
type itemKey struct {
	table string
	key   map[string]types.AttributeValue
}

func (s *store) userKey(userID *commonpb.UserId, sk string) itemKey {
	return itemKey{table: s.linksTable, key: map[string]types.AttributeValue{
		attrPK: avS(userPK(userID)),
		attrSK: avS(sk),
	}}
}

func (s *store) metaKey(userID *commonpb.UserId) itemKey { return s.userKey(userID, metaSK) }

func (s *store) bankKey(userID *commonpb.UserId, institutionID string) itemKey {
	return s.userKey(userID, bankSKPrefix+institutionID)
}

func (s *store) attemptKey(userID *commonpb.UserId, key bankplaid.IdempotencyKey) itemKey {
	return s.userKey(userID, attemptSKPrefix+key.String())
}

func (s *store) connectionKey(itemID string) itemKey {
	return itemKey{table: s.connectionsTable, key: map[string]types.AttributeValue{attrPK: avS(itemID)}}
}

// get returns an item, strongly consistent, or nil when there is none.
func (s *store) get(ctx context.Context, key itemKey) (map[string]types.AttributeValue, error) {
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(key.table),
		Key:            key.key,
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, err
	}
	if len(out.Item) == 0 {
		return nil, nil
	}
	return out.Item, nil
}

// snapshot returns the items as they stood at one moment, in the order of
// keys, nil for one that does not exist. It is errLostRace when a transaction
// was in flight on any of them.
func (s *store) snapshot(ctx context.Context, keys ...itemKey) ([]map[string]types.AttributeValue, error) {
	gets := make([]types.TransactGetItem, len(keys))
	for i, key := range keys {
		gets[i] = types.TransactGetItem{Get: &types.Get{TableName: aws.String(key.table), Key: key.key}}
	}
	out, err := s.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: gets})
	if err != nil {
		return nil, asLostRace(err)
	}
	if len(out.Responses) != len(keys) {
		return nil, fmt.Errorf("read of %d bank link records returned %d", len(keys), len(out.Responses))
	}
	items := make([]map[string]types.AttributeValue, len(keys))
	for i, response := range out.Responses {
		if len(response.Item) > 0 {
			items[i] = response.Item
		}
	}
	return items, nil
}

// transact writes all of writes or none, and is errLostRace when a condition
// failed or another transaction held one of the items.
func (s *store) transact(ctx context.Context, writes ...types.TransactWriteItem) error {
	_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: writes})
	return asLostRace(err)
}

// put writes one item on its own, and is errLostRace as transact is.
func (s *store) put(ctx context.Context, put *types.Put) error {
	_, err := s.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:                 put.TableName,
		Item:                      put.Item,
		ConditionExpression:       put.ConditionExpression,
		ExpressionAttributeNames:  put.ExpressionAttributeNames,
		ExpressionAttributeValues: put.ExpressionAttributeValues,
	})
	return asLostRace(err)
}

// unanswered decodes an attempt and the connection it claimed, read in one
// snapshot. It is ErrAttemptNotFound or ErrAttemptAnswered when that is what
// the attempt is, and otherwise the connection is pending.
func unanswered(attemptItem, connectionItem map[string]types.AttributeValue, userID *commonpb.UserId, key bankplaid.IdempotencyKey) (*bankplaid.Attempt, *bankplaid.Connection, error) {
	attempt, err := decodeIfAny(attemptItem, attemptFromItem)
	if err != nil {
		return nil, nil, err
	}
	switch {
	case attempt == nil:
		return nil, nil, bankplaid.ErrAttemptNotFound
	case attempt.Answer != bankplaid.AnswerNone:
		return nil, nil, bankplaid.ErrAttemptAnswered
	}
	connection, err := decodeIfAny(connectionItem, connectionFromItem)
	if err != nil {
		return nil, nil, err
	}
	if connection == nil || connection.State != bankplaid.ConnectionPending || connection.Attempt != key || !sameUser(connection.UserID, userID) {
		return nil, nil, inconsistent(userID, "attempt %s is unanswered and its connection %s is not pending for it", key, attempt.ItemID)
	}
	return attempt, connection, nil
}

func sameUser(a, b *commonpb.UserId) bool { return bytes.Equal(a.GetValue(), b.GetValue()) }

// removing returns c as a connection being removed, due for cleanup at now.
func removing(c *bankplaid.Connection, now time.Time) *bankplaid.Connection {
	out := c.Clone()
	out.State = bankplaid.ConnectionRemoving
	out.CleanupDueAt = &now
	return out
}

// putAttempt puts an attempt: over the one recorded, as long as that is still
// unanswered, or where there is none.
func (s *store) putAttempt(attempt *bankplaid.Attempt, recorded bool) types.TransactWriteItem {
	put := &types.Put{
		TableName:                aws.String(s.linksTable),
		Item:                     attemptItem(attempt),
		ConditionExpression:      aws.String("attribute_not_exists(#pk)"),
		ExpressionAttributeNames: map[string]string{"#pk": attrPK},
	}
	if recorded {
		put.ConditionExpression = aws.String("attribute_exists(#pk) AND attribute_not_exists(#answer)")
		put.ExpressionAttributeNames["#answer"] = attrAnswer
	}
	return types.TransactWriteItem{Put: put}
}

// putLink puts a link over the version of it that was read, or for a
// readVersion of 0 where the user has no link at the bank.
func (s *store) putLink(link *bankplaid.BankLink, readVersion uint64) (*types.Put, error) {
	item, err := linkItem(link)
	if err != nil {
		return nil, err
	}
	put := &types.Put{TableName: aws.String(s.linksTable), Item: item}
	if readVersion == 0 {
		put.ConditionExpression = aws.String("attribute_not_exists(#pk)")
		put.ExpressionAttributeNames = map[string]string{"#pk": attrPK}
		return put, nil
	}
	put.ConditionExpression = aws.String("#link = :link AND #version = :version")
	put.ExpressionAttributeNames = map[string]string{"#link": attrLinkID, "#version": attrVersion}
	put.ExpressionAttributeValues = map[string]types.AttributeValue{
		":link":    avB(link.ID[:]),
		":version": avUint(readVersion),
	}
	return put, nil
}

// putMeta puts a user's usage over the version of #meta that was read, 0 for a
// user with none. newLink makes it fail as well when they are at MaxBankLinks.
func (s *store) putMeta(userID *commonpb.UserId, usage bankplaid.Usage, readVersion uint64, newLink bool) types.TransactWriteItem {
	recent := make([]types.AttributeValue, len(usage.RecentLinks))
	for i, at := range usage.RecentLinks {
		recent[i] = avTime(at)
	}
	put := &types.Put{
		TableName: aws.String(s.linksTable),
		Item: map[string]types.AttributeValue{
			attrPK:          avS(userPK(userID)),
			attrSK:          avS(metaSK),
			attrLinkCount:   avInt(int64(usage.LinkCount)),
			attrRecentLinks: &types.AttributeValueMemberL{Value: recent},
			attrVersion:     avUint(readVersion + 1),
		},
	}
	if readVersion == 0 {
		put.ConditionExpression = aws.String("attribute_not_exists(#pk)")
		put.ExpressionAttributeNames = map[string]string{"#pk": attrPK}
		return types.TransactWriteItem{Put: put}
	}
	condition := "#version = :version"
	put.ExpressionAttributeNames = map[string]string{"#version": attrVersion}
	put.ExpressionAttributeValues = map[string]types.AttributeValue{":version": avUint(readVersion)}
	if newLink {
		condition += " AND #count < :max"
		put.ExpressionAttributeNames["#count"] = attrLinkCount
		put.ExpressionAttributeValues[":max"] = avInt(bankplaid.MaxBankLinks)
	}
	put.ConditionExpression = aws.String(condition)
	return types.TransactWriteItem{Put: put}
}

// putNewConnection puts a connection where none has its Item ID.
func (s *store) putNewConnection(c *bankplaid.Connection) *types.Put {
	return &types.Put{
		TableName:                aws.String(s.connectionsTable),
		Item:                     connectionItem(c),
		ConditionExpression:      aws.String("attribute_not_exists(#pk)"),
		ExpressionAttributeNames: map[string]string{"#pk": attrPK},
	}
}

// moveConnection puts a connection over itself as it was read. Nothing but its
// state, and what goes with it, ever changes.
func (s *store) moveConnection(read, moved *bankplaid.Connection) types.TransactWriteItem {
	asRead := connectionCondition(read)
	return types.TransactWriteItem{Put: &types.Put{
		TableName:                 aws.String(s.connectionsTable),
		Item:                      connectionItem(moved),
		ConditionExpression:       asRead.expression,
		ExpressionAttributeNames:  asRead.names,
		ExpressionAttributeValues: asRead.values,
	}}
}

type condition struct {
	expression *string
	names      map[string]string
	values     map[string]types.AttributeValue
}

// connectionCondition holds while a connection is in the state it was read in,
// claimed by the attempt it was.
func connectionCondition(read *bankplaid.Connection) condition {
	return condition{
		expression: aws.String("#state = :state AND #user = :user AND #attempt = :attempt"),
		names:      map[string]string{"#state": attrState, "#user": attrUserID, "#attempt": attrAttempt},
		values: map[string]types.AttributeValue{
			":state":   avS(string(read.State)),
			":user":    avB(read.UserID.GetValue()),
			":attempt": avB(read.Attempt[:]),
		},
	}
}

// userMeta is a user's #meta item: their usage, and its version, 0 for a user
// with none.
type userMeta struct {
	usage   bankplaid.Usage
	version uint64
}

func metaFromItem(item map[string]types.AttributeValue) (userMeta, error) {
	if item == nil {
		return userMeta{}, nil
	}
	d := &decoder{item: item}
	meta := userMeta{
		usage:   bankplaid.Usage{LinkCount: int(d.int(attrLinkCount))},
		version: uint64(d.int(attrVersion)),
	}
	for _, av := range d.list(attrRecentLinks) {
		meta.usage.RecentLinks = append(meta.usage.RecentLinks, d.nanos(attrRecentLinks, av))
	}
	if d.err != nil {
		return userMeta{}, fmt.Errorf("stored bank link usage: %w", d.err)
	}
	return meta, nil
}

func attemptItem(a *bankplaid.Attempt) map[string]types.AttributeValue {
	item := map[string]types.AttributeValue{
		attrPK:        avS(userPK(a.UserID)),
		attrSK:        avS(attemptSKPrefix + a.Key.String()),
		attrCreatedAt: avTime(a.CreatedAt),
	}
	if a.ItemID != "" {
		item[attrItemID] = avS(a.ItemID)
	}
	if a.Answer != bankplaid.AnswerNone {
		item[attrAnswer] = avS(string(a.Answer))
		item[attrAnsweredAt] = avTime(a.AnsweredAt)
		item[attrExpiresAt] = avInt(a.AnsweredAt.Add(bankplaid.AttemptRetention).Unix())
	}
	if a.Answer == bankplaid.AnswerOK {
		item[attrLinkID] = avB(a.LinkID[:])
	}
	return item
}

func attemptFromItem(item map[string]types.AttributeValue) (*bankplaid.Attempt, error) {
	d := &decoder{item: item}
	a := &bankplaid.Attempt{
		UserID:    d.user(),
		Key:       bankplaid.IdempotencyKey(d.keyID(attrSK, attemptSKPrefix)),
		CreatedAt: d.time(attrCreatedAt),
	}
	if d.has(attrItemID) {
		a.ItemID = d.str(attrItemID)
	}
	if d.has(attrAnswer) {
		a.Answer = bankplaid.Answer(d.str(attrAnswer))
		a.AnsweredAt = d.time(attrAnsweredAt)
	}
	if a.Answer == bankplaid.AnswerOK {
		a.LinkID = bankplaid.LinkID(d.id(attrLinkID))
	}
	if a.Answer == bankplaid.AnswerNone && a.ItemID == "" {
		d.fail("neither answered nor with a connection")
	}
	if d.err != nil {
		return nil, fmt.Errorf("stored bank link attempt: %w", d.err)
	}
	return a, nil
}

func linkItem(l *bankplaid.BankLink) (map[string]types.AttributeValue, error) {
	accounts := make([]types.AttributeValue, len(l.Accounts))
	for i, a := range l.Accounts {
		accounts[i] = &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			attrAccountID:           avB(a.ID[:]),
			attrPlaidAccountID:      avS(a.PlaidAccountID),
			attrPersistentAccountID: avS(a.PersistentAccountID),
			attrAccountName:         avS(a.Name),
			attrAccountMask:         avS(a.Mask),
			attrAccountType:         avS(string(a.Type)),
			attrAccountLinkedAt:     avTime(a.LinkedAt),
		}}
	}
	item := map[string]types.AttributeValue{
		attrPK:              avS(userPK(l.UserID)),
		attrSK:              avS(bankSKPrefix + l.InstitutionID),
		attrLinkID:          avB(l.ID[:]),
		attrItemID:          avS(l.ItemID),
		attrInstitutionName: avS(l.InstitutionName),
		attrLinkedAt:        avTime(l.LinkedAt),
		attrAccounts:        &types.AttributeValueMemberL{Value: accounts},
		attrUnreachable:     &types.AttributeValueMemberBOOL{Value: l.Unreachable},
		attrReadAt:          avTime(l.ReadAt),
		attrVersion:         avUint(l.Version),
	}
	if l.ItemError != nil {
		item[attrItemError] = &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			attrErrorType:       avS(string(l.ItemError.ErrorType)),
			attrErrorCode:       avS(l.ItemError.ErrorCode),
			attrErrorCodeReason: avS(l.ItemError.ErrorCodeReason),
		}}
	}
	for attr, date := range map[string]*time.Time{attrConsentExpiresAt: l.ConsentExpiresAt, attrDisconnectsAt: l.DisconnectsAt} {
		if date == nil {
			continue
		}
		// The offset is kept as given, on the way back too: in the last year
		// there is, taking a time to UTC can leave one that has no text form.
		// MarshalText refuses such a time rather than store a link that cannot
		// be read.
		text, err := date.MarshalText()
		if err != nil {
			return nil, fmt.Errorf("%w: %s: %w", bankplaid.ErrInvalidRecord, attr, err)
		}
		item[attr] = avS(string(text))
	}
	return item, nil
}

func linkFromItem(item map[string]types.AttributeValue) (*bankplaid.BankLink, error) {
	d := &decoder{item: item}
	l := &bankplaid.BankLink{
		ID:              bankplaid.LinkID(d.id(attrLinkID)),
		UserID:          d.user(),
		InstitutionID:   d.keySuffix(attrSK, bankSKPrefix),
		InstitutionName: d.str(attrInstitutionName),
		ItemID:          d.str(attrItemID),
		LinkedAt:        d.time(attrLinkedAt),
		Accounts:        []*bankplaid.BankAccount{},
		Unreachable:     d.bool(attrUnreachable),
		ReadAt:          d.time(attrReadAt),
		Version:         uint64(d.int(attrVersion)),
	}
	for _, av := range d.list(attrAccounts) {
		a := d.nested(av)
		l.Accounts = append(l.Accounts, &bankplaid.BankAccount{
			ID: bankplaid.AccountID(a.id(attrAccountID)),
			SharedAccount: bankplaid.SharedAccount{
				PlaidAccountID:      a.str(attrPlaidAccountID),
				PersistentAccountID: a.str(attrPersistentAccountID),
				Name:                a.str(attrAccountName),
				Mask:                a.str(attrAccountMask),
				Type:                bankplaid.AccountType(a.str(attrAccountType)),
			},
			LinkedAt: a.time(attrAccountLinkedAt),
		})
		d.adopt(a)
	}
	if d.has(attrItemError) {
		e := d.nested(item[attrItemError])
		l.ItemError = &plaid.ItemError{
			ErrorType:       plaid.ErrorType(e.str(attrErrorType)),
			ErrorCode:       e.str(attrErrorCode),
			ErrorCodeReason: e.str(attrErrorCodeReason),
		}
		d.adopt(e)
	}
	l.ConsentExpiresAt = d.date(attrConsentExpiresAt)
	l.DisconnectsAt = d.date(attrDisconnectsAt)
	if d.err != nil {
		return nil, fmt.Errorf("stored bank link: %w", d.err)
	}
	return l, nil
}

func connectionItem(c *bankplaid.Connection) map[string]types.AttributeValue {
	item := map[string]types.AttributeValue{
		attrPK:          avS(c.ItemID),
		attrUserID:      avB(c.UserID.GetValue()),
		attrAttempt:     avB(c.Attempt[:]),
		attrAccessToken: avB(c.AccessToken),
		attrState:       avS(string(c.State)),
		attrClaimedAt:   avTime(c.ClaimedAt),
	}
	if c.InstitutionID != "" {
		item[attrInstitutionID] = avS(c.InstitutionID)
	}
	if c.ItemCreatedAt != nil {
		item[attrItemCreatedAt] = avTime(*c.ItemCreatedAt)
	}
	if c.CleanupDueAt != nil {
		item[attrCleanupQueue] = avS(cleanupQueuePK)
		item[attrCleanupDueAt] = avTime(*c.CleanupDueAt)
	}
	return item
}

func connectionFromItem(item map[string]types.AttributeValue) (*bankplaid.Connection, error) {
	d := &decoder{item: item}
	c := &bankplaid.Connection{
		ItemID:      d.str(attrPK),
		UserID:      &commonpb.UserId{Value: d.bytes(attrUserID)},
		Attempt:     bankplaid.IdempotencyKey(d.id(attrAttempt)),
		AccessToken: d.bytes(attrAccessToken),
		State:       bankplaid.ConnectionState(d.str(attrState)),
		ClaimedAt:   d.time(attrClaimedAt),
	}
	if d.has(attrInstitutionID) {
		c.InstitutionID = d.str(attrInstitutionID)
	}
	if d.has(attrItemCreatedAt) {
		createdAt := d.time(attrItemCreatedAt)
		c.ItemCreatedAt = &createdAt
	}
	if d.has(attrCleanupDueAt) {
		dueAt := d.time(attrCleanupDueAt)
		c.CleanupDueAt = &dueAt
	}
	if d.err != nil {
		return nil, fmt.Errorf("stored bank connection %q: %w", c.ItemID, d.err)
	}
	return c, nil
}

// decodeIfAny decodes an item, or returns nil for a nil one.
func decodeIfAny[T any](item map[string]types.AttributeValue, decode func(map[string]types.AttributeValue) (*T, error)) (*T, error) {
	if item == nil {
		return nil, nil
	}
	return decode(item)
}

// decoder reads the attributes of an item, keeping the first thing wrong in
// err and returning zero values from then on. It names attributes and never
// their values, since one is a token.
type decoder struct {
	item map[string]types.AttributeValue
	err  error
}

func (d *decoder) fail(format string, args ...any) {
	if d.err == nil {
		d.err = fmt.Errorf(format, args...)
	}
}

// adopt takes over what another decoder found wrong.
func (d *decoder) adopt(other *decoder) {
	if other.err != nil {
		d.fail("%w", other.err)
	}
}

func (d *decoder) has(attr string) bool {
	_, ok := d.item[attr]
	return ok
}

func attribute[T types.AttributeValue](d *decoder, attr string) (T, bool) {
	av, ok := d.item[attr].(T)
	if !ok {
		d.fail("%s is missing or not of type %T", attr, av)
	}
	return av, ok
}

func (d *decoder) str(attr string) string {
	if av, ok := attribute[*types.AttributeValueMemberS](d, attr); ok {
		return av.Value
	}
	return ""
}

func (d *decoder) bytes(attr string) []byte {
	if av, ok := attribute[*types.AttributeValueMemberB](d, attr); ok {
		return av.Value
	}
	return nil
}

func (d *decoder) bool(attr string) bool {
	if av, ok := attribute[*types.AttributeValueMemberBOOL](d, attr); ok {
		return av.Value
	}
	return false
}

func (d *decoder) list(attr string) []types.AttributeValue {
	if av, ok := attribute[*types.AttributeValueMemberL](d, attr); ok {
		return av.Value
	}
	return nil
}

func (d *decoder) int(attr string) int64 { return d.number(attr, d.item[attr]) }

func (d *decoder) time(attr string) time.Time { return d.nanos(attr, d.item[attr]) }

// date reads a date kept as text, nil when there is none.
func (d *decoder) date(attr string) *time.Time {
	if !d.has(attr) {
		return nil
	}
	var at time.Time
	if err := at.UnmarshalText([]byte(d.str(attr))); err != nil {
		d.fail("%s: %w", attr, err)
	}
	return &at
}

// number and nanos read a value that is attr's, or one of a list that is.
func (d *decoder) number(attr string, av types.AttributeValue) int64 {
	number, ok := av.(*types.AttributeValueMemberN)
	if !ok {
		d.fail("%s is missing or not a number", attr)
		return 0
	}
	n, err := strconv.ParseInt(number.Value, 10, 64)
	if err != nil {
		d.fail("%s: %w", attr, err)
	}
	return n
}

func (d *decoder) nanos(attr string, av types.AttributeValue) time.Time {
	return time.Unix(0, d.number(attr, av)).UTC()
}

// id reads an attribute that is a 16-byte ID.
func (d *decoder) id(attr string) [16]byte { return d.sized(attr, d.bytes(attr)) }

// keyID reads a key that is a prefix and a 16-byte ID, hex.
func (d *decoder) keyID(attr, prefix string) [16]byte {
	b, err := hex.DecodeString(d.keySuffix(attr, prefix))
	if err != nil {
		d.fail("%s: %w", attr, err)
	}
	return d.sized(attr, b)
}

func (d *decoder) sized(attr string, b []byte) [16]byte {
	if len(b) != 16 {
		d.fail("%s holds an id of %d bytes", attr, len(b))
		return [16]byte{}
	}
	return [16]byte(b)
}

// keySuffix reads what follows the prefix of a key.
func (d *decoder) keySuffix(attr, prefix string) string {
	suffix, ok := strings.CutPrefix(d.str(attr), prefix)
	if !ok {
		d.fail("%s does not start with %q", attr, prefix)
	}
	return suffix
}

// user reads the user whose partition of the links table an item is in.
func (d *decoder) user() *commonpb.UserId {
	id := d.keyID(attrPK, userPKPrefix)
	return &commonpb.UserId{Value: id[:]}
}

// nested returns a decoder of a map, whose findings the caller adopts.
func (d *decoder) nested(av types.AttributeValue) *decoder {
	m, ok := av.(*types.AttributeValueMemberM)
	if !ok {
		return &decoder{err: fmt.Errorf("expected a map, got %T", av)}
	}
	return &decoder{item: m.Value}
}

func userPK(userID *commonpb.UserId) string {
	return userPKPrefix + hex.EncodeToString(userID.GetValue())
}

func avS(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func avB(v []byte) types.AttributeValue { return &types.AttributeValueMemberB{Value: v} }
func avInt(v int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(v, 10)}
}
func avUint(v uint64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatUint(v, 10)}
}
func avTime(t time.Time) types.AttributeValue { return avInt(t.UnixNano()) }
