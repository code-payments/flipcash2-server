//go:build integration

package dynamodb

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go/middleware"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/bank/plaid/tests"
	"github.com/code-payments/flipcash2-server/model"
)

const (
	linksTable       = "bank_links_test"
	connectionsTable = "bank_connections_test"
)

func TestBankPlaid_DynamoDBStore(t *testing.T) {
	testStore := newTestStore(t)
	teardown := func() {
		testStore.reset()
	}
	tests.RunStoreTests(t, testStore, teardown)
}

// TestBankPlaid_DynamoDBCreateTables checks that provisioning can be repeated,
// and that answered attempts are set to expire.
func TestBankPlaid_DynamoDBCreateTables(t *testing.T) {
	ctx := context.Background()
	for range 2 {
		require.NoError(t, CreateTables(ctx, testEnv.Client, linksTable, connectionsTable))
	}
	ttl, err := testEnv.Client.DescribeTimeToLive(ctx, &dynamodb.DescribeTimeToLiveInput{TableName: aws.String(linksTable)})
	require.NoError(t, err)
	require.Equal(t, types.TimeToLiveStatusEnabled, ttl.TimeToLiveDescription.TimeToLiveStatus)
	require.Equal(t, attrExpiresAt, aws.ToString(ttl.TimeToLiveDescription.AttributeName))
}

// TestBankPlaid_DynamoDBAttemptExpiry checks that an attempt is set to be
// forgotten only once it is answered, AttemptRetention after that. Expiring
// one still unanswered would lose the record that its connection is left over.
func TestBankPlaid_DynamoDBAttemptExpiry(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	user := model.MustGenerateUserID()
	answeredAt := time.Now().Add(time.Minute)

	requireExpiry := func(key bankplaid.IdempotencyKey, want *time.Time) {
		t.Helper()
		item, err := s.get(ctx, s.attemptKey(user, key))
		require.NoError(t, err)
		require.NotNil(t, item)
		if want == nil {
			require.NotContains(t, item, attrExpiresAt)
			require.NotContains(t, item, attrAnswer)
			return
		}
		require.Equal(t, &types.AttributeValueMemberN{
			Value: strconv.FormatInt(want.Add(bankplaid.AttemptRetention).Unix(), 10),
		}, item[attrExpiresAt])
	}

	linked, refused, never := mustClaim(t, s, user), mustClaim(t, s, user), bankplaid.IdempotencyKey(uuid.New())
	requireExpiry(linked.Attempt, nil)
	requireExpiry(refused.Attempt, nil)

	_, err := s.CompleteLink(ctx, completionOf(linked, "ins_1"), answeredAt)
	require.NoError(t, err)
	requireExpiry(linked.Attempt, &answeredAt)
	_, err = s.RefuseAttempt(ctx, user, refused.Attempt, bankplaid.AnswerDenied, answeredAt)
	require.NoError(t, err)
	requireExpiry(refused.Attempt, &answeredAt)
	_, err = s.RefuseAttempt(ctx, user, never, bankplaid.AnswerDenied, answeredAt)
	require.NoError(t, err)
	requireExpiry(never, &answeredAt)
}

// TestBankPlaid_DynamoDBCleanupAttributes checks that a connection carries the
// attributes of the cleanup index exactly while it is pending or removing.
func TestBankPlaid_DynamoDBCleanupAttributes(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	user := model.MustGenerateUserID()

	requireQueued := func(itemID string, want bool) {
		t.Helper()
		item, err := s.get(ctx, s.connectionKey(itemID))
		require.NoError(t, err)
		require.NotNil(t, item)
		for _, attr := range []string{attrCleanupQueue, attrCleanupDueAt} {
			if want {
				require.Contains(t, item, attr)
			} else {
				require.NotContains(t, item, attr)
			}
		}
	}

	first, second := mustClaim(t, s, user), mustClaim(t, s, user)
	requireQueued(first.ItemID, true)
	_, err := s.CompleteLink(ctx, completionOf(first, "ins_1"), time.Now())
	require.NoError(t, err)
	requireQueued(first.ItemID, false)
	_, err = s.CompleteLink(ctx, completionOf(second, "ins_1"), time.Now())
	require.NoError(t, err)
	requireQueued(first.ItemID, true)
	requireQueued(second.ItemID, false)
}

// TestBankPlaid_DynamoDBLinkedWhileCompleting checks the decisions a
// CompleteLink takes again when the write it read for is lost. DynamoDB Local
// serializes transactions, so the other write is made as the transaction is
// sent.
func TestBankPlaid_DynamoDBLinkedWhileCompleting(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)

	for name, tc := range map[string]struct {
		linked int
		// meanwhile is what lands between the read and the write.
		meanwhile func(t *testing.T, user *commonpb.UserId, completing *bankplaid.Connection)
		check     func(t *testing.T, completed *bankplaid.CompletedLink, err error)
		links     int
	}{
		// The last place goes to the same bank, so the link is carried over:
		// what counts is that the bank is linked, not that the limit is met.
		"same bank takes the last place": {
			linked: bankplaid.MaxBankLinks - 1,
			meanwhile: func(t *testing.T, user *commonpb.UserId, completing *bankplaid.Connection) {
				earlier := mustClaimAt(t, direct, user, completing.ClaimedAt.Add(-time.Second))
				_, err := direct.CompleteLink(ctx, completionOf(earlier, "ins_same"), time.Now())
				require.NoError(t, err)
			},
			check: func(t *testing.T, completed *bankplaid.CompletedLink, err error) {
				require.NoError(t, err)
				require.NotNil(t, completed.Replaced)
			},
			links: bankplaid.MaxBankLinks,
		},
		"a later connection is linked at the bank": {
			meanwhile: func(t *testing.T, user *commonpb.UserId, completing *bankplaid.Connection) {
				later := mustClaimAt(t, direct, user, completing.ClaimedAt.Add(time.Second))
				_, err := direct.CompleteLink(ctx, completionOf(later, "ins_same"), time.Now())
				require.NoError(t, err)
			},
			check: func(t *testing.T, _ *bankplaid.CompletedLink, err error) {
				require.ErrorIs(t, err, bankplaid.ErrSuperseded)
			},
			links: 1,
		},
		"another bank takes the last place": {
			linked: bankplaid.MaxBankLinks - 1,
			meanwhile: func(t *testing.T, user *commonpb.UserId, _ *bankplaid.Connection) {
				_, err := direct.CompleteLink(ctx, completionOf(mustClaim(t, direct, user), "ins_other"), time.Now())
				require.NoError(t, err)
			},
			check: func(t *testing.T, _ *bankplaid.CompletedLink, err error) {
				require.ErrorIs(t, err, bankplaid.ErrLimitReached)
			},
			links: bankplaid.MaxBankLinks,
		},
		"the attempt is refused": {
			meanwhile: func(t *testing.T, user *commonpb.UserId, completing *bankplaid.Connection) {
				_, err := direct.RefuseAttempt(ctx, user, completing.Attempt, bankplaid.AnswerDenied, time.Now())
				require.NoError(t, err)
			},
			check: func(t *testing.T, _ *bankplaid.CompletedLink, err error) {
				require.ErrorIs(t, err, bankplaid.ErrAttemptAnswered)
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			user := model.MustGenerateUserID()
			for i := range tc.linked {
				_, err := direct.CompleteLink(ctx, completionOf(mustClaim(t, direct, user), "ins_"+strconv.Itoa(i)), time.Now())
				require.NoError(t, err)
			}
			completing := mustClaim(t, direct, user)

			s, ran := newRacedStore[*dynamodb.TransactWriteItemsInput](func() { tc.meanwhile(t, user, completing) })
			completed, err := s.CompleteLink(ctx, completionOf(completing, "ins_same"), time.Now())
			require.True(t, ran())
			tc.check(t, completed, err)
			usage, err := direct.GetUsage(ctx, user)
			require.NoError(t, err)
			require.Equal(t, tc.links, usage.LinkCount)
		})
	}
}

// TestBankPlaid_DynamoDBLinkedWhileRecording checks that a read of a
// connection does not land on what its bank's link has become as the read is
// recorded: the link carried over to another connection, or another link made
// after the first was removed, which is at the same version as that one was.
func TestBankPlaid_DynamoDBLinkedWhileRecording(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)

	for _, removed := range []bool{false, true} {
		t.Run("removed "+strconv.FormatBool(removed), func(t *testing.T) {
			user := model.MustGenerateUserID()
			first := mustLink(t, direct, user, "ins_1")
			var second *bankplaid.BankLink
			s, ran := newRacedStore[*dynamodb.PutItemInput](func() {
				if removed {
					_, err := direct.RemoveLink(ctx, user, first.ID, first.ItemID)
					require.NoError(t, err)
				}
				second = mustLink(t, direct, user, "ins_1")
			})
			got, _, err := s.RecordRead(ctx, user, first.ID, &bankplaid.LinkRead{
				ItemID: first.ItemID, StartedAt: time.Now().Add(time.Hour), Unreachable: true,
			})
			require.True(t, ran())
			if removed {
				require.Equal(t, first.Version, second.Version)
				require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
			} else {
				require.NoError(t, err)
				require.Equal(t, second.ItemID, got.ItemID)
				require.False(t, got.Unreachable)
			}

			stored, err := direct.GetLink(ctx, user, second.ID)
			require.NoError(t, err)
			require.Equal(t, second.ItemID, stored.ItemID)
			require.Equal(t, second.Version, stored.Version)
			require.False(t, stored.Unreachable)
		})
	}
}

// TestBankPlaid_DynamoDBCarriedOverWhileRemoving checks that a link carried
// over between RemoveLink's two reads is reported as changed. The second read
// then finds the connection named no longer linked, which is not a fault.
func TestBankPlaid_DynamoDBCarriedOverWhileRemoving(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)
	user := model.MustGenerateUserID()
	first := mustLink(t, direct, user, "ins_1")

	var second *bankplaid.BankLink
	s, ran := newRacedStore[*dynamodb.TransactGetItemsInput](func() { second = mustLink(t, direct, user, "ins_1") })
	removed, err := s.RemoveLink(ctx, user, first.ID, first.ItemID)
	require.True(t, ran())
	require.ErrorIs(t, err, bankplaid.ErrLinkChanged)
	require.False(t, removed)
	stored, err := direct.GetLink(ctx, user, first.ID)
	require.NoError(t, err)
	require.Equal(t, second.ItemID, stored.ItemID)
}

// TestBankPlaid_DynamoDBAnsweredWhileRefusing checks that an attempt answered
// between RefuseAttempt's two reads is returned with the answer it was given,
// and with nothing to disconnect.
func TestBankPlaid_DynamoDBAnsweredWhileRefusing(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)

	for want, answer := range map[bankplaid.Answer]func(t *testing.T, c *bankplaid.Connection){
		bankplaid.AnswerOK: func(t *testing.T, c *bankplaid.Connection) {
			_, err := direct.CompleteLink(ctx, completionOf(c, "ins_1"), time.Now())
			require.NoError(t, err)
		},
		bankplaid.AnswerKYCRequired: func(t *testing.T, c *bankplaid.Connection) {
			_, err := direct.RefuseAttempt(ctx, c.UserID, c.Attempt, bankplaid.AnswerKYCRequired, time.Now())
			require.NoError(t, err)
		},
	} {
		t.Run(string(want), func(t *testing.T) {
			c := mustClaim(t, direct, model.MustGenerateUserID())
			s, ran := newRacedStore[*dynamodb.TransactGetItemsInput](func() { answer(t, c) })
			got, err := s.RefuseAttempt(ctx, c.UserID, c.Attempt, bankplaid.AnswerDenied, time.Now())
			require.True(t, ran())
			require.NoError(t, err)
			require.Equal(t, want, got.Attempt.Answer)
			require.Nil(t, got.Removing)
			stored, err := direct.GetAttempt(ctx, c.UserID, c.Attempt)
			require.NoError(t, err)
			require.Equal(t, want, stored.Answer)
		})
	}
}

// TestBankPlaid_DynamoDBClaimedWhileInConflict checks that a connection
// another attempt claims just as it is recorded as one to remove stays that
// attempt's, and is not given back as one to disconnect.
func TestBankPlaid_DynamoDBClaimedWhileInConflict(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)
	user := model.MustGenerateUserID()
	claim := claimOf(user)
	_, err := direct.RefuseAttempt(ctx, user, claim.Attempt, bankplaid.AnswerDenied, time.Now())
	require.NoError(t, err)

	// The first write finds the attempt answered, and the second is the one
	// that records the connection as one to remove.
	other := claimOf(user)
	other.ItemID = claim.ItemID
	var writes atomic.Int64
	s := newInterceptedStore(func(input any) error {
		if _, ok := input.(*dynamodb.TransactWriteItemsInput); ok && writes.Add(1) == 2 {
			_, err := direct.ClaimConnection(ctx, other, time.Now())
			require.NoError(t, err)
		}
		return nil
	})
	_, err = s.ClaimConnection(ctx, claim, time.Now())
	require.GreaterOrEqual(t, writes.Load(), int64(2))
	require.ErrorIs(t, err, bankplaid.ErrConnectionClaimed)
	stored, err := direct.GetConnection(ctx, claim.ItemID)
	require.NoError(t, err)
	require.Equal(t, bankplaid.ConnectionPending, stored.State)
	require.Equal(t, other.Attempt, stored.Attempt)
}

// TestBankPlaid_DynamoDBClaimedWhileClaiming checks that a connection claimed
// just as another of the user's is counts as well as that one, whether or not
// its attempt can take it on.
func TestBankPlaid_DynamoDBClaimedWhileClaiming(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)
	for _, answered := range []bool{false, true} {
		for nth := int64(1); nth <= 2; nth++ {
			user := model.MustGenerateUserID()
			claim := claimOf(user)
			if answered {
				_, err := direct.RefuseAttempt(ctx, user, claim.Attempt, bankplaid.AnswerDenied, time.Now())
				require.NoError(t, err)
			} else if nth == 2 {
				continue // it takes one write
			}
			var writes atomic.Int64
			s := newInterceptedStore(func(input any) error {
				if _, ok := input.(*dynamodb.TransactWriteItemsInput); ok && writes.Add(1) == nth {
					mustClaim(t, direct, user)
				}
				return nil
			})
			_, err := s.ClaimConnection(ctx, claim, time.Now())
			if answered {
				require.ErrorIs(t, err, bankplaid.ErrAttemptConflict)
			} else {
				require.NoError(t, err)
			}
			require.Greater(t, writes.Load(), nth)
			usage, err := direct.GetUsage(ctx, user)
			require.NoError(t, err)
			require.Len(t, usage.RecentLinks, 2)
		}
	}
}

// TestBankPlaid_DynamoDBClaimAfterForgotten checks that claiming a connection
// again for an attempt that has been forgotten, as TTL does to an answered one,
// is ErrConnectionClaimed, there being no attempt to go on with. Where the key
// has been answered anew since, it still is for a connection a link runs on,
// since ErrAttemptConflict would have the caller disconnect it.
func TestBankPlaid_DynamoDBClaimAfterForgotten(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	user := model.MustGenerateUserID()

	linked, refused := mustClaim(t, s, user), mustClaim(t, s, user)
	_, err := s.CompleteLink(ctx, completionOf(linked, "ins_1"), time.Now())
	require.NoError(t, err)
	_, err = s.RefuseAttempt(ctx, user, refused.Attempt, bankplaid.AnswerDenied, time.Now())
	require.NoError(t, err)

	for _, c := range []*bankplaid.Connection{linked, refused} {
		before, err := s.GetConnection(ctx, c.ItemID)
		require.NoError(t, err)
		claim := &bankplaid.ConnectionClaim{UserID: user, Attempt: c.Attempt, ItemID: c.ItemID, AccessToken: c.AccessToken}
		_, err = s.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName: aws.String(linksTable),
			Key:       s.attemptKey(user, c.Attempt).key,
		})
		require.NoError(t, err)
		_, err = s.ClaimConnection(ctx, claim, time.Now())
		require.ErrorIs(t, err, bankplaid.ErrConnectionClaimed)
		_, err = s.GetAttempt(ctx, user, c.Attempt)
		require.ErrorIs(t, err, bankplaid.ErrAttemptNotFound)

		// The key answered again, with no connection.
		_, err = s.RefuseAttempt(ctx, user, c.Attempt, bankplaid.AnswerInvalidPublicToken, time.Now())
		require.NoError(t, err)
		_, err = s.ClaimConnection(ctx, claim, time.Now())
		if before.State == bankplaid.ConnectionLinked {
			require.ErrorIs(t, err, bankplaid.ErrConnectionClaimed)
		} else {
			require.ErrorIs(t, err, bankplaid.ErrAttemptConflict)
		}
		after, err := s.GetConnection(ctx, c.ItemID)
		require.NoError(t, err)
		require.Equal(t, before, after)
	}
}

// TestBankPlaid_DynamoDBThrottled checks that a transaction cancelled for
// anything but a condition or a conflict is an error for the caller, and is
// not tried again as one that lost to another write.
func TestBankPlaid_DynamoDBThrottled(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)
	user := model.MustGenerateUserID()
	pending := mustClaim(t, direct, user)

	var sent atomic.Int64
	throttled := func(n int) error {
		sent.Add(1)
		return cancelledTransactionFor(n, "ThrottlingError")
	}
	writes := newInterceptedStore(func(input any) error {
		if input, ok := input.(*dynamodb.TransactWriteItemsInput); ok {
			return throttled(len(input.TransactItems))
		}
		return nil
	})
	reads := newInterceptedStore(func(input any) error {
		if input, ok := input.(*dynamodb.TransactGetItemsInput); ok {
			return throttled(len(input.TransactItems))
		}
		return nil
	})

	before := dump(t)
	for name, write := range map[string]func() error{
		"write": func() error {
			_, err := writes.ClaimConnection(ctx, claimOf(user), time.Now())
			return err
		},
		"read": func() error {
			_, err := reads.CompleteLink(ctx, completionOf(pending, "ins_1"), time.Now())
			return err
		},
	} {
		sent.Store(0)
		err := write()
		var cancelled *types.TransactionCanceledException
		require.ErrorAs(t, err, &cancelled, name)
		require.NotErrorIs(t, err, errLostRace, name)
		require.Equal(t, int64(1), sent.Load(), name)
	}
	require.Equal(t, before, dump(t))
}

// TestBankPlaid_DynamoDBReadsAreConsistent checks that every read the store
// makes but the cleanup listing, which an index serves, is strongly
// consistent. DynamoDB Local answers the others so too, so what is checked is
// what is asked for.
func TestBankPlaid_DynamoDBReadsAreConsistent(t *testing.T) {
	ctx := context.Background()
	newTestStore(t)
	user := model.MustGenerateUserID()

	var gets, queries atomic.Int64
	s := newInterceptedStore(func(input any) error {
		switch input := input.(type) {
		case *dynamodb.GetItemInput:
			gets.Add(1)
			require.True(t, aws.ToBool(input.ConsistentRead), "%v", input.Key)
		case *dynamodb.QueryInput:
			queries.Add(1)
			require.Nil(t, input.IndexName)
			require.Equal(t, linksTable, aws.ToString(input.TableName))
			require.True(t, aws.ToBool(input.ConsistentRead))
		case *dynamodb.BatchGetItemInput, *dynamodb.ScanInput:
			t.Errorf("a %T, which this test does not look at", input)
		}
		return nil
	})
	asked := func(n *atomic.Int64, read func() error) {
		t.Helper()
		n.Store(0)
		require.NoError(t, read())
		require.Positive(t, n.Load())
	}

	claim := claimOf(user)
	connection, err := s.ClaimConnection(ctx, claim, time.Now())
	require.NoError(t, err)
	asked(&gets, func() error { _, err := s.GetAttempt(ctx, user, claim.Attempt); return err })
	asked(&gets, func() error { _, err := s.GetConnection(ctx, claim.ItemID); return err })
	var link *bankplaid.BankLink
	asked(&gets, func() error {
		completed, err := s.CompleteLink(ctx, completionOf(connection, "ins_1"), time.Now())
		if err == nil {
			link = completed.Link
		}
		return err
	})
	asked(&gets, func() error { _, err := s.GetUsage(ctx, user); return err })
	asked(&gets, func() error {
		_, err := s.RefuseAttempt(ctx, user, claimOf(user).Attempt, bankplaid.AnswerNoEligibleAccounts, time.Now())
		return err
	})
	asked(&queries, func() error { _, err := s.GetLinks(ctx, user); return err })
	asked(&queries, func() error { _, err := s.GetLink(ctx, user, link.ID); return err })
	asked(&queries, func() error {
		_, _, err := s.RecordRead(ctx, user, link.ID, &bankplaid.LinkRead{ItemID: link.ItemID, StartedAt: time.Now().Add(time.Hour)})
		return err
	})
	asked(&queries, func() error {
		_, _, err := s.RecordDisconnect(ctx, user, link.ID, link.ItemID, time.Now().Add(time.Hour))
		return err
	})
	asked(&queries, func() error { _, _, err := s.ClearDisconnect(ctx, user, link.ID, link.ItemID); return err })
	asked(&queries, func() error { _, err := s.RemoveLink(ctx, user, link.ID, link.ItemID); return err })
}

// TestBankPlaid_DynamoDBConflicts checks that every write is tried again when
// it, or the snapshot it is decided from, loses to a concurrent transaction on
// one of its items, and that one which keeps losing fails, saying so, with
// nothing written. DynamoDB Local serializes transactions, so the conflicts
// are injected into the client the store sends through.
func TestBankPlaid_DynamoDBConflicts(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)

	// conflicts is how many of the next reads and writes that a transaction
	// can get in the way of do fail.
	var conflicts atomic.Int64
	s := newInterceptedStore(func(input any) error {
		var err error
		switch input := input.(type) {
		case *dynamodb.TransactWriteItemsInput:
			err = cancelledTransaction(len(input.TransactItems))
		case *dynamodb.TransactGetItemsInput:
			err = cancelledTransaction(len(input.TransactItems))
		case *dynamodb.PutItemInput, *dynamodb.DeleteItemInput, *dynamodb.UpdateItemInput:
			err = &types.TransactionConflictException{}
		default:
			return nil
		}
		if conflicts.Add(-1) < 0 {
			conflicts.Store(0)
			return nil
		}
		return err
	})

	now := time.Now()
	user := model.MustGenerateUserID()
	pending := mustClaim(t, direct, user)
	toLink := mustClaim(t, direct, user)
	toRefuse := mustClaim(t, direct, user)
	linked, err := direct.CompleteLink(ctx, completionOf(mustClaim(t, direct, user), "ins_1"), now)
	require.NoError(t, err)
	removing := mustClaim(t, direct, user)
	_, err = direct.RefuseAttempt(ctx, user, removing.Attempt, bankplaid.AnswerDenied, now)
	require.NoError(t, err)
	toClaim := claimOf(user)

	before := dump(t)
	conflicts.Store(1 << 30)
	_, err = s.ClaimConnection(ctx, toClaim, now)
	require.ErrorIs(t, err, errLostRace)
	require.ErrorContains(t, err, "exhausted retries")
	require.Equal(t, before, dump(t))

	for _, tc := range []struct {
		name  string
		write func() error
	}{
		{"claim", func() error {
			_, err := s.ClaimConnection(ctx, toClaim, now)
			return err
		}},
		{"complete", func() error {
			_, err := s.CompleteLink(ctx, completionOf(toLink, "ins_2"), now)
			return err
		}},
		{"refuse", func() error {
			_, err := s.RefuseAttempt(ctx, user, toRefuse.Attempt, bankplaid.AnswerNoEligibleAccounts, now)
			return err
		}},
		{"record", func() error {
			_, _, err := s.RecordRead(ctx, user, linked.Link.ID, &bankplaid.LinkRead{ItemID: linked.Link.ItemID, StartedAt: now.Add(time.Minute)})
			return err
		}},
		{"announce disconnect", func() error {
			_, _, err := s.RecordDisconnect(ctx, user, linked.Link.ID, linked.Link.ItemID, now.Add(time.Hour))
			return err
		}},
		{"clear disconnect", func() error {
			_, _, err := s.ClearDisconnect(ctx, user, linked.Link.ID, linked.Link.ItemID)
			return err
		}},
		{"remove", func() error {
			_, err := s.RemoveLink(ctx, user, linked.Link.ID, linked.Link.ItemID)
			return err
		}},
		{"claim for cleanup", func() error {
			_, err := s.ClaimForCleanup(ctx, removing.ItemID, now, now.Add(time.Hour))
			return err
		}},
		{"delete", func() error { return s.DeleteConnection(ctx, removing.ItemID) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := dump(t)
			conflicts.Store(3)
			require.NoError(t, tc.write())
			require.Zero(t, conflicts.Load())
			require.NotEqual(t, before, dump(t))
		})
	}

	// A context that ends stops the tries.
	conflicts.Store(1 << 30)
	ctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	_, err = s.RefuseAttempt(ctx, user, pending.Attempt, bankplaid.AnswerDenied, now)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// TestBankPlaid_DynamoDBInconsistentRecords checks that records that disagree,
// as no write of the store leaves them, fail the writes that rest on them at
// once, rather than being tried until the tries run out.
func TestBankPlaid_DynamoDBInconsistentRecords(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)
	user := model.MustGenerateUserID()
	now := time.Now()

	var transactions atomic.Int64
	s := newInterceptedStore(func(input any) error {
		if _, ok := input.(*dynamodb.TransactWriteItemsInput); ok {
			transactions.Add(1)
		}
		return nil
	})
	lose := func(itemID string) {
		_, err := testEnv.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName: aws.String(connectionsTable),
			Key:       direct.connectionKey(itemID).key,
		})
		require.NoError(t, err)
	}

	orphaned := mustClaim(t, direct, user)
	lose(orphaned.ItemID)
	linked, err := direct.CompleteLink(ctx, completionOf(mustClaim(t, direct, user), "ins_1"), now)
	require.NoError(t, err)
	lose(linked.Link.ItemID)
	again := mustClaim(t, direct, user)

	before := dump(t)
	for name, write := range map[string]func() error{
		"claim": func() error {
			_, err := s.ClaimConnection(ctx, &bankplaid.ConnectionClaim{
				UserID: user, Attempt: orphaned.Attempt, ItemID: orphaned.ItemID, AccessToken: []byte("token"),
			}, now)
			return err
		},
		"complete": func() error {
			_, err := s.CompleteLink(ctx, completionOf(orphaned, "ins_2"), now)
			return err
		},
		"refuse": func() error {
			_, err := s.RefuseAttempt(ctx, user, orphaned.Attempt, bankplaid.AnswerDenied, now)
			return err
		},
		"carry over": func() error {
			_, err := s.CompleteLink(ctx, completionOf(again, "ins_1"), now)
			return err
		},
		"remove": func() error {
			_, err := s.RemoveLink(ctx, user, linked.Link.ID, linked.Link.ItemID)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			transactions.Store(0)
			require.ErrorContains(t, write(), "inconsistent bank link records")
			require.LessOrEqual(t, transactions.Load(), int64(1))
			require.Equal(t, before, dump(t))
		})
	}
}

// newTestStore provisions the tables and returns a store on them, which is
// reset when the test ends.
func newTestStore(t *testing.T) *store {
	t.Helper()
	require.NoError(t, CreateTables(context.Background(), testEnv.Client, linksTable, connectionsTable))
	s := NewInDynamoDB(testEnv.Client, linksTable, connectionsTable).(*store)
	t.Cleanup(s.reset)
	return s
}

// newInterceptedStore returns a store on the same tables that hands the input
// of each request to intercept before sending it: a nil return sends it, and
// any other error is returned in its place, unsent.
func newInterceptedStore(intercept func(input any) error) bankplaid.Store {
	client := dynamodb.New(testEnv.Client.Options(), func(o *dynamodb.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			return stack.Initialize.Add(middleware.InitializeMiddlewareFunc("intercept", func(ctx context.Context, in middleware.InitializeInput, next middleware.InitializeHandler) (middleware.InitializeOutput, middleware.Metadata, error) {
				if err := intercept(in.Parameters); err != nil {
					return middleware.InitializeOutput{}, middleware.Metadata{}, err
				}
				return next.HandleInitialize(ctx, in)
			}), middleware.Before)
		})
	})
	return NewInDynamoDB(client, linksTable, connectionsTable)
}

// newRacedStore returns a store on the same tables that runs meanwhile as the
// first of its requests whose input is a T is sent, ahead of it, and what
// reports whether it did.
func newRacedStore[T any](meanwhile func()) (bankplaid.Store, func() bool) {
	var ran atomic.Bool
	s := newInterceptedStore(func(input any) error {
		if _, ok := input.(T); ok && ran.CompareAndSwap(false, true) {
			meanwhile()
		}
		return nil
	})
	return s, ran.Load
}

// cancelledTransaction is the cancellation DynamoDB returns for a transaction
// of n items whose last one another transaction held.
func cancelledTransaction(n int) error { return cancelledTransactionFor(n, codeTransactionConflict) }

// cancelledTransactionFor is the cancellation of a transaction of n items for
// what code says of the last one.
func cancelledTransactionFor(n int, code string) error {
	reasons := make([]types.CancellationReason, n)
	for i := range reasons {
		reasons[i].Code = aws.String("None")
	}
	reasons[n-1].Code = aws.String(code)
	return &types.TransactionCanceledException{CancellationReasons: reasons}
}

// dump returns every item of both tables, by key.
func dump(t *testing.T) map[string]map[string]types.AttributeValue {
	t.Helper()
	out := make(map[string]map[string]types.AttributeValue)
	for _, table := range []string{linksTable, connectionsTable} {
		pages := dynamodb.NewScanPaginator(testEnv.Client, &dynamodb.ScanInput{
			TableName:      aws.String(table),
			ConsistentRead: aws.Bool(true),
		})
		for pages.HasMorePages() {
			page, err := pages.NextPage(context.Background())
			require.NoError(t, err)
			for _, item := range page.Items {
				key := item[attrPK].(*types.AttributeValueMemberS).Value
				if sk, ok := item[attrSK].(*types.AttributeValueMemberS); ok {
					key += " " + sk.Value
				}
				out[key] = item
			}
		}
	}
	return out
}

// claimOf is a claim of a new connection for a new attempt of the user's.
func claimOf(user *commonpb.UserId) *bankplaid.ConnectionClaim {
	return &bankplaid.ConnectionClaim{
		UserID:      user,
		Attempt:     bankplaid.IdempotencyKey(uuid.New()),
		ItemID:      "item-" + uuid.NewString(),
		AccessToken: bankplaid.EncryptedToken("encrypted-" + uuid.NewString()),
	}
}

func mustClaim(t *testing.T, s *store, user *commonpb.UserId) *bankplaid.Connection {
	t.Helper()
	return mustClaimAt(t, s, user, time.Now())
}

func mustClaimAt(t *testing.T, s *store, user *commonpb.UserId, now time.Time) *bankplaid.Connection {
	t.Helper()
	connection, err := s.ClaimConnection(context.Background(), claimOf(user), now)
	require.NoError(t, err)
	return connection
}

// mustLink claims a connection and links it at the bank.
func mustLink(t *testing.T, s *store, user *commonpb.UserId, institutionID string) *bankplaid.BankLink {
	t.Helper()
	completed, err := s.CompleteLink(context.Background(), completionOf(mustClaim(t, s, user), institutionID), time.Now())
	require.NoError(t, err)
	return completed.Link
}

// completionOf links the connection at the bank, with one account.
func completionOf(c *bankplaid.Connection, institutionID string) *bankplaid.LinkCompletion {
	return &bankplaid.LinkCompletion{
		UserID:          c.UserID,
		Attempt:         c.Attempt,
		InstitutionID:   institutionID,
		InstitutionName: "Bank",
		Accounts: []bankplaid.SharedAccount{{
			PlaidAccountID: "account-" + uuid.NewString(),
			Name:           "Plaid Checking",
			Mask:           "0000",
			Type:           bankplaid.AccountTypeChecking,
		}},
		ReadAt: time.Now(),
	}
}

// TestBankPlaid_DynamoDBUnreadableConnection checks that a connection due for
// cleanup that cannot be read does not hide the ones behind it, nor take up the
// room of one, and is named.
func TestBankPlaid_DynamoDBUnreadableConnection(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	user := model.MustGenerateUserID()

	var connections []*bankplaid.Connection
	for range 4 {
		connections = append(connections, mustClaim(t, s, user))
	}
	for _, damaged := range []int{0, 2} {
		_, err := testEnv.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:        aws.String(connectionsTable),
			Key:              s.connectionKey(connections[damaged].ItemID).key,
			UpdateExpression: aws.String("REMOVE " + attrClaimedAt),
		})
		require.NoError(t, err)
	}

	asOf := time.Now().Add(2 * bankplaid.PendingCleanupDelay)
	for limit, want := range map[int][]string{
		1:  {connections[1].ItemID},
		2:  {connections[1].ItemID, connections[3].ItemID},
		10: {connections[1].ItemID, connections[3].ItemID},
	} {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			due, err := s.GetConnectionsDueForCleanup(ctx, asOf, limit)
			require.ErrorContains(c, err, connections[0].ItemID)
			if limit > 1 {
				require.ErrorContains(c, err, connections[2].ItemID)
			}
			var got []string
			for _, connection := range due {
				got = append(got, connection.ItemID)
			}
			require.Equal(c, want, got)
		}, 5*time.Second, 20*time.Millisecond, "limit %d", limit)
	}
	_, err := s.GetConnection(ctx, connections[0].ItemID)
	require.ErrorContains(t, err, connections[0].ItemID)
}
