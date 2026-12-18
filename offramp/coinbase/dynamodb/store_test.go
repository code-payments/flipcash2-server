//go:build integration

package dynamodb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go/middleware"
	"github.com/google/uuid"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/offramp/coinbase"
	"github.com/code-payments/flipcash2-server/offramp/coinbase/tests"
)

const testTable = "offramp_coinbase_test"

func TestOfframpCoinbase_DynamoDBStore(t *testing.T) {
	testStore := newTestStore(t)
	teardown := func() {
		testStore.reset()
	}
	tests.RunStoreTests(t, testStore, teardown)
}

// TestOfframpCoinbase_DynamoDBCreateTables checks that provisioning can be
// repeated, and makes the due queue's index with the table.
func TestOfframpCoinbase_DynamoDBCreateTables(t *testing.T) {
	ctx := context.Background()
	for range 2 {
		require.NoError(t, CreateTables(ctx, testEnv.Client, testTable))
	}
	out, err := testEnv.Client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(testTable)})
	require.NoError(t, err)
	require.Len(t, out.Table.GlobalSecondaryIndexes, 1)
	index := out.Table.GlobalSecondaryIndexes[0]
	require.Equal(t, dueIndex, aws.ToString(index.IndexName))
	require.Equal(t, []types.KeySchemaElement{
		{AttributeName: aws.String(attrDueQueue), KeyType: types.KeyTypeHash},
		{AttributeName: aws.String(attrDueAt), KeyType: types.KeyTypeRange},
	}, index.KeySchema)
	require.Equal(t, types.ProjectionTypeAll, index.Projection.ProjectionType)
	require.Equal(t, types.IndexStatusActive, index.IndexStatus)
}

// TestOfframpCoinbase_DynamoDBDueAttributes checks that a bank account or
// payout carries the attributes of the due queue's index exactly while it is
// due, and that no other item ever does.
func TestOfframpCoinbase_DynamoDBDueAttributes(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	user := model.MustGenerateUserID()
	now := time.Now()

	requireIndexHygiene := func() {
		t.Helper()
		for key, item := range dump(t) {
			_, queued := item[attrDueQueue]
			_, timed := item[attrDueAt]
			require.Equal(t, queued, timed, key)
			sk := item[attrSK].(*types.AttributeValueMemberS).Value
			switch {
			case strings.HasPrefix(sk, accountSKPrefix):
				if queued {
					require.Equal(t, avS(queueAccount), item[attrDueQueue], key)
				}
			case strings.HasPrefix(sk, payoutSKPrefix):
				if queued {
					require.Equal(t, avS(queuePayout), item[attrDueQueue], key)
				}
			default:
				require.False(t, queued, key)
			}
		}
	}
	requireQueued := func(itemKey map[string]types.AttributeValue, want bool) {
		t.Helper()
		item, err := s.get(ctx, itemKey)
		require.NoError(t, err)
		require.NotNil(t, item)
		for _, attr := range []string{attrDueQueue, attrDueAt} {
			if want {
				require.Contains(t, item, attr)
			} else {
				require.NotContains(t, item, attr)
			}
		}
		requireIndexHygiene()
	}

	// Every kind of item there is.
	_, err := s.RecordAchAgreement(ctx, user, coinbase.AchAgreement{VersionID: "ach-2026-12", AgreedAt: now, IPAddress: "192.0.2.1", UserAgent: "Flipcash/1.0"})
	require.NoError(t, err)
	setUp(t, s, user)
	sweep, err := s.TakeSweep(ctx, now, now.Add(time.Minute))
	require.NoError(t, err)
	_, err = s.FinishSweep(ctx, sweep.Version, now)
	require.NoError(t, err)

	// A payout, under way and then paid, and then brought back by a nudge.
	p := mustCreate(t, s, user, now)
	requireQueued(payoutKey(user, p.ID), true)
	update := p.Clone()
	update.Status, update.DepositTransferID = coinbase.PayoutPaying, "transfer_"+uuid.NewString()
	update.WithdrawalTransferID, update.WithdrawalAttempt = "transfer_"+uuid.NewString(), 1
	p, err = s.UpdatePayout(ctx, update, now)
	require.NoError(t, err)
	requireQueued(payoutKey(user, p.ID), true)
	update = p.Clone()
	update.Status, update.BankAmountCents, update.DueAt = coinbase.PayoutPaid, aws.Uint64(10_000), nil
	p, err = s.UpdatePayout(ctx, update, now)
	require.NoError(t, err)
	requireQueued(payoutKey(user, p.ID), false)
	require.NoError(t, s.NudgePayout(ctx, user, p.ID, now))
	requireQueued(payoutKey(user, p.ID), true)
	canceled := mustCreate(t, s, user, now.Add(time.Millisecond))
	update = canceled.Clone()
	update.Status, update.DueAt = coinbase.PayoutCanceled, nil
	_, err = s.UpdatePayout(ctx, update, now)
	require.NoError(t, err)
	requireQueued(payoutKey(user, canceled.ID), false)

	// A bank account, being enabled, enabled, and nudged.
	id := bankplaid.AccountID(uuid.New())
	taken, err := s.TakeEnableLease(ctx, user, id, bankplaid.LinkID(uuid.New()), now, now.Add(time.Minute))
	require.NoError(t, err)
	requireQueued(accountKey(user, id), false)
	enabled, err := s.FinishEnable(ctx, user, id, taken.Version, &coinbase.EnableOutcome{
		PaymentMethodID: "paymentMethod_" + uuid.NewString(),
		ItemID:          "item" + uuid.NewString(),
		PlaidAccountID:  "acct_" + uuid.NewString(),
		Ach:             coinbase.AchVersion{VersionID: "ach-2026-12", AgreedAt: now},
	}, now)
	require.NoError(t, err)
	requireQueued(accountKey(user, id), false)
	require.NoError(t, s.NudgeBankAccount(ctx, user, id, now))
	requireQueued(accountKey(user, id), true)
	accountUpdate, err := s.GetBankAccount(ctx, user, id)
	require.NoError(t, err)
	accountUpdate.DueAt = nil
	_, err = s.UpdateBankAccount(ctx, accountUpdate, now)
	require.NoError(t, err)
	requireQueued(accountKey(user, id), false)
	require.Equal(t, enabled.Version, accountUpdate.Version)
}

// TestOfframpCoinbase_DynamoDBReadsAreConsistent checks that every read the
// store makes but the due listings, which an index serves, is strongly
// consistent. DynamoDB Local answers the others so too, so what is checked is
// what is asked for.
func TestOfframpCoinbase_DynamoDBReadsAreConsistent(t *testing.T) {
	ctx := context.Background()
	newTestStore(t)
	user := model.MustGenerateUserID()
	now := time.Now()

	var gets, queries, indexQueries atomic.Int64
	s := newInterceptedStore(func(input any) error {
		switch input := input.(type) {
		case *dynamodb.GetItemInput:
			gets.Add(1)
			require.True(t, aws.ToBool(input.ConsistentRead), "%v", input.Key)
		case *dynamodb.QueryInput:
			if input.IndexName != nil {
				indexQueries.Add(1)
				require.Equal(t, dueIndex, aws.ToString(input.IndexName))
				return nil
			}
			queries.Add(1)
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

	account := "account_" + uuid.NewString()
	asked(&gets, func() error {
		_, err := s.RecordAchAgreement(ctx, user, coinbase.AchAgreement{VersionID: "ach-2026-12", AgreedAt: now, IPAddress: "192.0.2.1", UserAgent: "Flipcash/1.0"})
		return err
	})
	_, err := s.SetCoinbaseAccount(ctx, user, account)
	require.NoError(t, err)
	addressID := "depositDestination_" + uuid.NewString()
	asked(&gets, func() error {
		_, err := s.SetDepositAddress(ctx, user, addressOf(user), addressID, false)
		return err
	})
	asked(&gets, func() error {
		_, err := s.MarkDepositAddressActive(ctx, user, addressOf(user), addressID)
		return err
	})
	asked(&gets, func() error { _, err := s.GetUser(ctx, user); return err })
	asked(&gets, func() error { _, err := s.GetUserByCoinbaseAccount(ctx, account); return err })
	asked(&queries, func() error { _, _, err := s.GetUserAndBankAccounts(ctx, user); return err })

	id, link := bankplaid.AccountID(uuid.New()), bankplaid.LinkID(uuid.New())
	var taken *coinbase.BankAccount
	asked(&gets, func() error {
		taken, err = s.TakeEnableLease(ctx, user, id, link, now, now.Add(time.Minute))
		return err
	})
	asked(&gets, func() error { _, err := s.ReleaseEnableLease(ctx, user, id, taken.Version, now); return err })
	taken, err = s.TakeEnableLease(ctx, user, id, link, now, now.Add(time.Minute))
	require.NoError(t, err)
	var enabled *coinbase.BankAccount
	asked(&gets, func() error {
		enabled, err = s.FinishEnable(ctx, user, id, taken.Version, &coinbase.EnableOutcome{
			PaymentMethodID: "paymentMethod_" + uuid.NewString(),
			ItemID:          "item" + uuid.NewString(),
			PlaidAccountID:  "acct_" + uuid.NewString(),
			Ach:             coinbase.AchVersion{VersionID: "ach-2026-12", AgreedAt: now},
		}, now)
		return err
	})
	asked(&gets, func() error { _, err := s.GetBankAccount(ctx, user, id); return err })
	asked(&gets, func() error {
		update := enabled.Clone()
		update.State = coinbase.BankAccountNeedsRepair
		update.DueAt = &now
		enabled, err = s.UpdateBankAccount(ctx, update, now)
		return err
	})
	asked(&gets, func() error { return s.NudgeBankAccount(ctx, user, id, now) })
	asked(&indexQueries, func() error {
		return eventuallyListed(func() (int, error) {
			due, err := s.GetBankAccountsDue(ctx, now, 10)
			return len(due), err
		})
	})

	p := newPayout(user, now)
	asked(&gets, func() error {
		// Only a lost write reads; one of a swap claimed already does.
		created, _, err := s.CreatePayout(ctx, p)
		if err != nil {
			return err
		}
		again := newPayout(user, now.Add(time.Millisecond))
		again.SwapID = p.SwapID
		_, _, err = s.CreatePayout(ctx, again)
		p = created
		return err
	})
	asked(&gets, func() error { _, err := s.GetPayout(ctx, user, p.ID); return err })
	asked(&gets, func() error { _, err := s.GetPayoutBySwap(ctx, p.SwapID); return err })
	withdrawal := "transfer_" + uuid.NewString()
	asked(&gets, func() error {
		update := p.Clone()
		update.Status, update.DepositTransferID = coinbase.PayoutPaying, "transfer_"+uuid.NewString()
		update.WithdrawalTransferID, update.WithdrawalAttempt = withdrawal, 1
		p, err = s.UpdatePayout(ctx, update, now)
		return err
	})
	asked(&gets, func() error { _, err := s.GetPayoutByTransfer(ctx, withdrawal); return err })
	asked(&queries, func() error { _, err := s.ListPayouts(ctx, user, nil, 10); return err })
	asked(&gets, func() error { return s.NudgePayout(ctx, user, p.ID, now) })
	asked(&indexQueries, func() error {
		return eventuallyListed(func() (int, error) {
			due, err := s.GetPayoutsDue(ctx, now, 10)
			return len(due), err
		})
	})

	var sweep *coinbase.Sweep
	asked(&gets, func() error { sweep, err = s.TakeSweep(ctx, now, now.Add(time.Minute)); return err })
	asked(&gets, func() error { _, err := s.FinishSweep(ctx, sweep.Version, now); return err })
	asked(&gets, func() error { _, err := s.GetSweep(ctx); return err })
}

// TestOfframpCoinbase_DynamoDBConflicts checks that every write is tried again
// when it, or the snapshot it is decided from, loses to a concurrent
// transaction on one of its items, and that one which keeps losing fails,
// saying so, with nothing written. DynamoDB Local serializes transactions, so
// the conflicts are injected into the client the store sends through.
func TestOfframpCoinbase_DynamoDBConflicts(t *testing.T) {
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
	id, link := bankplaid.AccountID(uuid.New()), bankplaid.LinkID(uuid.New())
	toDelete := bankplaid.AccountID(uuid.New())
	deleting, err := direct.TakeEnableLease(ctx, user, toDelete, link, now, now.Add(time.Minute))
	require.NoError(t, err)
	p := newPayout(user, now)

	before := dump(t)
	conflicts.Store(1 << 30)
	_, err = s.RecordAchAgreement(ctx, user, coinbase.AchAgreement{VersionID: "ach-2026-12", AgreedAt: now, IPAddress: "192.0.2.1", UserAgent: "Flipcash/1.0"})
	require.ErrorIs(t, err, errLostRace)
	require.ErrorContains(t, err, "exhausted retries")
	_, _, err = s.CreatePayout(ctx, p)
	require.ErrorIs(t, err, errLostRace)
	require.Equal(t, before, dump(t))

	var (
		account *coinbase.BankAccount
		sweep   *coinbase.Sweep
	)
	for _, tc := range []struct {
		name  string
		write func() error
	}{
		{"record ach agreement", func() error {
			_, err := s.RecordAchAgreement(ctx, user, coinbase.AchAgreement{VersionID: "ach-2026-12", AgreedAt: now, IPAddress: "192.0.2.1", UserAgent: "Flipcash/1.0"})
			return err
		}},
		{"set coinbase account", func() error {
			_, err := s.SetCoinbaseAccount(ctx, user, "account_"+uuid.NewString())
			return err
		}},
		{"set deposit address", func() error {
			_, err := s.SetDepositAddress(ctx, user, addressOf(user), "depositDestination_"+hex.EncodeToString(user.Value), false)
			return err
		}},
		{"mark deposit address active", func() error {
			_, err := s.MarkDepositAddressActive(ctx, user, addressOf(user), "depositDestination_"+hex.EncodeToString(user.Value))
			return err
		}},
		{"take enable lease", func() error {
			account, err = s.TakeEnableLease(ctx, user, id, link, now, now.Add(time.Minute))
			return err
		}},
		{"release enable lease", func() error {
			account, err = s.ReleaseEnableLease(ctx, user, id, account.Version, now)
			return err
		}},
		{"finish enable", func() error {
			taken, err := direct.TakeEnableLease(ctx, user, id, link, now, now.Add(time.Minute))
			require.NoError(t, err)
			account, err = s.FinishEnable(ctx, user, id, taken.Version, &coinbase.EnableOutcome{
				PaymentMethodID: "paymentMethod_" + uuid.NewString(),
				ItemID:          "item" + uuid.NewString(),
				PlaidAccountID:  "acct_" + uuid.NewString(),
				Ach:             coinbase.AchVersion{VersionID: "ach-2026-12", AgreedAt: now},
			}, now)
			return err
		}},
		{"update bank account", func() error {
			update := account.Clone()
			update.State, update.DueAt = coinbase.BankAccountNeedsRepair, &now
			account, err = s.UpdateBankAccount(ctx, update, now)
			return err
		}},
		{"nudge bank account", func() error { return s.NudgeBankAccount(ctx, user, id, now.Add(-time.Second)) }},
		{"claim bank account", func() error {
			_, err := s.ClaimBankAccount(ctx, user, id, now, now.Add(time.Minute))
			return err
		}},
		{"delete bank account", func() error { return s.DeleteBankAccount(ctx, user, toDelete, deleting.Version) }},
		{"create payout", func() error {
			p, _, err = s.CreatePayout(ctx, p)
			return err
		}},
		{"update payout", func() error {
			update := p.Clone()
			update.Step = "moved on"
			p, err = s.UpdatePayout(ctx, update, now)
			return err
		}},
		{"update payout with a withdrawal", func() error {
			update := p.Clone()
			update.Status, update.DepositTransferID = coinbase.PayoutPaying, "transfer_"+uuid.NewString()
			update.WithdrawalTransferID, update.WithdrawalAttempt = "transfer_"+uuid.NewString(), 1
			p, err = s.UpdatePayout(ctx, update, now)
			return err
		}},
		{"nudge payout", func() error { return s.NudgePayout(ctx, user, p.ID, now.Add(-time.Second)) }},
		{"claim payout", func() error {
			_, err := s.ClaimPayout(ctx, user, p.ID, now, now.Add(time.Minute))
			return err
		}},
		{"take sweep", func() error {
			sweep, err = s.TakeSweep(ctx, now, now.Add(time.Minute))
			return err
		}},
		{"finish sweep", func() error {
			_, err := s.FinishSweep(ctx, sweep.Version, now)
			return err
		}},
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
	_, err = s.TakeSweep(ctx, now.Add(time.Hour), now.Add(2*time.Hour))
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// TestOfframpCoinbase_DynamoDBThrottled checks that a write refused for
// anything but a condition or a conflict is an error for the caller, and is
// not tried again as one that lost to another write.
func TestOfframpCoinbase_DynamoDBThrottled(t *testing.T) {
	ctx := context.Background()
	newTestStore(t)
	user := model.MustGenerateUserID()

	var sent atomic.Int64
	s := newInterceptedStore(func(input any) error {
		switch input := input.(type) {
		case *dynamodb.TransactWriteItemsInput:
			sent.Add(1)
			return cancelledTransactionFor(len(input.TransactItems), "ThrottlingError")
		case *dynamodb.PutItemInput:
			sent.Add(1)
			return &types.ProvisionedThroughputExceededException{}
		}
		return nil
	})

	before := dump(t)
	for name, write := range map[string]func() error{
		"transaction": func() error { _, _, err := s.CreatePayout(ctx, newPayout(user, time.Now())); return err },
		"put":         func() error { _, err := s.TakeSweep(ctx, time.Now(), time.Now().Add(time.Minute)); return err },
	} {
		sent.Store(0)
		err := write()
		require.Error(t, err, name)
		require.NotErrorIs(t, err, errLostRace, name)
		require.Equal(t, int64(1), sent.Load(), name)
	}
	require.Equal(t, before, dump(t))
}

// TestOfframpCoinbase_DynamoDBNudgedWhileWriting checks that a nudge landing
// between a write's read and the write itself is kept: the write is decided
// again from a read that has it, whether the write would take the record out
// of the queue (an update) or keep the due time it read (an enable finished).
func TestOfframpCoinbase_DynamoDBNudgedWhileWriting(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)
	now := time.Now()
	nudgeAt := now.Add(time.Hour)

	t.Run("payout paid", func(t *testing.T) {
		for _, withdrawal := range []bool{false, true} {
			// A worker takes the payout on, and a nudge comes for it as the
			// worker records it paid.
			// The withdrawal is recorded with the update that records the
			// payout paid, in a transaction, or before it, when the update is
			// a put.
			user := model.MustGenerateUserID()
			p := mustCreate(t, direct, user, now)
			paying := p.Clone()
			paying.Status, paying.DepositTransferID = coinbase.PayoutPaying, "transfer_"+uuid.NewString()
			if !withdrawal {
				paying.WithdrawalTransferID, paying.WithdrawalAttempt = "transfer_"+uuid.NewString(), 1
			}
			p, err := direct.UpdatePayout(ctx, paying, now)
			require.NoError(t, err)
			p, err = direct.ClaimPayout(ctx, user, p.ID, now, now.Add(2*time.Hour))
			require.NoError(t, err)
			update := p.Clone()
			update.Status, update.BankAmountCents, update.DueAt = coinbase.PayoutPaid, aws.Uint64(10_000), nil
			if withdrawal {
				update.WithdrawalTransferID, update.WithdrawalAttempt = "transfer_"+uuid.NewString(), 1
			}

			var s coinbase.Store
			var ran func() bool
			meanwhile := func() { require.NoError(t, direct.NudgePayout(ctx, user, p.ID, nudgeAt)) }
			if withdrawal {
				s, ran = newRacedStore[*dynamodb.TransactWriteItemsInput](meanwhile)
			} else {
				s, ran = newRacedStore[*dynamodb.PutItemInput](meanwhile)
			}
			got, err := s.UpdatePayout(ctx, update, now)
			require.True(t, ran())
			require.NoError(t, err)
			require.Equal(t, coinbase.PayoutPaid, got.Status)
			require.Equal(t, uint64(3), got.Version)
			require.Equal(t, uint64(1), got.Nudges)
			require.NotNil(t, got.DueAt, "the nudge was lost")
			require.True(t, nudgeAt.Equal(*got.DueAt))
			stored, err := direct.GetPayout(ctx, user, p.ID)
			require.NoError(t, err)
			require.Equal(t, got.DueAt.UnixNano(), stored.DueAt.UnixNano())
		}
	})

	t.Run("bank account enabled", func(t *testing.T) {
		user := model.MustGenerateUserID()
		id := bankplaid.AccountID(uuid.New())
		taken, err := direct.TakeEnableLease(ctx, user, id, bankplaid.LinkID(uuid.New()), now, now.Add(time.Minute))
		require.NoError(t, err)
		s, ran := newRacedStore[*dynamodb.PutItemInput](func() {
			require.NoError(t, direct.NudgeBankAccount(ctx, user, id, nudgeAt))
		})
		got, err := s.FinishEnable(ctx, user, id, taken.Version, &coinbase.EnableOutcome{
			PaymentMethodID: "paymentMethod_" + uuid.NewString(),
			ItemID:          "item" + uuid.NewString(),
			PlaidAccountID:  "acct_" + uuid.NewString(),
			Ach:             coinbase.AchVersion{VersionID: "ach-2026-12", AgreedAt: now},
		}, now)
		require.True(t, ran())
		require.NoError(t, err)
		require.Equal(t, coinbase.BankAccountEnabled, got.State)
		require.NotNil(t, got.DueAt, "the nudge was lost")
		require.True(t, nudgeAt.Equal(*got.DueAt))
	})
}

// TestOfframpCoinbase_DynamoDBClaimedWhileWriting checks that a claim landing
// between the read and the write of one that keeps the due time it read is
// not undone by it, so the record is not taken on again while it is claimed.
func TestOfframpCoinbase_DynamoDBClaimedWhileWriting(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)
	now := time.Now()
	user := model.MustGenerateUserID()
	id, link := bankplaid.AccountID(uuid.New()), bankplaid.LinkID(uuid.New())

	taken, err := direct.TakeEnableLease(ctx, user, id, link, now, now.Add(time.Minute))
	require.NoError(t, err)
	require.NoError(t, direct.NudgeBankAccount(ctx, user, id, now))
	claimedUntil := now.Add(time.Hour)
	s, ran := newRacedStore[*dynamodb.PutItemInput](func() {
		_, err := direct.ClaimBankAccount(ctx, user, id, now, claimedUntil)
		require.NoError(t, err)
	})
	got, err := s.ReleaseEnableLease(ctx, user, id, taken.Version, now)
	require.True(t, ran())
	require.NoError(t, err)
	require.NotNil(t, got.DueAt)
	require.True(t, claimedUntil.Equal(*got.DueAt))
	_, err = direct.ClaimBankAccount(ctx, user, id, now.Add(time.Minute), now.Add(2*time.Hour))
	require.ErrorIs(t, err, coinbase.ErrNotDue)
}

// TestOfframpCoinbase_DynamoDBUnreadableDue checks that a record in the due
// queue that cannot be read is left out of the listing, named in its error,
// and does not hide the others.
func TestOfframpCoinbase_DynamoDBUnreadableDue(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	user := model.MustGenerateUserID()
	now := time.Now()

	first := mustCreate(t, s, user, now.Add(-2*time.Minute))
	broken := mustCreate(t, s, user, now.Add(-time.Minute))
	last := mustCreate(t, s, user, now)
	_, err := testEnv.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                aws.String(testTable),
		Key:                      payoutKey(user, broken.ID),
		UpdateExpression:         aws.String("REMOVE #status"),
		ExpressionAttributeNames: map[string]string{"#status": attrStatus},
	})
	require.NoError(t, err)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		due, err := s.GetPayoutsDue(ctx, now.Add(time.Hour), 10)
		require.Error(c, err)
		require.ErrorContains(c, err, attrStatus)
		require.Len(c, due, 2)
		require.Equal(c, first.ID, due[0].ID)
		require.Equal(c, last.ID, due[1].ID)
	}, 5*time.Second, 20*time.Millisecond)
}

// TestOfframpCoinbase_DynamoDBInconsistentRecords checks that a swap claim
// naming a payout that does not exist, as no write of the store leaves it,
// fails a create at once rather than being tried until the tries run out.
func TestOfframpCoinbase_DynamoDBInconsistentRecords(t *testing.T) {
	ctx := context.Background()
	direct := newTestStore(t)
	user := model.MustGenerateUserID()
	p := mustCreate(t, direct, user, time.Now())
	_, err := testEnv.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: aws.String(testTable),
		Key:       payoutKey(user, p.ID),
	})
	require.NoError(t, err)

	var transactions atomic.Int64
	s := newInterceptedStore(func(input any) error {
		if _, ok := input.(*dynamodb.TransactWriteItemsInput); ok {
			transactions.Add(1)
		}
		return nil
	})
	again := newPayout(user, time.Now())
	again.SwapID = p.SwapID
	_, _, err = s.CreatePayout(ctx, again)
	require.ErrorContains(t, err, "inconsistent offramp records")
	require.Equal(t, int64(1), transactions.Load())
}

// TestOfframpCoinbase_DynamoDBAchAttributes checks that a user's ACH
// agreement is kept as four flat attributes, as given, and read only all
// together, and that a bank account enabled under it keeps its version and
// time only, never where the user agreed from.
func TestOfframpCoinbase_DynamoDBAchAttributes(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	user := model.MustGenerateUserID()
	now := time.Now()

	ach := coinbase.AchAgreement{VersionID: "ach-2026-12", AgreedAt: now, IPAddress: "2001:DB8::1", UserAgent: " Flipcash/1.0 "}
	_, err := s.RecordAchAgreement(ctx, user, ach)
	require.NoError(t, err)
	item, err := s.get(ctx, userKey(user))
	require.NoError(t, err)
	require.Equal(t, avS("2001:DB8::1"), item[attrAchIPAddress])
	require.Equal(t, avS(" Flipcash/1.0 "), item[attrAchUserAgent])
	require.Contains(t, item, attrAchVersionID)
	require.Contains(t, item, attrAchAgreedAt)

	id := bankplaid.AccountID(uuid.New())
	taken, err := s.TakeEnableLease(ctx, user, id, bankplaid.LinkID(uuid.New()), now, now.Add(time.Minute))
	require.NoError(t, err)
	_, err = s.FinishEnable(ctx, user, id, taken.Version, &coinbase.EnableOutcome{
		PaymentMethodID: "paymentMethod_" + uuid.NewString(),
		ItemID:          "item" + uuid.NewString(),
		PlaidAccountID:  "acct_" + uuid.NewString(),
		Ach:             ach.Version(),
	}, now)
	require.NoError(t, err)
	item, err = s.get(ctx, accountKey(user, id))
	require.NoError(t, err)
	require.Contains(t, item, attrAchVersionID)
	require.Contains(t, item, attrAchAgreedAt)
	require.NotContains(t, item, attrAchIPAddress)
	require.NotContains(t, item, attrAchUserAgent)

	// A user missing any one of the four cannot be read.
	for _, attr := range []string{attrAchVersionID, attrAchAgreedAt, attrAchIPAddress, attrAchUserAgent} {
		broken := model.MustGenerateUserID()
		_, err := s.RecordAchAgreement(ctx, broken, ach)
		require.NoError(t, err)
		_, err = testEnv.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                aws.String(testTable),
			Key:                      userKey(broken),
			UpdateExpression:         aws.String("REMOVE #attr"),
			ExpressionAttributeNames: map[string]string{"#attr": attr},
		})
		require.NoError(t, err)
		_, err = s.GetUser(ctx, broken)
		require.ErrorContains(t, err, attrAchUserAgent, attr)
	}

	// Nor can a bank account carrying either.
	for _, attr := range []string{attrAchIPAddress, attrAchUserAgent} {
		_, err := testEnv.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                 aws.String(testTable),
			Key:                       accountKey(user, id),
			UpdateExpression:          aws.String("SET #attr = :value"),
			ExpressionAttributeNames:  map[string]string{"#attr": attr},
			ExpressionAttributeValues: map[string]types.AttributeValue{":value": avS("x")},
		})
		require.NoError(t, err)
		_, err = s.GetBankAccount(ctx, user, id)
		require.ErrorContains(t, err, "on a bank account", attr)
		_, err = testEnv.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                aws.String(testTable),
			Key:                      accountKey(user, id),
			UpdateExpression:         aws.String("REMOVE #attr"),
			ExpressionAttributeNames: map[string]string{"#attr": attr},
		})
		require.NoError(t, err)
	}
}

// TestOfframpCoinbase_DynamoDBRelinkAttributes checks that an account whose
// bank must be linked again is kept with its state as it is and the Plaid
// connection and account ID it cannot be enabled with: with no payment method
// when an enable found it so, and with the one it had when an update moved it
// there.
func TestOfframpCoinbase_DynamoDBRelinkAttributes(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	user := model.MustGenerateUserID()
	now := time.Now()

	finish := func(outcome *coinbase.EnableOutcome) *coinbase.BankAccount {
		t.Helper()
		id := bankplaid.AccountID(uuid.New())
		taken, err := s.TakeEnableLease(ctx, user, id, bankplaid.LinkID(uuid.New()), now, now.Add(time.Minute))
		require.NoError(t, err)
		finished, err := s.FinishEnable(ctx, user, id, taken.Version, outcome, now)
		require.NoError(t, err)
		return finished
	}
	stored := func(a *coinbase.BankAccount) map[string]types.AttributeValue {
		t.Helper()
		item, err := s.get(ctx, accountKey(user, a.ID))
		require.NoError(t, err)
		require.Equal(t, avS("relink_required"), item[attrState])
		require.Equal(t, avS(a.ItemID), item[attrItemID])
		require.Equal(t, avS(a.PlaidAccountID), item[attrPlaidAccountID])
		return item
	}

	spent := finish(&coinbase.EnableOutcome{RelinkRequired: true, ItemID: "item" + uuid.NewString(), PlaidAccountID: "acct_" + uuid.NewString()})
	require.NotContains(t, stored(spent), attrPaymentMethodID)

	// Refused then, with no payment method, it keeps neither the connection
	// nor the Plaid account ID.
	taken, err := s.TakeEnableLease(ctx, user, spent.ID, spent.LinkID, now, now.Add(time.Minute))
	require.NoError(t, err)
	_, err = s.FinishEnable(ctx, user, spent.ID, taken.Version, &coinbase.EnableOutcome{RefusedBy: coinbase.RefusedByCoinbase, Refusal: "processor_token_rejected"}, now)
	require.NoError(t, err)
	item, err := s.get(ctx, accountKey(user, spent.ID))
	require.NoError(t, err)
	require.NotContains(t, item, attrItemID)
	require.NotContains(t, item, attrPlaidAccountID)

	enabled := finish(&coinbase.EnableOutcome{
		PaymentMethodID: "paymentMethod_" + uuid.NewString(),
		ItemID:          "item" + uuid.NewString(),
		PlaidAccountID:  "acct_" + uuid.NewString(),
		Ach:             coinbase.AchVersion{VersionID: "ach-2026-12", AgreedAt: now},
	})
	update := enabled.Clone()
	update.State = coinbase.BankAccountRelinkRequired
	unusable, err := s.UpdateBankAccount(ctx, update, now)
	require.NoError(t, err)
	require.Equal(t, avS(enabled.PaymentMethodID), stored(unusable)[attrPaymentMethodID])
}

// TestOfframpCoinbase_DynamoDBDepositAddressAttributes checks that a user's
// deposit address is kept as three flat attributes, whether it is active a
// boolean, there exactly when the address is, and read only all together.
func TestOfframpCoinbase_DynamoDBDepositAddressAttributes(t *testing.T) {
	ctx := context.Background()
	s := newTestStore(t)
	user := model.MustGenerateUserID()
	addressID := "depositDestination_" + hex.EncodeToString(user.Value)

	_, err := s.SetCoinbaseAccount(ctx, user, "account_"+hex.EncodeToString(user.Value))
	require.NoError(t, err)
	item, err := s.get(ctx, userKey(user))
	require.NoError(t, err)
	for _, attr := range []string{attrDepositAddress, attrDepositAddressID, attrDepositActive} {
		require.NotContains(t, item, attr)
	}
	_, err = s.SetDepositAddress(ctx, user, addressOf(user), addressID, false)
	require.NoError(t, err)
	item, err = s.get(ctx, userKey(user))
	require.NoError(t, err)
	require.Equal(t, avS(addressOf(user)), item[attrDepositAddress])
	require.Equal(t, avS(addressID), item[attrDepositAddressID])
	require.Equal(t, avBool(false), item[attrDepositActive])

	_, err = s.MarkDepositAddressActive(ctx, user, addressOf(user), addressID)
	require.NoError(t, err)
	item, err = s.get(ctx, userKey(user))
	require.NoError(t, err)
	require.Equal(t, avBool(true), item[attrDepositActive])

	// A user missing any one of the three cannot be read.
	for _, attr := range []string{attrDepositAddress, attrDepositAddressID, attrDepositActive} {
		broken := model.MustGenerateUserID()
		_, err := s.SetCoinbaseAccount(ctx, broken, "account_"+hex.EncodeToString(broken.Value))
		require.NoError(t, err)
		_, err = s.SetDepositAddress(ctx, broken, addressOf(broken), "depositDestination_"+hex.EncodeToString(broken.Value), true)
		require.NoError(t, err)
		_, err = testEnv.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                aws.String(testTable),
			Key:                      userKey(broken),
			UpdateExpression:         aws.String("REMOVE #attr"),
			ExpressionAttributeNames: map[string]string{"#attr": attr},
		})
		require.NoError(t, err)
		_, err = s.GetUser(ctx, broken)
		require.ErrorContains(t, err, attrDepositActive, attr)
	}
}

// newTestStore provisions the table and returns a store on it, which is reset
// when the test ends.
func newTestStore(t *testing.T) *store {
	t.Helper()
	require.NoError(t, CreateTables(context.Background(), testEnv.Client, testTable))
	s := NewInDynamoDB(testEnv.Client, testTable).(*store)
	t.Cleanup(s.reset)
	return s
}

// newInterceptedStore returns a store on the same table that hands the input
// of each request to intercept before sending it: a nil return sends it, and
// any other error is returned in its place, unsent.
func newInterceptedStore(intercept func(input any) error) *store {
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
	return NewInDynamoDB(client, testTable).(*store)
}

// newRacedStore returns a store on the same table that runs meanwhile as the
// first of its requests whose input is a T is sent, ahead of it, and what
// reports whether it did.
func newRacedStore[T any](meanwhile func()) (coinbase.Store, func() bool) {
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

// dump returns every item of the table, by key.
func dump(t *testing.T) map[string]map[string]types.AttributeValue {
	t.Helper()
	out := make(map[string]map[string]types.AttributeValue)
	pages := dynamodb.NewScanPaginator(testEnv.Client, &dynamodb.ScanInput{
		TableName:      aws.String(testTable),
		ConsistentRead: aws.Bool(true),
	})
	for pages.HasMorePages() {
		page, err := pages.NextPage(context.Background())
		require.NoError(t, err)
		for _, item := range page.Items {
			key := item[attrPK].(*types.AttributeValueMemberS).Value + " " + item[attrSK].(*types.AttributeValueMemberS).Value
			out[key] = item
		}
	}
	return out
}

// eventuallyListed waits for list, which reads the eventually consistent
// index, to list something.
func eventuallyListed(list func() (int, error)) error {
	deadline := time.Now().Add(5 * time.Second)
	for {
		n, err := list()
		if err != nil || n > 0 || time.Now().After(deadline) {
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func newAddress() string {
	var key [32]byte
	_, _ = rand.Read(key[:])
	return base58.Encode(key[:])
}

// newPayout is a new payout of the user's started at startedAt, due then.
func newPayout(user *commonpb.UserId, startedAt time.Time) *coinbase.Payout {
	var swap coinbase.SwapID
	_, _ = rand.Read(swap[:])
	return &coinbase.Payout{
		ID:     coinbase.NewPayoutID(startedAt),
		UserID: user,
		SwapID: swap,
		Account: coinbase.PaidAccount{
			ID:              bankplaid.AccountID(uuid.New()),
			LinkID:          bankplaid.LinkID(uuid.New()),
			Name:            "Plaid Checking",
			Mask:            "0000",
			Type:            bankplaid.AccountTypeChecking,
			LinkedAt:        startedAt.Add(-time.Hour),
			InstitutionID:   "ins_1",
			InstitutionName: "Bank",
		},
		DepositAddress: addressOf(user),
		AmountCents:    10_000,
		// An address of the range set aside for documentation.
		RequesterIPAddress: "2001:db8::1",
		Status:             coinbase.PayoutAwaitingDeposit,
		StartedAt:          startedAt,
		DueAt:              &startedAt,
	}
}

// mustCreate records a new payout of the user's, set up first (see setUp).
func mustCreate(t *testing.T, s coinbase.Store, user *commonpb.UserId, startedAt time.Time) *coinbase.Payout {
	t.Helper()
	setUp(t, s, user)
	p, created, err := s.CreatePayout(context.Background(), newPayout(user, startedAt))
	require.NoError(t, err)
	require.True(t, created)
	return p
}

// setUp records the user with a Coinbase account and the deposit address
// that is theirs in these tests (addressOf), active, as many times as it is
// called.
func setUp(t *testing.T, s coinbase.Store, user *commonpb.UserId) {
	t.Helper()
	ctx := context.Background()
	_, err := s.SetCoinbaseAccount(ctx, user, "account_"+hex.EncodeToString(user.Value))
	require.NoError(t, err)
	_, err = s.SetDepositAddress(ctx, user, addressOf(user), "depositDestination_"+hex.EncodeToString(user.Value), true)
	require.NoError(t, err)
}

// addressOf is the user's deposit address in these tests: their ID twice, in
// base58.
func addressOf(user *commonpb.UserId) string {
	return base58.Encode(append(slices.Clone(user.Value), user.Value...))
}
