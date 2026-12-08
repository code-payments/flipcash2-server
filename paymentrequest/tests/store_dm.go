package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	chatpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/chat/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/paymentrequest"
)

// testStore_Dm_Collection pins that a DM's collection is stored, listed,
// paid, closed and expired exactly as a group's, under its 32-byte chat ID:
// read back whole, listed in its own DM's sections alone (never another
// DM's or a group's), each payer counted once, and resolved on a close or an
// expiry.
func testStore_Dm_Collection(t *testing.T, s paymentrequest.Store) {
	ctx := context.Background()

	now := time.Now().Truncate(time.Millisecond)
	chatID := newDmChatID()
	otherDm := newDmChatID()
	group := chat.MustGenerateGroupChatID()
	soon, late := now.Add(time.Hour), now.Add(2*time.Hour)

	datedSoon := newCollectionRequest(chatID, &soon, 2.5)
	datedLate := newCollectionRequest(chatID, &late, 2.5)
	undated := newCollectionRequest(chatID, nil, 2.5)
	inOtherDm := newCollectionRequest(otherDm, &soon, 1)
	inGroup := newCollectionRequest(group, &soon, 1)
	for _, r := range []*paymentrequest.PaymentRequest{datedLate, datedSoon, undated, inOtherDm, inGroup} {
		require.NoError(t, s.Create(ctx, r))
	}
	require.ErrorIs(t, s.Create(ctx, datedSoon), paymentrequest.ErrExists)

	got, err := s.Get(ctx, datedSoon.ID)
	require.NoError(t, err)
	requireRequestEqual(t, datedSoon, got)
	require.True(t, got.IsDM())
	require.Len(t, got.ChatID.Value, chat.DmChatIDSize)
	require.True(t, proto.Equal(datedSoon.Collection, got.Collection))
	require.True(t, proto.Equal(datedSoon.ToProto(now), got.ToProto(now)))
	require.NotNil(t, got.ToProto(now).GetDm())

	requireIDs(t, []*paymentrequest.PaymentRequest{datedSoon, datedLate}, walk(t, s, chatID, paymentrequest.SectionOpen, 1))
	require.Empty(t, walk(t, s, chatID, paymentrequest.SectionResolved, 10))
	requireIDs(t, []*paymentrequest.PaymentRequest{inOtherDm}, walk(t, s, otherDm, paymentrequest.SectionOpen, 10))
	requireIDs(t, []*paymentrequest.PaymentRequest{inGroup}, walk(t, s, group, paymentrequest.SectionOpen, 10))

	// The other member contributes once; a repeat is a no-op, and the
	// request stays open with the payer counted.
	payer := model.MustGenerateUserID()
	paid := paidByIntent(issueIntent(t, s, datedSoon, payer), now)
	r, changed, err := s.RecordContribution(ctx, datedSoon.ID, payer, paid, now)
	require.NoError(t, err)
	require.True(t, changed)
	require.EqualValues(t, 2, r.Version)
	require.EqualValues(t, 1, r.PayerCount)
	require.Equal(t, paymentrequest.StatusOpen, r.Status)
	_, changed, err = s.RecordContribution(ctx, datedSoon.ID, payer, paid, now)
	require.NoError(t, err)
	require.False(t, changed)
	require.Equal(t, [][]byte{payer.Value}, payerUsers(walkPayers(t, s, datedSoon.ID, 10)))
	record, err := s.GetPayerIntent(ctx, datedSoon.ID, payer)
	require.NoError(t, err)
	require.True(t, proto.Equal(paid, record.Paid))

	// A close and an expiry resolve it as they do a group's.
	closedAt := now.Add(time.Minute)
	closed, changed, err := s.Close(ctx, undated.ID, closedAt)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, paymentrequest.StatusClosed, closed.Status)
	require.EqualValues(t, 2, closed.Version)

	changed, err = s.Expire(ctx, datedSoon.ID)
	require.NoError(t, err)
	require.True(t, changed)
	expired, err := s.Get(ctx, datedSoon.ID)
	require.NoError(t, err)
	require.Equal(t, paymentrequest.StatusExpired, expired.Status)
	require.EqualValues(t, 2, expired.Version)
	require.EqualValues(t, 1, expired.PayerCount)

	requireIDs(t, []*paymentrequest.PaymentRequest{datedLate}, walk(t, s, chatID, paymentrequest.SectionOpen, 10))
	// Resolved, most recently first: the expiry at its ends_at, an hour in,
	// after the close a minute in.
	requireIDs(t, []*paymentrequest.PaymentRequest{datedSoon, undated}, walk(t, s, chatID, paymentrequest.SectionResolved, 1))
	requireIDs(t, []*paymentrequest.PaymentRequest{inOtherDm}, walk(t, s, otherDm, paymentrequest.SectionOpen, 10))
	require.Empty(t, walk(t, s, otherDm, paymentrequest.SectionResolved, 10))
}

// testStore_Dm_SplitRefused pins that a store refuses a split in a DM, which
// is not a request a store may hold (see PaymentRequest.Validate).
func testStore_Dm_SplitRefused(t *testing.T, s paymentrequest.Store) {
	ctx := context.Background()

	r, _ := newRequest(chat.MustGenerateGroupChatID(), time.Now().Add(time.Hour), 1)
	r.ChatID = newDmChatID()
	require.Error(t, s.Create(ctx, r))
	_, err := s.Get(ctx, r.ID)
	require.ErrorIs(t, err, paymentrequest.ErrNotFound)
	require.Empty(t, walk(t, s, r.ChatID, paymentrequest.SectionOpen, 10))
}

// newDmChatID is the ID of the DM between two new users.
func newDmChatID() *commonpb.ChatId {
	return chat.MustDeriveDmChatID(chatpb.ChatType_DM, model.MustGenerateUserID(), model.MustGenerateUserID())
}
