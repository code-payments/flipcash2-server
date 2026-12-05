package tests

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	blobpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/blob/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"
	pollpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/poll/v1"

	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/database"
	"github.com/code-payments/flipcash2-server/messaging"
	"github.com/code-payments/flipcash2-server/model"
)

// RunStoreTests runs the shared messaging.Store test suite against s. teardown
// is called between tests to reset the store.
func RunStoreTests(t *testing.T, s messaging.Store, teardown func()) {
	for _, tf := range []func(t *testing.T, s messaging.Store){
		testStore_PutMessage_AssignsGaplessIDs,
		testStore_PutMessage_Idempotent,
		testStore_PutMessage_PerChatIsolation,
		testStore_PutMessage_ConcurrentDistinct,
		testStore_PutMessage_ConcurrentIdempotent,
		testStore_PutMessage_ConcurrentOtherSenders,
		testStore_PutMessage_UnreadSeq,
		testStore_PutMessage_SystemMessage,
		testStore_PutMessages_Batch,
		testStore_PutMessages_Replay,
		testStore_PutMessages_ReplayOtherSender,
		testStore_PutMessages_ClientMessageID,
		testStore_PutMessages_Shape,
		testStore_PutMessages_MaxBatch,
		testStore_PutMessages_ConcurrentDistinct,
		testStore_PutMessages_ConcurrentIdempotent,
		testStore_PutMessages_EventDelta,
		testStore_PutMessages_EventDeltaDefaultPage,
		testStore_PutMessages_EventLogPerChat,
		testStore_EventLog_ConcurrentMixedWriters,
		testStore_GetMessage_NotFound,
		testStore_MessageExists,
		testStore_GetMessageUnreadSeq,
		testStore_GetLatestEventSequence,
		testStore_GetLatestEventSequencesForChats,
		testStore_GetMessagesPaging,
		testStore_GetMessagesByRefs,
		testStore_GetEventDelta,
		testStore_EditMessage,
		testStore_DeleteMessage,
		testStore_Pointers,
		testStore_GetPointersForChats,
		testStore_AdvancePointer_NoExistenceCheck,
		testStore_Pointers_UnreadSeq,
		testStore_Reactions_AddRemove,
		testStore_Reactions_SelfReactions,
		testStore_Reactions_SummariesByRefs,
		testStore_Reactions_SummariesPaging,
		testStore_Reactions_SampleCap,
		testStore_Reactions_TypeCap,
		testStore_Reactions_TypeCapConcurrent,
		testStore_Reactions_GetReactors,
		testStore_Reactions_Boost,
		testStore_Reactions_BoostDm,
		testStore_Reactions_BoostOrder,
		testStore_Reactions_BoostPastTypeCap,
		testStore_CashMessageReturn_Read,
		testStore_CashMessageReturn_Hidden,
		testStore_CashMessageReturn_Replay,
		testStore_CashMessageReturn_NotFound,
		testStore_CashMessageReturn_Mark,
		testStore_CashMessageReturn_Shape,
	} {
		tf(t, s)
		teardown()
	}
}

func testStore_PutMessage_AssignsGaplessIDs(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	for i := uint64(1); i <= 5; i++ {
		msg, created, err := s.PutMessage(ctx, chatID, sender, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
		require.True(t, created)
		require.Equal(t, i, msg.ID.Value)
		require.Equal(t, msg.ID.Value, msg.EventSequence)
		require.True(t, msg.Timestamp.Equal(at(int64(i))))
	}
}

func testStore_PutMessage_Idempotent(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()
	clientID := generateClientID()

	first, created, err := s.PutMessage(ctx, chatID, sender, textContent("hello"), at(1), clientID, true)
	require.NoError(t, err)
	require.True(t, created)

	// Replaying the same client message ID returns the original message,
	// without advancing the sequence, and reports that nothing was created so
	// callers know to skip one-time side effects (e.g. pushes).
	again, created, err := s.PutMessage(ctx, chatID, sender, textContent("hello"), at(2), clientID, true)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, first.ID.Value, again.ID.Value)
	require.True(t, again.Timestamp.Equal(first.Timestamp))

	// A different client message ID advances to the next ID.
	next, created, err := s.PutMessage(ctx, chatID, sender, textContent("world"), at(3), generateClientID(), true)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, first.ID.Value+1, next.ID.Value)
}

func testStore_PutMessage_PerChatIsolation(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatA := generateChatID()
	chatB := generateChatID()
	sender := model.MustGenerateUserID()
	clientID := generateClientID() // deliberately reused across chats

	// Each chat owns an independent ID sequence, so the first message in each
	// chat is ID 1 even though they share a client message ID.
	a, created, err := s.PutMessage(ctx, chatA, sender, textContent("a"), at(1), clientID, true)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, uint64(1), a.ID.Value)

	// The same client message ID in a different chat is NOT a replay; it gets
	// its own ID 1 and its own content. Idempotency is scoped per chat.
	b, created, err := s.PutMessage(ctx, chatB, sender, textContent("b"), at(1), clientID, true)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, uint64(1), b.ID.Value)

	gotA, err := s.GetMessage(ctx, chatA, a.ID)
	require.NoError(t, err)
	require.Equal(t, "a", messageText(gotA))
	gotB, err := s.GetMessage(ctx, chatB, b.ID)
	require.NoError(t, err)
	require.Equal(t, "b", messageText(gotB))

	// Replaying the client message ID within chatA still returns the original
	// message and content, not the new payload.
	replay, created, err := s.PutMessage(ctx, chatA, sender, textContent("a2"), at(2), clientID, true)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, a.ID.Value, replay.ID.Value)
	require.Equal(t, "a", messageText(replay))
}

func testStore_PutMessage_ConcurrentDistinct(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// Concurrent sends with distinct client message IDs must each receive a
	// distinct, gapless ID. This exercises the store's contention handling (a
	// mutex for memory, an optimistic-lock transaction with retries for DynamoDB).
	const n = 25
	var wg sync.WaitGroup
	got := make([]uint64, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			msg, _, err := s.PutMessage(ctx, chatID, sender, textContent("m"), at(int64(i+1)), generateClientID(), true)
			if err != nil {
				errs[i] = err
				return
			}
			got[i] = msg.ID.Value
		}(i)
	}
	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	// The IDs returned to callers are exactly the gapless set 1..n.
	sort.Slice(got, func(a, b int) bool { return got[a] < got[b] })
	want := make([]uint64, n)
	for i := 0; i < n; i++ {
		want[i] = uint64(i + 1)
	}
	require.Equal(t, want, got)

	// The persisted IDs match the IDs handed back: exactly n messages, 1..n.
	all, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Equal(t, want, messageIDs(all))
	require.Equal(t, uint64(n), all[len(all)-1].UnreadSeq) // all counted toward unread
	requireEventLog(t, s, chatID, n)
}

func testStore_PutMessage_ConcurrentIdempotent(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()
	clientID := generateClientID() // shared by every goroutine

	// Concurrent sends that share a client message ID must collapse to a single
	// message: idempotency holds even when the racing sends interleave.
	const n = 25
	var wg sync.WaitGroup
	got := make([]uint64, n)
	createds := make([]bool, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			msg, created, err := s.PutMessage(ctx, chatID, sender, textContent("dup"), at(1), clientID, true)
			if err != nil {
				errs[i] = err
				return
			}
			got[i] = msg.ID.Value
			createds[i] = created
		}(i)
	}
	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	// Every send returned the same message ID, and it is the chat's first (1).
	for i := 0; i < n; i++ {
		require.Equal(t, uint64(1), got[i])
	}

	// Exactly one of the racing sends created the message; the rest were
	// replays, so only one would trigger side effects like pushes.
	var createdCount int
	for _, created := range createds {
		if created {
			createdCount++
		}
	}
	require.Equal(t, 1, createdCount)

	// The sequence advanced exactly once, and the persisted message carries the
	// ID that was returned to callers. The replays logged nothing.
	all, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, messageIDs(all))
	require.Equal(t, got[0], all[0].ID.Value)
	requireEventLog(t, s, chatID, 1)
}

func testStore_PutMessage_ConcurrentOtherSenders(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	clientID := generateClientID() // shared by every goroutine

	// Concurrent sends by different senders that share a client message ID:
	// one creates the message and every other is refused, never answered with
	// the winner's message, however the racing sends interleave.
	const n = 25
	senders := make([]*commonpb.UserId, n)
	for i := range senders {
		senders[i] = model.MustGenerateUserID()
	}
	var wg sync.WaitGroup
	msgs := make([]*messaging.Message, n)
	createds := make([]bool, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			msgs[i], createds[i], errs[i] = s.PutMessage(ctx, chatID, senders[i], textContent("dup"), at(1), clientID, true)
		}(i)
	}
	wg.Wait()

	winner := -1
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			require.ErrorIs(t, errs[i], messaging.ErrClientMessageIDTaken)
			continue
		}
		require.Equal(t, -1, winner, "only one send may succeed")
		require.True(t, createds[i])
		winner = i
	}
	require.NotEqual(t, -1, winner)
	require.Equal(t, uint64(1), msgs[winner].ID.Value)
	require.Equal(t, senders[winner].Value, msgs[winner].SenderID.Value)

	all, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, messageIDs(all))
	require.Equal(t, senders[winner].Value, all[0].SenderID.Value)
	requireEventLog(t, s, chatID, 1)
}

func testStore_PutMessage_UnreadSeq(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// counts, counts, not-counts, counts → unread_seq: 1, 2, 2, 3.
	m1, _, err := s.PutMessage(ctx, chatID, sender, textContent("a"), at(1), generateClientID(), true)
	require.NoError(t, err)
	require.Equal(t, uint64(1), m1.UnreadSeq)

	m2, _, err := s.PutMessage(ctx, chatID, sender, textContent("b"), at(2), generateClientID(), true)
	require.NoError(t, err)
	require.Equal(t, uint64(2), m2.UnreadSeq)

	m3, _, err := s.PutMessage(ctx, chatID, sender, textContent("c"), at(3), generateClientID(), false)
	require.NoError(t, err)
	require.Equal(t, uint64(2), m3.UnreadSeq)
	require.Equal(t, m2.ID.Value+1, m3.ID.Value) // ID still advances

	m4, _, err := s.PutMessage(ctx, chatID, sender, textContent("d"), at(4), generateClientID(), true)
	require.NoError(t, err)
	require.Equal(t, uint64(3), m4.UnreadSeq)
}

func testStore_PutMessage_SystemMessage(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()

	msg, _, err := s.PutMessage(ctx, chatID, nil, textContent("system"), at(1), generateClientID(), false)
	require.NoError(t, err)
	require.Nil(t, msg.SenderID)

	got, err := s.GetMessage(ctx, chatID, msg.ID)
	require.NoError(t, err)
	require.Nil(t, got.SenderID)
}

func testStore_PutMessages_Batch(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// A single send first, then a delete of it, so the event-log head (2) is
	// ahead of the message-ID head (1) when the batch lands: the batch must
	// take its IDs and its event sequences from their own heads.
	first, _, err := s.PutMessage(ctx, chatID, sender, textContent("first"), at(1), generateClientID(), true)
	require.NoError(t, err)
	_, err = s.DeleteMessage(ctx, chatID, first.ID, sender, at(2), first.EventSequence)
	require.NoError(t, err)

	inputs := []messaging.MessageInput{
		{SenderID: sender, Content: textContent("a"), Timestamp: at(10), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: nil, Content: systemContent("b"), Timestamp: at(11), ClientMessageID: generateClientID(), CountsTowardUnread: false},
		{SenderID: sender, Content: textContent("c"), Timestamp: at(12), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	}
	msgs, created, err := s.PutMessages(ctx, chatID, inputs)
	require.NoError(t, err)
	require.True(t, created)
	require.Len(t, msgs, 3)

	// Consecutive IDs and event sequences in batch order, from the two heads;
	// unread_seq accumulates through the batch exactly as three single sends
	// would: 1 before it (the first single send), 2 after the first message,
	// unchanged by the system message, 3 after the third.
	require.Equal(t, []uint64{2, 3, 4}, messageIDs(msgs))
	for i, msg := range msgs {
		require.Equal(t, uint64(3+i), msg.EventSequence)
		require.True(t, msg.Timestamp.Equal(inputs[i].Timestamp))
		require.True(t, bytes.Equal(chatID.Value, msg.ChatID.Value))
	}
	require.Equal(t, uint64(2), msgs[0].UnreadSeq)
	require.Equal(t, uint64(2), msgs[1].UnreadSeq)
	require.Equal(t, uint64(3), msgs[2].UnreadSeq)
	require.Equal(t, "a", messageText(msgs[0]))
	require.Nil(t, msgs[1].SenderID)
	require.Equal(t, "c", messageText(msgs[2]))

	// Everything is persisted as returned, the heads have moved by the whole
	// batch, and the event log carries one entry per message.
	all, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3, 4}, messageIDs(all))
	for i, msg := range msgs {
		got, err := s.GetMessage(ctx, chatID, msg.ID)
		require.NoError(t, err)
		require.Equal(t, msg.EventSequence, got.EventSequence)
		require.Equal(t, msg.UnreadSeq, got.UnreadSeq)
		if inputs[i].SenderID == nil {
			require.Nil(t, got.SenderID)
			require.Equal(t, "b", got.Content[0].GetSystem().FallbackText)
		} else {
			require.True(t, bytes.Equal(sender.Value, got.SenderID.Value))
			require.Equal(t, messageText(msg), messageText(got))
		}
	}
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, uint64(5), head)
	delta, cursor, err := s.GetEventDelta(ctx, chatID, 2, head, 0)
	require.NoError(t, err)
	require.Equal(t, head, cursor)
	require.Equal(t, []uint64{2, 3, 4}, messageIDs(delta))

	// A single send after the batch continues both sequences.
	next, created, err := s.PutMessage(ctx, chatID, sender, textContent("after"), at(20), generateClientID(), true)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, uint64(5), next.ID.Value)
	require.Equal(t, uint64(6), next.EventSequence)
	require.Equal(t, uint64(4), next.UnreadSeq)
}

func testStore_PutMessages_Replay(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	inputs := []messaging.MessageInput{
		{SenderID: sender, Content: textContent("a"), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: sender, Content: textContent("b"), Timestamp: at(2), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	}
	msgs, created, err := s.PutMessages(ctx, chatID, inputs)
	require.NoError(t, err)
	require.True(t, created)
	requireHead := func(want uint64) {
		t.Helper()
		head, err := s.GetLatestEventSequence(ctx, chatID)
		require.NoError(t, err)
		require.Equal(t, want, head)
	}
	requireHead(2)

	// Replaying the batch returns the original messages in batch order —
	// original content and timestamps, nothing new minted — and reports that
	// nothing was created so callers skip one-time side effects.
	retry := []messaging.MessageInput{
		{SenderID: sender, Content: textContent("a2"), Timestamp: at(9), ClientMessageID: inputs[0].ClientMessageID, CountsTowardUnread: true},
		{SenderID: sender, Content: textContent("b2"), Timestamp: at(9), ClientMessageID: inputs[1].ClientMessageID, CountsTowardUnread: true},
	}
	again, created, err := s.PutMessages(ctx, chatID, retry)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, messageIDs(msgs), messageIDs(again))
	require.Equal(t, "a", messageText(again[0]))
	require.Equal(t, "b", messageText(again[1]))
	require.True(t, again[0].Timestamp.Equal(at(1)))
	requireHead(2) // a replay logs nothing

	// The replay is order-preserving: the same IDs in the other order come
	// back in the order asked.
	reversed, created, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{retry[1], retry[0]})
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, []uint64{msgs[1].ID.Value, msgs[0].ID.Value}, messageIDs(reversed))
	requireHead(2)

	// A batch that reuses one spent ID beside a fresh one is neither a send nor
	// a replay: refused whole, nothing persisted, the sequence untouched.
	_, _, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{
		retry[0],
		{SenderID: sender, Content: textContent("c"), Timestamp: at(3), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	})
	require.ErrorIs(t, err, messaging.ErrPartialReplay)
	requireHead(2)

	// The same holds for an ID a single send spent.
	singleID := generateClientID()
	single, _, err := s.PutMessage(ctx, chatID, sender, textContent("single"), at(4), singleID, true)
	require.NoError(t, err)
	requireHead(3)
	singleInput := messaging.MessageInput{SenderID: sender, Content: textContent("single"), Timestamp: at(4), ClientMessageID: singleID, CountsTowardUnread: true}
	_, _, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{
		singleInput,
		{SenderID: sender, Content: textContent("d"), Timestamp: at(5), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	})
	require.ErrorIs(t, err, messaging.ErrPartialReplay)
	requireHead(3)

	// A batch of one is a single send, and a single retries it: the two paths
	// share one idempotency marker.
	one, _, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{singleInput})
	require.NoError(t, err)
	require.Equal(t, single.ID.Value, one[0].ID.Value)
	sameAsSingle, created, err := s.PutMessage(ctx, chatID, sender, textContent("x"), at(6), inputs[0].ClientMessageID, true)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, msgs[0].ID.Value, sameAsSingle.ID.Value)

	all, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3}, messageIDs(all))
	requireEventLog(t, s, chatID, 3)
}

func testStore_PutMessages_ReplayOtherSender(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	alice := model.MustGenerateUserID()
	bob := model.MustGenerateUserID()

	requireHead := func(want uint64) {
		t.Helper()
		head, err := s.GetLatestEventSequence(ctx, chatID)
		require.NoError(t, err)
		require.Equal(t, want, head)
	}

	aliceID := generateClientID()
	original, created, err := s.PutMessage(ctx, chatID, alice, textContent("alice"), at(1), aliceID, true)
	require.NoError(t, err)
	require.True(t, created)
	requireHead(1)

	// Bob's send carrying Alice's ID is no retry of hers: refused, single or
	// batched, with nothing persisted and her message as it was.
	_, _, err = s.PutMessage(ctx, chatID, bob, textContent("bob"), at(2), aliceID, true)
	require.ErrorIs(t, err, messaging.ErrClientMessageIDTaken)
	_, _, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{
		{SenderID: bob, Content: textContent("bob"), Timestamp: at(2), ClientMessageID: aliceID, CountsTowardUnread: true},
	})
	require.ErrorIs(t, err, messaging.ErrClientMessageIDTaken)
	requireHead(1)
	stored, err := s.GetMessage(ctx, chatID, original.ID)
	require.NoError(t, err)
	require.Equal(t, "alice", messageText(stored))
	require.Equal(t, alice.Value, stored.SenderID.Value)

	// Nor is a system message's send: a user's ID is no system message's.
	_, _, err = s.PutMessage(ctx, chatID, nil, systemContent("joined"), at(3), aliceID, false)
	require.ErrorIs(t, err, messaging.ErrClientMessageIDTaken)
	requireHead(1)

	// Alice's own retry still replays her message.
	again, created, err := s.PutMessage(ctx, chatID, alice, textContent("alice again"), at(4), aliceID, true)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, original.ID.Value, again.ID.Value)
	require.Equal(t, "alice", messageText(again))

	// The reverse: a system message's ID refuses a user's send, and replays
	// the system's own retry.
	systemID := generateClientID()
	system, _, err := s.PutMessage(ctx, chatID, nil, systemContent("joined"), at(5), systemID, false)
	require.NoError(t, err)
	requireHead(2)
	_, _, err = s.PutMessage(ctx, chatID, alice, textContent("taken"), at(6), systemID, true)
	require.ErrorIs(t, err, messaging.ErrClientMessageIDTaken)
	systemAgain, created, err := s.PutMessage(ctx, chatID, nil, systemContent("joined"), at(6), systemID, false)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, system.ID.Value, systemAgain.ID.Value)
	requireHead(2)

	// A batch replay is judged message by message: one message naming another
	// sender's message refuses the whole batch, while the same batch under the
	// senders who sent each replays.
	bobID := generateClientID()
	bobs, _, err := s.PutMessage(ctx, chatID, bob, textContent("bob"), at(7), bobID, true)
	require.NoError(t, err)
	requireHead(3)
	_, _, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{
		{SenderID: alice, Content: textContent("alice"), Timestamp: at(8), ClientMessageID: aliceID, CountsTowardUnread: true},
		{SenderID: alice, Content: textContent("bob"), Timestamp: at(8), ClientMessageID: bobID, CountsTowardUnread: true},
	})
	require.ErrorIs(t, err, messaging.ErrClientMessageIDTaken)
	replayed, created, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{
		{SenderID: alice, Content: textContent("alice"), Timestamp: at(8), ClientMessageID: aliceID, CountsTowardUnread: true},
		{SenderID: bob, Content: textContent("bob"), Timestamp: at(8), ClientMessageID: bobID, CountsTowardUnread: true},
	})
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, []uint64{original.ID.Value, bobs.ID.Value}, messageIDs(replayed))
	requireHead(3)
	requireEventLog(t, s, chatID, 3)

	// An ID is a chat's: in another chat, Bob's send carrying Alice's ID is a
	// fresh send.
	otherChatID := generateChatID()
	elsewhere, created, err := s.PutMessage(ctx, otherChatID, bob, textContent("elsewhere"), at(9), aliceID, true)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, bob.Value, elsewhere.SenderID.Value)
}

// testStore_PutMessages_ClientMessageID: a message whose input is FromClient
// keeps its client message ID, on the send's result, on every read, on a
// replay and through an edit and a delete. Every other message keeps none,
// whether a user or the system sent it, and a replay neither adds nor drops
// one, whatever the retry says.
func testStore_PutMessages_ClientMessageID(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	clientID := generateClientID()
	inputs := func(fromClient bool) []messaging.MessageInput {
		return []messaging.MessageInput{
			{SenderID: sender, Content: textContent("client"), Timestamp: at(1), ClientMessageID: clientID, CountsTowardUnread: true, FromClient: fromClient},
			{SenderID: sender, Content: textContent("server"), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true},
			{Content: systemContent("joined"), Timestamp: at(1), ClientMessageID: generateClientID()},
		}
	}
	first := inputs(true)
	sent, created, err := s.PutMessages(ctx, chatID, first)
	require.NoError(t, err)
	require.True(t, created)

	// requireKept checks that, of a chat's messages read in any order, only
	// the client's carries a client message ID, and it is the one it was sent
	// with.
	requireKept := func(msgs []*messaging.Message) {
		t.Helper()
		require.Len(t, msgs, 3)
		for _, msg := range msgs {
			if msg.ID.Value == sent[0].ID.Value {
				require.Equal(t, clientID.Value, msg.ClientMessageID.GetValue())
			} else {
				require.Nil(t, msg.ClientMessageID, "message %d", msg.ID.Value)
			}
		}
	}
	requireKept(sent)
	require.Equal(t, clientID.Value, sent[0].ToProto().GetClientMessageId().GetValue())
	require.Nil(t, sent[1].ToProto().ClientMessageId)
	require.Nil(t, sent[2].ToProto().ClientMessageId)

	// Every read returns what the send kept.
	var got []*messaging.Message
	refs := make([]messaging.MessageRef, len(sent))
	for i, msg := range sent {
		one, err := s.GetMessage(ctx, chatID, msg.ID)
		require.NoError(t, err)
		got = append(got, one)
		refs[i] = messaging.MessageRef{ChatID: chatID, MessageID: msg.ID}
	}
	requireKept(got)
	all, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	requireKept(all)
	byRefs, err := s.GetMessagesByRefs(ctx, refs)
	require.NoError(t, err)
	requireKept(byRefs)
	delta, _, err := s.GetEventDelta(ctx, chatID, 0, 3, 100)
	require.NoError(t, err)
	requireKept(delta)

	// A replay writes nothing, so it returns what the first send kept: a
	// retry marking no message FromClient drops nothing, one marking every
	// message adds nothing, and PutMessage's retry of the client's send, never
	// FromClient, returns its ID too.
	for _, fromClient := range []bool{false, true} {
		retry := inputs(fromClient)
		for i := range retry {
			retry[i].ClientMessageID = first[i].ClientMessageID
			retry[i].FromClient = fromClient
		}
		replayed, created, err := s.PutMessages(ctx, chatID, retry)
		require.NoError(t, err)
		require.False(t, created)
		require.Equal(t, messageIDs(sent), messageIDs(replayed))
		requireKept(replayed)
	}
	again, created, err := s.PutMessage(ctx, chatID, sender, textContent("client"), at(2), clientID, true)
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, sent[0].ID.Value, again.ID.Value)
	require.Equal(t, clientID.Value, again.ClientMessageID.GetValue())

	// PutMessage's own send keeps none.
	single, created, err := s.PutMessage(ctx, chatID, sender, textContent("single"), at(3), generateClientID(), true)
	require.NoError(t, err)
	require.True(t, created)
	require.Nil(t, single.ClientMessageID)
	stored, err := s.GetMessage(ctx, chatID, single.ID)
	require.NoError(t, err)
	require.Nil(t, stored.ClientMessageID)

	// The ID survives an edit and a delete, on what each returns and on a
	// later read, and the current state a stale edit returns carries it.
	edited, err := s.EditMessage(ctx, chatID, sent[0].ID, textContent("edited"), at(4), sent[0].EventSequence)
	require.NoError(t, err)
	require.Equal(t, clientID.Value, edited.ClientMessageID.GetValue())
	current, err := s.EditMessage(ctx, chatID, sent[0].ID, textContent("stale"), at(5), sent[0].EventSequence)
	require.ErrorIs(t, err, messaging.ErrEventSequenceConflict)
	require.Equal(t, clientID.Value, current.ClientMessageID.GetValue())
	tombstone, err := s.DeleteMessage(ctx, chatID, sent[0].ID, sender, at(6), edited.EventSequence)
	require.NoError(t, err)
	require.Equal(t, clientID.Value, tombstone.ClientMessageID.GetValue())
	requireDeleted(t, tombstone, sender, at(6))
	stored, err = s.GetMessage(ctx, chatID, sent[0].ID)
	require.NoError(t, err)
	require.Equal(t, clientID.Value, stored.ClientMessageID.GetValue())

	// Nor does an edit or a delete give a message one.
	edited, err = s.EditMessage(ctx, chatID, sent[1].ID, textContent("edited"), at(7), sent[1].EventSequence)
	require.NoError(t, err)
	require.Nil(t, edited.ClientMessageID)
	tombstone, err = s.DeleteMessage(ctx, chatID, sent[2].ID, nil, at(8), sent[2].EventSequence)
	require.NoError(t, err)
	require.Nil(t, tombstone.ClientMessageID)

	// Through all of it, every read agrees.
	byRefs, err = s.GetMessagesByRefs(ctx, refs)
	require.NoError(t, err)
	requireKept(byRefs)
	delta, _, err = s.GetEventDelta(ctx, chatID, 4, 8, 100)
	require.NoError(t, err)
	requireKept(delta) // the batch's three, each at its edit or delete
	requireEventLog(t, s, chatID, 8)
}

func testStore_PutMessages_Shape(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()
	input := func() messaging.MessageInput {
		return messaging.MessageInput{SenderID: sender, Content: textContent("m"), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true}
	}

	_, _, err := s.PutMessages(ctx, chatID, nil)
	require.ErrorIs(t, err, messaging.ErrEmptyBatch)

	tooMany := make([]messaging.MessageInput, messaging.MaxMessagesPerPut+1)
	for i := range tooMany {
		tooMany[i] = input()
	}
	_, _, err = s.PutMessages(ctx, chatID, tooMany)
	require.ErrorIs(t, err, messaging.ErrBatchTooLarge)

	dup := input()
	_, _, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{input(), dup, dup})
	require.ErrorIs(t, err, messaging.ErrDuplicateClientMessageID)

	// A message with no client message ID, nil or empty, has no idempotency
	// marker to key and is refused, in a batch and as a single send alike.
	missing := input()
	missing.ClientMessageID = nil
	_, _, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{input(), missing})
	require.ErrorIs(t, err, messaging.ErrMissingClientMessageID)
	missing.ClientMessageID = &messagingpb.ClientMessageId{}
	_, _, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{missing})
	require.ErrorIs(t, err, messaging.ErrMissingClientMessageID)
	_, _, err = s.PutMessage(ctx, chatID, sender, textContent("m"), at(1), nil, true)
	require.ErrorIs(t, err, messaging.ErrMissingClientMessageID)

	// A refused batch persists nothing: the chat is still empty.
	all, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Empty(t, all)
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Zero(t, head)
}

func testStore_PutMessages_MaxBatch(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// The largest batch allowed lands whole (for DynamoDB, a transaction of
	// exactly the 100 items it permits).
	inputs := make([]messaging.MessageInput, messaging.MaxMessagesPerPut)
	for i := range inputs {
		inputs[i] = messaging.MessageInput{SenderID: sender, Content: textContent(strconv.Itoa(i)), Timestamp: at(int64(i + 1)), ClientMessageID: generateClientID(), CountsTowardUnread: true}
	}
	msgs, created, err := s.PutMessages(ctx, chatID, inputs)
	require.NoError(t, err)
	require.True(t, created)
	require.Len(t, msgs, messaging.MaxMessagesPerPut)

	want := make([]uint64, messaging.MaxMessagesPerPut)
	for i := range want {
		want[i] = uint64(i + 1)
	}
	require.Equal(t, want, messageIDs(msgs))
	all, err := s.GetMessages(ctx, chatID, database.WithAscending(), database.WithLimit(messaging.MaxMessagesPerPut+1))
	require.NoError(t, err)
	require.Equal(t, want, messageIDs(all))
	for i, msg := range all {
		require.Equal(t, strconv.Itoa(i), messageText(msg))
	}
}

func testStore_PutMessages_ConcurrentDistinct(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// Concurrent batches and singles with distinct client message IDs must each
	// receive distinct, gapless IDs, and a batch's IDs must be contiguous in
	// batch order: no other send lands inside a batch.
	const batches = 10
	const perBatch = 5
	const singles = 10
	var wg sync.WaitGroup
	batchIDs := make([][]uint64, batches)
	singleIDs := make([]uint64, singles)
	errs := make([]error, batches+singles)
	for b := 0; b < batches; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			inputs := make([]messaging.MessageInput, perBatch)
			for i := range inputs {
				inputs[i] = messaging.MessageInput{SenderID: sender, Content: textContent("b"), Timestamp: at(int64(b*perBatch + i + 1)), ClientMessageID: generateClientID(), CountsTowardUnread: true}
			}
			msgs, _, err := s.PutMessages(ctx, chatID, inputs)
			if err != nil {
				errs[b] = err
				return
			}
			batchIDs[b] = messageIDs(msgs)
		}(b)
	}
	for i := 0; i < singles; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			msg, _, err := s.PutMessage(ctx, chatID, sender, textContent("s"), at(int64(100+i)), generateClientID(), true)
			if err != nil {
				errs[batches+i] = err
				return
			}
			singleIDs[i] = msg.ID.Value
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}

	var got []uint64
	for _, ids := range batchIDs {
		require.Len(t, ids, perBatch)
		for i := 1; i < perBatch; i++ {
			require.Equal(t, ids[0]+uint64(i), ids[i], "batch IDs must be contiguous in batch order")
		}
		got = append(got, ids...)
	}
	got = append(got, singleIDs...)

	const n = batches*perBatch + singles
	sort.Slice(got, func(a, b int) bool { return got[a] < got[b] })
	want := make([]uint64, n)
	for i := range want {
		want[i] = uint64(i + 1)
	}
	require.Equal(t, want, got)

	all, err := s.GetMessages(ctx, chatID, database.WithAscending(), database.WithLimit(n+1))
	require.NoError(t, err)
	require.Equal(t, want, messageIDs(all))
	require.Equal(t, uint64(n), all[len(all)-1].UnreadSeq)
	requireEventLog(t, s, chatID, n)
}

func testStore_PutMessages_ConcurrentIdempotent(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// Concurrent identical batches must collapse to one: exactly one creates,
	// the rest replay the same messages.
	inputs := []messaging.MessageInput{
		{SenderID: sender, Content: textContent("a"), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: sender, Content: textContent("b"), Timestamp: at(2), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: sender, Content: textContent("c"), Timestamp: at(3), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	}
	const n = 25
	var wg sync.WaitGroup
	got := make([][]uint64, n)
	createds := make([]bool, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			msgs, created, err := s.PutMessages(ctx, chatID, inputs)
			if err != nil {
				errs[i] = err
				return
			}
			got[i] = messageIDs(msgs)
			createds[i] = created
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}

	var createdCount int
	for i := 0; i < n; i++ {
		require.Equal(t, []uint64{1, 2, 3}, got[i])
		if createds[i] {
			createdCount++
		}
	}
	require.Equal(t, 1, createdCount)

	// One batch landed and logged; the replays logged nothing.
	all, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3}, messageIDs(all))
	requireEventLog(t, s, chatID, 3)
}

func testStore_PutMessages_EventDelta(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()
	batch := func(n int, ts int64) []*messaging.Message {
		inputs := make([]messaging.MessageInput, n)
		for i := range inputs {
			inputs[i] = messaging.MessageInput{SenderID: sender, Content: textContent("m"), Timestamp: at(ts + int64(i)), ClientMessageID: generateClientID(), CountsTowardUnread: true}
		}
		msgs, _, err := s.PutMessages(ctx, chatID, inputs)
		require.NoError(t, err)
		return msgs
	}

	// A batch of 5: IDs and event sequences 1..5, every event a send.
	batch(5, 1)
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, uint64(5), head)

	// The page limit counts events, not stored rows, so pages may end inside
	// the batch and the next resumes right after.
	page, next, err := s.GetEventDelta(ctx, chatID, 0, head, 2)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, messageIDs(page))
	require.Equal(t, uint64(2), next)
	page, next, err = s.GetEventDelta(ctx, chatID, 2, head, 2)
	require.NoError(t, err)
	require.Equal(t, []uint64{3, 4}, messageIDs(page))
	require.Equal(t, uint64(4), next)
	page, next, err = s.GetEventDelta(ctx, chatID, 4, head, 2)
	require.NoError(t, err)
	require.Equal(t, []uint64{5}, messageIDs(page))
	require.Equal(t, uint64(5), next)

	// A cursor inside the batch (a client that saw its third message on the
	// live stream) catches up on the rest of it only.
	page, next, err = s.GetEventDelta(ctx, chatID, 3, head, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{4, 5}, messageIDs(page))
	require.Equal(t, uint64(5), next)

	// A head inside the batch bounds the read there.
	page, next, err = s.GetEventDelta(ctx, chatID, 1, 3, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{2, 3}, messageIDs(page))
	require.Equal(t, uint64(3), next)

	// Edit and delete messages in the middle of the batch: each leaves its
	// place in the batch and surfaces once, at its new event.
	edited, err := s.EditMessage(ctx, chatID, &messagingpb.MessageId{Value: 3}, textContent("edited"), at(50), 3)
	require.NoError(t, err)
	require.Equal(t, uint64(6), edited.EventSequence)
	deleted, err := s.DeleteMessage(ctx, chatID, &messagingpb.MessageId{Value: 2}, sender, at(51), 2)
	require.NoError(t, err)
	require.Equal(t, uint64(7), deleted.EventSequence)

	// Then a single send (ID 6, event 8) and another batch (IDs 7..9, events
	// 9..11), so the log interleaves batches, singles, edits and deletes, and
	// event sequences have run ahead of message IDs.
	single, _, err := s.PutMessage(ctx, chatID, sender, textContent("single"), at(60), generateClientID(), true)
	require.NoError(t, err)
	require.Equal(t, uint64(8), single.EventSequence)
	second := batch(3, 70)
	require.Equal(t, []uint64{7, 8, 9}, messageIDs(second))
	for i, msg := range second {
		require.Equal(t, uint64(9+i), msg.EventSequence)
	}
	head, err = s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, uint64(11), head)

	// Read whole, each message appears once at its latest event, in event order.
	want := []uint64{1, 4, 5, 3, 2, 6, 7, 8, 9}
	all, next, err := s.GetEventDelta(ctx, chatID, 0, head, 100)
	require.NoError(t, err)
	require.Equal(t, want, messageIDs(all))
	require.Equal(t, head, next)
	got, err := s.GetMessage(ctx, chatID, &messagingpb.MessageId{Value: 8})
	require.NoError(t, err)
	require.Equal(t, got.EventSequence, all[7].EventSequence)

	// Walked a page at a time at any page size, the log yields the same
	// messages, and every page advances the cursor by exactly its limit (or to
	// the head): no event is skipped or read twice.
	for _, limit := range []int{1, 2, 3, 4} {
		var walked []uint64
		cursor := uint64(0)
		for cursor < head {
			page, next, err := s.GetEventDelta(ctx, chatID, cursor, head, limit)
			require.NoError(t, err)
			require.Equal(t, min(cursor+uint64(limit), head), next, "limit %d from %d", limit, cursor)
			walked = append(walked, messageIDs(page)...)
			cursor = next
		}
		require.Equal(t, want, walked, "limit %d", limit)
	}

	// From a cursor inside the second batch, only the rest of it.
	page, next, err = s.GetEventDelta(ctx, chatID, 9, head, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{8, 9}, messageIDs(page))
	require.Equal(t, head, next)

	// A reader holds head 11 while message 8 (in the second batch) is edited and
	// message 6 (the single) deleted, at events 12 and 13. Their events inside
	// the held range are now superseded by events past it, which the live stream
	// delivers, so the held read drops them rather than hand back their newer
	// state out of event order; the cursor still reaches the held head.
	heldHead := head
	_, err = s.EditMessage(ctx, chatID, &messagingpb.MessageId{Value: 8}, textContent("late edit"), at(80), 10)
	require.NoError(t, err)
	_, err = s.DeleteMessage(ctx, chatID, &messagingpb.MessageId{Value: 6}, sender, at(81), 8)
	require.NoError(t, err)
	page, next, err = s.GetEventDelta(ctx, chatID, 7, heldHead, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{7, 9}, messageIDs(page))
	require.Equal(t, heldHead, next)

	// Past the held head, each surfaces once at its new event.
	page, next, err = s.GetEventDelta(ctx, chatID, heldHead, 13, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{8, 6}, messageIDs(page))
	require.Equal(t, uint64(13), next)
	requireEventLog(t, s, chatID, 13)
}

func testStore_PutMessages_EventDeltaDefaultPage(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// Three full batches: events 1..147, the third batch holding 99..147.
	for b := 0; b < 3; b++ {
		inputs := make([]messaging.MessageInput, messaging.MaxMessagesPerPut)
		for i := range inputs {
			inputs[i] = messaging.MessageInput{SenderID: sender, Content: textContent("m"), Timestamp: at(int64(b*100 + i)), ClientMessageID: generateClientID(), CountsTowardUnread: true}
		}
		_, _, err := s.PutMessages(ctx, chatID, inputs)
		require.NoError(t, err)
	}
	const total = 3 * messaging.MaxMessagesPerPut
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, uint64(total), head)

	// The default page (limit <= 0) is 100 events, so the first page ends
	// inside the third batch and the second resumes right after.
	page, next, err := s.GetEventDelta(ctx, chatID, 0, head, 0)
	require.NoError(t, err)
	require.Len(t, page, 100)
	require.Equal(t, uint64(1), page[0].ID.Value)
	require.Equal(t, uint64(100), page[99].ID.Value)
	require.Equal(t, uint64(100), next)
	page, next, err = s.GetEventDelta(ctx, chatID, next, head, 0)
	require.NoError(t, err)
	require.Len(t, page, total-100)
	require.Equal(t, uint64(101), page[0].ID.Value)
	require.Equal(t, uint64(total), page[len(page)-1].ID.Value)
	require.Equal(t, head, next)
}

func testStore_PutMessages_EventLogPerChat(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatA := generateChatID()
	chatB := generateChatID()
	sender := model.MustGenerateUserID()
	send := func(chatID *commonpb.ChatId, n int) {
		inputs := make([]messaging.MessageInput, n)
		for i := range inputs {
			inputs[i] = messaging.MessageInput{SenderID: sender, Content: textContent("m"), Timestamp: at(int64(i + 1)), ClientMessageID: generateClientID(), CountsTowardUnread: true}
		}
		_, _, err := s.PutMessages(ctx, chatID, inputs)
		require.NoError(t, err)
	}

	// Interleaved writes to two chats, concurrently, each keep their own log
	// from 1, untouched by the other's.
	var wg sync.WaitGroup
	for _, c := range []struct {
		chatID *commonpb.ChatId
		sizes  []int
	}{{chatA, []int{3, 1, 4}}, {chatB, []int{2, 5}}} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, n := range c.sizes {
				send(c.chatID, n)
			}
		}()
	}
	wg.Wait()
	requireEventLog(t, s, chatA, 8)
	requireEventLog(t, s, chatB, 7)
}

func testStore_EventLog_ConcurrentMixedWriters(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// Seed 20 messages (IDs and events 1..20) for the editors and deleters.
	const seeded = 20
	seed := make([]messaging.MessageInput, seeded)
	for i := range seed {
		seed[i] = messaging.MessageInput{SenderID: sender, Content: textContent("seed"), Timestamp: at(int64(i + 1)), ClientMessageID: generateClientID(), CountsTowardUnread: true}
	}
	_, _, err := s.PutMessages(ctx, chatID, seed)
	require.NoError(t, err)

	// Every kind of log writer at once. Sends lock both heads; edits and
	// deletes lock only the event-log head, so this is where a numbering race
	// between the two would show. Each editor and deleter owns its message, so
	// none of them expects a conflict: the only contention is on the heads.
	const (
		singleSenders = 5
		singlesEach   = 3
		batchers      = 4
		batchSize     = 4
		editors       = 5 // editor j edits message j+1
		editsEach     = 3
		deleters      = 5 // deleter j deletes message 11+j
	)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error
	fail := func(err error) {
		mu.Lock()
		errs = append(errs, err)
		mu.Unlock()
	}
	batchIDs := make([][]uint64, batchers)
	for j := 0; j < singleSenders; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < singlesEach; i++ {
				if _, _, err := s.PutMessage(ctx, chatID, sender, textContent("single"), at(100), generateClientID(), true); err != nil {
					fail(err)
				}
			}
		}()
	}
	for j := 0; j < batchers; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			inputs := make([]messaging.MessageInput, batchSize)
			for i := range inputs {
				inputs[i] = messaging.MessageInput{SenderID: sender, Content: textContent("batch"), Timestamp: at(200), ClientMessageID: generateClientID(), CountsTowardUnread: true}
			}
			msgs, _, err := s.PutMessages(ctx, chatID, inputs)
			if err != nil {
				fail(err)
				return
			}
			batchIDs[j] = messageIDs(msgs)
		}()
	}
	for j := 0; j < editors; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := &messagingpb.MessageId{Value: uint64(j + 1)}
			expected := uint64(j + 1)
			for i := 0; i < editsEach; i++ {
				edited, err := s.EditMessage(ctx, chatID, id, textContent(fmt.Sprintf("edit %d", i)), at(300), expected)
				if err != nil {
					fail(err)
					return
				}
				expected = edited.EventSequence
			}
		}()
	}
	for j := 0; j < deleters; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.DeleteMessage(ctx, chatID, &messagingpb.MessageId{Value: uint64(11 + j)}, sender, at(400), uint64(11+j)); err != nil {
				fail(err)
			}
		}()
	}
	wg.Wait()
	require.Empty(t, errs)

	// Every write took exactly one event, and batches stayed contiguous.
	const messages = seeded + singleSenders*singlesEach + batchers*batchSize
	const events = messages + editors*editsEach + deleters
	for _, ids := range batchIDs {
		require.Len(t, ids, batchSize)
		for i := 1; i < batchSize; i++ {
			require.Equal(t, ids[0]+uint64(i), ids[i])
		}
	}
	requireEventLog(t, s, chatID, events)

	// The log's view of the edited and deleted messages is their final state.
	for j := 0; j < editors; j++ {
		got, err := s.GetMessage(ctx, chatID, &messagingpb.MessageId{Value: uint64(j + 1)})
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("edit %d", editsEach-1), messageText(got))
	}
	for j := 0; j < deleters; j++ {
		got, err := s.GetMessage(ctx, chatID, &messagingpb.MessageId{Value: uint64(11 + j)})
		require.NoError(t, err)
		requireDeleted(t, got, sender, at(400))
	}
}

// requireEventLog checks a chat's event log against its messages. The head is
// wantHead. Walked one event per page from 0, the cursor advances by exactly
// one each time, so every event from 1 to the head exists and the log is
// gapless. Walked in pages of 7, which end inside batches, every message from
// 1 to the highest ID appears exactly once, at its current event_sequence, in
// ascending event order: no event is lost, repeated or misnumbered.
func requireEventLog(t *testing.T, s messaging.Store, chatID *commonpb.ChatId, wantHead uint64) {
	t.Helper()
	ctx := context.Background()
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, wantHead, head)

	for cursor := uint64(0); cursor < head; cursor++ {
		_, next, err := s.GetEventDelta(ctx, chatID, cursor, head, 1)
		require.NoError(t, err)
		require.Equal(t, cursor+1, next, "event %d", cursor+1)
	}

	var walked []*messaging.Message
	for cursor := uint64(0); cursor < head; {
		page, next, err := s.GetEventDelta(ctx, chatID, cursor, head, 7)
		require.NoError(t, err)
		require.Equal(t, min(cursor+7, head), next)
		walked = append(walked, page...)
		cursor = next
	}
	all, err := s.GetMessages(ctx, chatID, database.WithAscending(), database.WithLimit(len(walked)+1))
	require.NoError(t, err)
	current := make(map[uint64]uint64, len(all))
	for _, msg := range all {
		current[msg.ID.Value] = msg.EventSequence
	}
	require.Len(t, walked, len(all), "every message appears in the log exactly once")
	seen := make(map[uint64]bool, len(walked))
	for i, msg := range walked {
		require.False(t, seen[msg.ID.Value], "message %d repeated", msg.ID.Value)
		seen[msg.ID.Value] = true
		require.Equal(t, current[msg.ID.Value], msg.EventSequence, "message %d", msg.ID.Value)
		if i > 0 {
			require.Greater(t, msg.EventSequence, walked[i-1].EventSequence)
		}
	}
	for id := uint64(1); id <= uint64(len(all)); id++ {
		require.True(t, seen[id], "message %d missing from the log", id)
	}
}

func testStore_GetMessage_NotFound(t *testing.T, s messaging.Store) {
	ctx := context.Background()

	// Unknown chat.
	_, err := s.GetMessage(ctx, generateChatID(), &messagingpb.MessageId{Value: 1})
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)

	// Known chat, unknown message.
	chatID := generateChatID()
	_, _, err = s.PutMessage(ctx, chatID, model.MustGenerateUserID(), textContent("a"), at(1), generateClientID(), true)
	require.NoError(t, err)
	_, err = s.GetMessage(ctx, chatID, &messagingpb.MessageId{Value: 999})
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)
}

func testStore_MessageExists(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()

	// Unknown chat → false, no error.
	exists, err := s.MessageExists(ctx, generateChatID(), &messagingpb.MessageId{Value: 1})
	require.NoError(t, err)
	require.False(t, exists)

	msg, _, err := s.PutMessage(ctx, chatID, model.MustGenerateUserID(), textContent("a"), at(1), generateClientID(), true)
	require.NoError(t, err)

	// Existing message → true.
	exists, err = s.MessageExists(ctx, chatID, msg.ID)
	require.NoError(t, err)
	require.True(t, exists)

	// Known chat, unknown message → false.
	exists, err = s.MessageExists(ctx, chatID, &messagingpb.MessageId{Value: 999})
	require.NoError(t, err)
	require.False(t, exists)
}

func testStore_GetMessageUnreadSeq(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// Unknown chat → not found, no error.
	unreadSeq, exists, err := s.GetMessageUnreadSeq(ctx, generateChatID(), &messagingpb.MessageId{Value: 1})
	require.NoError(t, err)
	require.False(t, exists)
	require.Zero(t, unreadSeq)

	// not-counts, counts, not-counts, counts → unread_seq: 0, 1, 1, 2. Each
	// message answers with its own, which is not its ID.
	counts := []bool{false, true, false, true}
	want := []uint64{0, 1, 1, 2}
	for i, c := range counts {
		msg, _, err := s.PutMessage(ctx, chatID, sender, textContent("m"), at(int64(i+1)), generateClientID(), c)
		require.NoError(t, err)
		require.Equal(t, want[i], msg.UnreadSeq)
	}
	for i := range counts {
		unreadSeq, exists, err := s.GetMessageUnreadSeq(ctx, chatID, &messagingpb.MessageId{Value: uint64(i + 1)})
		require.NoError(t, err)
		require.True(t, exists)
		require.Equal(t, want[i], unreadSeq, "message %d", i+1)
	}

	// Known chat, unknown message → not found.
	_, exists, err = s.GetMessageUnreadSeq(ctx, chatID, &messagingpb.MessageId{Value: 999})
	require.NoError(t, err)
	require.False(t, exists)

	// A message's unread_seq is fixed at its send: neither an edit nor a
	// delete moves it, on the message or on this read.
	edited, err := s.EditMessage(ctx, chatID, &messagingpb.MessageId{Value: 2}, textContent("edited"), at(10), 2)
	require.NoError(t, err)
	require.Equal(t, uint64(1), edited.UnreadSeq)
	deleted, err := s.DeleteMessage(ctx, chatID, &messagingpb.MessageId{Value: 4}, sender, at(11), 4)
	require.NoError(t, err)
	require.Equal(t, uint64(2), deleted.UnreadSeq)
	for i := range counts {
		unreadSeq, _, err := s.GetMessageUnreadSeq(ctx, chatID, &messagingpb.MessageId{Value: uint64(i + 1)})
		require.NoError(t, err)
		require.Equal(t, want[i], unreadSeq, "message %d", i+1)
		got, err := s.GetMessage(ctx, chatID, &messagingpb.MessageId{Value: uint64(i + 1)})
		require.NoError(t, err)
		require.Equal(t, want[i], got.UnreadSeq, "message %d", i+1)
	}
}

func testStore_GetLatestEventSequence(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// An unknown chat has no messages, so its head is 0.
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Zero(t, head)

	// Every event is a new message, so the head advances in lockstep with the
	// message ID on each send.
	for i := uint64(1); i <= 3; i++ {
		msg, _, err := s.PutMessage(ctx, chatID, sender, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)

		got, err := s.GetLatestEventSequence(ctx, chatID)
		require.NoError(t, err)
		require.Equal(t, msg.ID.Value, got)
		require.Equal(t, i, got)
	}

	// An idempotent replay assigns no new ID, so the head does not advance.
	clientID := generateClientID()
	_, created, err := s.PutMessage(ctx, chatID, sender, textContent("dup"), at(10), clientID, true)
	require.NoError(t, err)
	require.True(t, created)
	before, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)

	_, created, err = s.PutMessage(ctx, chatID, sender, textContent("dup"), at(11), clientID, true)
	require.NoError(t, err)
	require.False(t, created)
	after, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func testStore_GetLatestEventSequencesForChats(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	sender := model.MustGenerateUserID()

	// Two chats with messages (distinct heads) and one with none.
	chatA := generateChatID()
	for i := 1; i <= 3; i++ {
		_, _, err := s.PutMessage(ctx, chatA, sender, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
	}
	chatB := generateChatID()
	_, _, err := s.PutMessage(ctx, chatB, sender, textContent("m"), at(1), generateClientID(), true)
	require.NoError(t, err)
	empty := generateChatID()

	// Empty input yields an empty map, not an error.
	out, err := s.GetLatestEventSequencesForChats(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, out)

	// Each chat's head is keyed by its raw chat ID; a duplicate request collapses
	// and a chat with no messages (head 0) is omitted so a missing key means 0.
	out, err = s.GetLatestEventSequencesForChats(ctx, []*commonpb.ChatId{chatA, chatB, empty, chatA})
	require.NoError(t, err)
	require.Len(t, out, 2)
	require.Equal(t, uint64(3), out[string(chatA.Value)])
	require.Equal(t, uint64(1), out[string(chatB.Value)])
	_, ok := out[string(empty.Value)]
	require.False(t, ok)

	// Each head matches the single-chat accessor.
	for _, chatID := range []*commonpb.ChatId{chatA, chatB} {
		want, err := s.GetLatestEventSequence(ctx, chatID)
		require.NoError(t, err)
		require.Equal(t, want, out[string(chatID.Value)])
	}
}

func testStore_GetMessagesPaging(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	for i := 1; i <= 5; i++ {
		_, _, err := s.PutMessage(ctx, chatID, sender, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
	}

	// Ascending, full set.
	asc, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3, 4, 5}, messageIDs(asc))

	// Descending, full set.
	desc, err := s.GetMessages(ctx, chatID, database.WithDescending())
	require.NoError(t, err)
	require.Equal(t, []uint64{5, 4, 3, 2, 1}, messageIDs(desc))

	// Ascending, page 1 (limit 2) then page 2 via token.
	page1, err := s.GetMessages(ctx, chatID, database.WithAscending(), database.WithLimit(2))
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, messageIDs(page1))

	token := messaging.PageTokenFromID(page1[len(page1)-1].ID)
	page2, err := s.GetMessages(ctx, chatID, database.WithAscending(), database.WithLimit(2), database.WithPagingToken(token))
	require.NoError(t, err)
	require.Equal(t, []uint64{3, 4}, messageIDs(page2))

	// Descending paging.
	dpage1, err := s.GetMessages(ctx, chatID, database.WithDescending(), database.WithLimit(2))
	require.NoError(t, err)
	require.Equal(t, []uint64{5, 4}, messageIDs(dpage1))
	dtoken := messaging.PageTokenFromID(dpage1[len(dpage1)-1].ID)
	dpage2, err := s.GetMessages(ctx, chatID, database.WithDescending(), database.WithLimit(2), database.WithPagingToken(dtoken))
	require.NoError(t, err)
	require.Equal(t, []uint64{3, 2}, messageIDs(dpage2))

	// Unknown chat → empty.
	empty, err := s.GetMessages(ctx, generateChatID(), database.WithAscending())
	require.NoError(t, err)
	require.Empty(t, empty)
}

func testStore_GetMessagesByRefs(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatA := generateChatID()
	chatB := generateChatID()
	sender := model.MustGenerateUserID()

	for i := 1; i <= 5; i++ {
		_, _, err := s.PutMessage(ctx, chatA, sender, textContent("a"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
	}
	for i := 1; i <= 3; i++ {
		_, _, err := s.PutMessage(ctx, chatB, sender, textContent("b"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
	}

	// Single chat: existing only, deduped, ascending by ID.
	got, err := s.GetMessagesByRefs(ctx, refs(chatA, 4, 2, 99, 2))
	require.NoError(t, err)
	require.Equal(t, []uint64{2, 4}, messageIDs(got))

	// Cross-chat batch: one message from each of two chats comes back in one
	// call, each carrying its owning chat ID.
	mixed, err := s.GetMessagesByRefs(ctx, []messaging.MessageRef{
		{ChatID: chatA, MessageID: &messagingpb.MessageId{Value: 5}},
		{ChatID: chatB, MessageID: &messagingpb.MessageId{Value: 2}},
		{ChatID: chatB, MessageID: &messagingpb.MessageId{Value: 99}}, // missing → omitted
	})
	require.NoError(t, err)
	require.Len(t, mixed, 2)
	byChat := make(map[string]*messaging.Message)
	for _, m := range mixed {
		byChat[string(m.ChatID.Value)] = m
	}
	require.Equal(t, uint64(5), byChat[string(chatA.Value)].ID.Value)
	require.Equal(t, uint64(2), byChat[string(chatB.Value)].ID.Value)

	empty, err := s.GetMessagesByRefs(ctx, refs(chatA, 100, 200))
	require.NoError(t, err)
	require.Empty(t, empty)

	none, err := s.GetMessagesByRefs(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, none)
}

func testStore_GetEventDelta(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// Empty chat: nothing in range; nextCursor is the unchanged cursor.
	empty, next, err := s.GetEventDelta(ctx, chatID, 0, 0, 100)
	require.NoError(t, err)
	require.Empty(t, empty)
	require.Equal(t, uint64(0), next)

	// Seed 5 messages; event_seq == seq == 1..5, so the head is 5.
	for i := uint64(1); i <= 5; i++ {
		_, _, err := s.PutMessage(ctx, chatID, sender, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
	}
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, uint64(5), head)

	// From the beginning: every message at its current state, ascending by
	// event_sequence (which equals its message ID while every event is a send). The
	// cursor advances to the head.
	all, next, err := s.GetEventDelta(ctx, chatID, 0, head, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3, 4, 5}, messageIDs(all))
	for _, m := range all {
		require.Equal(t, m.ID.Value, m.EventSequence)
	}
	require.Equal(t, uint64(5), next)

	// From a mid cursor: only events past it.
	tail, next, err := s.GetEventDelta(ctx, chatID, 2, head, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{3, 4, 5}, messageIDs(tail))
	require.Equal(t, uint64(5), next)

	// Limit bounds how many events are scanned; nextCursor is the last of them, so
	// the next page resumes right after.
	page, next, err := s.GetEventDelta(ctx, chatID, 0, head, 2)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, messageIDs(page))
	require.Equal(t, uint64(2), next)

	// A cursor at or past the head returns nothing and doesn't move.
	none, next, err := s.GetEventDelta(ctx, chatID, 5, head, 100)
	require.NoError(t, err)
	require.Empty(t, none)
	require.Equal(t, uint64(5), next)

	// limit <= 0 falls back to the default page size (all 5 fit here).
	def, next, err := s.GetEventDelta(ctx, chatID, 0, head, 0)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3, 4, 5}, messageIDs(def))
	require.Equal(t, uint64(5), next)
}

func testStore_EditMessage(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// Editing in an unknown chat is a not-found.
	_, err := s.EditMessage(ctx, chatID, &messagingpb.MessageId{Value: 1}, textContent("x"), at(1), 1)
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)

	// Seed 3 messages: IDs and event_seq are 1..3, the head is 3.
	for i := uint64(1); i <= 3; i++ {
		_, _, err := s.PutMessage(ctx, chatID, sender, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
	}

	// Unknown message in a known chat is a not-found.
	_, err = s.EditMessage(ctx, chatID, &messagingpb.MessageId{Value: 99}, textContent("x"), at(9), 1)
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)

	// A stale expected event_sequence is a conflict: it returns the current,
	// unmodified state and advances nothing.
	current, err := s.EditMessage(ctx, chatID, &messagingpb.MessageId{Value: 2}, textContent("edited"), at(9), 999)
	require.ErrorIs(t, err, messaging.ErrEventSequenceConflict)
	require.Equal(t, uint64(2), current.ID.Value)
	require.Equal(t, uint64(2), current.EventSequence)
	require.Equal(t, "m", messageText(current)) // still the original text
	require.True(t, current.LastEditedTs.IsZero())
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, uint64(3), head)

	// Edit message 2 with the matching expected event_sequence.
	editedTs := at(100)
	edited, err := s.EditMessage(ctx, chatID, &messagingpb.MessageId{Value: 2}, textContent("edited"), editedTs, 2)
	require.NoError(t, err)
	require.Equal(t, uint64(2), edited.ID.Value)      // message ID unchanged — the sequence stays gapless
	require.Equal(t, uint64(4), edited.EventSequence) // re-stamped to the new event-log head
	require.Equal(t, "edited", messageText(edited))   // content replaced
	require.True(t, editedTs.Equal(edited.LastEditedTs))

	// The event-log head advanced by one; the message-ID head did NOT (no ID minted).
	head, err = s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, uint64(4), head)

	// GetMessage now returns the edited content at its advanced event_sequence.
	got, err := s.GetMessage(ctx, chatID, &messagingpb.MessageId{Value: 2})
	require.NoError(t, err)
	require.Equal(t, uint64(4), got.EventSequence)
	require.Equal(t, "edited", messageText(got))
	require.True(t, editedTs.Equal(got.LastEditedTs))

	// The event-log delta returns each message once at its latest event: the
	// untouched 1 and 3, then the edited message re-stamped to the head (4). Message
	// 2's create event is superseded by its edit event and dropped.
	delta, _, err := s.GetEventDelta(ctx, chatID, 0, head, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 3, 2}, messageIDs(delta))

	// A second edit of the same message must supply its NOW-current event_sequence
	// (4); the original expectation is stale. It advances the head again to 5.
	edited2, err := s.EditMessage(ctx, chatID, &messagingpb.MessageId{Value: 2}, textContent("edited again"), at(150), 4)
	require.NoError(t, err)
	require.Equal(t, uint64(2), edited2.ID.Value)
	require.Equal(t, uint64(5), edited2.EventSequence)
	require.Equal(t, "edited again", messageText(edited2))

	// A later send proves the divergence: it takes the next message ID (gapless: 4)
	// but the next event-log head (6), so its event_sequence now exceeds its ID.
	next, _, err := s.PutMessage(ctx, chatID, sender, textContent("after"), at(200), generateClientID(), true)
	require.NoError(t, err)
	require.Equal(t, uint64(4), next.ID.Value)
	require.Equal(t, uint64(6), next.EventSequence)
	requireSendInEventLog(t, s, chatID, 5, next)
}

func testStore_DeleteMessage(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	// Deleting in an unknown chat is a not-found.
	_, err := s.DeleteMessage(ctx, chatID, &messagingpb.MessageId{Value: 1}, sender, at(1), 1)
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)

	// Seed 3 messages: IDs and event_seq are 1..3, the head is 3.
	for i := uint64(1); i <= 3; i++ {
		_, _, err := s.PutMessage(ctx, chatID, sender, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
	}

	// Unknown message in a known chat is a not-found.
	_, err = s.DeleteMessage(ctx, chatID, &messagingpb.MessageId{Value: 99}, sender, at(9), 1)
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)

	// A stale expected event_sequence is a conflict: it returns the current,
	// unmodified state and advances nothing.
	current, err := s.DeleteMessage(ctx, chatID, &messagingpb.MessageId{Value: 2}, sender, at(9), 999)
	require.ErrorIs(t, err, messaging.ErrEventSequenceConflict)
	require.Equal(t, uint64(2), current.ID.Value)
	require.Equal(t, uint64(2), current.EventSequence)
	require.Equal(t, "m", messageText(current)) // still text, not tombstoned
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, uint64(3), head)

	// Delete message 2 with the matching expected event_sequence.
	deletedTs := at(100)
	tombstone, err := s.DeleteMessage(ctx, chatID, &messagingpb.MessageId{Value: 2}, sender, deletedTs, 2)
	require.NoError(t, err)
	require.Equal(t, uint64(2), tombstone.ID.Value)      // message ID unchanged — the sequence stays gapless
	require.Equal(t, uint64(4), tombstone.EventSequence) // re-stamped to the new event-log head
	requireDeleted(t, tombstone, sender, deletedTs)

	// The event-log head advanced by one; the message-ID head did NOT (no ID minted).
	head, err = s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, uint64(4), head)

	// GetMessage now returns the tombstone at its advanced event_sequence.
	got, err := s.GetMessage(ctx, chatID, &messagingpb.MessageId{Value: 2})
	require.NoError(t, err)
	require.Equal(t, uint64(4), got.EventSequence)
	requireDeleted(t, got, sender, deletedTs)

	// The event-log delta returns each message once at its latest event: the
	// untouched 1 and 3, then the tombstone re-stamped to the head (4). Message 2's
	// create event is superseded by its delete event and dropped.
	delta, _, err := s.GetEventDelta(ctx, chatID, 0, head, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 3, 2}, messageIDs(delta))

	// A later send proves the divergence: it takes the next message ID (gapless: 4)
	// but the next event-log head (5), so its event_sequence now exceeds its ID.
	next, _, err := s.PutMessage(ctx, chatID, sender, textContent("after"), at(200), generateClientID(), true)
	require.NoError(t, err)
	require.Equal(t, uint64(4), next.ID.Value)
	require.Equal(t, uint64(5), next.EventSequence)
	requireSendInEventLog(t, s, chatID, 4, next)
}

// requireSendInEventLog asserts a send's event-log entry sits at the send's own
// event_sequence, not at its message ID: a client caught up to prevHead (the head
// just before the send) must find exactly the send in its next delta, and the
// cursor must reach the new head. Once edits or deletes have moved the event-log
// head past the message-ID head the two differ, and an entry keyed by the ID
// would land at or below prevHead, where the catch-up never looks.
func requireSendInEventLog(t *testing.T, s messaging.Store, chatID *commonpb.ChatId, prevHead uint64, sent *messaging.Message) {
	t.Helper()
	ctx := context.Background()
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, sent.EventSequence, head)
	delta, cursor, err := s.GetEventDelta(ctx, chatID, prevHead, head, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{sent.ID.Value}, messageIDs(delta))
	require.Equal(t, sent.EventSequence, delta[0].EventSequence)
	require.Equal(t, head, cursor)
}

// requireDeleted asserts a message is a tombstone: its content is a single
// DeletedContent carrying the expected deleter and deletion timestamp.
func requireDeleted(t *testing.T, m *messaging.Message, deletedBy *commonpb.UserId, deletedTs time.Time) {
	t.Helper()
	require.Len(t, m.Content, 1)
	deleted := m.Content[0].GetDeleted()
	require.NotNil(t, deleted)
	require.Equal(t, deletedBy.Value, deleted.DeletedBy.GetValue())
	require.True(t, deletedTs.Equal(deleted.DeletedTs.AsTime()))
}

// chatShapes are the chat ID shapes the pointer tests run against: a store may
// lay pointers out differently per chat type (the DynamoDB store keeps a DM's
// on one item and a group's on one item per member), and the Store contract
// must hold for both.
var chatShapes = []struct {
	name       string
	generateID func() *commonpb.ChatId
}{
	{name: "dm", generateID: generateChatID},
	{name: "group", generateID: chat.MustGenerateGroupChatID},
}

func testStore_GetPointersForChats(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	userA := model.MustGenerateUserID()
	userB := model.MustGenerateUserID()

	// Mixed shapes in one batch: A and C are DMs, B and D are groups.
	chatA := generateChatID()
	chatB := chat.MustGenerateGroupChatID()
	chatC := generateChatID()               // no pointers
	chatD := chat.MustGenerateGroupChatID() // no pointers

	for _, c := range []*commonpb.ChatId{chatA, chatB, chatC, chatD} {
		_, _, err := s.PutMessage(ctx, c, userA, textContent("m"), at(1), generateClientID(), true)
		require.NoError(t, err)
	}

	// userA holds both types in chat A, and userB one; userB holds one in chat B.
	_, _, err := s.AdvancePointer(ctx, chatA, userA, messagingpb.Pointer_DELIVERED, &messagingpb.MessageId{Value: 1}, 0)
	require.NoError(t, err)
	_, _, err = s.AdvancePointer(ctx, chatA, userA, messagingpb.Pointer_READ, &messagingpb.MessageId{Value: 1}, 0)
	require.NoError(t, err)
	_, _, err = s.AdvancePointer(ctx, chatA, userB, messagingpb.Pointer_READ, &messagingpb.MessageId{Value: 1}, 0)
	require.NoError(t, err)
	_, _, err = s.AdvancePointer(ctx, chatB, userB, messagingpb.Pointer_DELIVERED, &messagingpb.MessageId{Value: 1}, 0)
	require.NoError(t, err)

	// Batch across chats: A and B return the named members' pointers — every
	// type a member holds — and C and D (no pointers) are absent from the map.
	members := []*commonpb.UserId{userA, userB}
	got, err := s.GetPointersForChats(ctx, []messaging.PointerRef{
		{ChatID: chatA, Members: members},
		{ChatID: chatB, Members: members},
		{ChatID: chatC, Members: members},
		{ChatID: chatD, Members: members},
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.ElementsMatch(t,
		[]string{
			pointerKey(messagingpb.Pointer_DELIVERED, userA, 1),
			pointerKey(messagingpb.Pointer_READ, userA, 1),
			pointerKey(messagingpb.Pointer_READ, userB, 1),
		},
		pointerKeysOf(got[string(chatA.Value)]),
	)
	require.Equal(t,
		[]string{pointerKey(messagingpb.Pointer_DELIVERED, userB, 1)},
		pointerKeysOf(got[string(chatB.Value)]),
	)
	_, ok := got[string(chatC.Value)]
	require.False(t, ok)
	_, ok = got[string(chatD.Value)]
	require.False(t, ok)

	// Only the named members come back, whatever else the chat holds: a ref
	// naming one DM member returns that member's pointers alone.
	got, err = s.GetPointersForChats(ctx, []messaging.PointerRef{
		{ChatID: chatA, Members: []*commonpb.UserId{userB}},
	})
	require.NoError(t, err)
	require.Equal(t,
		[]string{pointerKey(messagingpb.Pointer_READ, userB, 1)},
		pointerKeysOf(got[string(chatA.Value)]),
	)

	// Repeated refs collapse: a chat named twice, and a member named twice,
	// each return their pointers once.
	got, err = s.GetPointersForChats(ctx, []messaging.PointerRef{
		{ChatID: chatA, Members: []*commonpb.UserId{userA, userA}},
		{ChatID: chatA, Members: []*commonpb.UserId{userB}},
		{ChatID: chatB, Members: []*commonpb.UserId{userB}},
		{ChatID: chatB, Members: []*commonpb.UserId{userB}},
	})
	require.NoError(t, err)
	require.Len(t, got[string(chatA.Value)], 3)
	require.Len(t, got[string(chatB.Value)], 1)

	empty, err := s.GetPointersForChats(ctx, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func testStore_Pointers(t *testing.T, s messaging.Store) {
	for _, shape := range chatShapes {
		t.Run(shape.name, func(t *testing.T) {
			testStore_Pointers_Shape(t, s, shape.generateID())
		})
	}
}

func testStore_Pointers_Shape(t *testing.T, s messaging.Store, chatID *commonpb.ChatId) {
	ctx := context.Background()
	userA := model.MustGenerateUserID()
	userB := model.MustGenerateUserID()

	for i := 1; i <= 5; i++ {
		_, _, err := s.PutMessage(ctx, chatID, userA, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
	}

	// No pointers initially.
	pointers, err := s.GetPointers(ctx, chatID)
	require.NoError(t, err)
	require.Empty(t, pointers)

	// Advance userB's DELIVERED to 3. The advanced pointer is returned, carrying
	// the value it was moved to and its last-advanced timestamp.
	pointer, advanced, err := s.AdvancePointer(ctx, chatID, userB, messagingpb.Pointer_DELIVERED, &messagingpb.MessageId{Value: 3}, 0)
	require.NoError(t, err)
	require.True(t, advanced)
	require.EqualValues(t, 3, pointer.Value.Value)
	require.NotNil(t, pointer.Ts)
	advancedTs := pointer.Ts.AsTime()

	// Moving backward is a no-op, which returns no pointer.
	pointer, advanced, err = s.AdvancePointer(ctx, chatID, userB, messagingpb.Pointer_DELIVERED, &messagingpb.MessageId{Value: 2}, 0)
	require.NoError(t, err)
	require.False(t, advanced)
	require.Nil(t, pointer)

	// Moving to the same value is a no-op.
	pointer, advanced, err = s.AdvancePointer(ctx, chatID, userB, messagingpb.Pointer_DELIVERED, &messagingpb.MessageId{Value: 3}, 0)
	require.NoError(t, err)
	require.False(t, advanced)
	require.Nil(t, pointer)

	// Neither no-op touched the stored pointer: it is still at 3, with the
	// timestamp of the advance that put it there.
	pointers, err = s.GetPointers(ctx, chatID)
	require.NoError(t, err)
	require.Len(t, pointers, 1)
	require.EqualValues(t, 3, pointers[0].Value.Value)
	require.True(t, pointers[0].Ts.AsTime().Equal(advancedTs))

	// Forward advances.
	pointer, advanced, err = s.AdvancePointer(ctx, chatID, userB, messagingpb.Pointer_DELIVERED, &messagingpb.MessageId{Value: 5}, 0)
	require.NoError(t, err)
	require.True(t, advanced)
	require.EqualValues(t, 5, pointer.Value.Value)

	// READ is a distinct pointer type; advance it for userB and a pointer for userA.
	_, advanced, err = s.AdvancePointer(ctx, chatID, userB, messagingpb.Pointer_READ, &messagingpb.MessageId{Value: 4}, 0)
	require.NoError(t, err)
	require.True(t, advanced)
	_, advanced, err = s.AdvancePointer(ctx, chatID, userA, messagingpb.Pointer_READ, &messagingpb.MessageId{Value: 5}, 0)
	require.NoError(t, err)
	require.True(t, advanced)

	pointers, err = s.GetPointers(ctx, chatID)
	require.NoError(t, err)
	require.ElementsMatch(t,
		[]string{
			pointerKey(messagingpb.Pointer_DELIVERED, userB, 5),
			pointerKey(messagingpb.Pointer_READ, userB, 4),
			pointerKey(messagingpb.Pointer_READ, userA, 5),
		},
		pointerKeysOf(pointers),
	)

	// Members' pointers are independent: a no-op for one member leaves the
	// other's untouched, and an advance for one member moves only their own.
	_, advanced, err = s.AdvancePointer(ctx, chatID, userA, messagingpb.Pointer_READ, &messagingpb.MessageId{Value: 1}, 0)
	require.NoError(t, err)
	require.False(t, advanced)
	_, advanced, err = s.AdvancePointer(ctx, chatID, userB, messagingpb.Pointer_READ, &messagingpb.MessageId{Value: 5}, 0)
	require.NoError(t, err)
	require.True(t, advanced)

	pointers, err = s.GetPointers(ctx, chatID)
	require.NoError(t, err)
	require.ElementsMatch(t,
		[]string{
			pointerKey(messagingpb.Pointer_DELIVERED, userB, 5),
			pointerKey(messagingpb.Pointer_READ, userB, 5),
			pointerKey(messagingpb.Pointer_READ, userA, 5),
		},
		pointerKeysOf(pointers),
	)
}

func testStore_AdvancePointer_NoExistenceCheck(t *testing.T, s messaging.Store) {
	for _, shape := range chatShapes {
		t.Run(shape.name, func(t *testing.T) {
			testStore_AdvancePointer_NoExistenceCheck_Shape(t, s, shape.generateID())
		})
	}
}

func testStore_AdvancePointer_NoExistenceCheck_Shape(t *testing.T, s messaging.Store, chatID *commonpb.ChatId) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	for i := 1; i <= 3; i++ {
		_, _, err := s.PutMessage(ctx, chatID, user, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
	}

	// Forward advances. The advanced pointer is returned, carrying its
	// last-advanced timestamp.
	pointer, advanced, err := s.AdvancePointer(ctx, chatID, user, messagingpb.Pointer_READ, &messagingpb.MessageId{Value: 2}, 0)
	require.NoError(t, err)
	require.True(t, advanced)
	require.EqualValues(t, 2, pointer.Value.Value)
	require.NotNil(t, pointer.Ts)

	// Backward is a no-op, which returns no pointer.
	pointer, advanced, err = s.AdvancePointer(ctx, chatID, user, messagingpb.Pointer_READ, &messagingpb.MessageId{Value: 1}, 0)
	require.NoError(t, err)
	require.False(t, advanced)
	require.Nil(t, pointer)

	pointers, err := s.GetPointers(ctx, chatID)
	require.NoError(t, err)
	require.Len(t, pointers, 1)
	require.Equal(t, uint64(2), pointers[0].Value.Value)
}

func testStore_Pointers_UnreadSeq(t *testing.T, s messaging.Store) {
	for _, shape := range chatShapes {
		t.Run(shape.name, func(t *testing.T) {
			testStore_Pointers_UnreadSeq_Shape(t, s, shape.generateID())
		})
	}
}

// testStore_Pointers_UnreadSeq_Shape pins the unread_seq a READ pointer
// records (see Store.AdvancePointer): the advance that moves the pointer
// records it, the returned pointer and every read carry it, a no-op records
// nothing, a DELIVERED pointer never carries one, and a 0 is carried as a
// value, not dropped. On a DM both members' records share an item, so each
// member's must stay their own.
func testStore_Pointers_UnreadSeq_Shape(t *testing.T, s messaging.Store, chatID *commonpb.ChatId) {
	ctx := context.Background()
	userA := model.MustGenerateUserID()
	userB := model.MustGenerateUserID()

	// not-counts, counts, not-counts, counts → unread_seq: 0, 1, 1, 2, so a
	// pointer's unread_seq is not its value.
	unreadSeqs := make(map[uint64]uint64)
	for i, counts := range []bool{false, true, false, true} {
		msg, _, err := s.PutMessage(ctx, chatID, userA, textContent("m"), at(int64(i+1)), generateClientID(), counts)
		require.NoError(t, err)
		unreadSeqs[msg.ID.Value] = msg.UnreadSeq
	}
	advance := func(userID *commonpb.UserId, pointerType messagingpb.Pointer_Type, value, unreadSeq uint64) (*messagingpb.Pointer, bool) {
		pointer, advanced, err := s.AdvancePointer(ctx, chatID, userID, pointerType, &messagingpb.MessageId{Value: value}, unreadSeq)
		require.NoError(t, err)
		return pointer, advanced
	}
	requireReads := func(want ...string) {
		t.Helper()
		pointers, err := s.GetPointers(ctx, chatID)
		require.NoError(t, err)
		require.ElementsMatch(t, want, recordedPointerKeysOf(pointers), "GetPointers")
		byChat, err := s.GetPointersForChats(ctx, []messaging.PointerRef{{ChatID: chatID, Members: []*commonpb.UserId{userA, userB}}})
		require.NoError(t, err)
		require.ElementsMatch(t, want, recordedPointerKeysOf(byChat[string(chatID.Value)]), "GetPointersForChats")
	}

	// userA reads message 1, which precedes every message counting toward
	// unread: the pointer carries 0, present.
	pointer, advanced := advance(userA, messagingpb.Pointer_READ, 1, unreadSeqs[1])
	require.True(t, advanced)
	require.NotNil(t, pointer.UnreadSeq)
	require.Zero(t, pointer.UnreadSeq.Value)
	requireReads(recordedPointerKey(messagingpb.Pointer_READ, userA, 1, 0))

	// A DELIVERED pointer never carries one, whatever the caller passes.
	pointer, advanced = advance(userA, messagingpb.Pointer_DELIVERED, 4, unreadSeqs[4])
	require.True(t, advanced)
	require.Nil(t, pointer.UnreadSeq)

	// userB reads message 3: their own record, beside userA's.
	pointer, advanced = advance(userB, messagingpb.Pointer_READ, 3, unreadSeqs[3])
	require.True(t, advanced)
	require.Equal(t, uint64(1), pointer.UnreadSeq.GetValue())
	requireReads(
		recordedPointerKey(messagingpb.Pointer_READ, userA, 1, 0),
		recordedPointerKey(messagingpb.Pointer_DELIVERED, userA, 4, noUnreadSeq),
		recordedPointerKey(messagingpb.Pointer_READ, userB, 3, 1),
	)

	// userA reads on to message 4: their record moves with the pointer, and
	// userB's is untouched.
	pointer, advanced = advance(userA, messagingpb.Pointer_READ, 4, unreadSeqs[4])
	require.True(t, advanced)
	require.Equal(t, uint64(2), pointer.UnreadSeq.GetValue())
	requireReads(
		recordedPointerKey(messagingpb.Pointer_READ, userA, 4, 2),
		recordedPointerKey(messagingpb.Pointer_DELIVERED, userA, 4, noUnreadSeq),
		recordedPointerKey(messagingpb.Pointer_READ, userB, 3, 1),
	)

	// A no-op records nothing, whatever unread_seq it names: at the pointer's
	// value, and behind it.
	pointer, advanced = advance(userA, messagingpb.Pointer_READ, 4, 99)
	require.False(t, advanced)
	require.Nil(t, pointer)
	pointer, advanced = advance(userB, messagingpb.Pointer_READ, 2, 99)
	require.False(t, advanced)
	require.Nil(t, pointer)
	requireReads(
		recordedPointerKey(messagingpb.Pointer_READ, userA, 4, 2),
		recordedPointerKey(messagingpb.Pointer_DELIVERED, userA, 4, noUnreadSeq),
		recordedPointerKey(messagingpb.Pointer_READ, userB, 3, 1),
	)
}

func testStore_Reactions_AddRemove(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	// A group, so the self-reaction read below is in scope (it is group-only).
	chatID := generateGroupChatID()
	userA := model.MustGenerateUserID()
	userB := model.MustGenerateUserID()
	userC := model.MustGenerateUserID()

	msg, _, err := s.PutMessage(ctx, chatID, userA, textContent("react to me"), at(1), generateClientID(), true)
	require.NoError(t, err)
	msgID := msg.ID
	const emoji = "👍"

	// First reactor: count 1, sequence 1, reacted-by-self, sampled.
	r, created, tooMany, err := s.AddReaction(ctx, chatID, msgID, userA, emoji, at(1))
	require.NoError(t, err)
	require.True(t, created)
	require.False(t, tooMany)
	require.Equal(t, uint64(1), r.Count)
	require.Equal(t, uint64(1), r.Version)
	// The add's result is the reactor's own view: their own entry, at the
	// version the add produced and when.
	require.NotNil(t, r.Self)
	require.Equal(t, userA.Value, r.Self.UserID.Value)
	require.Equal(t, uint64(1), r.Self.Version)
	require.Equal(t, at(1), r.Self.ReactedTs)
	require.Len(t, r.SampleReactors, 1)
	require.Equal(t, userA.Value, r.SampleReactors[0].UserID.Value)

	// Re-adding the same emoji is an idempotent no-op: nothing advances, and the
	// self view is the original add's, not the retry's time.
	again, created, _, err := s.AddReaction(ctx, chatID, msgID, userA, emoji, at(2))
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, uint64(1), again.Count)
	require.Equal(t, uint64(1), again.Version)
	require.NotNil(t, again.Self)
	require.Equal(t, userA.Value, again.Self.UserID.Value)
	require.Equal(t, uint64(1), again.Self.Version)
	require.Equal(t, at(1), again.Self.ReactedTs)

	// Second reactor: count 2, sequence advances, sample ordered most-recent-first.
	r, created, _, err = s.AddReaction(ctx, chatID, msgID, userB, emoji, at(3))
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, uint64(2), r.Count)
	require.Equal(t, uint64(2), r.Version)
	require.Len(t, r.SampleReactors, 2)
	require.Equal(t, userB.Value, r.SampleReactors[0].UserID.Value) // most recent first
	require.Equal(t, userA.Value, r.SampleReactors[1].UserID.Value)
	// Each sampled reactor carries the version that added them.
	require.Equal(t, uint64(2), r.SampleReactors[0].Version)
	require.Equal(t, uint64(1), r.SampleReactors[1].Version)
	require.True(t, at(3).Equal(r.SampleReactors[0].ReactedTs))

	// Summary reports the emoji with the shared aggregate; Self is left
	// false for the server to overlay.
	summary, err := s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	require.Len(t, summary, 1)
	require.Equal(t, emoji, summary[0].Emoji)
	require.Equal(t, uint64(2), summary[0].Count)
	require.Nil(t, summary[0].Self)

	// Self-reaction lookup is per-user, and reports the version that added it
	// and when.
	present, err := s.GetSelfReactions(ctx, chatID, userA, []*messagingpb.MessageId{msgID})
	require.NoError(t, err)
	require.Len(t, present, 1)
	require.Equal(t, msgID.Value, present[0].MessageID.Value)
	require.Equal(t, emoji, present[0].Emoji)
	require.Equal(t, uint64(1), present[0].Version)
	require.Equal(t, at(1), present[0].ReactedTs)
	present, err = s.GetSelfReactions(ctx, chatID, userC, []*messagingpb.MessageId{msgID})
	require.NoError(t, err)
	require.Empty(t, present)

	// Remove A: count drops to 1, sequence advances.
	r, removed, err := s.RemoveReaction(ctx, chatID, msgID, userA, emoji)
	require.NoError(t, err)
	require.True(t, removed)
	require.Equal(t, uint64(1), r.Count)
	require.Equal(t, uint64(3), r.Version)
	require.Len(t, r.SampleReactors, 1)
	require.Equal(t, userB.Value, r.SampleReactors[0].UserID.Value)

	// Removing A again is an idempotent no-op; B's reaction still stands.
	r, removed, err = s.RemoveReaction(ctx, chatID, msgID, userA, emoji)
	require.NoError(t, err)
	require.False(t, removed)
	require.Equal(t, uint64(1), r.Count)
	require.Equal(t, uint64(3), r.Version)

	// Remove the last reactor: the aggregate reports count 0 but keeps advancing
	// its sequence, and the emoji drops out of the summary.
	r, removed, err = s.RemoveReaction(ctx, chatID, msgID, userB, emoji)
	require.NoError(t, err)
	require.True(t, removed)
	require.NotNil(t, r)
	require.Equal(t, uint64(0), r.Count)
	require.Equal(t, uint64(4), r.Version)
	require.Empty(t, r.SampleReactors)

	summary, err = s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	require.Empty(t, summary)

	// Re-adding resurrects the emoji but its sequence continues monotonically, so
	// a client never mistakes the new state for stale.
	r, created, _, err = s.AddReaction(ctx, chatID, msgID, userA, emoji, at(10))
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, uint64(1), r.Count)
	require.Equal(t, uint64(5), r.Version)
	require.Len(t, r.SampleReactors, 1)
	require.Equal(t, userA.Value, r.SampleReactors[0].UserID.Value)
}

// testStore_Reactions_SelfReactions pins the viewer-addressed overlay read: it
// reports exactly the viewer's current reactions on exactly the requested
// messages of a group, each at the version that added it, across a set of IDs
// wide enough to span more than one query window — and refuses a DM, whose
// overlay is the caller's to answer from the sample.
func testStore_Reactions_SelfReactions(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateGroupChatID()
	viewer := model.MustGenerateUserID()
	other := model.MustGenerateUserID()

	// Messages 1..70: far enough apart that IDs 1 and 70 fall in separate runs of
	// the store's range read (see the DynamoDB store's maxSummaryRefGap).
	var ids []*messagingpb.MessageId
	for i := 1; i <= 70; i++ {
		msg, _, err := s.PutMessage(ctx, chatID, other, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
		ids = append(ids, msg.ID)
	}
	// Every add gets its own time, so the overlay's timestamps are checkable
	// per reaction rather than all one value.
	add := func(user *commonpb.UserId, id *messagingpb.MessageId, emoji string, ts time.Time) *messaging.Reaction {
		r, created, tooMany, err := s.AddReaction(ctx, chatID, id, user, emoji, ts)
		require.NoError(t, err)
		require.True(t, created)
		require.False(t, tooMany)
		return r
	}

	// Message 1: viewer holds two emoji, other holds one of them (added first,
	// so the viewer's 👍 is version 2 while their ❤️ is version 1).
	add(other, ids[0], "👍", at(100))
	add(viewer, ids[0], "❤️", at(101))
	add(viewer, ids[0], "👍", at(102))
	// Message 2: only the other user reacted.
	add(other, ids[1], "🔥", at(103))
	// Message 3: the viewer reacted, then removed — nothing to report.
	add(viewer, ids[2], "🔥", at(104))
	_, removed, err := s.RemoveReaction(ctx, chatID, ids[2], viewer, "🔥")
	require.NoError(t, err)
	require.True(t, removed)
	// Message 4: the viewer removed and re-added, so their reaction sits at the
	// re-add's version (3) and time, not the original's (1).
	add(viewer, ids[3], "🎉", at(105))
	_, removed, err = s.RemoveReaction(ctx, chatID, ids[3], viewer, "🎉")
	require.NoError(t, err)
	require.True(t, removed)
	readd := add(viewer, ids[3], "🎉", at(106))
	require.Equal(t, uint64(3), readd.Version)
	require.Equal(t, at(106), readd.Self.ReactedTs)
	// Message 70: viewer reacted, in the far window.
	add(viewer, ids[69], "👍", at(107))
	// Message 5: viewer reacted, but it won't be asked about.
	add(viewer, ids[4], "👍", at(108))

	type key struct {
		seq   uint64
		emoji string
	}
	type entry struct {
		version uint64
		ts      time.Time
	}
	collect := func(present []messaging.SelfReaction) map[key]entry {
		got := make(map[key]entry, len(present))
		for _, self := range present {
			got[key{self.MessageID.Value, self.Emoji}] = entry{self.Version, self.ReactedTs}
		}
		return got
	}
	// Ask about 1..4 and 70 (plus a duplicate and an unknown ID): the answer is
	// exactly the viewer's live reactions on those, not message 5's, not the
	// removed one, and not the other user's — each at the version and time of
	// the add that holds.
	present, err := s.GetSelfReactions(ctx, chatID, viewer, []*messagingpb.MessageId{ids[69], ids[0], ids[1], ids[2], ids[3], ids[0], {Value: 999}})
	require.NoError(t, err)
	require.Equal(t, map[key]entry{
		{ids[0].Value, "❤️"}: {1, at(101)},
		{ids[0].Value, "👍"}:  {2, at(102)},
		{ids[3].Value, "🎉"}:  {3, at(106)},
		{ids[69].Value, "👍"}: {1, at(107)},
	}, collect(present))

	// The other user's view of the same messages is theirs alone.
	present, err = s.GetSelfReactions(ctx, chatID, other, []*messagingpb.MessageId{ids[0], ids[1], ids[3]})
	require.NoError(t, err)
	require.Equal(t, map[key]entry{
		{ids[0].Value, "👍"}: {1, at(100)},
		{ids[1].Value, "🔥"}: {1, at(103)},
	}, collect(present))

	// Nothing asked, nothing answered.
	present, err = s.GetSelfReactions(ctx, chatID, viewer, nil)
	require.NoError(t, err)
	require.Empty(t, present)

	// A DM is refused outright, reacted or not: the store keeps no per-viewer
	// rows for one, so an empty answer would be a lie.
	dmID := generateChatID()
	msg, _, err := s.PutMessage(ctx, dmID, other, textContent("m"), at(1), generateClientID(), true)
	require.NoError(t, err)
	r, created, tooMany, err := s.AddReaction(ctx, dmID, msg.ID, viewer, "👍", at(2))
	require.NoError(t, err)
	require.True(t, created)
	require.False(t, tooMany)
	require.NotNil(t, r.Self)
	_, err = s.GetSelfReactions(ctx, dmID, viewer, []*messagingpb.MessageId{msg.ID})
	require.ErrorIs(t, err, messaging.ErrSelfReactionsGroupOnly)
	// The DM's add and remove are otherwise whole: the reactor is listed, and
	// the removal lands.
	reactors, _, _, err := s.GetReactors(ctx, dmID, msg.ID, "👍")
	require.NoError(t, err)
	require.Len(t, reactors, 1)
	_, removed, err = s.RemoveReaction(ctx, dmID, msg.ID, viewer, "👍")
	require.NoError(t, err)
	require.True(t, removed)
}

func testStore_Reactions_SummariesByRefs(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	user := model.MustGenerateUserID()

	// Three messages (IDs 1..3); only 1 and 3 get reactions, msg1 with two emoji.
	var ids []*messagingpb.MessageId
	for i := 1; i <= 3; i++ {
		msg, _, err := s.PutMessage(ctx, chatID, user, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
		ids = append(ids, msg.ID)
	}
	_, _, _, err := s.AddReaction(ctx, chatID, ids[0], user, "👍", at(1))
	require.NoError(t, err)
	_, _, _, err = s.AddReaction(ctx, chatID, ids[0], user, "❤️", at(2))
	require.NoError(t, err)
	_, _, _, err = s.AddReaction(ctx, chatID, ids[2], user, "❤️", at(3))
	require.NoError(t, err)

	// Batch get by refs echoes every requested message, ordered by ID: messages
	// with reactions carry their full emoji set together, while the reactionless
	// message (ids[1]) and the unknown ID (999) come back with empty summaries
	// rather than being omitted. Duplicate refs collapse.
	byRefs, err := s.GetReactionSummariesByRefs(ctx, chatID, []*messagingpb.MessageId{ids[2], ids[0], ids[1], ids[0], {Value: 999}})
	require.NoError(t, err)
	require.Len(t, byRefs, 4)
	require.Equal(t, ids[0].Value, byRefs[0].MessageID.Value)
	require.Len(t, byRefs[0].Reactions, 2)
	require.Equal(t, ids[1].Value, byRefs[1].MessageID.Value)
	require.Empty(t, byRefs[1].Reactions)
	require.Equal(t, ids[2].Value, byRefs[2].MessageID.Value)
	require.Len(t, byRefs[2].Reactions, 1)
	require.Equal(t, "❤️", byRefs[2].Reactions[0].Emoji)
	require.Equal(t, uint64(999), byRefs[3].MessageID.Value)
	require.Empty(t, byRefs[3].Reactions)

	// Empty input → empty result, no error.
	empty, err := s.GetReactionSummariesByRefs(ctx, chatID, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func testStore_Reactions_SummariesPaging(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	userA := model.MustGenerateUserID()
	userB := model.MustGenerateUserID()

	// Five messages (IDs 1..5). Reactions land on 1, 2, and 4; 3 and 5 stay
	// reactionless so the page is exercised across interior and trailing gaps.
	var ids []*messagingpb.MessageId
	for i := 1; i <= 5; i++ {
		msg, _, err := s.PutMessage(ctx, chatID, userA, textContent("m"), at(int64(i)), generateClientID(), true)
		require.NoError(t, err)
		ids = append(ids, msg.ID)
	}
	// msg1 carries two distinct emoji; msg2 and msg4 one each.
	_, _, _, err := s.AddReaction(ctx, chatID, ids[0], userA, "👍", at(1))
	require.NoError(t, err)
	_, _, _, err = s.AddReaction(ctx, chatID, ids[0], userB, "❤️", at(2))
	require.NoError(t, err)
	_, _, _, err = s.AddReaction(ctx, chatID, ids[1], userA, "👍", at(3))
	require.NoError(t, err)
	_, _, _, err = s.AddReaction(ctx, chatID, ids[3], userA, "🎉", at(4))
	require.NoError(t, err)

	// reactionCounts maps each summary to its number of distinct emoji, so the
	// per-message aggregate can be asserted alongside the ordering.
	reactionCounts := func(summaries []*messaging.ReactionSummary) []int {
		out := make([]int, len(summaries))
		for i, summary := range summaries {
			out[i] = len(summary.Reactions)
		}
		return out
	}

	// Ascending, full set: every message is present in ID order — including the
	// reactionless 3 and 5, returned with empty summaries rather than skipped.
	asc, err := s.GetReactionSummaries(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3, 4, 5}, summaryIDs(asc))
	require.Equal(t, []int{2, 1, 0, 1, 0}, reactionCounts(asc))

	// Descending, full set: reverse ID order, gaps still present.
	desc, err := s.GetReactionSummaries(ctx, chatID, database.WithDescending())
	require.NoError(t, err)
	require.Equal(t, []uint64{5, 4, 3, 2, 1}, summaryIDs(desc))
	require.Equal(t, []int{0, 1, 0, 1, 2}, reactionCounts(desc))

	// Ascending paging: the limit counts messages, not reactions, so msg1's two
	// emoji come back together as one summary. Pages are [1,2], [3,4], [5].
	apage1, err := s.GetReactionSummaries(ctx, chatID, database.WithAscending(), database.WithLimit(2))
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, summaryIDs(apage1))
	require.Equal(t, []int{2, 1}, reactionCounts(apage1))

	// Page 2 resumes strictly after the cursor: the reactionless msg3 leads with
	// an empty summary, ahead of msg4's reaction.
	atoken := messaging.PageTokenFromID(apage1[len(apage1)-1].MessageID)
	apage2, err := s.GetReactionSummaries(ctx, chatID, database.WithAscending(), database.WithLimit(2), database.WithPagingToken(atoken))
	require.NoError(t, err)
	require.Equal(t, []uint64{3, 4}, summaryIDs(apage2))
	require.Equal(t, []int{0, 1}, reactionCounts(apage2))

	// The final page is short (one message left) and trails with the reactionless
	// msg5.
	atoken2 := messaging.PageTokenFromID(apage2[len(apage2)-1].MessageID)
	apage3, err := s.GetReactionSummaries(ctx, chatID, database.WithAscending(), database.WithLimit(2), database.WithPagingToken(atoken2))
	require.NoError(t, err)
	require.Equal(t, []uint64{5}, summaryIDs(apage3))
	require.Equal(t, []int{0}, reactionCounts(apage3))

	// Paging past the end yields an empty page (no error).
	atoken3 := messaging.PageTokenFromID(apage3[len(apage3)-1].MessageID)
	apage4, err := s.GetReactionSummaries(ctx, chatID, database.WithAscending(), database.WithLimit(2), database.WithPagingToken(atoken3))
	require.NoError(t, err)
	require.Empty(t, apage4)

	// Descending paging mirrors ascending: pages are [5,4], [3,2], [1].
	dpage1, err := s.GetReactionSummaries(ctx, chatID, database.WithDescending(), database.WithLimit(2))
	require.NoError(t, err)
	require.Equal(t, []uint64{5, 4}, summaryIDs(dpage1))
	require.Equal(t, []int{0, 1}, reactionCounts(dpage1))

	dtoken := messaging.PageTokenFromID(dpage1[len(dpage1)-1].MessageID)
	dpage2, err := s.GetReactionSummaries(ctx, chatID, database.WithDescending(), database.WithLimit(2), database.WithPagingToken(dtoken))
	require.NoError(t, err)
	require.Equal(t, []uint64{3, 2}, summaryIDs(dpage2))
	require.Equal(t, []int{0, 1}, reactionCounts(dpage2))

	dtoken2 := messaging.PageTokenFromID(dpage2[len(dpage2)-1].MessageID)
	dpage3, err := s.GetReactionSummaries(ctx, chatID, database.WithDescending(), database.WithLimit(2), database.WithPagingToken(dtoken2))
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, summaryIDs(dpage3))
	require.Equal(t, []int{2}, reactionCounts(dpage3))

	// An unknown chat has no messages, hence no summaries.
	empty, err := s.GetReactionSummaries(ctx, generateChatID(), database.WithAscending())
	require.NoError(t, err)
	require.Empty(t, empty)
}

func testStore_Reactions_SampleCap(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()

	msg, _, err := s.PutMessage(ctx, chatID, model.MustGenerateUserID(), textContent("popular"), at(1), generateClientID(), true)
	require.NoError(t, err)
	msgID := msg.ID
	const emoji = "👍"

	// React with more users than the stored sample holds, at increasing times so
	// recency order is well-defined.
	total := messaging.MaxStoredSampleReactors + messaging.MaxSampleReactors
	users := make([]*commonpb.UserId, total)
	var last *messaging.Reaction
	for i := 0; i < total; i++ {
		users[i] = model.MustGenerateUserID()
		last, _, _, err = s.AddReaction(ctx, chatID, msgID, users[i], emoji, at(int64(i+1)))
		require.NoError(t, err)
	}

	// The surfaced sample is capped at MaxSampleReactors and holds the most-recent
	// reactors (by timestamp), in descending order — even though more were stored.
	require.Equal(t, uint64(total), last.Count)
	require.Len(t, last.SampleReactors, messaging.MaxSampleReactors)
	for i := 0; i < messaging.MaxSampleReactors; i++ {
		require.Equal(t, users[total-1-i].Value, last.SampleReactors[i].UserID.Value)
	}

	// Remove every reactor retained in the stored sample (the most-recent
	// MaxStoredSampleReactors). With no backfill, the surfaced sample empties even
	// though earlier reactors remain — the count stays accurate.
	for i := total - messaging.MaxStoredSampleReactors; i < total; i++ {
		_, removed, err := s.RemoveReaction(ctx, chatID, msgID, users[i], emoji)
		require.NoError(t, err)
		require.True(t, removed)
	}

	summary, err := s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	require.Len(t, summary, 1)
	require.Equal(t, uint64(messaging.MaxSampleReactors), summary[0].Count)
	require.Empty(t, summary[0].SampleReactors)
}

func testStore_Reactions_TypeCap(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	userA := model.MustGenerateUserID()
	userB := model.MustGenerateUserID()

	msg, _, err := s.PutMessage(ctx, chatID, userA, textContent("popular"), at(1), generateClientID(), true)
	require.NoError(t, err)
	msgID := msg.ID

	// Fill the message to its distinct-emoji cap. (The store treats the emoji as
	// an opaque key; real-emoji validity is enforced one layer up.)
	for i := 0; i < messaging.MaxReactionTypesPerMessage; i++ {
		_, created, tooMany, err := s.AddReaction(ctx, chatID, msgID, userA, fmt.Sprintf("e-%d", i), at(int64(i)))
		require.NoError(t, err)
		require.True(t, created)
		require.False(t, tooMany)
	}

	// One more distinct emoji is rejected.
	r, created, tooMany, err := s.AddReaction(ctx, chatID, msgID, userA, "e-over", at(1))
	require.NoError(t, err)
	require.False(t, created)
	require.True(t, tooMany)
	require.Nil(t, r)

	// Re-adding an already-present emoji (different user) never trips the cap.
	_, created, tooMany, err = s.AddReaction(ctx, chatID, msgID, userB, "e-0", at(1))
	require.NoError(t, err)
	require.True(t, created)
	require.False(t, tooMany)

	// Emptying an emoji frees a slot for a new distinct one.
	_, _, err = s.RemoveReaction(ctx, chatID, msgID, userA, "e-1")
	require.NoError(t, err)
	r, created, tooMany, err = s.AddReaction(ctx, chatID, msgID, userA, "e-over", at(1))
	require.NoError(t, err)
	require.True(t, created)
	require.False(t, tooMany)
	require.NotNil(t, r)
}

// testStore_Reactions_TypeCapConcurrent pins that the type cap is exact under
// contention, not a best-effort check: activations racing for the last slots
// on a message must admit exactly as many as remain and refuse the rest, with
// no error and no overshoot. Every activation compare-and-sets the message's
// type count in its own transaction, so the losers re-decide against the count
// that won.
func testStore_Reactions_TypeCapConcurrent(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	user := model.MustGenerateUserID()

	msg, _, err := s.PutMessage(ctx, chatID, user, textContent("popular"), at(1), generateClientID(), true)
	require.NoError(t, err)
	msgID := msg.ID

	// Fill to ten below the cap sequentially, then race twenty distinct emoji
	// for the ten remaining slots.
	const remaining = 10
	const contenders = 2 * remaining
	prefill := messaging.MaxReactionTypesPerMessage - remaining
	for i := 0; i < prefill; i++ {
		_, created, tooMany, err := s.AddReaction(ctx, chatID, msgID, user, fmt.Sprintf("pre-%d", i), at(1))
		require.NoError(t, err)
		require.True(t, created)
		require.False(t, tooMany)
	}

	var wg sync.WaitGroup
	results := make([]struct {
		created, tooMany bool
		err              error
	}, contenders)
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, created, tooMany, err := s.AddReaction(ctx, chatID, msgID, user, fmt.Sprintf("race-%d", i), at(2))
			results[i].created, results[i].tooMany, results[i].err = created, tooMany, err
		}(i)
	}
	wg.Wait()

	var admitted, refused int
	for _, r := range results {
		require.NoError(t, r.err)
		switch {
		case r.created && !r.tooMany:
			admitted++
		case !r.created && r.tooMany:
			refused++
		default:
			t.Fatalf("activation neither admitted nor refused: created=%v tooMany=%v", r.created, r.tooMany)
		}
	}
	require.Equal(t, remaining, admitted)
	require.Equal(t, contenders-remaining, refused)

	// The message sits exactly at the cap, and one more distinct emoji is refused.
	summary, err := s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	require.Len(t, summary, messaging.MaxReactionTypesPerMessage)
	_, created, tooMany, err := s.AddReaction(ctx, chatID, msgID, user, "one-more", at(3))
	require.NoError(t, err)
	require.False(t, created)
	require.True(t, tooMany)
}

func testStore_Reactions_GetReactors(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()

	msg, _, err := s.PutMessage(ctx, chatID, sender, textContent("react"), at(1), generateClientID(), true)
	require.NoError(t, err)
	msgID := msg.ID
	const emoji = "👍"

	// Before anyone reacts there is no aggregate: an empty page at version 0.
	none, version, hasMore, err := s.GetReactors(ctx, chatID, msgID, emoji)
	require.NoError(t, err)
	require.Empty(t, none)
	require.Zero(t, version)
	require.False(t, hasMore)

	// Five reactors, added in order u0..u4 but stamped with DECREASING timestamps:
	// the list is ordered by reaction order (the version that added each
	// reactor), never by the display timestamp, so recency order is u4..u0.
	users := make([]*commonpb.UserId, 5)
	for i := range users {
		users[i] = model.MustGenerateUserID()
		_, _, _, err := s.AddReaction(ctx, chatID, msgID, users[i], emoji, at(int64(10-i)))
		require.NoError(t, err)
	}

	reactorIDs := func(reactors []*messaging.Reactor) [][]byte {
		out := make([][]byte, len(reactors))
		for i, r := range reactors {
			out[i] = r.UserID.Value
		}
		return out
	}
	reactorVersions := func(reactors []*messaging.Reactor) []uint64 {
		out := make([]uint64, len(reactors))
		for i, r := range reactors {
			out[i] = r.Version
		}
		return out
	}

	// Full list, most-recent-first, each reactor carrying the version that added
	// them and its display timestamp; the aggregate version is the last add.
	all, version, hasMore, err := s.GetReactors(ctx, chatID, msgID, emoji)
	require.NoError(t, err)
	require.False(t, hasMore)
	require.Equal(t, uint64(5), version)
	require.Equal(t, [][]byte{users[4].Value, users[3].Value, users[2].Value, users[1].Value, users[0].Value}, reactorIDs(all))
	require.Equal(t, []uint64{5, 4, 3, 2, 1}, reactorVersions(all))
	require.True(t, at(6).Equal(all[0].ReactedTs))

	// Page through two at a time, carrying the cursor forward.
	page1, _, hasMore, err := s.GetReactors(ctx, chatID, msgID, emoji, database.WithLimit(2))
	require.NoError(t, err)
	require.True(t, hasMore)
	require.Equal(t, [][]byte{users[4].Value, users[3].Value}, reactorIDs(page1))

	page2, _, hasMore, err := s.GetReactors(ctx, chatID, msgID, emoji, database.WithLimit(2), database.WithPagingToken(messaging.ReactorPageToken(page1[len(page1)-1])))
	require.NoError(t, err)
	require.True(t, hasMore)
	require.Equal(t, [][]byte{users[2].Value, users[1].Value}, reactorIDs(page2))

	page3, _, hasMore, err := s.GetReactors(ctx, chatID, msgID, emoji, database.WithLimit(2), database.WithPagingToken(messaging.ReactorPageToken(page2[len(page2)-1])))
	require.NoError(t, err)
	require.False(t, hasMore)
	require.Equal(t, [][]byte{users[0].Value}, reactorIDs(page3))

	// Paging past the last reactor is an empty page.
	page4, _, hasMore, err := s.GetReactors(ctx, chatID, msgID, emoji, database.WithLimit(2), database.WithPagingToken(messaging.ReactorPageToken(page3[len(page3)-1])))
	require.NoError(t, err)
	require.False(t, hasMore)
	require.Empty(t, page4)

	// A page whose limit exactly equals the available count must report
	// hasMore false — there is no next page.
	exact, _, hasMore, err := s.GetReactors(ctx, chatID, msgID, emoji, database.WithLimit(5))
	require.NoError(t, err)
	require.False(t, hasMore)
	require.Len(t, exact, 5)

	// A removal advances the aggregate version without adding a row, and a re-add
	// lands at the top under a fresh version: the list is reaction order, so a
	// returning reactor is the most recent.
	_, removed, err := s.RemoveReaction(ctx, chatID, msgID, users[2], emoji)
	require.NoError(t, err)
	require.True(t, removed)
	after, version, _, err := s.GetReactors(ctx, chatID, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, uint64(6), version)
	require.Equal(t, [][]byte{users[4].Value, users[3].Value, users[1].Value, users[0].Value}, reactorIDs(after))
	_, _, _, err = s.AddReaction(ctx, chatID, msgID, users[2], emoji, at(1))
	require.NoError(t, err)
	readded, version, _, err := s.GetReactors(ctx, chatID, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, uint64(7), version)
	require.Equal(t, [][]byte{users[2].Value, users[4].Value, users[3].Value, users[1].Value, users[0].Value}, reactorIDs(readded))
	require.Equal(t, uint64(7), readded[0].Version)

	// Unknown emoji on the message: empty, no error.
	none, version, hasMore, err = s.GetReactors(ctx, chatID, msgID, "🚀")
	require.NoError(t, err)
	require.Empty(t, none)
	require.Zero(t, version)
	require.False(t, hasMore)

	// Every reactor leaving keeps the version (the aggregate is retained) while
	// the list empties.
	for _, u := range users {
		_, _, err := s.RemoveReaction(ctx, chatID, msgID, u, emoji)
		require.NoError(t, err)
	}
	none, version, hasMore, err = s.GetReactors(ctx, chatID, msgID, emoji)
	require.NoError(t, err)
	require.Empty(t, none)
	require.Equal(t, uint64(12), version)
	require.False(t, hasMore)
}

func textContent(text string) []*messagingpb.Content {
	return []*messagingpb.Content{{
		Type: &messagingpb.Content_Text{
			Text: &messagingpb.TextContent{Text: text},
		},
	}}
}

func systemContent(text string) []*messagingpb.Content {
	return []*messagingpb.Content{{
		Type: &messagingpb.Content_System{
			System: &messagingpb.SystemContent{
				FallbackText: text,
				Type: &messagingpb.SystemContent_UserJoined_{UserJoined: &messagingpb.SystemContent_UserJoined{
					UserId: model.MustGenerateUserID(),
					Method: &messagingpb.SystemContent_UserJoined_Direct_{Direct: &messagingpb.SystemContent_UserJoined_Direct{}},
				}},
			},
		},
	}}
}

func replyContent(repliedMessageID uint64, text string) []*messagingpb.Content {
	return []*messagingpb.Content{{
		Type: &messagingpb.Content_Reply{
			Reply: &messagingpb.ReplyContent{
				RepliedMessageId: &messagingpb.MessageId{Value: repliedMessageID},
				Content:          textContent(text),
			},
		},
	}}
}

// mediaContent builds a one-item media message referencing blobID as its ORIGINAL
// rendition — the shape a client sends.
func mediaContent(blobID *blobpb.BlobId) []*messagingpb.Content {
	return []*messagingpb.Content{{
		Type: &messagingpb.Content_Media{Media: &messagingpb.MediaContent{
			Items: []*blobpb.Media{{
				Renditions: []*blobpb.Rendition{{
					Role:   blobpb.Rendition_ORIGINAL,
					BlobId: blobID,
				}},
			}},
		}},
	}}
}

// linkPreviewContent builds a text message carrying link, with a preview of it
// whose image, if imageBlobID is set, references that blob as its ORIGINAL
// rendition — the shape a client sends.
func linkPreviewContent(text, link string, imageBlobID *blobpb.BlobId) []*messagingpb.Content {
	return []*messagingpb.Content{{
		Type: &messagingpb.Content_Text{
			Text: &messagingpb.TextContent{
				Text:         text,
				LinkPreviews: []*messagingpb.LinkPreview{linkPreview(link, imageBlobID)},
			},
		},
	}}
}

// linkPreview builds a preview of link, with an image referencing imageBlobID
// when set.
func linkPreview(link string, imageBlobID *blobpb.BlobId) *messagingpb.LinkPreview {
	p := &messagingpb.LinkPreview{
		Url:         link,
		Title:       "A page worth a look",
		Description: "What the page says of itself",
	}
	if imageBlobID != nil {
		p.Image = mediaContent(imageBlobID)[0].GetMedia().Items[0]
	}
	return p
}

// replyMediaContent builds a reply to repliedMessageID whose body is a media
// message referencing blobID.
func replyMediaContent(repliedMessageID uint64, blobID *blobpb.BlobId) []*messagingpb.Content {
	return []*messagingpb.Content{{
		Type: &messagingpb.Content_Reply{
			Reply: &messagingpb.ReplyContent{
				RepliedMessageId: &messagingpb.MessageId{Value: repliedMessageID},
				Content:          mediaContent(blobID),
			},
		},
	}}
}

// widgetContent builds a widget sharing username's profile, content only the
// server sends.
func widgetContent(username string) []*messagingpb.Content {
	return []*messagingpb.Content{{
		Type: &messagingpb.Content_Widget{Widget: &messagingpb.WidgetContent{
			Type: &messagingpb.WidgetContent_ShareProfile{ShareProfile: &messagingpb.ShareProfileWidget{
				Username: &commonpb.Username{Value: username},
			}},
		}},
	}}
}

// pollWidgetContent builds a message sending a poll.
func pollWidgetContent(pollID *pollpb.PollId) []*messagingpb.Content {
	return []*messagingpb.Content{{
		Type: &messagingpb.Content_Widget{Widget: &messagingpb.WidgetContent{
			Type: &messagingpb.WidgetContent_Poll{Poll: &messagingpb.PollWidget{PollId: pollID}},
		}},
	}}
}

// encryptedContent builds an end-to-end encrypted message under the DM scheme.
// The server never reads the ciphertext, so any bytes of a valid length stand
// in for one.
func encryptedContent(ciphertext byte) []*messagingpb.Content {
	return encryptedContentWithScheme(messagingpb.EncryptedContent_X25519_XCHACHA20POLY1305, ciphertext)
}

// chatKeyEncryptedContent is encryptedContent under a private group's scheme.
func chatKeyEncryptedContent(ciphertext byte) []*messagingpb.Content {
	return encryptedContentWithScheme(messagingpb.EncryptedContent_CHAT_KEY_XCHACHA20POLY1305, ciphertext)
}

func encryptedContentWithScheme(scheme messagingpb.EncryptedContent_Scheme, ciphertext byte) []*messagingpb.Content {
	return []*messagingpb.Content{{
		Type: &messagingpb.Content_Encrypted{Encrypted: &messagingpb.EncryptedContent{
			Scheme:     scheme,
			Nonce:      bytes.Repeat([]byte{ciphertext}, 24),
			Ciphertext: bytes.Repeat([]byte{ciphertext}, 48),
		}},
	}}
}

func messageText(m *messaging.Message) string {
	return m.Content[0].GetText().Text
}

func ids(vals ...uint64) []*messagingpb.MessageId {
	out := make([]*messagingpb.MessageId, len(vals))
	for i, v := range vals {
		out[i] = &messagingpb.MessageId{Value: v}
	}
	return out
}

func refs(chatID *commonpb.ChatId, vals ...uint64) []messaging.MessageRef {
	out := make([]messaging.MessageRef, len(vals))
	for i, v := range vals {
		out[i] = messaging.MessageRef{ChatID: chatID, MessageID: &messagingpb.MessageId{Value: v}}
	}
	return out
}

func messageIDs(msgs []*messaging.Message) []uint64 {
	out := make([]uint64, len(msgs))
	for i, m := range msgs {
		out[i] = m.ID.Value
	}
	return out
}

func summaryIDs(summaries []*messaging.ReactionSummary) []uint64 {
	out := make([]uint64, len(summaries))
	for i, s := range summaries {
		out[i] = s.MessageID.Value
	}
	return out
}

func pointerKey(t messagingpb.Pointer_Type, userID *commonpb.UserId, value uint64) string {
	return t.String() + "#" + string(userID.Value) + "#" + strconv.FormatUint(value, 10)
}

func pointerKeyOf(p *messagingpb.Pointer) string {
	return pointerKey(p.Type, p.UserId, p.Value.Value)
}

func pointerKeysOf(pointers []*messagingpb.Pointer) []string {
	out := make([]string, len(pointers))
	for i, p := range pointers {
		out[i] = pointerKeyOf(p)
	}
	return out
}

// noUnreadSeq is the unreadSeq recordedPointerKey takes for a pointer that
// carries none.
const noUnreadSeq = -1

// recordedPointerKey is pointerKey extended with the unread_seq the pointer
// carries (Pointer.unread_seq), or noUnreadSeq for none, so a comparison
// tells a carried 0 apart from an absent one.
func recordedPointerKey(t messagingpb.Pointer_Type, userID *commonpb.UserId, value uint64, unreadSeq int64) string {
	if unreadSeq == noUnreadSeq {
		return pointerKey(t, userID, value) + "#-"
	}
	return pointerKey(t, userID, value) + "#" + strconv.FormatInt(unreadSeq, 10)
}

func recordedPointerKeysOf(pointers []*messagingpb.Pointer) []string {
	out := make([]string, len(pointers))
	for i, p := range pointers {
		unreadSeq := int64(noUnreadSeq)
		if p.UnreadSeq != nil {
			unreadSeq = int64(p.UnreadSeq.Value)
		}
		out[i] = recordedPointerKey(p.Type, p.UserId, p.Value.Value, unreadSeq)
	}
	return out
}

// atBase is the run's start time, read once per process and truncated to the
// second, so every at(n) in a run is the same instant.
var atBase = time.Now().UTC().Truncate(time.Second)

// at returns a timestamp offset by the given number of seconds from the run's
// start, in UTC. The base is near now, not a fixed date: the DynamoDB store
// sets each idempotency marker to expire relative to its message's timestamp,
// and DynamoDB Local reaps expired items within seconds, so a base in the past
// lets a marker vanish mid-test and a replayed send create a second message.
func at(seconds int64) time.Time {
	return atBase.Add(time.Duration(seconds) * time.Second)
}

// fixedAt returns a deterministic timestamp offset by the given number of
// seconds from a fixed epoch in November 2023, in UTC. The server tests use it
// where a time must be in the past: a chat seeded with fixedAt(1) as its last
// activity is always older than a message the Sender stamps with the server's
// clock, which at(1) is not during a run's first second. None of them replays
// a send, so no idempotency marker of theirs has to outlive its expiry.
func fixedAt(seconds int64) time.Time {
	return time.Unix(1_700_000_000+seconds, 0).UTC()
}

func generateChatID() *commonpb.ChatId {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return &commonpb.ChatId{Value: b}
}

// generateGroupChatID returns a random group-width chat ID (see
// chat.GroupChatIDSize; the store discriminates chat type by length alone).
func generateGroupChatID() *commonpb.ChatId {
	b := make([]byte, chat.GroupChatIDSize)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return &commonpb.ChatId{Value: b}
}

func generateClientID() *messagingpb.ClientMessageId {
	b := make([]byte, messaging.ClientMessageIDSize)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return &messagingpb.ClientMessageId{Value: b}
}

// testStore_Reactions_Boost pins what one boost does to the reaction state:
// it adds the reaction if absent, grows the emoji's and the booster's totals,
// surfaces the total on the aggregate, the sample, the self overlay and the
// reactor list, advances the version by one, credits a payment once however
// often it is replayed, and pins the reaction against removal.
func testStore_Reactions_Boost(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateGroupChatID()
	sender := model.MustGenerateUserID()
	userA := model.MustGenerateUserID()
	userB := model.MustGenerateUserID()

	msg, _, err := s.PutMessage(ctx, chatID, sender, textContent("boost me"), at(1), generateClientID(), true)
	require.NoError(t, err)
	msgID := msg.ID
	const emoji = "🔥"

	// A boost worth nothing is refused and records nothing: no reaction, no
	// payment to replay.
	empty := boostInput(0, at(2))
	_, _, _, err = s.AddBoost(ctx, chatID, msgID, userA, emoji, empty)
	require.ErrorIs(t, err, messaging.ErrBoostEmpty)
	summary, err := s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	require.Empty(t, summary)
	empty.UsdMicros = 1
	_, credited, _, err := s.AddBoost(ctx, chatID, msgID, userA, emoji, empty)
	require.NoError(t, err)
	require.True(t, credited, "the refused boost's intent was not spent")
	_, _, err = s.RemoveReaction(ctx, chatID, msgID, userA, emoji)
	require.ErrorIs(t, err, messaging.ErrReactionBoosted, "a boost of one micro-dollar is a boost")

	// A boosts an emoji nobody has reacted with: the boost adds the reaction.
	msg, _, err = s.PutMessage(ctx, chatID, sender, textContent("boost me too"), at(1), generateClientID(), true)
	require.NoError(t, err)
	msgID = msg.ID
	first := boostInput(2_500_000, at(2))
	r, credited, created, err := s.AddBoost(ctx, chatID, msgID, userA, emoji, first)
	require.NoError(t, err)
	require.True(t, credited)
	require.True(t, created)
	require.Equal(t, uint64(1), r.Count)
	require.Equal(t, uint64(1), r.Version)
	require.Equal(t, uint64(2_500_000), r.BoostUsdMicros)
	require.NotNil(t, r.Self)
	require.Equal(t, userA.Value, r.Self.UserID.Value)
	require.Equal(t, uint64(1), r.Self.Version)
	require.Equal(t, at(2), r.Self.ReactedTs)
	require.Equal(t, uint64(2_500_000), r.Self.BoostUsdMicros)
	require.Len(t, r.SampleReactors, 1)
	require.Equal(t, uint64(2_500_000), r.SampleReactors[0].BoostUsdMicros)

	// The same payment again is a replay: nothing moves, nothing is credited.
	again, credited, created, err := s.AddBoost(ctx, chatID, msgID, userA, emoji, first)
	require.NoError(t, err)
	require.False(t, credited)
	require.False(t, created)
	require.Equal(t, uint64(1), again.Version)
	require.Equal(t, uint64(2_500_000), again.BoostUsdMicros)
	require.NotNil(t, again.Self)
	require.Equal(t, uint64(2_500_000), again.Self.BoostUsdMicros)

	// The replay check is the message's, whatever emoji the repeat names: the
	// same payment under another emoji is the same replay, and that emoji
	// stays unreacted.
	other, credited, created, err := s.AddBoost(ctx, chatID, msgID, userA, "👍", first)
	require.NoError(t, err)
	require.False(t, credited)
	require.False(t, created)
	require.Equal(t, uint64(0), other.Count)
	require.Nil(t, other.Self, "the user never reacted with that emoji")
	summary, err = s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	require.Len(t, summary, 1)
	require.Equal(t, emoji, summary[0].Emoji)
	require.Equal(t, uint64(2_500_000), summary[0].BoostUsdMicros)

	// B reacts plainly, then boosts: the boost grows the totals but does not
	// re-add or re-stamp B's reaction.
	_, created2, _, err := s.AddReaction(ctx, chatID, msgID, userB, emoji, at(3))
	require.NoError(t, err)
	require.True(t, created2)
	r, credited, created, err = s.AddBoost(ctx, chatID, msgID, userB, emoji, boostInput(1_000_000, at(4)))
	require.NoError(t, err)
	require.True(t, credited)
	require.False(t, created)
	require.Equal(t, uint64(2), r.Count)
	require.Equal(t, uint64(3), r.Version)
	require.Equal(t, uint64(3_500_000), r.BoostUsdMicros)
	require.Equal(t, uint64(2), r.Self.Version, "the add's version, not the boost's")
	require.Equal(t, at(3), r.Self.ReactedTs, "the add's time, not the boost's")
	require.Equal(t, uint64(1_000_000), r.Self.BoostUsdMicros)

	// A second boost by A adds to A's total; a second payment is a new record.
	r, credited, _, err = s.AddBoost(ctx, chatID, msgID, userA, emoji, boostInput(500_000, at(5)))
	require.NoError(t, err)
	require.True(t, credited)
	require.Equal(t, uint64(4), r.Version)
	require.Equal(t, uint64(4_000_000), r.BoostUsdMicros)
	require.Equal(t, uint64(3_000_000), r.Self.BoostUsdMicros)

	// Every read agrees on the totals: the summary, the sample on it (A ahead
	// of B by amount, though B reacted later), the self overlay and the list.
	summary, err = s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	require.Len(t, summary, 1)
	require.Equal(t, uint64(4_000_000), summary[0].BoostUsdMicros)
	require.Len(t, summary[0].SampleReactors, 2)
	require.Equal(t, userA.Value, summary[0].SampleReactors[0].UserID.Value)
	require.Equal(t, uint64(3_000_000), summary[0].SampleReactors[0].BoostUsdMicros)
	require.Equal(t, userB.Value, summary[0].SampleReactors[1].UserID.Value)
	require.Equal(t, uint64(1_000_000), summary[0].SampleReactors[1].BoostUsdMicros)

	self, err := s.GetSelfReactions(ctx, chatID, userB, []*messagingpb.MessageId{msgID})
	require.NoError(t, err)
	require.Len(t, self, 1)
	require.Equal(t, uint64(1_000_000), self[0].BoostUsdMicros)
	require.Equal(t, uint64(2), self[0].Version)

	reactors, version, _, err := s.GetReactors(ctx, chatID, msgID, emoji)
	require.NoError(t, err)
	require.Equal(t, uint64(4), version)
	require.Len(t, reactors, 2)
	require.Equal(t, userA.Value, reactors[0].UserID.Value)
	require.Equal(t, uint64(3_000_000), reactors[0].BoostUsdMicros)
	require.Equal(t, userB.Value, reactors[1].UserID.Value)

	// A boosted reaction is permanent: the removal is refused and nothing moves.
	_, _, err = s.RemoveReaction(ctx, chatID, msgID, userB, emoji)
	require.ErrorIs(t, err, messaging.ErrReactionBoosted)
	summary, err = s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	require.Equal(t, uint64(2), summary[0].Count)
	require.Equal(t, uint64(4), summary[0].Version)

	// Removing a reaction the user does not hold on a boosted emoji is still
	// the plain no-op.
	_, removed, err := s.RemoveReaction(ctx, chatID, msgID, sender, emoji)
	require.NoError(t, err)
	require.False(t, removed)
}

// testStore_Reactions_BoostOrder pins list order under boosts: the sample
// holds the top boosters however many plain reactions follow, GetReactors
// lists boosters by amount ahead of plain reactors by recency and pages
// across that boundary, and a summary's emoji carry the totals that order
// them.
func testStore_Reactions_BoostOrder(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateGroupChatID()
	sender := model.MustGenerateUserID()

	msg, _, err := s.PutMessage(ctx, chatID, sender, textContent("order"), at(1), generateClientID(), true)
	require.NoError(t, err)
	msgID := msg.ID
	const emoji = "👍"

	// Twenty plain reactors, u0 first. Then the three OLDEST boost, the oldest
	// the least, then twenty more plain reactors.
	users := make([]*commonpb.UserId, 40)
	for i := range users {
		users[i] = model.MustGenerateUserID()
	}
	for i := 0; i < 20; i++ {
		_, _, _, err := s.AddReaction(ctx, chatID, msgID, users[i], emoji, at(int64(10+i)))
		require.NoError(t, err)
	}
	// u0, u1 and u2 have been evicted from the retained sample by now (it
	// holds the newest 16); a boost puts them back at its head.
	for i, micros := range []uint64{1_000_000, 2_000_000, 3_000_000} {
		_, credited, _, err := s.AddBoost(ctx, chatID, msgID, users[i], emoji, boostInput(micros, at(int64(40+i))))
		require.NoError(t, err)
		require.True(t, credited)
	}
	for i := 20; i < 40; i++ {
		_, _, _, err := s.AddReaction(ctx, chatID, msgID, users[i], emoji, at(int64(50+i)))
		require.NoError(t, err)
	}

	ids := func(reactors []*messaging.Reactor) [][]byte {
		out := make([][]byte, len(reactors))
		for i, r := range reactors {
			out[i] = r.UserID.Value
		}
		return out
	}

	// The sample opens with the boosters by amount, then the newest plain
	// reactors: twenty plain adds after the boosts evicted none of them.
	summary, err := s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	require.Len(t, summary, 1)
	require.Equal(t, uint64(40), summary[0].Count)
	require.Equal(t, uint64(6_000_000), summary[0].BoostUsdMicros)
	sample := summary[0].SampleReactors
	require.Len(t, sample, messaging.MaxSampleReactors)
	require.Equal(t, [][]byte{users[2].Value, users[1].Value, users[0].Value}, ids(sample[:3]))
	for i := 3; i < messaging.MaxSampleReactors; i++ {
		require.Equal(t, users[39-(i-3)].Value, sample[i].UserID.Value, "plain reactors newest first at %d", i)
		require.Zero(t, sample[i].BoostUsdMicros)
	}

	// The full list is the same order all the way down.
	all, version, hasMore, err := s.GetReactors(ctx, chatID, msgID, emoji)
	require.NoError(t, err)
	require.False(t, hasMore)
	require.Equal(t, uint64(43), version)
	require.Len(t, all, 40)
	require.Equal(t, [][]byte{users[2].Value, users[1].Value, users[0].Value}, ids(all[:3]))
	require.Equal(t, uint64(3), all[0].Version, "a boost keeps the add's version")
	for i := 3; i < 40; i++ {
		require.Equal(t, users[39-(i-3)].Value, all[i].UserID.Value, "position %d", i)
	}

	// Pages of two cross the boundary between boosters and plain reactors
	// without a gap or a repeat.
	var walked []*messaging.Reactor
	var token *commonpb.PagingToken
	for {
		var opts []database.QueryOption
		opts = append(opts, database.WithLimit(2))
		if token != nil {
			opts = append(opts, database.WithPagingToken(token))
		}
		page, _, more, err := s.GetReactors(ctx, chatID, msgID, emoji, opts...)
		require.NoError(t, err)
		walked = append(walked, page...)
		if !more {
			break
		}
		require.Len(t, page, 2)
		token = messaging.ReactorPageToken(page[len(page)-1])
	}
	require.Equal(t, ids(all), ids(walked))

	// A token from before boosts (the version alone) has no position in this
	// order and restarts the list; so does anything else malformed.
	for _, stale := range [][]byte{binary.BigEndian.AppendUint64(nil, all[5].Version), {1, 2, 3}} {
		restarted, _, _, err := s.GetReactors(ctx, chatID, msgID, emoji, database.WithPagingToken(&commonpb.PagingToken{Value: stale}))
		require.NoError(t, err)
		require.Equal(t, ids(all), ids(restarted))
	}

	// A cursor on the last booster resumes at the first plain reactor; one on
	// a plain reactor never returns to the boosters.
	tail, _, _, err := s.GetReactors(ctx, chatID, msgID, emoji, database.WithPagingToken(messaging.ReactorPageToken(all[2])))
	require.NoError(t, err)
	require.Equal(t, ids(all[3:]), ids(tail))
	tail, _, _, err = s.GetReactors(ctx, chatID, msgID, emoji, database.WithPagingToken(messaging.ReactorPageToken(all[5])))
	require.NoError(t, err)
	require.Equal(t, ids(all[6:]), ids(tail))

	// Across emoji, a summary carries each total; the wire order is the
	// projection's (see messaging.ReactionLess), so the store only has to
	// report them.
	_, _, _, err = s.AddReaction(ctx, chatID, msgID, users[0], "❤️", at(100))
	require.NoError(t, err)
	_, _, _, err = s.AddBoost(ctx, chatID, msgID, users[1], "❤️", boostInput(10_000_000, at(101)))
	require.NoError(t, err)
	summary, err = s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	totals := map[string]uint64{}
	for _, r := range summary {
		totals[r.Emoji] = r.BoostUsdMicros
	}
	require.Equal(t, map[string]uint64{"👍": 6_000_000, "❤️": 10_000_000}, totals)

	// A booster evicted from the sample by bigger boosters who boosts again
	// comes back at their whole total, not the new payment alone: b0 at $5,
	// then sixteen at $10 each (b0 is the least, and out), then $6 more from
	// b0 makes them the top booster at $11, and the sample must lead with
	// them and have let the least $10 go.
	msg, _, err = s.PutMessage(ctx, chatID, sender, textContent("return"), at(200), generateClientID(), true)
	require.NoError(t, err)
	returnID := msg.ID
	b0 := model.MustGenerateUserID()
	_, _, _, err = s.AddBoost(ctx, chatID, returnID, b0, emoji, boostInput(5_000_000, at(201)))
	require.NoError(t, err)
	bigger := make([]*commonpb.UserId, messaging.MaxStoredSampleReactors)
	for i := range bigger {
		bigger[i] = model.MustGenerateUserID()
		_, _, _, err = s.AddBoost(ctx, chatID, returnID, bigger[i], emoji, boostInput(10_000_000, at(int64(210+i))))
		require.NoError(t, err)
	}
	summary, err = s.GetReactionSummary(ctx, chatID, returnID)
	require.NoError(t, err)
	require.Len(t, summary, 1)
	require.Len(t, summary[0].SampleReactors, messaging.MaxSampleReactors)
	for _, r := range summary[0].SampleReactors {
		require.NotEqual(t, b0.Value, r.UserID.Value, "b0 was the least booster and is out of the sample")
	}
	// Out of the sample is not off the list: the full read still has b0, at
	// the end of the head.
	all, _, _, err = s.GetReactors(ctx, chatID, returnID, emoji)
	require.NoError(t, err)
	require.Len(t, all, 17)
	require.Equal(t, b0.Value, all[16].UserID.Value, "the least booster is last")
	require.Equal(t, uint64(5_000_000), all[16].BoostUsdMicros)
	r, credited, created, err := s.AddBoost(ctx, chatID, returnID, b0, emoji, boostInput(6_000_000, at(300)))
	require.NoError(t, err)
	require.True(t, credited)
	require.False(t, created)
	require.Equal(t, uint64(11_000_000), r.Self.BoostUsdMicros)
	require.Equal(t, uint64(1), r.Self.Version, "the add's version, the first boost's")
	require.Equal(t, b0.Value, r.SampleReactors[0].UserID.Value, "back at the head of the sample")
	require.Equal(t, uint64(11_000_000), r.SampleReactors[0].BoostUsdMicros, "at their whole total")
	summary, err = s.GetReactionSummary(ctx, chatID, returnID)
	require.NoError(t, err)
	require.Len(t, summary[0].SampleReactors, messaging.MaxSampleReactors)
	require.Equal(t, b0.Value, summary[0].SampleReactors[0].UserID.Value)
	require.Equal(t, uint64(11_000_000), summary[0].SampleReactors[0].BoostUsdMicros)
	require.Equal(t, uint64(10_000_000), summary[0].SampleReactors[1].BoostUsdMicros)
	require.Equal(t, uint64(5_000_000+16*10_000_000+6_000_000), summary[0].BoostUsdMicros)
	all, _, _, err = s.GetReactors(ctx, chatID, returnID, emoji)
	require.NoError(t, err)
	require.Len(t, all, 17)
	require.Equal(t, b0.Value, all[0].UserID.Value)
	require.Equal(t, uint64(11_000_000), all[0].BoostUsdMicros)
}

// testStore_Reactions_BoostPastTypeCap pins that a boost adds its reaction
// whatever the message's distinct-emoji count: the money is paid, so the cap
// AddReaction enforces does not apply.
func testStore_Reactions_BoostPastTypeCap(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateGroupChatID()
	sender := model.MustGenerateUserID()
	user := model.MustGenerateUserID()

	msg, _, err := s.PutMessage(ctx, chatID, sender, textContent("cap"), at(1), generateClientID(), true)
	require.NoError(t, err)
	msgID := msg.ID

	for i := 0; i < messaging.MaxReactionTypesPerMessage; i++ {
		_, _, tooMany, err := s.AddReaction(ctx, chatID, msgID, user, fmt.Sprintf("e-%d", i), at(int64(2+i)))
		require.NoError(t, err)
		require.False(t, tooMany)
	}
	_, _, tooMany, err := s.AddReaction(ctx, chatID, msgID, user, "🚀", at(50))
	require.NoError(t, err)
	require.True(t, tooMany)

	r, credited, created, err := s.AddBoost(ctx, chatID, msgID, user, "🚀", boostInput(1_000_000, at(51)))
	require.NoError(t, err)
	require.True(t, credited)
	require.True(t, created)
	require.Equal(t, uint64(1), r.Count)
	require.Equal(t, uint64(1_000_000), r.BoostUsdMicros)

	summary, err := s.GetReactionSummary(ctx, chatID, msgID)
	require.NoError(t, err)
	require.Len(t, summary, messaging.MaxReactionTypesPerMessage+1)
}

// testStore_Reactions_BoostDm pins a boost in a DM: recorded as in a group,
// with the total on the aggregate, the sample (which a DM's overlay is read
// from) and the reactor list, credited once, pinning the reaction, and
// writing no per-viewer row (the read stays refused for a DM).
func testStore_Reactions_BoostDm(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	dmID := generateChatID()
	sender := model.MustGenerateUserID()
	payer := model.MustGenerateUserID()
	const emoji = "🔥"

	msg, _, err := s.PutMessage(ctx, dmID, sender, textContent("boost me"), at(1), generateClientID(), true)
	require.NoError(t, err)
	_, created, _, err := s.AddReaction(ctx, dmID, msg.ID, payer, emoji, at(2))
	require.NoError(t, err)
	require.True(t, created)

	boost := boostInput(2_500_000, at(3))
	r, credited, created, err := s.AddBoost(ctx, dmID, msg.ID, payer, emoji, boost)
	require.NoError(t, err)
	require.True(t, credited)
	require.False(t, created, "the payer had already reacted")
	require.Equal(t, uint64(1), r.Count)
	require.Equal(t, uint64(2), r.Version)
	require.Equal(t, uint64(2_500_000), r.BoostUsdMicros)
	require.NotNil(t, r.Self)
	require.Equal(t, uint64(2_500_000), r.Self.BoostUsdMicros)
	require.Equal(t, at(2), r.Self.ReactedTs, "the reaction keeps its own time")

	// A replay credits nothing.
	_, credited, _, err = s.AddBoost(ctx, dmID, msg.ID, payer, emoji, boost)
	require.NoError(t, err)
	require.False(t, credited)

	// The sample holds the payer with their total: it is what a DM's self
	// overlay is answered from.
	summary, err := s.GetReactionSummary(ctx, dmID, msg.ID)
	require.NoError(t, err)
	require.Len(t, summary, 1)
	require.Equal(t, uint64(2_500_000), summary[0].BoostUsdMicros)
	require.Len(t, summary[0].SampleReactors, 1)
	require.Equal(t, payer.Value, summary[0].SampleReactors[0].UserID.Value)
	require.Equal(t, uint64(2_500_000), summary[0].SampleReactors[0].BoostUsdMicros)

	reactors, version, _, err := s.GetReactors(ctx, dmID, msg.ID, emoji)
	require.NoError(t, err)
	require.Equal(t, uint64(2), version)
	require.Len(t, reactors, 1)
	require.Equal(t, uint64(2_500_000), reactors[0].BoostUsdMicros)

	_, _, err = s.RemoveReaction(ctx, dmID, msg.ID, payer, emoji)
	require.ErrorIs(t, err, messaging.ErrReactionBoosted)

	_, err = s.GetSelfReactions(ctx, dmID, payer, []*messagingpb.MessageId{msg.ID})
	require.ErrorIs(t, err, messaging.ErrSelfReactionsGroupOnly)
}

// boostInput is a fresh payment of usdMicros recorded at ts, with a distinct
// intent ID each call so two boosts are never replays of each other.
func boostInput(usdMicros uint64, ts time.Time) messaging.BoostInput {
	return messaging.BoostInput{
		IntentID: &commonpb.IntentId{Value: model.MustGenerateKeyPair().Public()},
		Amount: &commonpb.CryptoPaymentAmount{
			Currency:     "usd",
			NativeAmount: messaging.UsdFromMicros(usdMicros),
			Quarks:       usdMicros,
			Mint:         &commonpb.PublicKey{Value: model.MustGenerateKeyPair().Public()},
		},
		UsdMicros: usdMicros,
		Ts:        ts,
	}
}

// testStore_CashMessageReturn_Read pins what GetCashMessageReturn reads: the
// message as GetMessage reads it, beside the offer's intent ID, not yet
// returned; nil beside a message sent with no offer; and each message of a
// batch with its own offer.
func testStore_CashMessageReturn_Read(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()
	receiver := model.MustGenerateUserID()

	offerA, offerB := generateReturnIntentID(), generateReturnIntentID()
	msgs, created, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{
		{SenderID: sender, Content: offeringCashContent(receiver), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true, ReturnIntentID: offerA},
		{SenderID: sender, Content: textContent("no offer"), Timestamp: at(2), ClientMessageID: generateClientID(), CountsTowardUnread: true},
		{SenderID: sender, Content: offeringCashContent(receiver), Timestamp: at(3), ClientMessageID: generateClientID(), CountsTowardUnread: true, ReturnIntentID: offerB},
	})
	require.NoError(t, err)
	require.True(t, created)

	for i, want := range []*commonpb.IntentId{offerA, nil, offerB} {
		msg, ret, err := s.GetCashMessageReturn(ctx, chatID, msgs[i].ID)
		require.NoError(t, err)
		got, err := s.GetMessage(ctx, chatID, msgs[i].ID)
		require.NoError(t, err)
		require.True(t, proto.Equal(got.ToProto(), msg.ToProto()))
		if want == nil {
			require.Nil(t, ret)
			continue
		}
		require.NotNil(t, ret)
		require.Equal(t, want.Value, ret.IntentID.Value)
		require.False(t, ret.Returned)
	}

	// A single send (PutMessage) has no way to carry an ID, so it cannot
	// send an offer.
	_, _, err = s.PutMessage(ctx, chatID, sender, offeringCashContent(receiver), at(4), generateClientID(), true)
	require.ErrorIs(t, err, messaging.ErrInvalidReturnOffer)
}

// testStore_CashMessageReturn_Hidden pins that the offer's intent ID reaches
// no read but GetCashMessageReturn: no message, page, batch or delta read,
// nor the proto any of them projects to, carries its bytes, and the message
// reads exactly as an identical one sent with no offer.
func testStore_CashMessageReturn_Hidden(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()
	receiver := model.MustGenerateUserID()

	content := offeringCashContent(receiver)
	// The twin is the same payment with no offer: an offer cannot be sent
	// without an ID (ErrInvalidReturnOffer).
	twinContent := []*messagingpb.Content{proto.Clone(content[0]).(*messagingpb.Content)}
	twinContent[0].GetCash().PaymentReturn = nil
	offer := generateReturnIntentID()
	offeredInput := messaging.MessageInput{SenderID: sender, Content: content, Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true, ReturnIntentID: offer}
	msgs, _, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{
		offeredInput,
		{SenderID: sender, Content: twinContent, Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	})
	require.NoError(t, err)
	offered, plain := msgs[0], msgs[1]

	requireHidden := func(read string, msg *messaging.Message) {
		t.Helper()
		b, err := proto.Marshal(msg.ToProto())
		require.NoError(t, err)
		require.False(t, bytes.Contains(b, offer.Value), "%s carries the return intent id", read)
		// Beside its twin sent with no offer, only the offer the client sees,
		// the ID and the sequences differ.
		want := plain.ToProto()
		want.Content[0].GetCash().PaymentReturn = &messagingpb.CashContent_Return{Offer: &messagingpb.CashContent_Return_Offer{}}
		want.MessageId = msg.ToProto().MessageId
		want.UnreadSeq = msg.ToProto().UnreadSeq
		want.EventSequence = msg.ToProto().EventSequence
		require.True(t, proto.Equal(want, msg.ToProto()), "%s differs from a message with no offer", read)
	}

	requireHidden("PutMessages", offered)

	got, err := s.GetMessage(ctx, chatID, offered.ID)
	require.NoError(t, err)
	requireHidden("GetMessage", got)

	page, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Equal(t, []uint64{offered.ID.Value, plain.ID.Value}, messageIDs(page))
	requireHidden("GetMessages", page[0])

	byRefs, err := s.GetMessagesByRefs(ctx, refs(chatID, offered.ID.Value))
	require.NoError(t, err)
	require.Len(t, byRefs, 1)
	requireHidden("GetMessagesByRefs", byRefs[0])

	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	delta, _, err := s.GetEventDelta(ctx, chatID, 0, head, 100)
	require.NoError(t, err)
	require.Equal(t, []uint64{offered.ID.Value, plain.ID.Value}, messageIDs(delta))
	requireHidden("GetEventDelta", delta[0])

	// A replay answers with the original message, and no more of its offer.
	replayed, created, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{offeredInput})
	require.NoError(t, err)
	require.False(t, created)
	requireHidden("PutMessages (replay)", replayed[0])
}

// testStore_CashMessageReturn_Replay pins that a replayed send keeps the offer
// the first send stored: a retry draws a fresh random intent ID, and the one
// written first is the one the return must use. A retry carrying an offer for
// a message first sent without one adds none.
func testStore_CashMessageReturn_Replay(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()
	receiver := model.MustGenerateUserID()

	first := generateReturnIntentID()
	offered := messaging.MessageInput{SenderID: sender, Content: offeringCashContent(receiver), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true, ReturnIntentID: first}
	unoffered := messaging.MessageInput{SenderID: sender, Content: cashContent(receiver), Timestamp: at(2), ClientMessageID: generateClientID(), CountsTowardUnread: true}
	msgs, created, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{offered, unoffered})
	require.NoError(t, err)
	require.True(t, created)

	retryOffered := offered
	retryOffered.ReturnIntentID = generateReturnIntentID()
	retryUnoffered := unoffered
	retryUnoffered.Content = offeringCashContent(receiver)
	retryUnoffered.ReturnIntentID = generateReturnIntentID()
	again, created, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{retryOffered, retryUnoffered})
	require.NoError(t, err)
	require.False(t, created)
	require.Equal(t, messageIDs(msgs), messageIDs(again))

	// A retry with no offer at all leaves the stored one too.
	retryOffered.Content = cashContent(receiver)
	retryOffered.ReturnIntentID = nil
	_, created, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{retryOffered})
	require.NoError(t, err)
	require.False(t, created)

	_, ret, err := s.GetCashMessageReturn(ctx, chatID, msgs[0].ID)
	require.NoError(t, err)
	require.NotNil(t, ret)
	require.Equal(t, first.Value, ret.IntentID.Value)
	_, ret, err = s.GetCashMessageReturn(ctx, chatID, msgs[1].ID)
	require.NoError(t, err)
	require.Nil(t, ret)
}

// testStore_CashMessageReturn_NotFound pins ErrMessageNotFound from both
// methods for an unknown chat and for an unknown message in a known chat.
func testStore_CashMessageReturn_NotFound(t *testing.T, s messaging.Store) {
	ctx := context.Background()

	unknown := generateChatID()
	_, _, err := s.GetCashMessageReturn(ctx, unknown, &messagingpb.MessageId{Value: 1})
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)
	require.ErrorIs(t, s.MarkCashMessageReturned(ctx, unknown, &messagingpb.MessageId{Value: 1}, generateReturnIntentID()), messaging.ErrMessageNotFound)

	chatID := generateChatID()
	_, _, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{
		{SenderID: model.MustGenerateUserID(), Content: offeringCashContent(model.MustGenerateUserID()), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true, ReturnIntentID: generateReturnIntentID()},
	})
	require.NoError(t, err)
	_, _, err = s.GetCashMessageReturn(ctx, chatID, &messagingpb.MessageId{Value: 2})
	require.ErrorIs(t, err, messaging.ErrMessageNotFound)
	require.ErrorIs(t, s.MarkCashMessageReturned(ctx, chatID, &messagingpb.MessageId{Value: 2}, generateReturnIntentID()), messaging.ErrMessageNotFound)
}

// testStore_CashMessageReturn_Mark pins MarkCashMessageReturned: only the
// offer's own intent sets Returned (any other is ErrWrongReturnIntent, marked
// or not), a repeat is the OK no-op, a message with no offer is
// ErrNoCashMessageReturn and stays without one, and none of it is a change to
// the message a client could see: no event is logged, the head and the
// message's event sequence stay, and its content is as sent. An edit or a
// delete after the mark leaves the offer's state as it was.
func testStore_CashMessageReturn_Mark(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()
	receiver := model.MustGenerateUserID()

	offer := generateReturnIntentID()
	msgs, _, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{
		{SenderID: sender, Content: offeringCashContent(receiver), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true, ReturnIntentID: offer},
		{SenderID: sender, Content: textContent("no offer"), Timestamp: at(2), ClientMessageID: generateClientID(), CountsTowardUnread: true},
	})
	require.NoError(t, err)
	offered, plain := msgs[0], msgs[1]
	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Equal(t, uint64(2), head)

	requireUnchanged := func() {
		t.Helper()
		gotHead, err := s.GetLatestEventSequence(ctx, chatID)
		require.NoError(t, err)
		require.Equal(t, head, gotHead)
		delta, cursor, err := s.GetEventDelta(ctx, chatID, head, head, 100)
		require.NoError(t, err)
		require.Empty(t, delta)
		require.Equal(t, head, cursor)
		for _, want := range msgs {
			got, err := s.GetMessage(ctx, chatID, want.ID)
			require.NoError(t, err)
			require.Equal(t, want.EventSequence, got.EventSequence)
			require.True(t, proto.Equal(want.ToProto(), got.ToProto()))
		}
	}

	// Any intent but the offer's own is refused, and marks nothing.
	require.ErrorIs(t, s.MarkCashMessageReturned(ctx, chatID, offered.ID, generateReturnIntentID()), messaging.ErrWrongReturnIntent)
	require.ErrorIs(t, s.MarkCashMessageReturned(ctx, chatID, offered.ID, &commonpb.IntentId{Value: offer.Value[:16]}), messaging.ErrWrongReturnIntent)
	require.ErrorIs(t, s.MarkCashMessageReturned(ctx, chatID, offered.ID, nil), messaging.ErrWrongReturnIntent)
	_, ret, err := s.GetCashMessageReturn(ctx, chatID, offered.ID)
	require.NoError(t, err)
	require.False(t, ret.Returned)
	requireUnchanged()

	require.NoError(t, s.MarkCashMessageReturned(ctx, chatID, offered.ID, offer))
	msg, ret, err := s.GetCashMessageReturn(ctx, chatID, offered.ID)
	require.NoError(t, err)
	require.Equal(t, offered.EventSequence, msg.EventSequence)
	require.NotNil(t, ret)
	require.True(t, ret.Returned)
	require.Equal(t, offer.Value, ret.IntentID.Value)
	requireUnchanged()

	// A repeat is the OK no-op, and another intent is still refused.
	require.NoError(t, s.MarkCashMessageReturned(ctx, chatID, offered.ID, offer))
	require.ErrorIs(t, s.MarkCashMessageReturned(ctx, chatID, offered.ID, generateReturnIntentID()), messaging.ErrWrongReturnIntent)
	_, ret, err = s.GetCashMessageReturn(ctx, chatID, offered.ID)
	require.NoError(t, err)
	require.True(t, ret.Returned)
	requireUnchanged()

	// A message with no offer has nothing to mark, and gains no offer.
	require.ErrorIs(t, s.MarkCashMessageReturned(ctx, chatID, plain.ID, generateReturnIntentID()), messaging.ErrNoCashMessageReturn)
	_, ret, err = s.GetCashMessageReturn(ctx, chatID, plain.ID)
	require.NoError(t, err)
	require.Nil(t, ret)
	requireUnchanged()

	// A delete moves the message's sequence as usual and leaves the offer's
	// state beside its tombstone.
	tombstone, err := s.DeleteMessage(ctx, chatID, offered.ID, sender, at(9), offered.EventSequence)
	require.NoError(t, err)
	msg, ret, err = s.GetCashMessageReturn(ctx, chatID, offered.ID)
	require.NoError(t, err)
	require.Equal(t, tombstone.EventSequence, msg.EventSequence)
	requireDeleted(t, msg, sender, at(9))
	require.NotNil(t, ret)
	require.True(t, ret.Returned)
	require.Equal(t, offer.Value, ret.IntentID.Value)
}

// testStore_CashMessageReturn_Shape pins that a return intent ID of the wrong
// length is refused before anything is written, in a batch as alone.
func testStore_CashMessageReturn_Shape(t *testing.T, s messaging.Store) {
	ctx := context.Background()
	chatID := generateChatID()
	sender := model.MustGenerateUserID()
	receiver := model.MustGenerateUserID()

	for _, size := range []int{0, 31, 33} {
		bad := &commonpb.IntentId{Value: make([]byte, size)}
		_, _, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{
			{SenderID: sender, Content: offeringCashContent(receiver), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true, ReturnIntentID: bad},
		})
		require.ErrorIs(t, err, messaging.ErrInvalidReturnIntentID, "size %d", size)
		_, _, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{
			{SenderID: sender, Content: textContent("fine"), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true},
			{SenderID: sender, Content: offeringCashContent(receiver), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true, ReturnIntentID: bad},
		})
		require.ErrorIs(t, err, messaging.ErrInvalidReturnIntentID, "size %d", size)
	}

	// The offer clients see and the ID the server keeps must agree: an ID
	// goes only on a single cash message to one receiver carrying an offer,
	// and an offer only with an ID.
	noReceiver := offeringCashContent(receiver)
	noReceiver[0].GetCash().Recipient = nil
	multiReceiver := offeringCashContent(receiver)
	multiReceiver[0].GetCash().Recipient = &messagingpb.CashContent_MultiReceiver{MultiReceiver: &messagingpb.CashContent_Payments{Items: []*messagingpb.CashContent_Payment{
		{Receiver: receiver, NativeAmount: 1, Quarks: 1},
		{Receiver: model.MustGenerateUserID(), NativeAmount: 1.5, Quarks: 1},
	}}}
	twoContents := append(offeringCashContent(receiver), textContent("extra")...)
	for name, in := range map[string]messaging.MessageInput{
		"id on text":               {Content: textContent("text"), ReturnIntentID: generateReturnIntentID()},
		"id on cash with no offer": {Content: cashContent(receiver), ReturnIntentID: generateReturnIntentID()},
		"id with no receiver":      {Content: noReceiver, ReturnIntentID: generateReturnIntentID()},
		"id with many receivers":   {Content: multiReceiver, ReturnIntentID: generateReturnIntentID()},
		"id with extra content":    {Content: twoContents, ReturnIntentID: generateReturnIntentID()},
		"offer with no id":         {Content: offeringCashContent(receiver)},
	} {
		in.SenderID = sender
		in.Timestamp = at(1)
		in.ClientMessageID = generateClientID()
		in.CountsTowardUnread = true
		_, _, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{in})
		require.ErrorIs(t, err, messaging.ErrInvalidReturnOffer, name)

		// Refused inside a batch too, with nothing written.
		in.ClientMessageID = generateClientID()
		_, _, err = s.PutMessages(ctx, chatID, []messaging.MessageInput{
			{SenderID: sender, Content: offeringCashContent(receiver), Timestamp: at(1), ClientMessageID: generateClientID(), CountsTowardUnread: true, ReturnIntentID: generateReturnIntentID()},
			in,
		})
		require.ErrorIs(t, err, messaging.ErrInvalidReturnOffer, name)
	}

	head, err := s.GetLatestEventSequence(ctx, chatID)
	require.NoError(t, err)
	require.Zero(t, head)
	all, err := s.GetMessages(ctx, chatID, database.WithAscending())
	require.NoError(t, err)
	require.Empty(t, all)
}

// offeringCashContent is a DM cash message paying receiver that offers its
// payment for returning, as the message whose offer a store keeps.
func offeringCashContent(receiver *commonpb.UserId) []*messagingpb.Content {
	content := cashContent(receiver)
	content[0].GetCash().PaymentReturn = &messagingpb.CashContent_Return{Offer: &messagingpb.CashContent_Return_Offer{}}
	return content
}

// cashContent is a DM cash message paying receiver that offers no return.
func cashContent(receiver *commonpb.UserId) []*messagingpb.Content {
	return []*messagingpb.Content{{Type: &messagingpb.Content_Cash{Cash: &messagingpb.CashContent{
		IntentId: &commonpb.IntentId{Value: model.MustGenerateKeyPair().Public()},
		TotalAmount: &commonpb.CryptoPaymentAmount{
			Currency:     "usd",
			NativeAmount: 2.5,
			Quarks:       2_500_000,
			Mint:         &commonpb.PublicKey{Value: model.MustGenerateKeyPair().Public()},
		},
		Recipient: &messagingpb.CashContent_SingleReceiver{SingleReceiver: receiver},
	}}}}
}

// generateReturnIntentID returns a random return intent ID of the right size.
func generateReturnIntentID() *commonpb.IntentId {
	intentID, err := messaging.NewReturnIntentID()
	if err != nil {
		panic(err)
	}
	return intentID
}
