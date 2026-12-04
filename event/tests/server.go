package tests

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	chatpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/chat/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	eventpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/event/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"
	paymentrequestpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/paymentrequest/v1"
	profilepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/profile/v1"
	ocp_balancepb "github.com/code-payments/ocp-protobuf-api/generated/go/balance/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/auth"
	"github.com/code-payments/flipcash2-server/badge"
	badgememory "github.com/code-payments/flipcash2-server/badge/memory"
	"github.com/code-payments/flipcash2-server/balance"
	"github.com/code-payments/flipcash2-server/chat"
	chat_memory "github.com/code-payments/flipcash2-server/chat/memory"
	"github.com/code-payments/flipcash2-server/cluster"
	cluster_memory "github.com/code-payments/flipcash2-server/cluster/memory"
	"github.com/code-payments/flipcash2-server/event"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/protoutil"
	ocp_testutil "github.com/code-payments/ocp-server/testutil"
)

func RunServerTests(t *testing.T, accounts account.Store, teardown func()) {
	for _, tf := range []func(t *testing.T, accounts account.Store){
		testSingleServerHappyPath,
		testMultiServerHappyPath,
		testMultipleOpenStreams,
		testBurstDelivery,
		testKeepAlive,
		testSubscriptionRegistration,
		testGroupSubscriptionRegistration,
		testChatEventPublishing,
		testMembershipFollowsStreams,
		testMembershipReconciles,
		testArchiveFollowing,
		testFollowArchiveAcks,
		testArchivePerStream,
		testArchiveStaleViewerState,
		testArchivedAtOpen,
		testArchiveLeaveAndJoin,
		testArchiveReconciles,
		testFollowArchiveIgnoredByPreview,
		testChatPreview,
		testChatPreviewOpenVersusPrivate,
		testChatPreviewExpires,
		testServerShutdown,
		testServerShutdownInWaves,
		testServerShutdownCutShort,
		testBadgeResetsAtStreamOpenAndClose,
		testBadgeNotResetByNonIOSStream,
	} {
		tf(t, accounts)
		teardown()
	}
}

const internalRpcApiKey = "valid-api-key"

func testSingleServerHappyPath(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, false)
	defer cleanup()

	userID := model.MustGenerateUserID()
	keyPair := model.MustGenerateKeyPair()
	accounts.Bind(context.Background(), userID, keyPair.Proto())
	accounts.SetRegistrationFlag(context.Background(), userID, true)

	testEnv.client1.openUserEventStream(t, userID, keyPair)

	time.Sleep(500 * time.Millisecond)

	for range 100 {
		expected := testEnv.server1.sendTestUserEvent(userID)

		allActual := testEnv.client1.receiveEventsInRealTime(t, userID)

		require.Len(t, allActual, 1)
		assertEquivalentTestEvents(t, expected, allActual[0])
	}
}

func testMultiServerHappyPath(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, true)
	defer cleanup()

	userID := model.MustGenerateUserID()
	keyPair := model.MustGenerateKeyPair()
	accounts.Bind(context.Background(), userID, keyPair.Proto())
	accounts.SetRegistrationFlag(context.Background(), userID, true)

	testEnv.client1.openUserEventStream(t, userID, keyPair)

	time.Sleep(500 * time.Millisecond)

	for i := range 100 {
		sender := testEnv.server1
		if i%2 == 0 {
			sender = testEnv.server2
		}

		expected := sender.sendTestUserEvent(userID)

		allActual := testEnv.client1.receiveEventsInRealTime(t, userID)
		require.Len(t, allActual, 1)
		assertEquivalentTestEvents(t, expected, allActual[0])
	}
}

// testMultipleOpenStreams pins the multi-device contract: any number of
// streams may be open for the same user — on one server or across several —
// and every one of them receives every event.
func testMultipleOpenStreams(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, true)
	defer cleanup()

	userID := model.MustGenerateUserID()
	keyPair := model.MustGenerateKeyPair()
	accounts.Bind(context.Background(), userID, keyPair.Proto())
	accounts.SetRegistrationFlag(context.Background(), userID, true)

	for range 3 {
		testEnv.client1.openUserEventStream(t, userID, keyPair)
		testEnv.client2.openUserEventStream(t, userID, keyPair)
	}

	time.Sleep(500 * time.Millisecond)

	for i := range 20 {
		sender := testEnv.server1
		if i%2 == 0 {
			sender = testEnv.server2
		}

		expected := sender.sendTestUserEvent(userID)

		for _, client := range []*clientTestEnv{testEnv.client1, testEnv.client2} {
			for _, streamer := range client.streams[model.UserIDString(userID)] {
				events := receiveNextEvents(t, streamer)
				require.Lenf(t, events, 1, "expected[%d]: %s", i, model.EventIDString(expected.Id))
				assertEquivalentTestEvents(t, expected, events[0])
			}
		}
	}
}

// testBadgeResetsAtStreamOpenAndClose pins the badge's two resets for an iOS
// client: a stream's open clears what built up while the user was away, and
// its end clears what was pushed while they were in the app, so the first push
// after they leave counts from one.
func testBadgeResetsAtStreamOpenAndClose(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, false)
	defer cleanup()

	ctx := context.Background()

	userID := model.MustGenerateUserID()
	keyPair := model.MustGenerateKeyPair()
	accounts.Bind(ctx, userID, keyPair.Proto())
	accounts.SetRegistrationFlag(ctx, userID, true)

	badgeCount := func() uint64 {
		count, err := testEnv.badges.Get(ctx, userID)
		require.NoError(t, err)
		return count
	}

	// Pushed while away.
	_, err := testEnv.badges.Increment(ctx, userID, 3)
	require.NoError(t, err)

	testEnv.client1.openUserEventStreamAs(t, "Flipcash/iOS/2026.11.1", userID, keyPair)

	time.Sleep(500 * time.Millisecond)

	// The open reset is waited for before the stream's topics are registered
	// with the cluster, so an event delivered over it proves the reset has
	// happened.
	expected := testEnv.server1.sendTestUserEvent(userID)
	actual := testEnv.client1.receiveEventsInRealTime(t, userID)
	require.Len(t, actual, 1)
	assertEquivalentTestEvents(t, expected, actual[0])
	require.Zero(t, badgeCount())

	// Pushed while in the app.
	_, err = testEnv.badges.Increment(ctx, userID, 2)
	require.NoError(t, err)
	require.EqualValues(t, 2, badgeCount())

	testEnv.client1.closeOneUserEventStream(t, userID)

	require.Eventually(t, func() bool {
		return badgeCount() == 0
	}, 5*time.Second, 10*time.Millisecond)

	// The first push after leaving counts from one.
	count, err := testEnv.badges.Increment(ctx, userID, 1)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}

// testBadgeNotResetByNonIOSStream pins that a stream from any client not
// identified as iOS leaves the badge alone at both ends: the count only moves
// for iOS devices, so activity elsewhere must not clear it.
func testBadgeNotResetByNonIOSStream(t *testing.T, accounts account.Store) {
	for _, userAgent := range []string{"Flipcash/Android/2026.11.1", ""} {
		t.Run(fmt.Sprintf("user agent %q", userAgent), func(t *testing.T) {
			testEnv, cleanup := setupTest(t, accounts, false)
			defer cleanup()

			ctx := context.Background()

			userID := model.MustGenerateUserID()
			keyPair := model.MustGenerateKeyPair()
			accounts.Bind(ctx, userID, keyPair.Proto())
			accounts.SetRegistrationFlag(ctx, userID, true)

			badgeCount := func() uint64 {
				count, err := testEnv.badges.Get(ctx, userID)
				require.NoError(t, err)
				return count
			}

			_, err := testEnv.badges.Increment(ctx, userID, 3)
			require.NoError(t, err)

			if userAgent == "" {
				testEnv.client1.openUserEventStream(t, userID, keyPair)
			} else {
				testEnv.client1.openUserEventStreamAs(t, userAgent, userID, keyPair)
			}

			time.Sleep(500 * time.Millisecond)

			// An event delivered over the stream proves the open has passed
			// the point where a reset would have landed.
			expected := testEnv.server1.sendTestUserEvent(userID)
			actual := testEnv.client1.receiveEventsInRealTime(t, userID)
			require.Len(t, actual, 1)
			assertEquivalentTestEvents(t, expected, actual[0])
			require.EqualValues(t, 3, badgeCount())

			testEnv.client1.closeOneUserEventStream(t, userID)

			// The close's reset would run on teardown; give it time to land
			// if it were going to.
			time.Sleep(500 * time.Millisecond)
			require.EqualValues(t, 3, badgeCount())
		})
	}
}

// testBurstDelivery pins delivery under a burst: events published faster than
// the client reads them all arrive, each exactly once, coalesced into however
// many batches the handler needed rather than one message per event. The
// burst stays well under the stream buffer so a slow test client cannot trip
// the lag close that a larger one would.
func testBurstDelivery(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, true)
	defer cleanup()

	userID := model.MustGenerateUserID()
	keyPair := model.MustGenerateKeyPair()
	accounts.Bind(context.Background(), userID, keyPair.Proto())
	accounts.SetRegistrationFlag(context.Background(), userID, true)

	testEnv.client1.openUserEventStream(t, userID, keyPair)

	time.Sleep(500 * time.Millisecond)

	const burst = 50
	expected := make(map[string]*eventpb.Event, burst)
	for i := range burst {
		sender := testEnv.server1
		if i%2 == 0 {
			sender = testEnv.server2
		}
		e := sender.sendTestUserEvent(userID)
		expected[model.EventIDString(e.Id)] = e
	}

	// The bus hands every publish to its own goroutine, so arrival order is
	// not part of the contract; the set is.
	got := make(map[string]*eventpb.Event, burst)
	var batches int
	for len(got) < burst {
		batch := testEnv.client1.receiveEventsInRealTime(t, userID)
		require.NotEmpty(t, batch)
		require.LessOrEqual(t, len(batch), burst)
		batches++
		for _, e := range batch {
			id := model.EventIDString(e.Id)
			_, dup := got[id]
			require.Falsef(t, dup, "event %s delivered twice", id)
			require.Containsf(t, expected, id, "unexpected event %s", id)
			assertEquivalentTestEvents(t, expected[id], e)
			got[id] = e
		}
	}
	require.Len(t, got, burst)
	require.LessOrEqual(t, batches, burst)
	t.Logf("received %d events in %d batches", burst, batches)
}

func testKeepAlive(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, false)
	defer cleanup()

	userID := model.MustGenerateUserID()
	keyPair := model.MustGenerateKeyPair()
	accounts.Bind(context.Background(), userID, keyPair.Proto())
	accounts.SetRegistrationFlag(context.Background(), userID, true)

	testEnv.client1.openUserEventStream(t, userID, keyPair)

	pingCount := testEnv.client1.waitUntilStreamTerminationOrTimeout(t, userID, true, 30*time.Second)
	require.True(t, pingCount >= 5)

	pingCount = testEnv.client1.waitUntilStreamTerminationOrTimeout(t, userID, false, 30*time.Second)
	require.True(t, pingCount <= 2)
}

// testSubscriptionRegistration pins the registry lifecycle: a user's streams
// on one server share a single subscription row, which appears with the first
// stream and disappears only after the last one closes.
func testSubscriptionRegistration(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, false)
	defer cleanup()

	ctx := context.Background()

	userID := model.MustGenerateUserID()
	keyPair := model.MustGenerateKeyPair()
	accounts.Bind(ctx, userID, keyPair.Proto())
	accounts.SetRegistrationFlag(ctx, userID, true)

	testEnv.client1.openUserEventStream(t, userID, keyPair)
	testEnv.client1.openUserEventStream(t, userID, keyPair)

	require.Eventually(t, func() bool {
		rows, err := testEnv.clusterStore.GetSubscribers(ctx, event.UserEventsNamespace, userID.Value)
		require.NoError(t, err)
		return len(rows) == 1 && rows[0].InstanceID == testEnv.server1.membership.Self().InstanceID
	}, 5*time.Second, 10*time.Millisecond)

	// Closing one of the two streams must keep the shared row alive.
	testEnv.client1.closeOneUserEventStream(t, userID)
	time.Sleep(500 * time.Millisecond)
	rows, err := testEnv.clusterStore.GetSubscribers(ctx, event.UserEventsNamespace, userID.Value)
	require.NoError(t, err)
	require.Len(t, rows, 1)

	// Closing the last stream removes it.
	testEnv.client1.closeOneUserEventStream(t, userID)
	require.Eventually(t, func() bool {
		rows, err := testEnv.clusterStore.GetSubscribers(ctx, event.UserEventsNamespace, userID.Value)
		require.NoError(t, err)
		return len(rows) == 0
	}, 5*time.Second, 10*time.Millisecond)
}

// testGroupSubscriptionRegistration pins the group topic lifecycle: a stream
// registers one subscription row per group chat its user is joined to, streams
// on one server share those rows, the rows disappear with the last stream, and
// a group the user is not a member of is never registered.
func testGroupSubscriptionRegistration(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, false)
	defer cleanup()

	ctx := context.Background()

	userID := model.MustGenerateUserID()
	keyPair := model.MustGenerateKeyPair()
	accounts.Bind(ctx, userID, keyPair.Proto())
	accounts.SetRegistrationFlag(ctx, userID, true)

	groupA := putGroupChat(t, testEnv.chats, userID)
	groupB := putGroupChat(t, testEnv.chats, userID)
	groupOther := putGroupChat(t, testEnv.chats, model.MustGenerateUserID())

	testEnv.client1.openUserEventStream(t, userID, keyPair)
	testEnv.client1.openUserEventStream(t, userID, keyPair)

	// Both streams share a single row per group topic.
	for _, chatID := range []*commonpb.ChatId{groupA, groupB} {
		require.Eventually(t, func() bool {
			rows, err := testEnv.clusterStore.GetSubscribers(ctx, event.ChatEventsNamespace, chatID.Value)
			require.NoError(t, err)
			return len(rows) == 1 && rows[0].InstanceID == testEnv.server1.membership.Self().InstanceID
		}, 5*time.Second, 10*time.Millisecond)
	}

	// A group the user is not joined to gets no registration.
	rows, err := testEnv.clusterStore.GetSubscribers(ctx, event.ChatEventsNamespace, groupOther.Value)
	require.NoError(t, err)
	require.Empty(t, rows)

	// Closing one of the two streams keeps the shared rows alive.
	testEnv.client1.closeOneUserEventStream(t, userID)
	time.Sleep(500 * time.Millisecond)
	for _, chatID := range []*commonpb.ChatId{groupA, groupB} {
		rows, err := testEnv.clusterStore.GetSubscribers(ctx, event.ChatEventsNamespace, chatID.Value)
		require.NoError(t, err)
		require.Len(t, rows, 1)
	}

	// The last close removes the group rows along with the user's.
	testEnv.client1.closeOneUserEventStream(t, userID)
	require.Eventually(t, func() bool {
		rows, err := testEnv.clusterStore.GetSubscribers(ctx, event.UserEventsNamespace, userID.Value)
		require.NoError(t, err)
		if len(rows) != 0 {
			return false
		}
		for _, chatID := range []*commonpb.ChatId{groupA, groupB} {
			rows, err := testEnv.clusterStore.GetSubscribers(ctx, event.ChatEventsNamespace, chatID.Value)
			require.NoError(t, err)
			if len(rows) != 0 {
				return false
			}
		}
		return true
	}, 5*time.Second, 10*time.Millisecond)
}

// testChatEventPublishing pins the chat-keyed publish path end to end: one
// publish on a server's chat bus reaches every subscribed stream across the
// fleet — delivered locally on the publishing server and over the forwarding
// RPC to the rest — honoring exclusions on both paths, including selectively
// among several streams sharing one server's chat topic.
func testChatEventPublishing(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, true)
	defer cleanup()

	ctx := context.Background()

	userA := model.MustGenerateUserID()
	keyPairA := model.MustGenerateKeyPair()
	accounts.Bind(ctx, userA, keyPairA.Proto())
	accounts.SetRegistrationFlag(ctx, userA, true)

	userB := model.MustGenerateUserID()
	keyPairB := model.MustGenerateKeyPair()
	accounts.Bind(ctx, userB, keyPairB.Proto())
	accounts.SetRegistrationFlag(ctx, userB, true)

	group := putGroupChat(t, testEnv.chats, userA, userB)

	// The members stream on different servers, so every publish exercises the
	// local short-circuit for one and the forwarding RPC for the other — and
	// userB also streams alongside userA on server1, so exclusion must filter
	// selectively among streams sharing one server's chat topic.
	testEnv.client1.openUserEventStream(t, userA, keyPairA)
	testEnv.client1.openUserEventStream(t, userB, keyPairB)
	testEnv.client2.openUserEventStream(t, userB, keyPairB)

	time.Sleep(500 * time.Millisecond)

	publish := func(sender *serverTestEnv, exclude ...*commonpb.UserId) *eventpb.Event {
		e := newTestEvent()
		sender.chatEventBus.OnEvent(group, &eventpb.ChatEvent{
			ChatId:         group,
			Event:          e,
			ExcludeUserIds: exclude,
		})
		return e
	}

	// receiveAll asserts the expected event arrives on userA's stream and, when
	// includeB is set, on both of userB's.
	receiveAll := func(expected *eventpb.Event, includeB bool) {
		got := testEnv.client1.receiveEventsInRealTime(t, userA)
		require.Len(t, got, 1)
		assertEquivalentTestEvents(t, expected, got[0])
		if !includeB {
			return
		}
		got = testEnv.client1.receiveEventsInRealTime(t, userB)
		require.Len(t, got, 1)
		assertEquivalentTestEvents(t, expected, got[0])
		got = testEnv.client2.receiveEventsInRealTime(t, userB)
		require.Len(t, got, 1)
		assertEquivalentTestEvents(t, expected, got[0])
	}

	// Happy path: one publish, every stream receives.
	receiveAll(publish(testEnv.server2), true)

	// Exclusion on both delivery paths at once: excluding userB suppresses
	// server2's local short-circuit and, carried in the ChatEvent, the
	// forwarded copy on server1 — where the filter must skip userB's stream
	// while still reaching userA's under the same chat key. userB's streams
	// receiving the follow-up publish as their next event is what proves the
	// suppression.
	receiveAll(publish(testEnv.server2, userB), false)
	receiveAll(publish(testEnv.server2), true)

	// The same, published from the other side: userB's exclusion applies on
	// server1's local short-circuit (selectively, alongside userA's stream)
	// and on server2's forwarded copy.
	receiveAll(publish(testEnv.server1, userB), false)
	receiveAll(publish(testEnv.server1), true)
}

// testMembershipFollowsStreams pins that a stream's chat topics track its
// user's membership while it is open: the user's own copy of a roster update,
// delivered on their user topic — forwarded from another server or published
// locally — puts every stream they have open on the chat's topic when they
// join, and takes them all off it when they leave, with the cluster rows
// following.
func testMembershipFollowsStreams(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, true)
	defer cleanup()

	ctx := context.Background()

	userA := model.MustGenerateUserID()
	keyPairA := model.MustGenerateKeyPair()
	accounts.Bind(ctx, userA, keyPairA.Proto())
	accounts.SetRegistrationFlag(ctx, userA, true)

	userB := model.MustGenerateUserID()
	keyPairB := model.MustGenerateKeyPair()
	accounts.Bind(ctx, userB, keyPairB.Proto())
	accounts.SetRegistrationFlag(ctx, userB, true)

	// The group starts with userB alone; userA joins and leaves mid-stream.
	// userA streams from two devices on server1, userB from one on server2, so
	// every publish from server2 reaches userA over the forwarding RPC.
	group := putGroupChat(t, testEnv.chats, userB)
	testEnv.client1.openUserEventStream(t, userA, keyPairA)
	testEnv.client1.openUserEventStream(t, userA, keyPairA)
	testEnv.client2.openUserEventStream(t, userB, keyPairB)

	time.Sleep(500 * time.Millisecond)

	self := func(s *serverTestEnv) string { return s.membership.Self().InstanceID }
	chatSubscribers := func() map[string]bool {
		rows, err := testEnv.clusterStore.GetSubscribers(ctx, event.ChatEventsNamespace, group.Value)
		require.NoError(t, err)
		out := make(map[string]bool, len(rows))
		for _, row := range rows {
			out[row.InstanceID] = true
		}
		return out
	}
	waitForChatSubscribers := func(want map[string]bool) {
		require.Eventually(t, func() bool { return maps.Equal(chatSubscribers(), want) }, 5*time.Second, 10*time.Millisecond)
		// Past the publishers' subscriber cache, so the next publish resolves
		// the rows as they now stand.
		time.Sleep(100 * time.Millisecond)
	}
	publishChat := func(sender *serverTestEnv) *eventpb.Event {
		e := newTestEvent()
		sender.chatEventBus.OnEvent(group, &eventpb.ChatEvent{ChatId: group, Event: e})
		return e
	}
	// rosterUpdate builds userA's copy of a transition at the given roster
	// version.
	rosterUpdate := func(joined bool, version uint64) *eventpb.Event {
		update := &chatpb.RosterUpdate{RosterSummary: &chatpb.RosterSummary{MemberCount: 2, Version: version}}
		if joined {
			// A valid Member carries a full profile; the stream's validation
			// interceptor would otherwise refuse the event on its way out, and
			// the client would wait on it forever.
			update.Kind = &chatpb.RosterUpdate_MemberJoined_{MemberJoined: &chatpb.RosterUpdate_MemberJoined{Member: &chatpb.Member{
				UserId: userA,
				UserProfile: &profilepb.UserProfile{
					UserId:                userA,
					DisplayName:           "Alice",
					JoinTs:                timestamppb.Now(),
					FlipcardCustomization: &profilepb.FlipcardCustomization{Color: &commonpb.Color{Hex: "#19191A"}},
				},
			}}}
		} else {
			update.Kind = &chatpb.RosterUpdate_MemberLeft_{MemberLeft: &chatpb.RosterUpdate_MemberLeft{UserId: userA}}
		}
		e := &eventpb.Event{
			Id: model.MustGenerateEventID(),
			Ts: timestamppb.Now(),
			Type: &eventpb.Event_ChatUpdate{ChatUpdate: &eventpb.ChatUpdate{
				Chat:          group,
				RosterUpdates: &chatpb.RosterUpdateBatch{RosterUpdates: []*chatpb.RosterUpdate{update}},
			}},
		}
		require.NoError(t, e.Validate())
		return e
	}
	// receiveA asserts the next event on each of userA's streams. A test
	// event is compared less its forwarding hops; a roster update as is.
	receiveA := func(expected *eventpb.Event) {
		streamers := testEnv.client1.streams[model.UserIDString(userA)]
		require.Len(t, streamers, 2)
		for _, streamer := range streamers {
			got := receiveNextEvents(t, streamer)
			require.Len(t, got, 1)
			if expected.GetTest() != nil {
				assertEquivalentTestEvents(t, expected, got[0])
			} else {
				require.NoError(t, protoutil.ProtoEqualError(expected, got[0]))
			}
		}
	}
	receiveB := func(expected *eventpb.Event) {
		got := testEnv.client2.receiveEventsInRealTime(t, userB)
		require.Len(t, got, 1)
		assertEquivalentTestEvents(t, expected, got[0])
	}

	// Before the join only server2, hosting userB, is on the chat's topic: a
	// chat publish reaches userB alone, and userA's next event is the user
	// event published after it.
	require.Equal(t, map[string]bool{self(testEnv.server2): true}, chatSubscribers())
	receiveB(publishChat(testEnv.server2))
	receiveA(testEnv.server2.sendTestUserEvent(userA))

	// userA's copy of the join, published on server2 so it reaches server1
	// forwarded: both of userA's streams receive it, server1 registers on the
	// chat's topic, and the next chat publish reaches everyone.
	join := rosterUpdate(true, 1)
	testEnv.server2.userEventBus.OnEvent(userA, join)
	receiveA(join)
	waitForChatSubscribers(map[string]bool{self(testEnv.server1): true, self(testEnv.server2): true})
	e := publishChat(testEnv.server2)
	receiveA(e)
	receiveB(e)

	// A second copy of the join — a retry, or the other device's — changes
	// nothing: still one row, and still delivered once.
	join = rosterUpdate(true, 1)
	testEnv.server1.userEventBus.OnEvent(userA, join)
	receiveA(join)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, map[string]bool{self(testEnv.server1): true, self(testEnv.server2): true}, chatSubscribers())
	e = publishChat(testEnv.server1)
	receiveA(e)
	receiveB(e)

	// userA's copy of the departure, published locally on server1: both
	// streams receive it and come off the topic at once, server1's row goes,
	// and a chat publish from either side no longer reaches them — their next
	// event is the user event that follows.
	leave := rosterUpdate(false, 2)
	testEnv.server1.userEventBus.OnEvent(userA, leave)
	receiveA(leave)
	waitForChatSubscribers(map[string]bool{self(testEnv.server2): true})
	receiveB(publishChat(testEnv.server1))
	receiveB(publishChat(testEnv.server2))
	receiveA(testEnv.server1.sendTestUserEvent(userA))

	// Leaving again is a no-op.
	leave = rosterUpdate(false, 2)
	testEnv.server2.userEventBus.OnEvent(userA, leave)
	receiveA(leave)
	require.Equal(t, map[string]bool{self(testEnv.server2): true}, chatSubscribers())

	// Out of order: a rejoin at version 4 arrives before the departure at
	// version 3 it followed. The stale departure is delivered but moves
	// nothing — userA's streams stay on the topic, as the roster says.
	join = rosterUpdate(true, 4)
	testEnv.server2.userEventBus.OnEvent(userA, join)
	receiveA(join)
	waitForChatSubscribers(map[string]bool{self(testEnv.server1): true, self(testEnv.server2): true})
	leave = rosterUpdate(false, 3)
	testEnv.server1.userEventBus.OnEvent(userA, leave)
	receiveA(leave)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, map[string]bool{self(testEnv.server1): true, self(testEnv.server2): true}, chatSubscribers())
	e = publishChat(testEnv.server2)
	receiveA(e)
	receiveB(e)

	// Closed, the streams take their rows with them.
	testEnv.client1.closeOneUserEventStream(t, userA)
	testEnv.client1.closeOneUserEventStream(t, userA)
	waitForChatSubscribers(map[string]bool{self(testEnv.server2): true})

	// A stream opened after userA's membership has churned in the store seeds
	// its versions from the membership record: userA joins (v1), leaves (v2)
	// and rejoins (v3) before reopening, so a delayed copy of the v2
	// departure arriving afterwards is one the snapshot already reflects, and
	// moves nothing — while a v4 departure is news and does.
	for _, transition := range []func() (bool, chat.RosterSummary, error){
		func() (bool, chat.RosterSummary, error) {
			return testEnv.chats.AddGroupMembers(ctx, group, []*commonpb.UserId{userA})
		},
		func() (bool, chat.RosterSummary, error) {
			return testEnv.chats.RemoveGroupMember(ctx, group, userA, false)
		},
		func() (bool, chat.RosterSummary, error) {
			return testEnv.chats.AddGroupMembers(ctx, group, []*commonpb.UserId{userA})
		},
	} {
		changed, _, err := transition()
		require.NoError(t, err)
		require.True(t, changed)
	}
	roster, err := testEnv.chats.GetGroupRosterSummary(ctx, group)
	require.NoError(t, err)
	require.EqualValues(t, 3, roster.Version)

	testEnv.client1.openUserEventStream(t, userA, keyPairA)
	testEnv.client1.openUserEventStream(t, userA, keyPairA)
	waitForChatSubscribers(map[string]bool{self(testEnv.server1): true, self(testEnv.server2): true})

	leave = rosterUpdate(false, 2)
	testEnv.server2.userEventBus.OnEvent(userA, leave)
	receiveA(leave)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, map[string]bool{self(testEnv.server1): true, self(testEnv.server2): true}, chatSubscribers())
	e = publishChat(testEnv.server1)
	receiveA(e)
	receiveB(e)

	leave = rosterUpdate(false, 4)
	testEnv.server1.userEventBus.OnEvent(userA, leave)
	receiveA(leave)
	waitForChatSubscribers(map[string]bool{self(testEnv.server2): true})
	receiveB(publishChat(testEnv.server2))
	receiveA(testEnv.server1.sendTestUserEvent(userA))
}

// testMembershipReconciles pins the sweep behind the transitions a stream
// never hears about: membership moved in the store with no roster update
// published at all — the shape of a subject's copy lost to a full outbox or
// a stale subscriber set — puts the user's open streams on the chat's topic,
// and takes them off again, within the reconcile's interval.
func testMembershipReconciles(t *testing.T, accounts account.Store) {
	const reconcileInterval, reconcileTick = 200 * time.Millisecond, 25 * time.Millisecond
	testEnv, cleanup := setupTest(t, accounts, true, event.WithMembershipReconcile(reconcileInterval, reconcileTick))
	defer cleanup()

	ctx := context.Background()

	userA := model.MustGenerateUserID()
	keyPairA := model.MustGenerateKeyPair()
	accounts.Bind(ctx, userA, keyPairA.Proto())
	accounts.SetRegistrationFlag(ctx, userA, true)

	userB := model.MustGenerateUserID()
	keyPairB := model.MustGenerateKeyPair()
	accounts.Bind(ctx, userB, keyPairB.Proto())
	accounts.SetRegistrationFlag(ctx, userB, true)

	// The group starts with userB alone. userA streams from two devices on
	// server1, userB from one on server2.
	group := putGroupChat(t, testEnv.chats, userB)
	testEnv.client1.openUserEventStream(t, userA, keyPairA)
	testEnv.client1.openUserEventStream(t, userA, keyPairA)
	testEnv.client2.openUserEventStream(t, userB, keyPairB)

	time.Sleep(500 * time.Millisecond)

	self := func(s *serverTestEnv) string { return s.membership.Self().InstanceID }
	chatSubscribers := func() map[string]bool {
		rows, err := testEnv.clusterStore.GetSubscribers(ctx, event.ChatEventsNamespace, group.Value)
		require.NoError(t, err)
		out := make(map[string]bool, len(rows))
		for _, row := range rows {
			out[row.InstanceID] = true
		}
		return out
	}
	waitForChatSubscribers := func(want map[string]bool) {
		require.Eventually(t, func() bool { return maps.Equal(chatSubscribers(), want) }, 5*time.Second, 10*time.Millisecond)
		// Past the publishers' subscriber cache, so the next publish resolves
		// the rows as they now stand.
		time.Sleep(100 * time.Millisecond)
	}
	publishChat := func(sender *serverTestEnv) *eventpb.Event {
		e := newTestEvent()
		sender.chatEventBus.OnEvent(group, &eventpb.ChatEvent{ChatId: group, Event: e})
		return e
	}
	receiveA := func(expected *eventpb.Event) {
		streamers := testEnv.client1.streams[model.UserIDString(userA)]
		require.Len(t, streamers, 2)
		for _, streamer := range streamers {
			got := receiveNextEvents(t, streamer)
			require.Len(t, got, 1)
			assertEquivalentTestEvents(t, expected, got[0])
		}
	}
	receiveB := func(expected *eventpb.Event) {
		got := testEnv.client2.receiveEventsInRealTime(t, userB)
		require.Len(t, got, 1)
		assertEquivalentTestEvents(t, expected, got[0])
	}

	// A reconcile has run by now and, the store agreeing with the open, moved
	// nothing: only server2 is on the chat's topic.
	require.Equal(t, map[string]bool{self(testEnv.server2): true}, chatSubscribers())

	// userA joins in the store with no event published: the reconcile puts
	// both streams on the topic, and the next chat publish reaches them.
	changed, _, err := testEnv.chats.AddGroupMembers(ctx, group, []*commonpb.UserId{userA})
	require.NoError(t, err)
	require.True(t, changed)
	waitForChatSubscribers(map[string]bool{self(testEnv.server1): true, self(testEnv.server2): true})
	e := publishChat(testEnv.server2)
	receiveA(e)
	receiveB(e)

	// A reconcile that finds the store and the streams agreeing moves
	// nothing: the row stays, and a publish is still delivered once.
	time.Sleep(2 * reconcileInterval)
	require.Equal(t, map[string]bool{self(testEnv.server1): true, self(testEnv.server2): true}, chatSubscribers())
	e = publishChat(testEnv.server1)
	receiveA(e)
	receiveB(e)

	// userA leaves in the store, again silently: the reconcile takes both
	// streams off the topic, server1's row goes, and a chat publish from
	// either side no longer reaches them — their next event is the user event
	// that follows.
	changed, _, err = testEnv.chats.RemoveGroupMember(ctx, group, userA, false)
	require.NoError(t, err)
	require.True(t, changed)
	waitForChatSubscribers(map[string]bool{self(testEnv.server2): true})
	receiveB(publishChat(testEnv.server1))
	receiveB(publishChat(testEnv.server2))
	receiveA(testEnv.server1.sendTestUserEvent(userA))

	// A stream opened between a store transition and its reconcile is
	// seeded from the store while the older streams wait on the sweep: userA
	// rejoins, and a third stream opens at once — its open reads the join,
	// the two older streams learn it from the sweep — and all three end up
	// on the topic. The new stream's open is what puts server1's row back,
	// so the row says nothing about the older streams: the sweep is waited
	// out instead, the interval being the longest a user goes between reads.
	changed, _, err = testEnv.chats.AddGroupMembers(ctx, group, []*commonpb.UserId{userA})
	require.NoError(t, err)
	require.True(t, changed)
	testEnv.client1.openUserEventStream(t, userA, keyPairA)
	waitForChatSubscribers(map[string]bool{self(testEnv.server1): true, self(testEnv.server2): true})
	time.Sleep(2 * reconcileInterval)
	e = publishChat(testEnv.server2)
	streamers := testEnv.client1.streams[model.UserIDString(userA)]
	require.Len(t, streamers, 3)
	for _, streamer := range streamers {
		got := receiveNextEvents(t, streamer)
		require.Len(t, got, 1)
		assertEquivalentTestEvents(t, e, got[0])
	}
	receiveB(e)
}

// testServerShutdown pins the shutdown contract: Shutdown closes every open
// stream (which is what lets a gRPC GracefulStop return) and refuses new ones,
// while the user's streams on other servers keep receiving.
func testServerShutdown(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, true)
	defer cleanup()

	userID := model.MustGenerateUserID()
	keyPair := model.MustGenerateKeyPair()
	accounts.Bind(context.Background(), userID, keyPair.Proto())
	accounts.SetRegistrationFlag(context.Background(), userID, true)

	testEnv.client1.openUserEventStream(t, userID, keyPair)
	testEnv.client2.openUserEventStream(t, userID, keyPair)

	time.Sleep(500 * time.Millisecond)

	testEnv.server1.server.Shutdown(context.Background())

	// The open stream terminates promptly with Aborted (the handler returned).
	testEnv.client1.waitUntilStreamTerminationOrTimeout(t, userID, true, 5*time.Second)

	// A new stream against the shut-down server is refused.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := &eventpb.StreamEventsRequest{
		Type: &eventpb.StreamEventsRequest_Params_{
			Params: &eventpb.StreamEventsRequest_Params{
				Ts: timestamppb.Now(),
			},
		},
	}
	require.NoError(t, keyPair.Auth(req.GetParams(), &req.GetParams().Auth))
	streamer, err := testEnv.client1.client.StreamEvents(ctx)
	require.NoError(t, err)
	require.NoError(t, streamer.Send(req))
	_, err = streamer.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err))

	// The user's stream on the surviving server still receives — including
	// events published through the shut-down server's bus, whose forwarder
	// keeps working until the process exits.
	expected := testEnv.server1.sendTestUserEvent(userID)
	actual := testEnv.client2.receiveEventsInRealTime(t, userID)
	require.Len(t, actual, 1)
	assertEquivalentTestEvents(t, expected, actual[0])
}

// testServerShutdownInWaves pins the paced shutdown: streams close a wave at
// a time over the spread, the first wave at once, and a stream awaiting its
// wave stays fully live, still receiving events published on another server,
// since its rows in the cluster outlive it.
func testServerShutdownInWaves(t *testing.T, accounts account.Store) {
	const (
		streams = 6
		waves   = 3
		spread  = 3 * time.Second
	)
	testEnv, cleanup := setupTest(t, accounts, true, event.WithShutdownSpread(spread, waves))
	defer cleanup()

	users := make([]*commonpb.UserId, streams)
	watched := make([]*watchedStream, streams)
	for i := range users {
		users[i] = model.MustGenerateUserID()
		keyPair := model.MustGenerateKeyPair()
		accounts.Bind(context.Background(), users[i], keyPair.Proto())
		accounts.SetRegistrationFlag(context.Background(), users[i], true)
		testEnv.client1.openUserEventStream(t, users[i], keyPair)
	}
	time.Sleep(500 * time.Millisecond)
	for i, user := range users {
		watched[i] = watchStream(testEnv.client1.streams[model.UserIDString(user)][0])
	}

	shutdownDone := make(chan struct{})
	go func() {
		testEnv.server1.server.Shutdown(context.Background())
		close(shutdownDone)
	}()

	// The first wave closes at once; the rest wait for theirs.
	require.Eventually(t, func() bool { return countClosed(watched) == streams/waves }, time.Second, 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, streams/waves, countClosed(watched), "only the first wave is closed")

	// A stream awaiting its wave still receives what another server publishes.
	var open *watchedStream
	var openUser *commonpb.UserId
	for i, w := range watched {
		if !w.isClosed() {
			open, openUser = w, users[i]
			break
		}
	}
	expected := testEnv.server2.sendTestUserEvent(openUser)
	select {
	case actual := <-open.events:
		assertEquivalentTestEvents(t, expected, actual)
	case <-time.After(time.Second):
		require.Fail(t, "a stream awaiting its wave missed an event published on another server")
	}

	// Every stream closes, the last waves spread over the window.
	select {
	case <-shutdownDone:
	case <-time.After(spread + 2*time.Second):
		require.Fail(t, "shutdown did not finish within its spread")
	}
	// Shutdown returns once it has closed the last wave; the clients see their
	// streams end a moment later.
	require.Eventually(t, func() bool { return countClosed(watched) == streams }, 2*time.Second, 10*time.Millisecond)
	first, last := watched[0].closedAt(), watched[0].closedAt()
	for _, w := range watched[1:] {
		if at := w.closedAt(); at.Before(first) {
			first = at
		} else if at.After(last) {
			last = at
		}
	}
	require.GreaterOrEqual(t, last.Sub(first), spread*(waves-1)/waves-500*time.Millisecond, "closes are spread over the window")
}

// testServerShutdownCutShort pins the bound on the spread: once Shutdown's
// context ends, every stream still awaiting its wave is closed at once.
func testServerShutdownCutShort(t *testing.T, accounts account.Store) {
	const streams = 4
	testEnv, cleanup := setupTest(t, accounts, false, event.WithShutdownSpread(time.Minute, streams))
	defer cleanup()

	watched := make([]*watchedStream, streams)
	users := make([]*commonpb.UserId, streams)
	for i := range users {
		users[i] = model.MustGenerateUserID()
		keyPair := model.MustGenerateKeyPair()
		accounts.Bind(context.Background(), users[i], keyPair.Proto())
		accounts.SetRegistrationFlag(context.Background(), users[i], true)
		testEnv.client1.openUserEventStream(t, users[i], keyPair)
	}
	time.Sleep(500 * time.Millisecond)
	for i, user := range users {
		watched[i] = watchStream(testEnv.client1.streams[model.UserIDString(user)][0])
	}

	ctx, cancel := context.WithCancel(context.Background())
	shutdownDone := make(chan struct{})
	go func() {
		testEnv.server1.server.Shutdown(ctx)
		close(shutdownDone)
	}()

	require.Eventually(t, func() bool { return countClosed(watched) == 1 }, time.Second, 10*time.Millisecond)
	cancel()

	select {
	case <-shutdownDone:
	case <-time.After(2 * time.Second):
		require.Fail(t, "shutdown did not return once its context ended")
	}
	require.Eventually(t, func() bool { return countClosed(watched) == streams }, 2*time.Second, 10*time.Millisecond)
}

// watchedStream pumps one client stream on its own goroutine, answering pings,
// passing on the events it receives, and recording when the stream ends.
type watchedStream struct {
	events chan *eventpb.Event
	done   chan struct{}
	mu     sync.Mutex
	at     time.Time
}

func watchStream(streamer *cancellableStream) *watchedStream {
	w := &watchedStream{events: make(chan *eventpb.Event, 16), done: make(chan struct{})}
	go func() {
		defer func() {
			w.mu.Lock()
			w.at = time.Now()
			w.mu.Unlock()
			close(w.done)
		}()
		for {
			resp, err := streamer.stream.Recv()
			if err != nil {
				return
			}
			switch typed := resp.Type.(type) {
			case *eventpb.StreamEventsResponse_Ping:
				_ = streamer.stream.Send(&eventpb.StreamEventsRequest{
					Type: &eventpb.StreamEventsRequest_Pong{Pong: &eventpb.ClientPong{Timestamp: timestamppb.Now()}},
				})
			case *eventpb.StreamEventsResponse_Events:
				for _, e := range typed.Events.Events {
					w.events <- e
				}
			}
		}
	}()
	return w
}

func (w *watchedStream) isClosed() bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

func (w *watchedStream) closedAt() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.at
}

func countClosed(watched []*watchedStream) int {
	n := 0
	for _, w := range watched {
		if w.isClosed() {
			n++
		}
	}
	return n
}

// newTestEvent builds a bare test event, with no forwarding hops yet.
func newTestEvent() *eventpb.Event {
	return &eventpb.Event{
		Id: model.MustGenerateEventID(),
		Ts: timestamppb.Now(),
		Type: &eventpb.Event_Test{
			Test: &eventpb.TestEvent{Nonce: uint64(rand.Int64())},
		},
	}
}

type testEnv struct {
	badges       badge.Store
	clusterStore cluster.Store
	chats        chat.Store
	// archivesDelay holds back the servers' reads of a user's archives by
	// its value in nanoseconds (see delayedArchives), so a test can tell what
	// waits on that read from what does not.
	archivesDelay *atomic.Int64
	accounts      *staffAccounts
	client1       *clientTestEnv
	client2       *clientTestEnv
	server1       *serverTestEnv
	server2       *serverTestEnv
}

type serverTestEnv struct {
	address      string
	membership   *cluster.Membership
	userEventBus *event.Bus[*commonpb.UserId, *eventpb.Event]
	chatEventBus *event.Bus[*commonpb.ChatId, *eventpb.ChatEvent]
	server       *event.Server
}

type clientTestEnv struct {
	client  eventpb.EventStreamingClient
	target  string
	streams map[string][]*cancellableStream
}

type cancellableStream struct {
	stream eventpb.EventStreaming_StreamEventsClient
	cancel func()
}

// fastMembershipConfig mirrors the cluster suite's test tuning: convergence
// fast enough for tests, with margin over scheduler jitter.
func fastMembershipConfig() cluster.MembershipConfig {
	return cluster.MembershipConfig{
		HeartbeatInterval:   25 * time.Millisecond,
		PollInterval:        25 * time.Millisecond,
		LivenessWindow:      400 * time.Millisecond,
		SessionGapThreshold: 400 * time.Millisecond,
	}
}

// quietAfterCleanup wraps a test logger's core so it drops entries once the
// test's cleanup has begun. Stream handlers log as they wind down, and the
// gRPC teardown in cleanup lets them finish asynchronously — a handler's exit
// log landing after the test function returned is a zaptest panic, not a
// finding.
type quietAfterCleanup struct {
	zapcore.Core
	quiet *atomic.Bool
}

func (c quietAfterCleanup) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.quiet.Load() {
		return ce
	}
	return c.Core.Check(e, ce)
}

func (c quietAfterCleanup) With(fields []zapcore.Field) zapcore.Core {
	return quietAfterCleanup{Core: c.Core.With(fields), quiet: c.quiet}
}

func setupTest(t *testing.T, accounts account.Store, enableMultiServer bool, opts ...event.ServerOption) (env testEnv, cleanup func()) {
	// Shutdown closes every stream at once unless a test asks for waves, so
	// teardown never waits out the production spread.
	opts = append([]event.ServerOption{event.WithShutdownSpread(0, 1)}, opts...)

	quiet := new(atomic.Bool)
	log := zaptest.NewLogger(t, zaptest.WrapOptions(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		return quietAfterCleanup{Core: core, quiet: quiet}
	})))
	ctx := context.Background()

	conn1, serv1, err := ocp_testutil.NewServer(log)
	require.NoError(t, err)

	conn2, serv2, err := ocp_testutil.NewServer(log)
	require.NoError(t, err)

	env.client1 = &clientTestEnv{
		client:  eventpb.NewEventStreamingClient(conn1),
		target:  conn1.Target(),
		streams: make(map[string][]*cancellableStream),
	}
	env.client2 = &clientTestEnv{
		client:  eventpb.NewEventStreamingClient(conn1),
		streams: make(map[string][]*cancellableStream),
	}
	if enableMultiServer {
		env.client2.client = eventpb.NewEventStreamingClient(conn2)
	}

	authz := account.NewAuthorizer(log, accounts, auth.NewKeyPairAuthenticator(log))

	// A shared badge store, mirroring the shared cluster backend; both server
	// instances reset the same user's badge on stream open and close.
	badges := badgememory.NewInMemory()
	env.badges = badges

	env.clusterStore = cluster_memory.NewInMemory()

	// A shared chat store, so both servers resolve the same group memberships.
	env.chats = chat_memory.NewInMemory(nil)
	env.archivesDelay = new(atomic.Int64)
	serverChats := delayedArchives{Store: env.chats, delay: env.archivesDelay}

	// The access a chat stream's viewer is admitted by, over the shared chat
	// store, with a staff flag the tests can set and no admission window, so a
	// standing re-check sees a revocation at once.
	env.accounts = newStaffAccounts(accounts)
	balances := balance.NewClient(log, env.accounts, &emptyOcpBalance{})
	access := chat.NewAccess(env.chats, chat.NewRuleEvaluator(env.accounts, balances, env.chats, nil), chat.WithListenerAdmissionTTL(0))

	newServerEnv := func(name string, conn *grpc.ClientConn) *serverTestEnv {
		membership := cluster.NewMembership(log, env.clusterStore, &cluster.Member{
			InstanceID: name,
			Address:    conn.Target(),
			Labels:     map[string]string{"role": "all"},
		}, fastMembershipConfig())
		require.NoError(t, membership.Start(ctx))

		subscriptions := cluster.NewSubscriptions(log, membership, env.clusterStore, cluster.SubscriptionsConfig{
			CacheTTL: 25 * time.Millisecond,
		})

		userEventBus := event.NewBus[*commonpb.UserId, *eventpb.Event]()
		chatEventBus := event.NewBus[*commonpb.ChatId, *eventpb.ChatEvent]()
		return &serverTestEnv{
			address:      conn.Target(),
			membership:   membership,
			userEventBus: userEventBus,
			chatEventBus: chatEventBus,
			server: event.NewServer(
				log,
				authz,
				accounts,
				badges,
				serverChats,
				access,
				subscriptions,
				userEventBus,
				chatEventBus,
				nil,
				internalRpcApiKey,
				opts...,
			),
		}
	}

	env.server1 = newServerEnv("server-1", conn1)
	env.server2 = newServerEnv("server-2", conn2)

	// Both members must be in both live views before streams open, or a
	// publisher would discard the other server's subscription rows as
	// not-yet-live.
	for _, s := range []*serverTestEnv{env.server1, env.server2} {
		require.Eventually(t, func() bool {
			return len(s.membership.Live()) == 2
		}, 5*time.Second, 10*time.Millisecond)
	}

	serv1.RegisterService(func(server *grpc.Server) {
		eventpb.RegisterEventStreamingServer(server, env.server1.server)
	})
	serv2.RegisterService(func(server *grpc.Server) {
		eventpb.RegisterEventStreamingServer(server, env.server2.server)
	})

	cleanup1, err := serv1.Serve()
	require.NoError(t, err)
	cleanup2, err := serv2.Serve()
	require.NoError(t, err)

	return env, func() {
		quiet.Store(true)
		env.server1.server.Shutdown(context.Background())
		env.server2.server.Shutdown(context.Background())
		cleanup1()
		cleanup2()
		env.server1.membership.Stop()
		env.server2.membership.Stop()
	}
}

func (s *serverTestEnv) sendTestUserEvent(userID *commonpb.UserId) *eventpb.Event {
	e := newTestEvent()
	s.userEventBus.OnEvent(userID, e)
	return e
}

func (c *clientTestEnv) openUserEventStream(t *testing.T, userID *commonpb.UserId, keyPair model.KeyPair) {
	c.openUserEventStreamOn(t, c.client, userID, keyPair)
}

// openUserEventStreamAs opens a user event stream from a client identifying
// itself with the given user-agent, over a connection of its own: grpc-go
// takes the user-agent from the connection, not from call metadata.
func (c *clientTestEnv) openUserEventStreamAs(t *testing.T, userAgent string, userID *commonpb.UserId, keyPair model.KeyPair) {
	conn, err := grpc.NewClient(
		c.target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUserAgent(userAgent),
	)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	c.openUserEventStreamOn(t, eventpb.NewEventStreamingClient(conn), userID, keyPair)
}

func (c *clientTestEnv) openUserEventStreamOn(t *testing.T, client eventpb.EventStreamingClient, userID *commonpb.UserId, keyPair model.KeyPair) {
	key := model.UserIDString(userID)

	cancellableCtx, cancel := context.WithCancel(context.Background())

	req := &eventpb.StreamEventsRequest{
		Type: &eventpb.StreamEventsRequest_Params_{
			Params: &eventpb.StreamEventsRequest_Params{
				Ts: timestamppb.Now(),
			},
		},
	}
	require.NoError(t, keyPair.Auth(req.GetParams(), &req.GetParams().Auth))

	streamer, err := client.StreamEvents(cancellableCtx)
	require.NoError(t, err)

	require.NoError(t, streamer.Send(req))

	c.streams[key] = append(c.streams[key], &cancellableStream{
		stream: streamer,
		cancel: cancel,
	})
}

// receiveNextEvents pumps one stream until it yields an event batch, answering
// pings along the way.
func receiveNextEvents(t *testing.T, streamer *cancellableStream) []*eventpb.Event {
	for {
		resp, err := streamer.stream.Recv()
		require.NoError(t, err)

		switch typed := resp.Type.(type) {
		case *eventpb.StreamEventsResponse_Events:
			return typed.Events.Events
		case *eventpb.StreamEventsResponse_Ping:
			err = streamer.stream.Send(&eventpb.StreamEventsRequest{
				Type: &eventpb.StreamEventsRequest_Pong{
					Pong: &eventpb.ClientPong{
						Timestamp: timestamppb.Now(),
					},
				},
			})
			// Stream has been terminated
			if err != io.EOF {
				require.NoError(t, err)
			}
		case *eventpb.StreamEventsResponse_Error:
			require.Failf(t, "stream result code %s", typed.Error.Code.String())
		default:
			require.Fail(t, "events, ping or error wasn't set")
		}
	}
}

func (c *clientTestEnv) receiveEventsInRealTime(t *testing.T, userID *commonpb.UserId) []*eventpb.Event {
	key := model.UserIDString(userID)

	streamers, ok := c.streams[key]
	require.True(t, ok)
	require.Len(t, streamers, 1)

	return receiveNextEvents(t, streamers[0])
}

func (c *clientTestEnv) waitUntilStreamTerminationOrTimeout(t *testing.T, userID *commonpb.UserId, keepStreamAlive bool, timeout time.Duration) int {
	key := model.UserIDString(userID)

	streamers, ok := c.streams[key]
	require.True(t, ok)
	require.Len(t, streamers, 1)
	streamer := streamers[0]

	var pingCount int
	start := time.Now()
	for {
		resp, err := streamer.stream.Recv()

		status, ok := status.FromError(err)
		if ok && status.Code() == codes.Aborted {
			return pingCount
		}

		require.NoError(t, err)

		switch typed := resp.Type.(type) {
		case *eventpb.StreamEventsResponse_Ping:
			pingCount += 1

			if keepStreamAlive {
				err = streamer.stream.Send(&eventpb.StreamEventsRequest{
					Type: &eventpb.StreamEventsRequest_Pong{
						Pong: &eventpb.ClientPong{
							Timestamp: timestamppb.Now(),
						},
					},
				})
				// io.EOF means the server already ended the stream; its
				// status is only available from the next Recv, which the
				// loop checks for Aborted.
				if err != io.EOF {
					require.NoError(t, err)
				}
			}

			if time.Since(start) > timeout {
				return pingCount
			}
		case *eventpb.StreamEventsResponse_Error:
			require.Failf(t, "stream result code %s", typed.Error.Code.String())
		case *eventpb.StreamEventsResponse_Events:
		default:
			require.Fail(t, "events, ping or error wasn't set")
		}
	}
}

// closeOneUserEventStream cancels the user's oldest open stream, leaving any
// others open.
func (c *clientTestEnv) closeOneUserEventStream(t *testing.T, userID *commonpb.UserId) {
	key := model.UserIDString(userID)
	streamers, ok := c.streams[key]
	require.True(t, ok)
	require.NotEmpty(t, streamers)

	streamers[0].cancel()
	c.streams[key] = streamers[1:]
	if len(c.streams[key]) == 0 {
		delete(c.streams, key)
	}
}

// putGroupChat creates a group chat with the given members joined and returns
// its ID.
func putGroupChat(t *testing.T, chats chat.Store, members ...*commonpb.UserId) *commonpb.ChatId {
	c := &chat.Chat{
		ID:           chat.MustGenerateGroupChatID(),
		Type:         chatpb.ChatType_GROUP,
		Members:      members,
		Title:        "Group",
		LastActivity: time.Now(),
	}
	require.NoError(t, chats.PutChat(context.Background(), c))
	return c.ID
}

func assertEquivalentTestEvents(t *testing.T, obj1, obj2 *eventpb.Event) {
	cloned1 := proto.Clone(obj1).(*eventpb.Event)
	cloned2 := proto.Clone(obj2).(*eventpb.Event)
	cloned1.GetTest().Hops = nil
	cloned2.GetTest().Hops = nil
	require.NoError(t, protoutil.ProtoEqualError(cloned1, cloned2))
}

// testChatPreview pins a preview of a group: it opens for a non-member who
// may read the group under the mode asked — a qualifying non-member in full,
// any other registered user redacted under a mode that allows it — and for no
// one else: a member is DENIED whatever the mode, having nothing to preview.
// It carries that group's updates and nothing else, across the fleet,
// honoring exclusions, with every message under the standing fixed at open.
// A group that does not exist is NOT_FOUND; a DM is DENIED to everyone, its
// members included.
func testChatPreview(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, true)
	defer cleanup()

	ctx := context.Background()

	member, memberKeys := registerUser(t, accounts)
	staff, staffKeys := registerUser(t, accounts)
	testEnv.accounts.setStaff(staff, true)
	other, otherKeys := registerUser(t, accounts)

	// A staff-only group with member as its one member: staff may read it in
	// full without joining, other only redacted.
	group := putStaffGroupChat(t, testEnv.chats, member)
	dm := putDmChat(t, testEnv.chats, member, other)

	// Refused at open: a member under any mode, a non-member with no full
	// reading under FULL, a group that does not exist under any mode, and a
	// DM under any mode by anyone.
	for _, mode := range []messagingpb.ViewMode{messagingpb.ViewMode_FULL, messagingpb.ViewMode_FULL_OR_REDACTED, messagingpb.ViewMode_REDACTED} {
		expectChatStreamError(t, testEnv.client1.openChatPreview(t, memberKeys, group, mode), eventpb.StreamEventsResponse_StreamError_DENIED)
		expectChatStreamError(t, testEnv.client1.openChatPreview(t, memberKeys, dm, mode), eventpb.StreamEventsResponse_StreamError_DENIED)
		expectChatStreamError(t, testEnv.client1.openChatPreview(t, staffKeys, dm, mode), eventpb.StreamEventsResponse_StreamError_DENIED)
	}
	expectChatStreamError(t, testEnv.client1.openChatPreview(t, otherKeys, group, messagingpb.ViewMode_FULL), eventpb.StreamEventsResponse_StreamError_DENIED)
	expectChatStreamError(t, testEnv.client1.openChatPreview(t, staffKeys, chat.MustGenerateGroupChatID(), messagingpb.ViewMode_FULL_OR_REDACTED), eventpb.StreamEventsResponse_StreamError_NOT_FOUND)

	// Open: the qualifying non-member in full, from a device on each server;
	// other redacted, from each server too.
	staffFull1 := testEnv.client1.openChatPreview(t, staffKeys, group, messagingpb.ViewMode_FULL)
	staffFull2 := testEnv.client2.openChatPreview(t, staffKeys, group, messagingpb.ViewMode_FULL_OR_REDACTED)
	otherRedacted1 := testEnv.client1.openChatPreview(t, otherKeys, group, messagingpb.ViewMode_FULL_OR_REDACTED)
	otherRedacted2 := testEnv.client2.openChatPreview(t, otherKeys, group, messagingpb.ViewMode_REDACTED)

	time.Sleep(500 * time.Millisecond)

	publish := func(sender *serverTestEnv, e *eventpb.Event, exclude ...*commonpb.UserId) *eventpb.Event {
		sender.chatEventBus.OnEvent(group, &eventpb.ChatEvent{ChatId: group, Event: e, ExcludeUserIds: exclude})
		return e
	}
	receiveFull := func(streamer *cancellableStream, expected *eventpb.Event) {
		got := receiveNextEvents(t, streamer)
		require.Len(t, got, 1)
		require.NoError(t, protoutil.ProtoEqualError(expected, got[0]))
	}
	receiveRedacted := func(streamer *cancellableStream, sent *eventpb.Event) {
		got := receiveNextEvents(t, streamer)
		require.Len(t, got, 1)
		assertRedactedMessageSent(t, group, sent, got[0])
	}
	// receiveAll asserts a sent message arrives on every stream in full or
	// redacted as each opened: the full readers as published, the redacted
	// ones as a placeholder of the same message.
	receiveAll := func(sent *eventpb.Event, full, redacted []*cancellableStream) {
		for _, streamer := range full {
			receiveFull(streamer, sent)
		}
		for _, streamer := range redacted {
			receiveRedacted(streamer, sent)
		}
	}
	fullStreams := []*cancellableStream{staffFull1, staffFull2}
	redactedStreams := []*cancellableStream{otherRedacted1, otherRedacted2}
	allStreams := append(append([]*cancellableStream{}, fullStreams...), redactedStreams...)

	// A message sent, published from either server, reaches every stream.
	for _, sender := range []*serverTestEnv{testEnv.server1, testEnv.server2} {
		receiveAll(publish(sender, newMessageSentEvent(group, member, 1, "the words")), fullStreams, redactedStreams)
	}

	// Nothing but the group's updates: a user event and another chat's
	// update, both addressed to staff, and the DM's update addressed to
	// other, never appear on a preview — their next event is the group's.
	testEnv.server1.sendTestUserEvent(staff)
	testEnv.server1.userEventBus.OnEvent(staff, newMessageSentEvent(chat.MustGenerateGroupChatID(), staff, 1, "elsewhere"))
	testEnv.server1.userEventBus.OnEvent(other, newMessageSentEvent(dm, member, 1, "in the dm"))
	receiveAll(publish(testEnv.server1, newMessageSentEvent(group, member, 2, "more words")), fullStreams, redactedStreams)

	// An exclusion applies to a preview as to any other stream: excluding
	// staff suppresses both of their previews, on both delivery paths, while
	// the others still receive.
	excluded := publish(testEnv.server2, newMessageSentEvent(group, member, 3, "not for staff"), staff)
	receiveAll(excluded, nil, redactedStreams)
	receiveAll(publish(testEnv.server2, newMessageSentEvent(group, member, 4, "for everyone")), fullStreams, redactedStreams)

	// A roster overlay is delivered whatever the mode, as it is: a member's
	// departure reaches every preview unredacted.
	left := rosterLeftEvent(group, member, 1)
	publish(testEnv.server1, left)
	for _, streamer := range allStreams {
		receiveFull(streamer, left)
	}

	// Payment request updates, a creation and a change, reach a full preview
	// as they are, and never a redacted one, which may see a request's widget
	// but not the request: they carry nothing else, so a redacted preview
	// gets nothing at all, and its next event is the message that follows.
	created := publish(testEnv.server1, paymentRequestCreatedEvent(group, member))
	paid := publish(testEnv.server1, paymentRequestSharePaymentEvent(group, member))
	for _, streamer := range fullStreams {
		var got []*eventpb.Event
		for len(got) < 2 {
			got = append(got, receiveNextEvents(t, streamer)...)
		}
		// Each publish is handed on on its own goroutine, so the two may
		// arrive in either order.
		require.Len(t, got, 2)
		if bytes.Equal(got[0].Id.Id, paid.Id.Id) {
			got[0], got[1] = got[1], got[0]
		}
		require.NoError(t, protoutil.ProtoEqualError(created, got[0]))
		require.NoError(t, protoutil.ProtoEqualError(paid, got[1]))
	}
	receiveAll(publish(testEnv.server1, newMessageSentEvent(group, member, 5, "after the request")), fullStreams, redactedStreams)

	// A pin reaches a full preview as it is, and a redacted one with the
	// pinned message redacted, both where it is made and as the summary's
	// latest, and everything else about the pin as it was.
	pinned := publish(testEnv.server2, pinsChangedEvent(group, member, 1, "pin these words"))
	for _, streamer := range fullStreams {
		receiveFull(streamer, pinned)
	}
	sentChange := pinned.GetChatUpdate().GetMetadataUpdates()[0].GetPinsChanged()
	for _, streamer := range redactedStreams {
		got := receiveNextEvents(t, streamer)
		require.Len(t, got, 1)
		require.NoError(t, protoutil.ProtoEqualError(pinned.Id, got[0].Id))
		updates := got[0].GetChatUpdate().GetMetadataUpdates()
		require.Len(t, updates, 1)
		gotChange := updates[0].GetPinsChanged()
		require.NotNil(t, gotChange)
		require.Equal(t, sentChange.Summary.Count, gotChange.Summary.Count)
		require.Equal(t, sentChange.Summary.Version, gotChange.Summary.Version)
		for _, pin := range []*chatpb.Pin{gotChange.GetPinned(), gotChange.Summary.Latest} {
			require.NotNil(t, pin)
			require.NoError(t, protoutil.ProtoEqualError(sentChange.GetPinned().MessageId, pin.MessageId))
			require.NoError(t, protoutil.ProtoEqualError(sentChange.GetPinned().PinnedBy, pin.PinnedBy))
			require.NoError(t, protoutil.ProtoEqualError(sentChange.GetPinned().PinnedAt, pin.PinnedAt))
			require.True(t, pin.Message.GetRedacted())
			require.NotEqual(t, "pin these words", pin.Message.GetContent()[0].GetText().GetText())
		}
	}

	// The standing is the open's: staff who lose their flag mid-window keep
	// their full previews until the window closes, and are refused a new
	// one; other, who joins mid-window, keeps their redacted previews too,
	// and is refused a new one as a member.
	testEnv.accounts.setStaff(staff, false)
	changed, _, err := testEnv.chats.AddGroupMembers(ctx, group, []*commonpb.UserId{other})
	require.NoError(t, err)
	require.True(t, changed)
	receiveAll(publish(testEnv.server2, newMessageSentEvent(group, other, 6, "after the changes")), fullStreams, redactedStreams)
	expectChatStreamError(t, testEnv.client1.openChatPreview(t, staffKeys, group, messagingpb.ViewMode_FULL), eventpb.StreamEventsResponse_StreamError_DENIED)
	expectChatStreamError(t, testEnv.client1.openChatPreview(t, otherKeys, group, messagingpb.ViewMode_REDACTED), eventpb.StreamEventsResponse_StreamError_DENIED)
}

// testChatPreviewOpenVersusPrivate pins who may open a preview of a public
// group with no listener rules and of a private group. The open group is
// open: any registered non-member previews it, in full under FULL and
// FULL_OR_REDACTED and redacted under REDACTED. A private group is previewed
// by no one under any mode, not even a non-member who satisfies a listener
// rule its record carries.
func testChatPreviewOpenVersusPrivate(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, true)
	defer cleanup()

	ctx := context.Background()

	member, _ := registerUser(t, accounts)
	_, strangerKeys := registerUser(t, accounts)
	staff, staffKeys := registerUser(t, accounts)
	testEnv.accounts.setStaff(staff, true)

	open := putGroupChat(t, testEnv.chats, member)
	private := &chat.Chat{
		ID:           chat.MustGenerateGroupChatID(),
		Type:         chatpb.ChatType_GROUP,
		Members:      []*commonpb.UserId{member},
		Title:        "Private",
		IsPrivate:    true,
		CreatorID:    member,
		LastActivity: time.Now(),
	}
	require.NoError(t, testEnv.chats.PutChat(ctx, private))
	ruledPrivate := private.Clone()
	ruledPrivate.ID = chat.MustGenerateGroupChatID()
	ruledPrivate.IsStaffOnly = true
	require.NoError(t, testEnv.chats.PutChat(ctx, ruledPrivate))

	// A private group is refused to everyone, under every mode, whatever
	// rules its record carries and whoever would satisfy them.
	for _, mode := range []messagingpb.ViewMode{messagingpb.ViewMode_FULL, messagingpb.ViewMode_FULL_OR_REDACTED, messagingpb.ViewMode_REDACTED} {
		for _, keys := range []model.KeyPair{strangerKeys, staffKeys} {
			expectChatStreamError(t, testEnv.client1.openChatPreview(t, keys, private.ID, mode), eventpb.StreamEventsResponse_StreamError_DENIED)
			expectChatStreamError(t, testEnv.client1.openChatPreview(t, keys, ruledPrivate.ID, mode), eventpb.StreamEventsResponse_StreamError_DENIED)
		}
	}

	// The open group opens for a non-member with nothing to their name: in
	// full under FULL and FULL_OR_REDACTED, redacted under REDACTED.
	full1 := testEnv.client1.openChatPreview(t, strangerKeys, open, messagingpb.ViewMode_FULL)
	full2 := testEnv.client2.openChatPreview(t, strangerKeys, open, messagingpb.ViewMode_FULL_OR_REDACTED)
	redacted := testEnv.client1.openChatPreview(t, strangerKeys, open, messagingpb.ViewMode_REDACTED)

	time.Sleep(500 * time.Millisecond)

	sent := newMessageSentEvent(open, member, 1, "open to all")
	testEnv.server1.chatEventBus.OnEvent(open, &eventpb.ChatEvent{ChatId: open, Event: sent})
	for _, streamer := range []*cancellableStream{full1, full2} {
		got := receiveNextEvents(t, streamer)
		require.Len(t, got, 1)
		require.NoError(t, protoutil.ProtoEqualError(sent, got[0]))
	}
	got := receiveNextEvents(t, redacted)
	require.Len(t, got, 1)
	assertRedactedMessageSent(t, open, sent, got[0])
}

// testChatPreviewExpires pins the window: a preview ends with STREAM_EXPIRED
// once the server's lifetime elapses, whether or not anything was delivered,
// and a client answering every ping does not extend it. A preview opened
// after another's window closed gets a window of its own.
func testChatPreviewExpires(t *testing.T, accounts account.Store) {
	const lifetime = 2 * time.Second
	testEnv, cleanup := setupTest(t, accounts, false, event.WithChatPreviewLifetime(lifetime))
	defer cleanup()

	member, _ := registerUser(t, accounts)
	staff, staffKeys := registerUser(t, accounts)
	testEnv.accounts.setStaff(staff, true)
	group := putStaffGroupChat(t, testEnv.chats, member)

	// Two previews of the same window, one read as soon as it opens and one
	// left to accumulate; both close together.
	first := testEnv.client1.openChatPreview(t, staffKeys, group, messagingpb.ViewMode_FULL)
	second := testEnv.client1.openChatPreview(t, staffKeys, group, messagingpb.ViewMode_FULL)
	openedAt := time.Now()

	time.Sleep(lifetime / 4)
	sent := newMessageSentEvent(group, member, 1, "hello")
	testEnv.server1.chatEventBus.OnEvent(group, &eventpb.ChatEvent{ChatId: group, Event: sent})
	got := receiveNextEvents(t, first)
	require.Len(t, got, 1)
	require.NoError(t, protoutil.ProtoEqualError(sent, got[0]))
	expectChatStreamError(t, first, eventpb.StreamEventsResponse_StreamError_STREAM_EXPIRED)
	require.GreaterOrEqual(t, time.Since(openedAt), lifetime)

	got = receiveNextEvents(t, second)
	require.Len(t, got, 1)
	require.NoError(t, protoutil.ProtoEqualError(sent, got[0]))
	expectChatStreamError(t, second, eventpb.StreamEventsResponse_StreamError_STREAM_EXPIRED)
	elapsed := time.Since(openedAt)
	require.GreaterOrEqual(t, elapsed, lifetime)
	require.Less(t, elapsed, 2*lifetime)

	// A new preview opens with its own window, and is delivered to.
	again := testEnv.client1.openChatPreview(t, staffKeys, group, messagingpb.ViewMode_FULL)
	time.Sleep(250 * time.Millisecond)
	sent = newMessageSentEvent(group, member, 2, "again")
	testEnv.server1.chatEventBus.OnEvent(group, &eventpb.ChatEvent{ChatId: group, Event: sent})
	got = receiveNextEvents(t, again)
	require.Len(t, got, 1)
	require.NoError(t, protoutil.ProtoEqualError(sent, got[0]))
	expectChatStreamError(t, again, eventpb.StreamEventsResponse_StreamError_STREAM_EXPIRED)
}

// registerUser binds a fresh registered user and returns their identity.
func registerUser(t *testing.T, accounts account.Store) (*commonpb.UserId, model.KeyPair) {
	userID := model.MustGenerateUserID()
	keyPair := model.MustGenerateKeyPair()
	_, err := accounts.Bind(context.Background(), userID, keyPair.Proto())
	require.NoError(t, err)
	require.NoError(t, accounts.SetRegistrationFlag(context.Background(), userID, true))
	return userID, keyPair
}

// putStaffGroupChat creates a staff-only group with the given members joined
// and returns its ID. Staff is the one listener rule a test can satisfy
// without a balance: it opens the group to a staff non-member in full, and to
// every other registered user redacted.
func putStaffGroupChat(t *testing.T, chats chat.Store, members ...*commonpb.UserId) *commonpb.ChatId {
	c := &chat.Chat{
		ID:           chat.MustGenerateGroupChatID(),
		Type:         chatpb.ChatType_GROUP,
		Members:      members,
		Title:        "Staff group",
		IsStaffOnly:  true,
		LastActivity: time.Now(),
	}
	require.NoError(t, chats.PutChat(context.Background(), c))
	return c.ID
}

// putDmChat creates a contact DM between the two users and returns its ID.
func putDmChat(t *testing.T, chats chat.Store, a, b *commonpb.UserId) *commonpb.ChatId {
	c := &chat.Chat{
		ID:           chat.MustDeriveDmChatID(chatpb.ChatType_CONTACT_DM, a, b),
		Type:         chatpb.ChatType_CONTACT_DM,
		Members:      []*commonpb.UserId{a, b},
		LastActivity: time.Now(),
	}
	require.NoError(t, chats.PutChat(context.Background(), c))
	return c.ID
}

// newMessageSentEvent builds a chat update carrying one sent text message,
// valid on its way out of the stream.
func newMessageSentEvent(chatID *commonpb.ChatId, sender *commonpb.UserId, seq uint64, text string) *eventpb.Event {
	e := &eventpb.Event{
		Id: model.MustGenerateEventID(),
		Ts: timestamppb.Now(),
		Type: &eventpb.Event_ChatUpdate{ChatUpdate: &eventpb.ChatUpdate{
			Chat: chatID,
			Events: &messagingpb.EventBatch{Events: []*messagingpb.Event{{
				Sequence: seq,
				Count:    1,
				Ts:       timestamppb.Now(),
				Mutations: []*messagingpb.Mutation{{Type: &messagingpb.Mutation_MessageSent{MessageSent: &messagingpb.Message{
					MessageId:     &messagingpb.MessageId{Value: seq},
					SenderId:      sender,
					Content:       []*messagingpb.Content{{Type: &messagingpb.Content_Text{Text: &messagingpb.TextContent{Text: text}}}},
					Ts:            timestamppb.Now(),
					EventSequence: seq,
				}}}},
			}}},
		}},
	}
	if err := e.Validate(); err != nil {
		panic(err)
	}
	return e
}

// pinsChangedEvent builds a chat update carrying the pin of message seq, a
// text message sent and pinned by member, as the chat's first and only pin.
func pinsChangedEvent(chatID *commonpb.ChatId, member *commonpb.UserId, seq uint64, text string) *eventpb.Event {
	pinnedAt, sentAt := time.Now(), time.Now()
	pin := func() *chatpb.Pin {
		return &chatpb.Pin{
			MessageId: &messagingpb.MessageId{Value: seq},
			PinnedBy:  member,
			PinnedAt:  timestamppb.New(pinnedAt),
			Message: &messagingpb.Message{
				MessageId:     &messagingpb.MessageId{Value: seq},
				SenderId:      member,
				Content:       []*messagingpb.Content{{Type: &messagingpb.Content_Text{Text: &messagingpb.TextContent{Text: text}}}},
				Ts:            timestamppb.New(sentAt),
				EventSequence: seq,
			},
		}
	}
	e := &eventpb.Event{
		Id: model.MustGenerateEventID(),
		Ts: timestamppb.Now(),
		Type: &eventpb.Event_ChatUpdate{ChatUpdate: &eventpb.ChatUpdate{
			Chat: chatID,
			MetadataUpdates: []*chatpb.MetadataUpdate{{Kind: &chatpb.MetadataUpdate_PinsChanged_{PinsChanged: &chatpb.MetadataUpdate_PinsChanged{
				Change:  &chatpb.MetadataUpdate_PinsChanged_Pinned{Pinned: pin()},
				Summary: &chatpb.PinSummary{Latest: pin(), Count: 1, Version: 1},
			}}}},
		}},
	}
	if err := e.Validate(); err != nil {
		panic(err)
	}
	return e
}

// rosterLeftEvent builds a chat update carrying a member's departure at the
// given roster version.
func rosterLeftEvent(chatID *commonpb.ChatId, subject *commonpb.UserId, version uint64) *eventpb.Event {
	e := &eventpb.Event{
		Id: model.MustGenerateEventID(),
		Ts: timestamppb.Now(),
		Type: &eventpb.Event_ChatUpdate{ChatUpdate: &eventpb.ChatUpdate{
			Chat: chatID,
			RosterUpdates: &chatpb.RosterUpdateBatch{RosterUpdates: []*chatpb.RosterUpdate{{
				Kind:          &chatpb.RosterUpdate_MemberLeft_{MemberLeft: &chatpb.RosterUpdate_MemberLeft{UserId: subject}},
				RosterSummary: &chatpb.RosterSummary{MemberCount: 1, Version: version},
			}}},
		}},
	}
	if err := e.Validate(); err != nil {
		panic(err)
	}
	return e
}

// fixturePaymentRequestID names the request every payment request fixture
// event is about.
var fixturePaymentRequestID = &paymentrequestpb.PaymentRequestId{Value: bytes.Repeat([]byte{7}, 16)}

// paymentRequestCreatedEvent builds an event carrying the creation of a
// request in chatID by creator, and nothing else.
func paymentRequestCreatedEvent(chatID *commonpb.ChatId, creator *commonpb.UserId) *eventpb.Event {
	return paymentRequestEvent(chatID, &paymentrequestpb.PaymentRequestUpdate{
		PaymentRequestId: fixturePaymentRequestID,
		Kind: &paymentrequestpb.PaymentRequestUpdate_Created{Created: &paymentrequestpb.PaymentRequestMetadata{
			PaymentRequestId: fixturePaymentRequestID,
			Creator:          creator,
			CreatedAt:        timestamppb.Now(),
			Status:           paymentrequestpb.PaymentRequestStatus_PAYMENT_REQUEST_STATUS_OPEN,
			Version:          1,
			PayerSummary: &paymentrequestpb.PayerSummary{
				PayerCount:       1,
				PaidCount:        1,
				NativeAmountDue:  1,
				NativeAmountPaid: 1,
			},
			Kind: &paymentrequestpb.PaymentRequestMetadata_GroupChat{GroupChat: &paymentrequestpb.GroupChatPaymentRequest{
				ChatId: chatID,
				Type: &paymentrequestpb.GroupChatPaymentRequest_Split{Split: &paymentrequestpb.Split{
					Text:     &paymentrequestpb.Split_Plaintext{Plaintext: &paymentrequestpb.PaymentRequestText{Title: "Dinner"}},
					Currency: "usd",
					EndsAt:   timestamppb.New(time.Now().Add(time.Hour)),
					Shares:   []*paymentrequestpb.Share{{UserId: creator, NativeAmount: 1}},
				}},
			}},
		}},
	})
}

// paymentRequestSharePaymentEvent builds an event carrying debtor's share of the
// fixture request paid by hand, completing it (the share, its Payer, the
// summary and the completion, as the server sends them), and nothing else.
func paymentRequestSharePaymentEvent(chatID *commonpb.ChatId, debtor *commonpb.UserId) *eventpb.Event {
	paidAt := timestamppb.Now()
	paid := &paymentrequestpb.Paid{
		PaidAt: paidAt,
		How:    &paymentrequestpb.Paid_Manual_{Manual: &paymentrequestpb.Paid_Manual{}},
	}
	return paymentRequestEvent(chatID, &paymentrequestpb.PaymentRequestUpdate{
		PaymentRequestId: fixturePaymentRequestID,
		Kind: &paymentrequestpb.PaymentRequestUpdate_Updates_{Updates: &paymentrequestpb.PaymentRequestUpdate_Updates{
			Version: 2,
			Updates: []*paymentrequestpb.PaymentRequestUpdate_Update{
				{Kind: &paymentrequestpb.PaymentRequestUpdate_Update_SharePaymentUpdate{SharePaymentUpdate: &paymentrequestpb.PaymentRequestUpdate_SharePaymentUpdate{
					Share: &paymentrequestpb.Share{UserId: debtor, NativeAmount: 1, Paid: paid},
				}}},
				{Kind: &paymentrequestpb.PaymentRequestUpdate_Update_PayerUpdate{PayerUpdate: &paymentrequestpb.PaymentRequestUpdate_PayerUpdate{
					Payer: &paymentrequestpb.Payer{
						UserId:           debtor,
						NativeAmountDue:  1,
						NativeAmountPaid: 1,
						Status:           &paymentrequestpb.Payer_Paid{Paid: paid},
					},
				}}},
				{Kind: &paymentrequestpb.PaymentRequestUpdate_Update_PayerSummaryUpdate{PayerSummaryUpdate: &paymentrequestpb.PaymentRequestUpdate_PayerSummaryUpdate{
					PayerSummary: &paymentrequestpb.PayerSummary{
						PayerCount:       2,
						PaidCount:        2,
						NativeAmountDue:  2,
						NativeAmountPaid: 2,
					},
				}}},
				{Kind: &paymentrequestpb.PaymentRequestUpdate_Update_StatusUpdate{StatusUpdate: &paymentrequestpb.PaymentRequestUpdate_StatusUpdate{
					Status:   paymentrequestpb.PaymentRequestStatus_PAYMENT_REQUEST_STATUS_COMPLETED,
					ClosedAt: paidAt,
				}}},
			},
		}},
	})
}

// paymentRequestEvent builds an event carrying update alone, for chatID.
func paymentRequestEvent(chatID *commonpb.ChatId, update *paymentrequestpb.PaymentRequestUpdate) *eventpb.Event {
	e := &eventpb.Event{
		Id: model.MustGenerateEventID(),
		Ts: timestamppb.Now(),
		Type: &eventpb.Event_ChatUpdate{ChatUpdate: &eventpb.ChatUpdate{
			Chat: chatID,
			PaymentRequestUpdates: &paymentrequestpb.PaymentRequestUpdateBatch{
				PaymentRequestUpdates: []*paymentrequestpb.PaymentRequestUpdate{update},
			},
		}},
	}
	if err := e.ValidateAll(); err != nil {
		panic(err)
	}
	return e
}

// assertRedactedMessageSent asserts that got is the redaction of a message
// sent event built by newMessageSentEvent: the same event and message, its
// content a placeholder with Message.redacted set.
func assertRedactedMessageSent(t *testing.T, chatID *commonpb.ChatId, sent, got *eventpb.Event) {
	require.NoError(t, protoutil.ProtoEqualError(sent.Id, got.Id))
	require.NoError(t, protoutil.ProtoEqualError(chatID, got.GetChatUpdate().GetChat()))

	sentEvents := sent.GetChatUpdate().GetEvents().GetEvents()
	gotEvents := got.GetChatUpdate().GetEvents().GetEvents()
	require.Len(t, gotEvents, len(sentEvents))
	for i, sentEvent := range sentEvents {
		require.Equal(t, sentEvent.GetSequence(), gotEvents[i].GetSequence())
		require.Len(t, gotEvents[i].GetMutations(), 1)
		sentMsg := sentEvent.GetMutations()[0].GetMessageSent()
		gotMsg := gotEvents[i].GetMutations()[0].GetMessageSent()
		require.NotNil(t, gotMsg)
		require.True(t, gotMsg.GetRedacted())
		require.NoError(t, protoutil.ProtoEqualError(sentMsg.GetMessageId(), gotMsg.GetMessageId()))
		require.NoError(t, protoutil.ProtoEqualError(sentMsg.GetSenderId(), gotMsg.GetSenderId()))
		require.Len(t, gotMsg.GetContent(), 1)
		require.NotEmpty(t, gotMsg.GetContent()[0].GetText().GetText())
		require.NotEqual(t, sentMsg.GetContent()[0].GetText().GetText(), gotMsg.GetContent()[0].GetText().GetText())
	}
}

// openChatPreview opens a preview of chatID under mode and
// returns it, leaving the outcome — events, or an error at open — for the
// caller to read.
func (c *clientTestEnv) openChatPreview(t *testing.T, keyPair model.KeyPair, chatID *commonpb.ChatId, mode messagingpb.ViewMode) *cancellableStream {
	cancellableCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	req := &eventpb.StreamEventsRequest{
		Type: &eventpb.StreamEventsRequest_Params_{
			Params: &eventpb.StreamEventsRequest_Params{
				Ts: timestamppb.Now(),
				Target: &eventpb.StreamEventsRequest_Params_ChatPreview{
					ChatPreview: &eventpb.StreamEventsRequest_ChatPreviewParams{ChatId: chatID, ViewMode: mode},
				},
			},
		},
	}
	require.NoError(t, keyPair.Auth(req.GetParams(), &req.GetParams().Auth))

	streamer, err := c.client.StreamEvents(cancellableCtx)
	require.NoError(t, err)
	require.NoError(t, streamer.Send(req))

	return &cancellableStream{stream: streamer, cancel: cancel}
}

// expectChatStreamError pumps the stream, answering pings, until it yields a
// stream error, and asserts its code. An event batch before it is a failure.
func expectChatStreamError(t *testing.T, streamer *cancellableStream, code eventpb.StreamEventsResponse_StreamError_Code) {
	for {
		resp, err := streamer.stream.Recv()
		require.NoError(t, err)

		switch typed := resp.Type.(type) {
		case *eventpb.StreamEventsResponse_Error:
			require.Equal(t, code, typed.Error.Code)
			return
		case *eventpb.StreamEventsResponse_Ping:
			err = streamer.stream.Send(&eventpb.StreamEventsRequest{
				Type: &eventpb.StreamEventsRequest_Pong{Pong: &eventpb.ClientPong{Timestamp: timestamppb.Now()}},
			})
			if err != io.EOF {
				require.NoError(t, err)
			}
		case *eventpb.StreamEventsResponse_Events:
			require.Failf(t, "unexpected events", "expected stream error %s, got %d events", code, len(typed.Events.Events))
		default:
			require.Fail(t, "events, ping or error wasn't set")
		}
	}
}

// staffAccounts is an account.Store whose staff flag a test can set: the
// in-memory store answers IsStaff false for everyone, and has no setter.
type staffAccounts struct {
	account.Store

	mu    sync.Mutex
	staff map[string]bool
}

func newStaffAccounts(db account.Store) *staffAccounts {
	return &staffAccounts{Store: db, staff: make(map[string]bool)}
}

func (a *staffAccounts) setStaff(userID *commonpb.UserId, isStaff bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.staff[string(userID.Value)] = isStaff
}

func (a *staffAccounts) IsStaff(_ context.Context, userID *commonpb.UserId) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.staff[string(userID.Value)], nil
}

// emptyOcpBalance is an OCP balance service with no accounts: the groups the
// suite creates carry a staff rule alone, so no balance is ever asked for.
type emptyOcpBalance struct{}

func (emptyOcpBalance) GetBalances(context.Context, *ocp_balancepb.GetBalancesRequest, ...grpc.CallOption) (*ocp_balancepb.GetBalancesResponse, error) {
	return &ocp_balancepb.GetBalancesResponse{}, nil
}

// delayedArchives is a chat store whose reads of a user's archives wait
// out delay first.
type delayedArchives struct {
	chat.Store
	delay *atomic.Int64
}

func (d delayedArchives) GetArchivedChats(ctx context.Context, userID *commonpb.UserId) ([]chat.ArchivedChat, error) {
	time.Sleep(time.Duration(d.delay.Load()))
	return d.Store.GetArchivedChats(ctx, userID)
}

// archiveFixture is the common shape of the archive tests: userA, who
// archives, and userB, a fellow member who never does, in one group, with
// helpers over its chat topic.
type archiveFixture struct {
	t     *testing.T
	env   testEnv
	group *commonpb.ChatId

	userA, userB *commonpb.UserId
	keysA, keysB model.KeyPair
}

func newArchiveFixture(t *testing.T, accounts account.Store, opts ...event.ServerOption) (*archiveFixture, func()) {
	env, cleanup := setupTest(t, accounts, true, opts...)
	f := &archiveFixture{t: t, env: env}
	f.userA, f.keysA = registerUser(t, accounts)
	f.userB, f.keysB = registerUser(t, accounts)
	f.group = putGroupChat(t, env.chats, f.userA, f.userB)
	return f, cleanup
}

func (f *archiveFixture) self(s *serverTestEnv) string { return s.membership.Self().InstanceID }

// subscribers is the servers registered on the group's chat topic.
func (f *archiveFixture) subscribers() map[string]bool {
	rows, err := f.env.clusterStore.GetSubscribers(context.Background(), event.ChatEventsNamespace, f.group.Value)
	require.NoError(f.t, err)
	out := make(map[string]bool, len(rows))
	for _, row := range rows {
		out[row.InstanceID] = true
	}
	return out
}

// on names the servers a subscriber set should hold.
func (f *archiveFixture) on(servers ...*serverTestEnv) map[string]bool {
	out := make(map[string]bool, len(servers))
	for _, s := range servers {
		out[f.self(s)] = true
	}
	return out
}

// waitForSubscribers waits for the group's chat topic to be registered by
// exactly the given servers, then past the publishers' subscriber cache, so
// the next publish resolves the rows as they now stand.
func (f *archiveFixture) waitForSubscribers(servers ...*serverTestEnv) {
	want := f.on(servers...)
	require.Eventually(f.t, func() bool { return maps.Equal(f.subscribers(), want) }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
}

// publishChat publishes a test event on the group's chat topic.
func (f *archiveFixture) publishChat(sender *serverTestEnv) *eventpb.Event {
	e := newTestEvent()
	sender.chatEventBus.OnEvent(f.group, &eventpb.ChatEvent{ChatId: f.group, Event: e})
	return e
}

// setArchived archives or unarchives chatID for user in the store and
// publishes the ViewerStateChanged the chat server would, on sender's bus,
// returning it.
func (f *archiveFixture) setArchived(sender *serverTestEnv, user *commonpb.UserId, chatID *commonpb.ChatId, archived bool) *eventpb.Event {
	state := f.setArchivedSilently(user, chatID, archived)
	e := viewerStateChangedEvent(chatID, state)
	sender.userEventBus.OnEvent(user, e)
	return e
}

// setArchivedSilently archives or unarchives chatID for user in the store
// with nothing published, the shape of a ViewerStateChanged lost on its way.
func (f *archiveFixture) setArchivedSilently(user *commonpb.UserId, chatID *commonpb.ChatId, archived bool) chat.ViewerState {
	ctx := context.Background()
	c, err := f.env.chats.GetChatByID(ctx, chatID)
	require.NoError(f.t, err)
	state, changed, err := f.env.chats.SetArchived(ctx, c, user, archived, time.Now())
	require.NoError(f.t, err)
	require.True(f.t, changed)
	return state
}

// expect asserts that each stream's next event is expected: a test event
// compared less its forwarding hops, anything else as is.
func expect(t *testing.T, expected *eventpb.Event, streamers ...*cancellableStream) {
	t.Helper()
	for _, streamer := range streamers {
		got := receiveNextEvents(t, streamer)
		require.Len(t, got, 1)
		if expected.GetTest() != nil {
			assertEquivalentTestEvents(t, expected, got[0])
		} else {
			require.NoError(t, protoutil.ProtoEqualError(expected, got[0]))
		}
	}
}

// expectNotFollowing asserts that the group's chat topic no longer reaches
// the streams: a chat publish reaches the witnesses, which proves it
// delivered, and the streams' next event is a user event published after it.
func (f *archiveFixture) expectNotFollowing(sender *serverTestEnv, user *commonpb.UserId, witnesses []*cancellableStream, streamers ...*cancellableStream) {
	f.t.Helper()
	expect(f.t, f.publishChat(sender), witnesses...)
	expect(f.t, sender.sendTestUserEvent(user), streamers...)
}

// openStream opens a user stream for user on the client and returns it.
func openStream(t *testing.T, c *clientTestEnv, user *commonpb.UserId, keys model.KeyPair) *cancellableStream {
	c.openUserEventStream(t, user, keys)
	streamers := c.streams[model.UserIDString(user)]
	return streamers[len(streamers)-1]
}

// sendFollowArchive sends a FollowArchive on the stream.
func sendFollowArchive(t *testing.T, streamer *cancellableStream, follow bool, seq uint64) {
	t.Helper()
	require.NoError(t, streamer.stream.Send(&eventpb.StreamEventsRequest{
		Type: &eventpb.StreamEventsRequest_FollowArchive_{
			FollowArchive: &eventpb.StreamEventsRequest_FollowArchive{Follow: follow, Seq: seq},
		},
	}))
}

// receiveAck pumps the stream, answering pings, until it yields a
// FollowArchiveAck, and returns its seq. Anything else before it is a
// failure.
func receiveAck(t *testing.T, streamer *cancellableStream) uint64 {
	t.Helper()
	for {
		resp, err := streamer.stream.Recv()
		require.NoError(t, err)

		switch typed := resp.Type.(type) {
		case *eventpb.StreamEventsResponse_FollowArchiveAck_:
			return typed.FollowArchiveAck.Seq
		case *eventpb.StreamEventsResponse_Ping:
			err = streamer.stream.Send(&eventpb.StreamEventsRequest{
				Type: &eventpb.StreamEventsRequest_Pong{Pong: &eventpb.ClientPong{Timestamp: timestamppb.Now()}},
			})
			if err != io.EOF {
				require.NoError(t, err)
			}
		default:
			require.Failf(t, "unexpected response", "expected a follow archive ack, got %T", resp.Type)
		}
	}
}

// followArchive sends a FollowArchive and waits for its ack.
func followArchive(t *testing.T, streamer *cancellableStream, follow bool, seq uint64) {
	t.Helper()
	sendFollowArchive(t, streamer, follow, seq)
	require.Equal(t, seq, receiveAck(t, streamer))
}

// viewerStateChangedEvent builds the user's copy of a change to their state
// on chatID, as the chat server publishes it.
func viewerStateChangedEvent(chatID *commonpb.ChatId, state chat.ViewerState) *eventpb.Event {
	e := &eventpb.Event{
		Id: model.MustGenerateEventID(),
		Ts: timestamppb.Now(),
		Type: &eventpb.Event_ChatUpdate{ChatUpdate: &eventpb.ChatUpdate{
			Chat: chatID,
			MetadataUpdates: []*chatpb.MetadataUpdate{{Kind: &chatpb.MetadataUpdate_ViewerStateChanged_{
				ViewerStateChanged: &chatpb.MetadataUpdate_ViewerStateChanged{ViewerState: state.ToProto(chat.Permissions{})},
			}}},
		}},
	}
	if err := e.Validate(); err != nil {
		panic(err)
	}
	return e
}

// archiveStateEvent builds a ViewerStateChanged at version, archived or not,
// with nothing written to the store.
func archiveStateEvent(chatID *commonpb.ChatId, version uint64, archived bool) *eventpb.Event {
	state := chat.ViewerState{Version: version}
	if archived {
		at := time.Now().UTC()
		state.ArchivedAt = &at
	}
	return viewerStateChangedEvent(chatID, state)
}

// rosterJoinedEvent builds the subject's copy of their join at the given
// roster version.
func rosterJoinedEvent(chatID *commonpb.ChatId, subject *commonpb.UserId, version uint64) *eventpb.Event {
	e := &eventpb.Event{
		Id: model.MustGenerateEventID(),
		Ts: timestamppb.Now(),
		Type: &eventpb.Event_ChatUpdate{ChatUpdate: &eventpb.ChatUpdate{
			Chat: chatID,
			RosterUpdates: &chatpb.RosterUpdateBatch{RosterUpdates: []*chatpb.RosterUpdate{{
				Kind: &chatpb.RosterUpdate_MemberJoined_{MemberJoined: &chatpb.RosterUpdate_MemberJoined{Member: &chatpb.Member{
					UserId: subject,
					UserProfile: &profilepb.UserProfile{
						UserId:                subject,
						DisplayName:           "Alice",
						JoinTs:                timestamppb.Now(),
						FlipcardCustomization: &profilepb.FlipcardCustomization{Color: &commonpb.Color{Hex: "#19191A"}},
					},
				}}},
				RosterSummary: &chatpb.RosterSummary{MemberCount: 2, Version: version},
			}}},
		}},
	}
	if err := e.Validate(); err != nil {
		panic(err)
	}
	return e
}

// testArchiveFollowing pins what a user stream follows of an archived group,
// by FollowArchive: not following, an archived group's chat topic stops
// reaching it while the user's own ViewerStateChanged still does, its server
// gives up the topic, and the other member is unaffected; an archived DM is
// delivered as before. Following on is acked only once the topic is
// registered again, and from the ack the group's updates arrive; following
// off is acked at once, the updates still arrive for the linger, and the
// topic goes when it ends, unless following was turned back on meanwhile.
func testArchiveFollowing(t *testing.T, accounts account.Store) {
	const linger = 300 * time.Millisecond
	f, cleanup := newArchiveFixture(t, accounts, event.WithFollowArchiveLinger(linger))
	defer cleanup()
	env := f.env

	dm := putDmChat(t, env.chats, f.userA, f.userB)
	a := openStream(t, env.client1, f.userA, f.keysA)
	b := openStream(t, env.client2, f.userB, f.keysB)
	f.waitForSubscribers(env.server1, env.server2)
	expect(t, f.publishChat(env.server2), a, b)

	// userA archives the group: their stream receives the change, server1
	// gives up the topic, and a chat publish from either side reaches userB
	// alone.
	expect(t, f.setArchived(env.server2, f.userA, f.group, true), a)
	f.waitForSubscribers(env.server2)
	f.expectNotFollowing(env.server1, f.userA, []*cancellableStream{b}, a)
	f.expectNotFollowing(env.server2, f.userA, []*cancellableStream{b}, a)

	// An archived DM is streamed as before.
	expect(t, f.setArchived(env.server2, f.userA, dm, true), a)
	message := newMessageSentEvent(dm, f.userB, 1, "hello")
	env.server2.userEventBus.OnEvent(f.userA, message)
	expect(t, message, a)

	// Following on: by the ack, server1 is registered on the topic again,
	// and the group's updates reach userA. The read behind it is slowed, so
	// an ack sent ahead of the registration would be seen as one.
	env.archivesDelay.Store(int64(300 * time.Millisecond))
	followArchive(t, a, true, 7)
	require.Equal(t, f.on(env.server1, env.server2), f.subscribers())
	env.archivesDelay.Store(0)
	time.Sleep(100 * time.Millisecond)
	expect(t, f.publishChat(env.server2), a, b)

	// Following off: acked at once, and the updates still arrive during the
	// linger.
	followArchive(t, a, false, 8)
	expect(t, f.publishChat(env.server2), a, b)

	// Once the linger ends, the topic goes.
	f.waitForSubscribers(env.server2)
	f.expectNotFollowing(env.server2, f.userA, []*cancellableStream{b}, a)

	// On, off and on again within the linger: the last cancels the release,
	// and the updates keep arriving well past when it would have ended.
	followArchive(t, a, true, 9)
	followArchive(t, a, false, 10)
	followArchive(t, a, true, 11)
	time.Sleep(3 * linger)
	require.Equal(t, f.on(env.server1, env.server2), f.subscribers())
	expect(t, f.publishChat(env.server2), a, b)
}

// testFollowArchiveAcks pins the acks: every FollowArchive is answered with
// its own seq, in the order sent, however quickly they follow each other and
// whether or not they change anything.
func testFollowArchiveAcks(t *testing.T, accounts account.Store) {
	f, cleanup := newArchiveFixture(t, accounts)
	defer cleanup()
	env := f.env

	a := openStream(t, env.client1, f.userA, f.keysA)
	b := openStream(t, env.client2, f.userB, f.keysB)
	f.waitForSubscribers(env.server1, env.server2)
	expect(t, f.setArchived(env.server1, f.userA, f.group, true), a)
	f.waitForSubscribers(env.server2)

	sequence := []bool{true, false, true, false, true, true, false, false, true}
	for i, follow := range sequence {
		sendFollowArchive(t, a, follow, uint64(100+i))
	}
	for i := range sequence {
		require.Equal(t, uint64(100+i), receiveAck(t, a))
	}

	// The last turned following on, and it holds.
	require.Equal(t, f.on(env.server1, env.server2), f.subscribers())
	time.Sleep(100 * time.Millisecond)
	expect(t, f.publishChat(env.server2), a, b)
}

// testArchivePerStream pins that following is each stream's own: of userA's
// three streams, two on server1 and one on server2, only the one following
// the archive keeps an archived group, while all three follow the archive and
// the unarchive as they happen — an unarchive is delivered again at once,
// with no reconcile, whatever a stream's setting.
func testArchivePerStream(t *testing.T, accounts account.Store) {
	const linger = 300 * time.Millisecond
	f, cleanup := newArchiveFixture(t, accounts, event.WithFollowArchiveLinger(linger))
	defer cleanup()
	env := f.env

	following := openStream(t, env.client1, f.userA, f.keysA)
	sameServer := openStream(t, env.client1, f.userA, f.keysA)
	otherServer := openStream(t, env.client2, f.userA, f.keysA)
	b := openStream(t, env.client2, f.userB, f.keysB)
	allA := []*cancellableStream{following, sameServer, otherServer}
	f.waitForSubscribers(env.server1, env.server2)
	expect(t, f.publishChat(env.server1), append(allA, b)...)

	followArchive(t, following, true, 1)

	// Archived while one stream follows: it keeps the group, the other two
	// let it go.
	expect(t, f.setArchived(env.server2, f.userA, f.group, true), allA...)
	time.Sleep(200 * time.Millisecond)
	e := f.publishChat(env.server2)
	expect(t, e, following, b)
	expect(t, env.server2.sendTestUserEvent(f.userA), allA...)

	// Unarchived: every stream has it again, at once.
	expect(t, f.setArchived(env.server1, f.userA, f.group, false), allA...)
	time.Sleep(200 * time.Millisecond)
	expect(t, f.publishChat(env.server2), append(allA, b)...)
	expect(t, f.publishChat(env.server1), append(allA, b)...)

	// Turning following off on the one stream changes nothing for an
	// unarchived group, linger or not.
	followArchive(t, following, false, 2)
	time.Sleep(3 * linger)
	expect(t, f.publishChat(env.server2), append(allA, b)...)

	// Archived again with no stream following: all three let it go, and
	// server1 gives up the topic.
	expect(t, f.setArchived(env.server1, f.userA, f.group, true), allA...)
	f.waitForSubscribers(env.server2)
	expect(t, f.publishChat(env.server2), b)
	expect(t, env.server1.sendTestUserEvent(f.userA), allA...)

	// Unarchived again with none following: all three have it at once.
	expect(t, f.setArchived(env.server2, f.userA, f.group, false), allA...)
	f.waitForSubscribers(env.server1, env.server2)
	expect(t, f.publishChat(env.server1), append(allA, b)...)
}

// testArchiveStaleViewerState pins that the archive is applied by the
// ViewerState's version: a state older than the last one applied moves
// nothing, whichever way it points.
func testArchiveStaleViewerState(t *testing.T, accounts account.Store) {
	f, cleanup := newArchiveFixture(t, accounts)
	defer cleanup()
	env := f.env

	a := openStream(t, env.client1, f.userA, f.keysA)
	b := openStream(t, env.client2, f.userB, f.keysB)
	f.waitForSubscribers(env.server1, env.server2)

	archived := archiveStateEvent(f.group, 2, true)
	env.server2.userEventBus.OnEvent(f.userA, archived)
	expect(t, archived, a)
	f.waitForSubscribers(env.server2)

	// An unarchive older than the archive is stale: the group stays off.
	stale := archiveStateEvent(f.group, 1, false)
	env.server2.userEventBus.OnEvent(f.userA, stale)
	expect(t, stale, a)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, f.on(env.server2), f.subscribers())
	f.expectNotFollowing(env.server2, f.userA, []*cancellableStream{b}, a)

	// A newer unarchive applies.
	unarchived := archiveStateEvent(f.group, 3, false)
	env.server1.userEventBus.OnEvent(f.userA, unarchived)
	expect(t, unarchived, a)
	f.waitForSubscribers(env.server1, env.server2)
	expect(t, f.publishChat(env.server2), a, b)

	// An archive older than the unarchive is stale: the group stays on.
	stale = archiveStateEvent(f.group, 2, true)
	env.server1.userEventBus.OnEvent(f.userA, stale)
	expect(t, stale, a)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, f.on(env.server1, env.server2), f.subscribers())
	expect(t, f.publishChat(env.server2), a, b)
}

// testArchivedAtOpen pins a stream opened while a group is archived: the
// open reads the inbox alone, so the stream does not follow the group; an
// unarchive puts it on the group with no transition of the stream's to go
// by, from a read of the membership; and following the archive puts it on a
// group archived before it opened, from the archived listing.
func testArchivedAtOpen(t *testing.T, accounts account.Store) {
	f, cleanup := newArchiveFixture(t, accounts)
	defer cleanup()
	env := f.env

	b := openStream(t, env.client2, f.userB, f.keysB)
	f.setArchivedSilently(f.userA, f.group, true)
	a := openStream(t, env.client1, f.userA, f.keysA)
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, f.on(env.server2), f.subscribers())
	f.expectNotFollowing(env.server2, f.userA, []*cancellableStream{b}, a)

	expect(t, f.setArchived(env.server2, f.userA, f.group, false), a)
	f.waitForSubscribers(env.server1, env.server2)
	expect(t, f.publishChat(env.server2), a, b)

	// Closed and reopened while archived again: following the archive puts
	// the new stream on the group by the ack.
	expect(t, f.setArchived(env.server2, f.userA, f.group, true), a)
	f.waitForSubscribers(env.server2)
	env.client1.closeOneUserEventStream(t, f.userA)
	a = openStream(t, env.client1, f.userA, f.keysA)
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, f.on(env.server2), f.subscribers())
	followArchive(t, a, true, 1)
	require.Equal(t, f.on(env.server1, env.server2), f.subscribers())
	time.Sleep(100 * time.Millisecond)
	expect(t, f.publishChat(env.server2), a, b)
}

// testArchiveLeaveAndJoin pins how the archive meets membership: a departure
// ends the archive, so a return is followed again; and a join that arrives
// after an archive of the same group, the two having crossed, does not put a
// stream that is not following the archive on it.
func testArchiveLeaveAndJoin(t *testing.T, accounts account.Store) {
	f, cleanup := newArchiveFixture(t, accounts)
	defer cleanup()
	env := f.env

	a := openStream(t, env.client1, f.userA, f.keysA)
	b := openStream(t, env.client2, f.userB, f.keysB)
	f.waitForSubscribers(env.server1, env.server2)

	// Archived, then left and rejoined: followed again.
	archived := archiveStateEvent(f.group, 1, true)
	env.server2.userEventBus.OnEvent(f.userA, archived)
	expect(t, archived, a)
	f.waitForSubscribers(env.server2)
	leave := rosterLeftEvent(f.group, f.userA, 2)
	env.server2.userEventBus.OnEvent(f.userA, leave)
	expect(t, leave, a)
	join := rosterJoinedEvent(f.group, f.userA, 3)
	env.server2.userEventBus.OnEvent(f.userA, join)
	expect(t, join, a)
	f.waitForSubscribers(env.server1, env.server2)
	expect(t, f.publishChat(env.server2), a, b)

	// A join crossing an archive of the group: the archive arrives first,
	// then the join it followed. The stream is not put on the group.
	archived = archiveStateEvent(f.group, 3, true)
	env.server1.userEventBus.OnEvent(f.userA, archived)
	expect(t, archived, a)
	f.waitForSubscribers(env.server2)
	leave = rosterLeftEvent(f.group, f.userA, 4)
	env.server1.userEventBus.OnEvent(f.userA, leave)
	expect(t, leave, a)
	archived = archiveStateEvent(f.group, 5, true)
	env.server1.userEventBus.OnEvent(f.userA, archived)
	expect(t, archived, a)
	join = rosterJoinedEvent(f.group, f.userA, 5)
	env.server1.userEventBus.OnEvent(f.userA, join)
	expect(t, join, a)
	time.Sleep(200 * time.Millisecond)
	require.Equal(t, f.on(env.server2), f.subscribers())
	f.expectNotFollowing(env.server2, f.userA, []*cancellableStream{b}, a)

	// Following the archive puts it on the group the stream knows it is in,
	// though the store lists no archive of it.
	followArchive(t, a, true, 1)
	require.Equal(t, f.on(env.server1, env.server2), f.subscribers())
	time.Sleep(100 * time.Millisecond)
	expect(t, f.publishChat(env.server2), a, b)
}

// testArchiveReconciles pins the reconcile's part: an archive or unarchive
// whose ViewerStateChanged never arrives is applied from the store within the
// reconcile's interval, and an archive found while the stream follows the
// archive takes nothing off.
func testArchiveReconciles(t *testing.T, accounts account.Store) {
	const reconcileInterval, reconcileTick = 200 * time.Millisecond, 25 * time.Millisecond
	const linger = 300 * time.Millisecond
	f, cleanup := newArchiveFixture(t, accounts, event.WithMembershipReconcile(reconcileInterval, reconcileTick), event.WithFollowArchiveLinger(linger))
	defer cleanup()
	env := f.env

	a := openStream(t, env.client1, f.userA, f.keysA)
	b := openStream(t, env.client2, f.userB, f.keysB)
	f.waitForSubscribers(env.server1, env.server2)

	// A missed archive: the stream comes off the group.
	f.setArchivedSilently(f.userA, f.group, true)
	f.waitForSubscribers(env.server2)
	f.expectNotFollowing(env.server2, f.userA, []*cancellableStream{b}, a)

	// A missed unarchive: back on.
	f.setArchivedSilently(f.userA, f.group, false)
	f.waitForSubscribers(env.server1, env.server2)
	expect(t, f.publishChat(env.server2), a, b)

	// A missed archive while following: nothing comes off.
	followArchive(t, a, true, 1)
	f.setArchivedSilently(f.userA, f.group, true)
	time.Sleep(3 * reconcileInterval)
	require.Equal(t, f.on(env.server1, env.server2), f.subscribers())
	expect(t, f.publishChat(env.server2), a, b)

	// Following off: the archive the reconcile learned is what the linger's
	// end takes off.
	followArchive(t, a, false, 2)
	f.waitForSubscribers(env.server2)
	f.expectNotFollowing(env.server2, f.userA, []*cancellableStream{b}, a)

	// A stale archive state injected where the store has none is overruled
	// by the reconcile's strong read of the archives: back on.
	f.setArchivedSilently(f.userA, f.group, false)
	f.waitForSubscribers(env.server1, env.server2)
	stale := archiveStateEvent(f.group, 100, true)
	env.server2.userEventBus.OnEvent(f.userA, stale)
	expect(t, stale, a)
	time.Sleep(3 * reconcileInterval)
	f.waitForSubscribers(env.server1, env.server2)
	expect(t, f.publishChat(env.server2), a, b)
}

// testFollowArchiveIgnoredByPreview pins that a preview stream ignores
// FollowArchive: no ack, and the stream carries on.
func testFollowArchiveIgnoredByPreview(t *testing.T, accounts account.Store) {
	testEnv, cleanup := setupTest(t, accounts, true)
	defer cleanup()

	member, _ := registerUser(t, accounts)
	staff, staffKeys := registerUser(t, accounts)
	testEnv.accounts.setStaff(staff, true)
	group := putStaffGroupChat(t, testEnv.chats, member)

	preview := testEnv.client1.openChatPreview(t, staffKeys, group, messagingpb.ViewMode_FULL)
	time.Sleep(500 * time.Millisecond)

	sendFollowArchive(t, preview, true, 1)
	sendFollowArchive(t, preview, false, 2)
	time.Sleep(200 * time.Millisecond)

	// The next thing on the stream is the message, not an ack.
	e := newMessageSentEvent(group, member, 1, "hello")
	testEnv.server2.chatEventBus.OnEvent(group, &eventpb.ChatEvent{ChatId: group, Event: e})
	expect(t, e, preview)
}
