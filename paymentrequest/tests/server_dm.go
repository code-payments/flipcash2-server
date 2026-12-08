package tests

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	chatpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/chat/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	eventpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/event/v1"
	paymentrequestpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/paymentrequest/v1"

	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/event"
	"github.com/code-payments/flipcash2-server/paymentrequest"
	"github.com/code-payments/flipcash2-server/protoutil"
)

// testServer_Dm_Create pins a collection made in a DM: the dm kind, its text
// encrypted under the DM's scheme and never moderated, or no text at all,
// open at version 1, read in full by both members alone, a retry answered
// from the store, and its creation announced on both members' user topics
// and never on the chat bus.
func testServer_Dm_Create(t *testing.T, s paymentrequest.Store) {
	e := newServerEnv(t, s)
	bob := e.addUser()
	carol := e.addUser()
	chatID := e.putDm(e.creator, bob)

	collection := dmEncryptedCollection(e.clock.Now().Add(time.Hour), 2.5)
	key := newKey()
	resp := e.createDm(e.creator, chatID, collection, key)
	require.Equal(t, paymentrequestpb.CreatePaymentRequestResponse_OK, resp.Result)
	require.Zero(t, e.moderator.classifiedCount())

	created := resp.PaymentRequest
	require.NoError(t, created.ValidateAll())
	requireOpen(t, created, 1)
	require.Equal(t, e.creator.id.Value, created.Creator.Value)
	require.Nil(t, created.GetGroupChat())
	dm := created.GetDm()
	require.NotNil(t, dm)
	require.Equal(t, chatID.Value, dm.ChatId.Value)
	require.True(t, proto.Equal(collection, dm.GetCollection()))
	require.EqualValues(t, 0, created.PayerSummary.GetPayerCount())

	stored, err := s.Get(e.ctx, created.PaymentRequestId)
	require.NoError(t, err)
	require.True(t, stored.IsDM())
	require.NoError(t, protoutil.ProtoEqualError(created, stored.ToProto(e.clock.Now())))

	// Both members read it in full; no one else does.
	for _, u := range []user{e.creator, bob} {
		got := e.get(u, created.PaymentRequestId)
		require.Equal(t, paymentrequestpb.GetPaymentRequestResponse_OK, got.Result)
		require.NoError(t, protoutil.ProtoEqualError(created, got.PaymentRequest))
		require.Nil(t, got.CallerPayer)
		require.Nil(t, got.PaymentIntentId)
	}
	require.Equal(t, paymentrequestpb.GetPaymentRequestResponse_DENIED, e.get(carol, created.PaymentRequestId).Result)
	require.Equal(t, paymentrequestpb.GetPayersResponse_DENIED, e.payers(carol, created.PaymentRequestId, paymentrequestpb.GetPayersRequest_PAID, 10, nil).Result)

	// A retry is answered from the store, and announces nothing more.
	retry := e.createDm(e.creator, chatID, dmEncryptedCollection(time.Time{}, 9), key)
	require.Equal(t, paymentrequestpb.CreatePaymentRequestResponse_OK, retry.Result)
	require.NoError(t, protoutil.ProtoEqualError(created, retry.PaymentRequest))

	updates := e.requireDmUpdates(chatID, created.PaymentRequestId, 1, e.creator, bob)
	require.NoError(t, protoutil.ProtoEqualError(created, updates[0].GetCreated()))

	// Either member may make one, with no text and no ends_at.
	undated := e.createDm(bob, chatID, fixedCollection(time.Time{}, 1), newKey())
	require.Equal(t, paymentrequestpb.CreatePaymentRequestResponse_OK, undated.Result)
	require.Equal(t, bob.id.Value, undated.PaymentRequest.Creator.Value)
	require.Nil(t, undated.PaymentRequest.GetDm().GetCollection().GetText())
	require.Nil(t, undated.PaymentRequest.GetDm().GetCollection().GetEndsAt())
	e.requireDmUpdates(chatID, undated.PaymentRequest.PaymentRequestId, 1, e.creator, bob)
	require.Zero(t, e.moderator.classifiedCount())
}

// testServer_Dm_Create_Refused pins what a DM request is refused for: a kind
// naming the other kind of chat (CHAT_NOT_SUPPORTED, both ways), a caller
// who is not a member, a DM that does not exist and a DM with the team
// account (DENIED), plaintext text (ENCRYPTION_REQUIRED, never moderated),
// text under a private group's scheme (ENCRYPTION_NOT_ALLOWED), and the
// collection's own checks; and that a refusal stores and announces nothing.
func testServer_Dm_Create_Refused(t *testing.T, s paymentrequest.Store) {
	e := newServerEnv(t, s)
	bob := e.addUser()
	carol := e.addUser()
	chatID := e.putDm(e.creator, bob)
	groupID := e.putPrivateGroup(true, bob)

	refused := func(want paymentrequestpb.CreatePaymentRequestResponse_Result, resp *paymentrequestpb.CreatePaymentRequestResponse) {
		t.Helper()
		require.Equal(t, want, resp.Result)
		require.Nil(t, resp.PaymentRequest)
	}
	valid := func() *paymentrequestpb.Collection {
		return dmEncryptedCollection(e.clock.Now().Add(time.Hour), 2)
	}

	// The kind and the chat must agree, both ways.
	refused(paymentrequestpb.CreatePaymentRequestResponse_CHAT_NOT_SUPPORTED, e.createCollection(e.creator, chatID, valid(), newKey()))
	refused(paymentrequestpb.CreatePaymentRequestResponse_CHAT_NOT_SUPPORTED, e.createDm(e.creator, groupID, encryptedCollection(e.clock.Now().Add(time.Hour), 2), newKey()))
	refused(paymentrequestpb.CreatePaymentRequestResponse_CHAT_NOT_SUPPORTED, e.create(e.creator, chatID, e.encryptedSplit(e.clock.Now().Add(time.Hour), share(e.creator, 1), share(bob, 1)), newKey()))

	// Only a member of a DM that exists, and never in the team's DM.
	refused(paymentrequestpb.CreatePaymentRequestResponse_DENIED, e.createDm(carol, chatID, valid(), newKey()))
	missing := chat.MustDeriveDmChatID(chatpb.ChatType_DM, e.creator.id, carol.id)
	refused(paymentrequestpb.CreatePaymentRequestResponse_DENIED, e.createDm(e.creator, missing, valid(), newKey()))
	refused(paymentrequestpb.CreatePaymentRequestResponse_DENIED, e.createDm(carol, missing, valid(), newKey()))
	teamDm := e.putDm(e.team, e.creator)
	refused(paymentrequestpb.CreatePaymentRequestResponse_DENIED, e.createDm(e.creator, teamDm, valid(), newKey()))
	refused(paymentrequestpb.CreatePaymentRequestResponse_DENIED, e.createDm(e.team, teamDm, valid(), newKey()))

	// The text, when set, is encrypted under the DM's scheme; plaintext is
	// never moderated.
	plain := fixedCollection(e.clock.Now().Add(time.Hour), 2)
	plain.Text = collectionPlaintext("Dinner", "")
	refused(paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_REQUIRED, e.createDm(e.creator, chatID, plain, newKey()))
	e.moderator.flag("Dinner", "harassment")
	refused(paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_REQUIRED, e.createDm(e.creator, chatID, plain, newKey()))
	require.Zero(t, e.moderator.classifiedCount())
	refused(paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_NOT_ALLOWED, e.createDm(e.creator, chatID, encryptedCollection(e.clock.Now().Add(time.Hour), 2), newKey()))
	// And a DM's scheme is not a private group's.
	refused(paymentrequestpb.CreatePaymentRequestResponse_ENCRYPTION_NOT_ALLOWED, e.createCollection(e.creator, groupID, valid(), newKey()))

	// The collection's own checks hold in a DM as in a group.
	refused(paymentrequestpb.CreatePaymentRequestResponse_INVALID_AMOUNT, e.createDm(e.creator, chatID, dmEncryptedCollection(e.clock.Now().Add(time.Hour), 0.005), newKey()))
	refused(paymentrequestpb.CreatePaymentRequestResponse_INVALID_ENDS_AT, e.createDm(e.creator, chatID, dmEncryptedCollection(e.clock.Now(), 2), newKey()))
	refused(paymentrequestpb.CreatePaymentRequestResponse_INVALID_ENDS_AT, e.createDm(e.creator, chatID, dmEncryptedCollection(e.clock.Now().Add(paymentrequest.MaxDuration+time.Second), 2), newKey()))
	refused(paymentrequestpb.CreatePaymentRequestResponse_INVALID_CURRENCY, e.createDm(e.creator, chatID, withCollectionCurrency(valid(), "xyz"), newKey()))

	// Nothing was stored, so nothing is listed, and nothing was announced.
	for _, section := range []paymentrequestpb.GetChatPaymentRequestsRequest_Section{paymentrequestpb.GetChatPaymentRequestsRequest_OPEN, paymentrequestpb.GetChatPaymentRequestsRequest_RESOLVED} {
		require.Empty(t, e.walk(e.creator, chatID, section, 10))
	}
	time.Sleep(100 * time.Millisecond)
	require.Empty(t, e.userObserver.GetEvents(func(*commonpb.UserId) bool { return true }))
	require.Empty(t, e.chatObserver.GetEvents(func(*commonpb.ChatId) bool { return true }))
}

// testServer_Dm_Pay pins paying a DM collection: the other member alone is
// issued an intent ID (the creator is NOT_A_PAYER, anyone else DENIED), pays
// once, and is ALREADY_PAID after; the request stays OPEN with the payer
// counted, shown paid from payer_summary, and the contribution is announced
// on both members' user topics alone.
func testServer_Dm_Pay(t *testing.T, s paymentrequest.Store) {
	e := newServerEnv(t, s)
	bob := e.addUser()
	carol := e.addUser()
	chatID := e.putDm(e.creator, bob)
	created := e.mustCreateDm(e.creator, chatID, dmEncryptedCollection(e.clock.Now().Add(time.Hour), 2.5))
	id := created.PaymentRequestId

	require.Equal(t, paymentrequestpb.GetPaymentIntentIdResponse_NOT_A_PAYER, e.getIntentID(e.creator, id).Result)
	require.Equal(t, paymentrequestpb.GetPaymentIntentIdResponse_DENIED, e.getIntentID(carol, id).Result)
	first := e.getIntentID(bob, id)
	require.Equal(t, paymentrequestpb.GetPaymentIntentIdResponse_OK, first.Result)
	require.Equal(t, first.PaymentIntentId.Value, e.getIntentID(bob, id).PaymentIntentId.Value)

	e.clock.advance(time.Minute)
	paid := e.contribute(bob, id)
	require.Equal(t, first.PaymentIntentId.Value, paid.GetIntent().Value)

	// Paid once: a second payment has no ID to use, and a repeat record of
	// the first is the store's no-op.
	require.Equal(t, paymentrequestpb.GetPaymentIntentIdResponse_ALREADY_PAID, e.getIntentID(bob, id).Result)
	r, changed, err := s.RecordContribution(e.ctx, id, bob.id, paid, e.clock.Now())
	require.NoError(t, err)
	require.False(t, changed)
	require.EqualValues(t, 2, r.Version)

	got := e.get(bob, id)
	require.Equal(t, paymentrequestpb.GetPaymentRequestResponse_OK, got.Result)
	requireOpen(t, got.PaymentRequest, 2)
	require.NotNil(t, got.PaymentRequest.GetDm())
	require.True(t, proto.Equal(&paymentrequestpb.PayerSummary{
		PayerCount:       1,
		PaidCount:        1,
		NativeAmountPaid: 2.5,
	}, got.PaymentRequest.PayerSummary))
	require.NotNil(t, got.CallerPayer)
	require.True(t, proto.Equal(paid, got.CallerPayer.GetPaid()))
	require.Nil(t, e.get(e.creator, id).CallerPayer)

	requirePayerIDs(t, []user{bob}, e.walkPayers(e.creator, id, paymentrequestpb.GetPayersRequest_PAID, 1, 2))
	require.Empty(t, e.walkPayers(bob, id, paymentrequestpb.GetPayersRequest_UNPAID, 1, 2))

	updates := e.requireDmUpdates(chatID, id, 2, e.creator, bob)
	e.requireApplied(updates, got.PaymentRequest)
}

// testServer_Dm_Close pins closing a DM collection: its creator's alone, a
// repeat the no-op OK, nothing payable after, and the close announced on
// both members' user topics alone.
func testServer_Dm_Close(t *testing.T, s paymentrequest.Store) {
	e := newServerEnv(t, s)
	bob := e.addUser()
	chatID := e.putDm(e.creator, bob)
	created := e.mustCreateDm(e.creator, chatID, dmEncryptedCollection(time.Time{}, 1))
	id := created.PaymentRequestId

	require.Equal(t, paymentrequestpb.ClosePaymentRequestResponse_DENIED, e.close(bob, id).Result)

	e.clock.advance(time.Minute)
	closed := e.close(e.creator, id)
	require.Equal(t, paymentrequestpb.ClosePaymentRequestResponse_OK, closed.Result)
	requireResolved(t, closed.PaymentRequest, paymentrequestpb.PaymentRequestStatus_PAYMENT_REQUEST_STATUS_CLOSED, 2, e.clock.Now())
	require.NotNil(t, closed.PaymentRequest.GetDm())

	again := e.close(e.creator, id)
	require.Equal(t, paymentrequestpb.ClosePaymentRequestResponse_OK, again.Result)
	require.NoError(t, protoutil.ProtoEqualError(closed.PaymentRequest, again.PaymentRequest))

	require.Equal(t, paymentrequestpb.GetPaymentIntentIdResponse_NOT_OPEN, e.getIntentID(bob, id).Result)

	updates := e.requireDmUpdates(chatID, id, 2, e.creator, bob)
	e.requireApplied(updates, closed.PaymentRequest)
}

// testServer_Dm_Expired pins a dated DM collection past its ends_at: EXPIRED
// to both members, nothing payable, and the expiry, which is the clock's,
// never announced.
func testServer_Dm_Expired(t *testing.T, s paymentrequest.Store) {
	e := newServerEnv(t, s)
	bob := e.addUser()
	chatID := e.putDm(e.creator, bob)
	endsAt := e.clock.Now().Add(time.Hour)
	created := e.mustCreateDm(e.creator, chatID, dmEncryptedCollection(endsAt, 1))
	id := created.PaymentRequestId

	e.clock.set(endsAt)
	for _, u := range []user{e.creator, bob} {
		got := e.get(u, id)
		require.Equal(t, paymentrequestpb.GetPaymentRequestResponse_OK, got.Result)
		requireResolved(t, got.PaymentRequest, paymentrequestpb.PaymentRequestStatus_PAYMENT_REQUEST_STATUS_EXPIRED, 1, endsAt)
	}
	require.Equal(t, paymentrequestpb.GetPaymentIntentIdResponse_NOT_OPEN, e.getIntentID(bob, id).Result)
	require.Empty(t, e.walk(bob, chatID, paymentrequestpb.GetChatPaymentRequestsRequest_OPEN, 10))

	e.requireDmUpdates(chatID, id, 1, e.creator, bob)
}

// testServer_Dm_List pins GetChatPaymentRequests for a DM: listed to its two
// members alone (anyone else, and any caller of a DM that does not exist, is
// DENIED, never NOT_FOUND), paged with tokens bound to the DM, which neither
// a group's request nor a group's token crosses.
func testServer_Dm_List(t *testing.T, s paymentrequest.Store) {
	e := newServerEnv(t, s)
	bob := e.addUser()
	carol := e.addUser()
	chatID := e.putDm(e.creator, bob)
	groupID := e.putPrivateGroup(true, bob)
	start := e.clock.Now()

	third := e.mustCreateDm(e.creator, chatID, dmEncryptedCollection(start.Add(3*time.Hour), 1))
	first := e.mustCreateDm(bob, chatID, dmEncryptedCollection(start.Add(time.Hour), 1))
	second := e.mustCreateDm(e.creator, chatID, dmEncryptedCollection(start.Add(2*time.Hour), 1))
	undated := e.mustCreateDm(e.creator, chatID, dmEncryptedCollection(time.Time{}, 1))
	e.mustCreateCollection(e.creator, groupID, encryptedCollection(start.Add(time.Hour), 1))

	open := paymentrequestpb.GetChatPaymentRequestsRequest_OPEN
	resolved := paymentrequestpb.GetChatPaymentRequestsRequest_RESOLVED
	for _, u := range []user{e.creator, bob} {
		requireRequestIDs(t, []*paymentrequestpb.PaymentRequestMetadata{first, second, third}, e.walk(u, chatID, open, 1))
		require.Empty(t, e.walk(u, chatID, resolved, 1))
	}

	e.clock.advance(time.Minute)
	require.Equal(t, paymentrequestpb.ClosePaymentRequestResponse_OK, e.close(e.creator, undated.PaymentRequestId).Result)
	e.clock.advance(time.Minute)
	require.Equal(t, paymentrequestpb.ClosePaymentRequestResponse_OK, e.close(e.creator, second.PaymentRequestId).Result)
	requireRequestIDs(t, []*paymentrequestpb.PaymentRequestMetadata{first, third}, e.walk(bob, chatID, open, 1))
	gotResolved := e.walk(bob, chatID, resolved, 1)
	requireRequestIDs(t, []*paymentrequestpb.PaymentRequestMetadata{second, undated}, gotResolved)
	for _, r := range gotResolved {
		require.NotNil(t, r.GetDm())
		require.Equal(t, chatID.Value, r.GetDm().ChatId.Value)
	}

	// No one else, and no DM that does not exist, whoever would be in it.
	require.Equal(t, paymentrequestpb.GetChatPaymentRequestsResponse_DENIED, e.list(carol, chatID, open, 10, nil).Result)
	missing := chat.MustDeriveDmChatID(chatpb.ChatType_DM, e.creator.id, carol.id)
	require.Equal(t, paymentrequestpb.GetChatPaymentRequestsResponse_DENIED, e.list(carol, missing, open, 10, nil).Result)
	require.Equal(t, paymentrequestpb.GetChatPaymentRequestsResponse_DENIED, e.list(e.creator, missing, open, 10, nil).Result)

	// A DM's token resumes in the DM alone, and a group's in the group alone.
	dmPage := e.list(bob, chatID, open, 1, nil)
	require.True(t, dmPage.HasMore)
	require.Len(t, dmPage.PagingToken.Value, 2+chat.DmChatIDSize+8+paymentrequest.IDSize)
	e.mustCreateCollection(e.creator, groupID, encryptedCollection(start.Add(2*time.Hour), 1))
	groupPage := e.list(bob, groupID, open, 1, nil)
	require.True(t, groupPage.HasMore)
	require.Len(t, groupPage.PagingToken.Value, 2+chat.GroupChatIDSize+8+paymentrequest.IDSize)
	e.requireListInvalid(bob, groupID, open, dmPage.PagingToken)
	e.requireListInvalid(bob, chatID, open, groupPage.PagingToken)
	e.requireListInvalid(bob, chatID, resolved, dmPage.PagingToken)
}

// testServer_Dm_Updates_Team pins that the team account is never delivered a
// DM request's update: no request is made in its DMs (see
// testServer_Dm_Create_Refused), but one stored there all the same is
// announced to its other member alone, and never on the chat bus.
func testServer_Dm_Updates_Team(t *testing.T, s paymentrequest.Store) {
	e := newServerEnv(t, s)
	chatID := e.putDm(e.team, e.creator)
	r, err := paymentrequest.NewCollectionRequest(
		paymentrequest.MustDeriveID(e.creator.id, newKey()),
		e.creator.id,
		chatID,
		fixedCollection(time.Time{}, 1),
		e.clock.Now(),
	)
	require.NoError(t, err)
	require.NoError(t, s.Create(e.ctx, r))
	require.NoError(t, e.publisher.Created(e.ctx, r, e.clock.Now()))

	updates := e.requireDmUpdates(chatID, r.ID, 1, e.creator)
	require.NoError(t, protoutil.ProtoEqualError(r.ToProto(e.clock.Now()), updates[0].GetCreated()))
	require.Empty(t, e.userUpdates(e.team, r.ID))
}

// putDm stores the DM between a and b.
func (e *serverEnv) putDm(a, b user) *commonpb.ChatId {
	chatID := chat.MustDeriveDmChatID(chatpb.ChatType_DM, a.id, b.id)
	require.NoError(e.t, e.chats.PutChat(e.ctx, &chat.Chat{
		ID:           chatID,
		Type:         chatpb.ChatType_DM,
		Members:      []*commonpb.UserId{a.id, b.id},
		LastActivity: time.Now(),
	}))
	return chatID
}

// dmEncryptedCollection is fixedCollection with its text encrypted under the
// DM's scheme as far as the server can tell.
func dmEncryptedCollection(endsAt time.Time, amount float64) *paymentrequestpb.Collection {
	c := fixedCollection(endsAt, amount)
	c.Text = &paymentrequestpb.Collection_Encrypted{Encrypted: &paymentrequestpb.EncryptedPaymentRequestText{
		Scheme:     paymentrequestpb.EncryptedPaymentRequestText_X25519_XCHACHA20POLY1305,
		Nonce:      bytes.Repeat([]byte{4}, 24),
		Ciphertext: bytes.Repeat([]byte{5}, 64),
	}}
	return c
}

func withCollectionCurrency(c *paymentrequestpb.Collection, currency string) *paymentrequestpb.Collection {
	c.Currency = currency
	return c
}

func dmKind(chatID *commonpb.ChatId, collection *paymentrequestpb.Collection) *paymentrequestpb.CreatePaymentRequestRequest_Dm {
	return &paymentrequestpb.CreatePaymentRequestRequest_Dm{Dm: &paymentrequestpb.DmPaymentRequest{
		ChatId: chatID,
		Type:   &paymentrequestpb.DmPaymentRequest_Collection{Collection: collection},
	}}
}

func (e *serverEnv) createDm(u user, chatID *commonpb.ChatId, collection *paymentrequestpb.Collection, key *paymentrequestpb.IdempotencyKey) *paymentrequestpb.CreatePaymentRequestResponse {
	req := &paymentrequestpb.CreatePaymentRequestRequest{
		IdempotencyKey: key,
		Kind:           dmKind(chatID, collection),
	}
	require.NoError(e.t, u.keys.Auth(req, &req.Auth))
	resp, err := e.client.CreatePaymentRequest(e.ctx, req)
	require.NoError(e.t, err)
	return resp
}

func (e *serverEnv) mustCreateDm(u user, chatID *commonpb.ChatId, collection *paymentrequestpb.Collection) *paymentrequestpb.PaymentRequestMetadata {
	resp := e.createDm(u, chatID, collection, newKey())
	require.Equal(e.t, paymentrequestpb.CreatePaymentRequestResponse_OK, resp.Result)
	return resp.PaymentRequest
}

// requireListInvalid asserts a GetChatPaymentRequests with token is refused
// as InvalidArgument.
func (e *serverEnv) requireListInvalid(u user, chatID *commonpb.ChatId, section paymentrequestpb.GetChatPaymentRequestsRequest_Section, token *commonpb.PagingToken) {
	e.t.Helper()
	req := &paymentrequestpb.GetChatPaymentRequestsRequest{
		ChatId:       chatID,
		Section:      section,
		QueryOptions: &commonpb.QueryOptions{PageSize: 1, PagingToken: token},
	}
	require.NoError(e.t, u.keys.Auth(req, &req.Auth))
	_, err := e.client.GetChatPaymentRequests(e.ctx, req)
	require.Equal(e.t, codes.InvalidArgument, status.Code(err))
}

// userUpdates returns every PaymentRequestUpdate for id published on u's
// user topic, in publish order, checking each publish's shape on the way: a
// ChatUpdate naming the request's chat, one update per event, and valid by
// the proto's rules.
func (e *serverEnv) userUpdates(u user, id *paymentrequestpb.PaymentRequestId) []*paymentrequestpb.PaymentRequestUpdate {
	var updates []*paymentrequestpb.PaymentRequestUpdate
	for _, ev := range e.userObserver.GetEvents(func(k *commonpb.UserId) bool { return bytes.Equal(k.Value, u.id.Value) }) {
		require.NoError(e.t, ev.Event.ValidateAll())
		batch := ev.Event.GetChatUpdate().GetPaymentRequestUpdates().GetPaymentRequestUpdates()
		require.Len(e.t, batch, 1)
		if bytes.Equal(batch[0].PaymentRequestId.Value, id.Value) {
			updates = append(updates, batch[0])
		}
	}
	return updates
}

// requireDmUpdates waits for id's updates on each member's user topic to
// number n, then gives the buses a moment more and asserts that no more
// arrived, that every member was given the same updates on events naming
// chatID, that the team account was given none, and that nothing for chatID
// was published on the chat bus. It returns the updates in publish order.
func (e *serverEnv) requireDmUpdates(chatID *commonpb.ChatId, id *paymentrequestpb.PaymentRequestId, n int, members ...user) []*paymentrequestpb.PaymentRequestUpdate {
	e.t.Helper()
	if n > 0 {
		e.userObserver.WaitFor(e.t, func([]*event.KeyAndEvent[*commonpb.UserId, *eventpb.Event]) bool {
			for _, m := range members {
				if len(e.userUpdates(m, id)) < n {
					return false
				}
			}
			return true
		})
	}
	time.Sleep(100 * time.Millisecond)

	var first []*paymentrequestpb.PaymentRequestUpdate
	for i, m := range members {
		got := e.userUpdates(m, id)
		require.Len(e.t, got, n)
		for _, ev := range e.userObserver.GetEvents(func(k *commonpb.UserId) bool { return bytes.Equal(k.Value, m.id.Value) }) {
			require.Equal(e.t, chatID.Value, ev.Event.GetChatUpdate().GetChat().GetValue())
		}
		if i == 0 {
			first = got
			continue
		}
		for j := range got {
			require.NoError(e.t, protoutil.ProtoEqualError(first[j], got[j]))
		}
	}
	require.Empty(e.t, e.userUpdates(e.team, id))
	require.Empty(e.t, e.chatObserver.GetEvents(func(k *commonpb.ChatId) bool { return bytes.Equal(k.Value, chatID.Value) }))
	return first
}

// collectionOf is the collection a request carries, in a group chat or a DM,
// or nil for a split.
func collectionOf(r *paymentrequestpb.PaymentRequestMetadata) *paymentrequestpb.Collection {
	if c := r.GetGroupChat().GetCollection(); c != nil {
		return c
	}
	return r.GetDm().GetCollection()
}
