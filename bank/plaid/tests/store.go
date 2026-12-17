package tests

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
)

// RunStoreTests runs the shared bankplaid.Store test suite against s. teardown
// is called after each test to reset the store.
func RunStoreTests(t *testing.T, s bankplaid.Store, teardown func()) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, s bankplaid.Store)
	}{
		{"NothingStored", testStore_NothingStored},
		{"RefusesInvalidInput", testStore_RefusesInvalidInput},

		{"Claim", testStore_Claim},
		{"ClaimAgainReturnsFirstToken", testStore_ClaimAgainReturnsFirstToken},
		{"ClaimAgainAfterAnswer", testStore_ClaimAgainAfterAnswer},
		{"ClaimedByAnotherAttempt", testStore_ClaimedByAnotherAttempt},
		{"ClaimAttemptConflict", testStore_ClaimAttemptConflict},
		{"ConcurrentClaims", testStore_ConcurrentClaims},
		{"ConcurrentClaimAndConflict", testStore_ConcurrentClaimAndConflict},

		{"NewLink", testStore_NewLink},
		{"CompleteAgain", testStore_CompleteAgain},
		{"CompleteWithoutClaim", testStore_CompleteWithoutClaim},
		{"LimitReached", testStore_LimitReached},
		{"ConcurrentCompletesAndRemovesUnderLimit", testStore_ConcurrentCompletesAndRemovesUnderLimit},
		{"ConcurrentCompletesAtLastPlace", testStore_ConcurrentCompletesAtLastPlace},
		{"ConcurrentCompletesOfOneAttempt", testStore_ConcurrentCompletesOfOneAttempt},
		{"ConcurrentCompletesAtSameBank", testStore_ConcurrentCompletesAtSameBank},
		{"CarryOver", testStore_CarryOver},
		{"CarryOverAtLimit", testStore_CarryOverAtLimit},
		{"Superseded", testStore_Superseded},
		{"SupersededOnlyAtTheBank", testStore_SupersededOnlyAtTheBank},
		{"SupersededOnlyByLater", testStore_SupersededOnlyByLater},
		{"ConcurrentCompletesOfOlderAndNewer", testStore_ConcurrentCompletesOfOlderAndNewer},

		{"RefuseBeforeClaim", testStore_RefuseBeforeClaim},
		{"RefuseAfterClaim", testStore_RefuseAfterClaim},
		{"AnswersStand", testStore_AnswersStand},
		{"ConcurrentCompleteAndRefuse", testStore_ConcurrentCompleteAndRefuse},
		{"ConcurrentClaimAndRefuse", testStore_ConcurrentClaimAndRefuse},
		{"ConcurrentRefusals", testStore_ConcurrentRefusals},

		{"RecentLinks", testStore_RecentLinks},
		{"RecentLinksKeepsLast", testStore_RecentLinksKeepsLast},
		{"LinksOrder", testStore_LinksOrder},
		{"FarConsentExpiry", testStore_FarConsentExpiry},

		{"RecordHealthyRead", testStore_RecordHealthyRead},
		{"RecordItemError", testStore_RecordItemError},
		{"RecordUnreachable", testStore_RecordUnreachable},
		{"RecordNoAccounts", testStore_RecordNoAccounts},
		{"RecordAnswerAfterLaterFailure", testStore_RecordAnswerAfterLaterFailure},
		{"RecordStaleByTime", testStore_RecordStaleByTime},
		{"RecordStaleByItem", testStore_RecordStaleByItem},
		{"RecordNoLink", testStore_RecordNoLink},
		{"ConcurrentReadsLeaveNewest", testStore_ConcurrentReadsLeaveNewest},

		{"ReportsChanges", testStore_ReportsChanges},
		{"ConcurrentChangeReportedOnce", testStore_ConcurrentChangeReportedOnce},

		{"RecordDisconnect", testStore_RecordDisconnect},
		{"ClearDisconnect", testStore_ClearDisconnect},
		{"DisconnectOfAnotherConnection", testStore_DisconnectOfAnotherConnection},
		{"DisconnectThatDidNotHappen", testStore_DisconnectThatDidNotHappen},
		{"ConcurrentDisconnectAndRead", testStore_ConcurrentDisconnectAndRead},

		{"RemoveLink", testStore_RemoveLink},
		{"RemoveMakesRoom", testStore_RemoveMakesRoom},
		{"RemoveAfterCarryOver", testStore_RemoveAfterCarryOver},
		{"ConcurrentRemoves", testStore_ConcurrentRemoves},
		{"ConcurrentRemoveAndCarryOver", testStore_ConcurrentRemoveAndCarryOver},
		{"ConcurrentRemoveAndRead", testStore_ConcurrentRemoveAndRead},
		{"LinkAgainAfterRemoval", testStore_LinkAgainAfterRemoval},

		{"DeleteConnection", testStore_DeleteConnection},
		{"CleanupListing", testStore_CleanupListing},
		{"ClaimForCleanup", testStore_ClaimForCleanup},
		{"ClaimForCleanupAtOnce", testStore_ClaimForCleanupAtOnce},

		{"UsersAreIsolated", testStore_UsersAreIsolated},
		{"ReturnsCopies", testStore_ReturnsCopies},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer teardown()
			tc.run(t, s)
		})
	}
}

// listedTimeout bounds how long the cleanup listing may trail a write: the
// DynamoDB store reads a GSI, which is eventually consistent.
const (
	listedTimeout  = 5 * time.Second
	listedInterval = 20 * time.Millisecond
)

// base is the time the tests count from. It is recent because DynamoDB Local
// deletes an attempt whose expiry has passed, and has nanoseconds set, so a
// store that kept less would fail the comparisons.
var base = time.Now().Truncate(time.Second).Add(123_456_789 * time.Nanosecond)

// at is d after base.
func at(d time.Duration) time.Time { return base.Add(d) }

func newItemID() string                { return "item-" + uuid.NewString() }
func newInstitutionID() string         { return "ins_" + uuid.NewString() }
func newKey() bankplaid.IdempotencyKey { return bankplaid.IdempotencyKey(uuid.New()) }
func newToken() bankplaid.EncryptedToken {
	return bankplaid.EncryptedToken("encrypted-" + uuid.NewString())
}

func newAccount(persistentID string) bankplaid.SharedAccount {
	return bankplaid.SharedAccount{
		PlaidAccountID:      "account-" + uuid.NewString(),
		PersistentAccountID: persistentID,
		Name:                "Plaid Checking",
		Mask:                "0000",
		Type:                bankplaid.AccountTypeChecking,
	}
}

// claimed is an attempt that has claimed a connection.
type claimed struct {
	user  *commonpb.UserId
	key   bankplaid.IdempotencyKey
	item  string
	token bankplaid.EncryptedToken
}

func (c claimed) claim() *bankplaid.ConnectionClaim {
	return &bankplaid.ConnectionClaim{UserID: c.user, Attempt: c.key, ItemID: c.item, AccessToken: c.token}
}

// removing is the claimed connection, never linked, as it stands once it is
// to be removed as of now.
func (c claimed) removing(claimedAt, now time.Time) *bankplaid.Connection {
	return &bankplaid.Connection{
		ItemID:       c.item,
		UserID:       c.user,
		Attempt:      c.key,
		AccessToken:  c.token,
		State:        bankplaid.ConnectionRemoving,
		ClaimedAt:    claimedAt,
		CleanupDueAt: &now,
	}
}

// completion links the claimed connection at the bank, with one account unless
// others are given, as read at the time.
func (c claimed) completion(institutionID string, readAt time.Time, accounts ...bankplaid.SharedAccount) *bankplaid.LinkCompletion {
	if len(accounts) == 0 {
		accounts = []bankplaid.SharedAccount{newAccount("")}
	}
	return &bankplaid.LinkCompletion{
		UserID:          c.user,
		Attempt:         c.key,
		InstitutionID:   institutionID,
		InstitutionName: "Bank " + institutionID,
		Accounts:        accounts,
		ReadAt:          readAt,
	}
}

func newClaim(user *commonpb.UserId) claimed {
	return claimed{user: user, key: newKey(), item: newItemID(), token: newToken()}
}

// mustClaim claims a new connection for a new attempt of the user's.
func mustClaim(t *testing.T, s bankplaid.Store, user *commonpb.UserId, now time.Time) claimed {
	t.Helper()
	c := newClaim(user)
	_, err := s.ClaimConnection(context.Background(), c.claim(), now)
	require.NoError(t, err)
	return c
}

// mustLink claims a connection and links it at the bank.
func mustLink(t *testing.T, s bankplaid.Store, user *commonpb.UserId, institutionID string, now time.Time, accounts ...bankplaid.SharedAccount) (claimed, *bankplaid.CompletedLink) {
	t.Helper()
	c := mustClaim(t, s, user, now)
	completed, err := s.CompleteLink(context.Background(), c.completion(institutionID, now, accounts...), now)
	require.NoError(t, err)
	return c, completed
}

// mustLinkNew links the user's connection at n banks new to them.
func mustLinkNew(t *testing.T, s bankplaid.Store, user *commonpb.UserId, n int, now time.Time) []*bankplaid.BankLink {
	t.Helper()
	links := make([]*bankplaid.BankLink, n)
	for i := range links {
		_, completed := mustLink(t, s, user, newInstitutionID(), now.Add(time.Duration(i)*time.Second))
		links[i] = completed.Link
	}
	return links
}

// together runs fs at once, and returns when all have.
func together(fs ...func()) {
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	for _, f := range fs {
		ready.Add(1)
		done.Go(func() {
			ready.Done()
			<-start
			f()
		})
	}
	ready.Wait()
	close(start)
	done.Wait()
}

func ptr[T any](v T) *T { return &v }

func requireTime(t *testing.T, want, got time.Time) {
	t.Helper()
	require.True(t, want.Equal(got), "want %v, got %v", want, got)
}

func requireTimePtr(t *testing.T, want, got *time.Time) {
	t.Helper()
	require.Equal(t, want == nil, got == nil, "want %v, got %v", want, got)
	if want != nil {
		requireTime(t, *want, *got)
	}
}

func requireLinkEqual(t *testing.T, want, got *bankplaid.BankLink) {
	t.Helper()
	require.NotNil(t, got)
	require.Equal(t, want.ID, got.ID)
	require.Equal(t, want.UserID.Value, got.UserID.Value)
	require.Equal(t, want.InstitutionID, got.InstitutionID)
	require.Equal(t, want.InstitutionName, got.InstitutionName)
	require.Equal(t, want.ItemID, got.ItemID)
	requireTime(t, want.LinkedAt, got.LinkedAt)
	require.Len(t, got.Accounts, len(want.Accounts))
	for i := range want.Accounts {
		require.Equal(t, want.Accounts[i].ID, got.Accounts[i].ID)
		require.Equal(t, want.Accounts[i].SharedAccount, got.Accounts[i].SharedAccount)
		requireTime(t, want.Accounts[i].LinkedAt, got.Accounts[i].LinkedAt)
	}
	require.Equal(t, want.ItemError, got.ItemError)
	requireTimePtr(t, want.ConsentExpiresAt, got.ConsentExpiresAt)
	requireTimePtr(t, want.DisconnectsAt, got.DisconnectsAt)
	require.Equal(t, want.Unreachable, got.Unreachable)
	requireTime(t, want.ReadAt, got.ReadAt)
	require.Equal(t, want.Version, got.Version)
}

func requireConnectionEqual(t *testing.T, want, got *bankplaid.Connection) {
	t.Helper()
	require.NotNil(t, got)
	require.Equal(t, want.ItemID, got.ItemID)
	require.Equal(t, want.UserID.Value, got.UserID.Value)
	require.Equal(t, want.Attempt, got.Attempt)
	require.Equal(t, want.InstitutionID, got.InstitutionID)
	require.Equal(t, want.AccessToken, got.AccessToken)
	require.Equal(t, want.State, got.State)
	requireTime(t, want.ClaimedAt, got.ClaimedAt)
	requireTimePtr(t, want.ItemCreatedAt, got.ItemCreatedAt)
	requireTimePtr(t, want.CleanupDueAt, got.CleanupDueAt)
}

func requireAttemptEqual(t *testing.T, want, got *bankplaid.Attempt) {
	t.Helper()
	require.NotNil(t, got)
	require.Equal(t, want.UserID.Value, got.UserID.Value)
	require.Equal(t, want.Key, got.Key)
	require.Equal(t, want.ItemID, got.ItemID)
	require.Equal(t, want.Answer, got.Answer)
	require.Equal(t, want.LinkID, got.LinkID)
	requireTime(t, want.CreatedAt, got.CreatedAt)
	requireTime(t, want.AnsweredAt, got.AnsweredAt)
}

// requireStoredLink requires the link to read back as want, by ID and alone
// among the user's links with it.
func requireStoredLink(t *testing.T, s bankplaid.Store, want *bankplaid.BankLink) {
	t.Helper()
	got, err := s.GetLink(context.Background(), want.UserID, want.ID)
	require.NoError(t, err)
	requireLinkEqual(t, want, got)
}

func requireStoredConnection(t *testing.T, s bankplaid.Store, want *bankplaid.Connection) {
	t.Helper()
	got, err := s.GetConnection(context.Background(), want.ItemID)
	require.NoError(t, err)
	requireConnectionEqual(t, want, got)
}

func requireStoredAttempt(t *testing.T, s bankplaid.Store, want *bankplaid.Attempt) {
	t.Helper()
	got, err := s.GetAttempt(context.Background(), want.UserID, want.Key)
	require.NoError(t, err)
	requireAttemptEqual(t, want, got)
}

func requireState(t *testing.T, s bankplaid.Store, itemID string, want bankplaid.ConnectionState) {
	t.Helper()
	got, err := s.GetConnection(context.Background(), itemID)
	require.NoError(t, err)
	require.Equal(t, want, got.State)
	require.Equal(t, want == bankplaid.ConnectionLinked, got.CleanupDueAt == nil)
}

func requireNoConnection(t *testing.T, s bankplaid.Store, itemID string) {
	t.Helper()
	_, err := s.GetConnection(context.Background(), itemID)
	require.ErrorIs(t, err, bankplaid.ErrConnectionNotFound)
}

// requireLinked requires the user to have exactly n links that agree with
// everything kept beside them: the count, and each link's connection.
func requireLinked(t *testing.T, s bankplaid.Store, user *commonpb.UserId, n int) []*bankplaid.BankLink {
	t.Helper()
	ctx := context.Background()
	links, err := s.GetLinks(ctx, user)
	require.NoError(t, err)
	require.Len(t, links, n)
	usage, err := s.GetUsage(ctx, user)
	require.NoError(t, err)
	require.Equal(t, n, usage.LinkCount)

	banks := make(map[string]bool)
	for _, link := range links {
		require.False(t, banks[link.InstitutionID], "two links at one bank")
		banks[link.InstitutionID] = true
		connection, err := s.GetConnection(ctx, link.ItemID)
		require.NoError(t, err)
		require.Equal(t, bankplaid.ConnectionLinked, connection.State)
		require.Equal(t, link.InstitutionID, connection.InstitutionID)
		require.Equal(t, user.Value, connection.UserID.Value)
	}
	return links
}

func requireRecentLinks(t *testing.T, s bankplaid.Store, user *commonpb.UserId, want ...time.Time) {
	t.Helper()
	usage, err := s.GetUsage(context.Background(), user)
	require.NoError(t, err)
	require.Len(t, usage.RecentLinks, len(want))
	for i := range want {
		requireTime(t, want[i], usage.RecentLinks[i])
	}
}

// requireListed waits for the cleanup listing to be want, in order.
func requireListed(t *testing.T, s bankplaid.Store, asOf time.Time, limit int, want ...string) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		due, err := s.GetConnectionsDueForCleanup(context.Background(), asOf, limit)
		require.NoError(c, err)
		got := []string{}
		for _, connection := range due {
			got = append(got, connection.ItemID)
		}
		require.Equal(c, append([]string{}, want...), got)
	}, listedTimeout, listedInterval)
}

func testStore_NothingStored(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	_, err := s.GetAttempt(ctx, user, newKey())
	require.ErrorIs(t, err, bankplaid.ErrAttemptNotFound)
	links, err := s.GetLinks(ctx, user)
	require.NoError(t, err)
	require.Empty(t, links)
	_, err = s.GetLink(ctx, user, bankplaid.NewLinkID())
	require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
	usage, err := s.GetUsage(ctx, user)
	require.NoError(t, err)
	require.Zero(t, usage.LinkCount)
	require.Empty(t, usage.RecentLinks)

	for _, itemID := range []string{newItemID(), ""} {
		_, err = s.GetConnection(ctx, itemID)
		require.ErrorIs(t, err, bankplaid.ErrConnectionNotFound)
		require.NoError(t, s.DeleteConnection(ctx, itemID))
		removed, err := s.RemoveLink(ctx, user, bankplaid.NewLinkID(), itemID)
		require.NoError(t, err)
		require.False(t, removed)
	}
}

func testStore_RefusesInvalidInput(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	shortUser := &commonpb.UserId{Value: user.Value[:15]}

	for name, mutate := range map[string]func(c *bankplaid.ConnectionClaim){
		"user":  func(c *bankplaid.ConnectionClaim) { c.UserID = shortUser },
		"item":  func(c *bankplaid.ConnectionClaim) { c.ItemID = "" },
		"token": func(c *bankplaid.ConnectionClaim) { c.AccessToken = nil },
	} {
		c := newClaim(user)
		claim := c.claim()
		mutate(claim)
		_, err := s.ClaimConnection(ctx, claim, base)
		require.ErrorIs(t, err, bankplaid.ErrInvalidRecord, name)
		_, err = s.GetAttempt(ctx, user, c.key)
		require.ErrorIs(t, err, bankplaid.ErrAttemptNotFound, name)
		requireNoConnection(t, s, c.item)
	}

	c := mustClaim(t, s, user, base)
	for name, mutate := range map[string]func(c *bankplaid.LinkCompletion){
		"user":             func(c *bankplaid.LinkCompletion) { c.UserID = shortUser },
		"institution":      func(c *bankplaid.LinkCompletion) { c.InstitutionID = "" },
		"institution name": func(c *bankplaid.LinkCompletion) { c.InstitutionName = "" },
		"no accounts":      func(c *bankplaid.LinkCompletion) { c.Accounts = nil },
		"same account":     func(c *bankplaid.LinkCompletion) { c.Accounts = append(c.Accounts, c.Accounts[0]) },
		"account type":     func(c *bankplaid.LinkCompletion) { c.Accounts[0].Type = "money market" },
		"account name":     func(c *bankplaid.LinkCompletion) { c.Accounts[0].Name = strings.Repeat("é", 257) },
		"account mask":     func(c *bankplaid.LinkCompletion) { c.Accounts[0].Mask = "00000" },
		"read time":        func(c *bankplaid.LinkCompletion) { c.ReadAt = time.Time{} },
	} {
		completion := c.completion(newInstitutionID(), base)
		mutate(completion)
		_, err := s.CompleteLink(ctx, completion, base)
		require.ErrorIs(t, err, bankplaid.ErrInvalidRecord, name)
	}
	requireState(t, s, c.item, bankplaid.ConnectionPending)
	requireLinked(t, s, user, 0)

	for _, answer := range []bankplaid.Answer{bankplaid.AnswerNone, bankplaid.AnswerOK, "other"} {
		_, err := s.RefuseAttempt(ctx, user, c.key, answer, base)
		require.ErrorIs(t, err, bankplaid.ErrInvalidRecord, "%q", answer)
	}
	_, err := s.RefuseAttempt(ctx, shortUser, newKey(), bankplaid.AnswerDenied, base)
	require.ErrorIs(t, err, bankplaid.ErrInvalidRecord)
	attempt, err := s.GetAttempt(ctx, user, c.key)
	require.NoError(t, err)
	require.Equal(t, bankplaid.AnswerNone, attempt.Answer)

	_, linked := mustLink(t, s, user, newInstitutionID(), base)
	for name, read := range map[string]*bankplaid.LinkRead{
		"item":    {StartedAt: at(time.Minute)},
		"time":    {ItemID: linked.Link.ItemID},
		"account": {ItemID: linked.Link.ItemID, StartedAt: at(time.Minute), AccountsKnown: true, Accounts: []bankplaid.SharedAccount{{}}},
	} {
		_, _, err := s.RecordRead(ctx, user, linked.Link.ID, read)
		require.ErrorIs(t, err, bankplaid.ErrInvalidRecord, name)
	}
	requireStoredLink(t, s, linked.Link)
}

func testStore_Claim(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	c := newClaim(model.MustGenerateUserID())

	got, err := s.ClaimConnection(ctx, c.claim(), base)
	require.NoError(t, err)
	dueAt := at(bankplaid.PendingCleanupDelay)
	want := &bankplaid.Connection{
		ItemID:       c.item,
		UserID:       c.user,
		Attempt:      c.key,
		AccessToken:  c.token,
		State:        bankplaid.ConnectionPending,
		ClaimedAt:    base,
		CleanupDueAt: &dueAt,
	}
	requireConnectionEqual(t, want, got)
	requireStoredConnection(t, s, want)
	requireStoredAttempt(t, s, &bankplaid.Attempt{UserID: c.user, Key: c.key, ItemID: c.item, CreatedAt: base})

	// A claim is not a link, but counts toward how often banks are linked.
	requireLinked(t, s, c.user, 0)
	requireRecentLinks(t, s, c.user, base)
}

func testStore_ClaimAgainReturnsFirstToken(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	c := newClaim(model.MustGenerateUserID())
	first, err := s.ClaimConnection(ctx, c.claim(), base)
	require.NoError(t, err)

	// Each exchange encrypts the token afresh, so a retry brings another.
	again := c
	again.token = newToken()
	got, err := s.ClaimConnection(ctx, again.claim(), at(time.Minute))
	require.NoError(t, err)
	requireConnectionEqual(t, first, got)
	requireStoredConnection(t, s, first)
	requireStoredAttempt(t, s, &bankplaid.Attempt{UserID: c.user, Key: c.key, ItemID: c.item, CreatedAt: base})
	requireRecentLinks(t, s, c.user, base)
}

func testStore_ClaimAgainAfterAnswer(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	linked, _ := mustLink(t, s, user, newInstitutionID(), base)
	got, err := s.ClaimConnection(ctx, linked.claim(), at(time.Minute))
	require.NoError(t, err)
	require.Equal(t, bankplaid.ConnectionLinked, got.State)
	requireStoredConnection(t, s, got)

	refused := mustClaim(t, s, user, base)
	_, err = s.RefuseAttempt(ctx, user, refused.key, bankplaid.AnswerDenied, at(time.Second))
	require.NoError(t, err)
	got, err = s.ClaimConnection(ctx, refused.claim(), at(time.Minute))
	require.NoError(t, err)
	require.Equal(t, bankplaid.ConnectionRemoving, got.State)
	requireStoredConnection(t, s, got)

	// Once the connection is gone too, there is only the answer to go on. One
	// Plaid still exchanges a token for is there to be disconnected again.
	require.NoError(t, s.DeleteConnection(ctx, refused.item))
	// It is the one connection all the same, and counts once.
	requireRecentLinks(t, s, user, base, base)
	before, err := s.GetAttempt(ctx, user, refused.key)
	require.NoError(t, err)
	_, err = s.ClaimConnection(ctx, refused.claim(), at(time.Minute))
	require.ErrorIs(t, err, bankplaid.ErrAttemptConflict)
	requireStoredConnection(t, s, refused.removing(at(time.Minute), at(time.Minute)))
	requireStoredAttempt(t, s, before)
	requireLinked(t, s, user, 1)
	requireRecentLinks(t, s, user, base, base)

	// Another connection for the attempt is another link.
	other := newClaim(user)
	other.key = refused.key
	_, err = s.ClaimConnection(ctx, other.claim(), at(2*time.Minute))
	require.ErrorIs(t, err, bankplaid.ErrAttemptConflict)
	requireStoredConnection(t, s, other.removing(at(2*time.Minute), at(2*time.Minute)))
	requireRecentLinks(t, s, user, base, base, at(2*time.Minute))
}

func testStore_ClaimedByAnotherAttempt(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	pending := mustClaim(t, s, user, base)
	linked, _ := mustLink(t, s, user, newInstitutionID(), base)
	removing := mustClaim(t, s, user, base)
	_, err := s.RefuseAttempt(ctx, user, removing.key, bankplaid.AnswerDenied, base)
	require.NoError(t, err)
	conflicted := newClaim(user)
	conflicted.key = pending.key
	_, err = s.ClaimConnection(ctx, conflicted.claim(), base)
	require.ErrorIs(t, err, bankplaid.ErrAttemptConflict)

	for _, tc := range []struct {
		state bankplaid.ConnectionState
		claimed
	}{
		{bankplaid.ConnectionPending, pending},
		{bankplaid.ConnectionLinked, linked},
		{bankplaid.ConnectionRemoving, removing},
		{bankplaid.ConnectionRemoving, conflicted},
	} {
		state, c := tc.state, tc.claimed
		before, err := s.GetConnection(ctx, c.item)
		require.NoError(t, err)
		require.Equal(t, state, before.State)

		another := model.MustGenerateUserID()
		for name, other := range map[string]claimed{
			"another attempt":                 {user: user, key: newKey(), item: c.item, token: newToken()},
			"another user":                    {user: another, key: newKey(), item: c.item, token: newToken()},
			"another user under the same key": {user: another, key: c.key, item: c.item, token: newToken()},
		} {
			_, err := s.ClaimConnection(ctx, other.claim(), at(time.Minute))
			require.ErrorIs(t, err, bankplaid.ErrConnectionClaimed, "%s, %s", state, name)
			requireRecentLinks(t, s, another)
			_, err = s.GetAttempt(ctx, other.user, other.key)
			require.ErrorIs(t, err, bankplaid.ErrAttemptNotFound, "%s, %s", state, name)
		}
		// It is claimed whatever else the attempt that asks has done: its
		// caller must not take the connection for one to disconnect.
		busy := mustClaim(t, s, user, base)
		sameKey := claimed{user: another, key: c.key, item: c.item, token: newToken()}
		_, err = s.RefuseAttempt(ctx, another, sameKey.key, bankplaid.AnswerDenied, base)
		require.NoError(t, err)
		for name, other := range map[string]claimed{
			"another attempt that claimed one":  {user: user, key: busy.key, item: c.item, token: newToken()},
			"another user's under the same key": sameKey,
		} {
			_, err = s.ClaimConnection(ctx, other.claim(), at(time.Minute))
			require.ErrorIs(t, err, bankplaid.ErrConnectionClaimed, "%s, %s", state, name)
		}

		requireStoredConnection(t, s, before)
	}
	requireLinked(t, s, user, 1)
}

func testStore_ClaimAttemptConflict(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// One attempt claimed another connection, one was refused before it
	// claimed any, and one has linked its own.
	first := mustClaim(t, s, user, base)
	refused := newClaim(user)
	_, err := s.RefuseAttempt(ctx, user, refused.key, bankplaid.AnswerLimitReached, base)
	require.NoError(t, err)
	linked, completed := mustLink(t, s, user, newInstitutionID(), base)

	var items []string
	for i, key := range []bankplaid.IdempotencyKey{first.key, refused.key, linked.key} {
		before, err := s.GetAttempt(ctx, user, key)
		require.NoError(t, err)

		// The connection is recorded, to be removed at once.
		c := newClaim(user)
		c.key = key
		now := at(time.Duration(i+1) * time.Minute)
		got, err := s.ClaimConnection(ctx, c.claim(), now)
		require.ErrorIs(t, err, bankplaid.ErrAttemptConflict)
		require.Nil(t, got)
		requireStoredConnection(t, s, c.removing(now, now))
		items = append(items, c.item)
		requireListed(t, s, now, 10, items...)

		// Claimed again it stays as it was, for the same attempt.
		again := c
		again.token = newToken()
		_, err = s.ClaimConnection(ctx, again.claim(), at(time.Hour))
		require.ErrorIs(t, err, bankplaid.ErrAttemptConflict)
		requireStoredConnection(t, s, c.removing(now, now))

		// The attempt is as it was, and goes on with its own connection.
		requireStoredAttempt(t, s, before)
	}
	requireStoredConnection(t, s, &bankplaid.Connection{
		ItemID: first.item, UserID: user, Attempt: first.key, AccessToken: first.token,
		State: bankplaid.ConnectionPending, ClaimedAt: base, CleanupDueAt: ptr(at(bankplaid.PendingCleanupDelay)),
	})
	_, err = s.CompleteLink(ctx, first.completion(newInstitutionID(), at(time.Hour)), at(time.Hour))
	require.NoError(t, err)
	requireStoredLink(t, s, completed.Link)
	requireLinked(t, s, user, 2)

	for _, item := range items {
		require.NoError(t, s.DeleteConnection(ctx, item))
		requireNoConnection(t, s, item)
	}
	requireListed(t, s, at(365*24*time.Hour), 10)

	// Each was a connection made, and counts once: the two above, and the
	// three in conflict.
	requireRecentLinks(t, s, user, base, base, at(1*time.Minute), at(2*time.Minute), at(3*time.Minute))

	// The same key is another attempt for another user.
	other := newClaim(model.MustGenerateUserID())
	other.key = first.key
	_, err = s.ClaimConnection(ctx, other.claim(), base)
	require.NoError(t, err)
}

func testStore_ConcurrentClaims(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// Tries of one attempt all get the connection, with the one token stored.
	const n = 8
	c := newClaim(user)
	var (
		fs    []func()
		got   [n]*bankplaid.Connection
		errs  [n]error
		mine  [n]claimed
		other [n]error
	)
	for i := range n {
		mine[i] = c
		mine[i].token = newToken()
		fs = append(fs, func() { got[i], errs[i] = s.ClaimConnection(ctx, mine[i].claim(), base) })
	}
	together(fs...)
	stored, err := s.GetConnection(ctx, c.item)
	require.NoError(t, err)
	for i := range n {
		require.NoError(t, errs[i])
		requireConnectionEqual(t, stored, got[i])
	}
	requireRecentLinks(t, s, user, base)

	// Attempts after one connection: one gets it.
	item := newItemID()
	fs = nil
	for i := range n {
		mine[i] = newClaim(user)
		mine[i].item = item
		fs = append(fs, func() { _, other[i] = s.ClaimConnection(ctx, mine[i].claim(), base) })
	}
	together(fs...)
	var won int
	for i := range n {
		if other[i] == nil {
			won++
			continue
		}
		require.ErrorIs(t, other[i], bankplaid.ErrConnectionClaimed)
		_, err := s.GetAttempt(ctx, user, mine[i].key)
		require.ErrorIs(t, err, bankplaid.ErrAttemptNotFound)
	}
	require.Equal(t, 1, won)
	requireRecentLinks(t, s, user, base, base)

	// Connections under one attempt: one is claimed, and every one counts.
	user = model.MustGenerateUserID()
	key := newKey()
	fs = nil
	for i := range n {
		mine[i] = newClaim(user)
		mine[i].key = key
		fs = append(fs, func() { _, other[i] = s.ClaimConnection(ctx, mine[i].claim(), base) })
	}
	together(fs...)
	won = 0
	for i := range n {
		if other[i] == nil {
			won++
			requireStoredAttempt(t, s, &bankplaid.Attempt{UserID: user, Key: key, ItemID: mine[i].item, CreatedAt: base})
			continue
		}
		require.ErrorIs(t, other[i], bankplaid.ErrAttemptConflict)
		requireStoredConnection(t, s, mine[i].removing(base, base))
	}
	require.Equal(t, 1, won)
	requireRecentLinks(t, s, user, slices.Repeat([]time.Time{base}, n)...)

	// A connection in conflict, claimed several times over: it is recorded
	// once, and each is told the same.
	c = newClaim(user)
	c.key = key
	fs = nil
	for i := range n {
		mine[i] = c
		mine[i].token = newToken()
		fs = append(fs, func() { _, other[i] = s.ClaimConnection(ctx, mine[i].claim(), base) })
	}
	together(fs...)
	stored, err = s.GetConnection(ctx, c.item)
	require.NoError(t, err)
	c.token = stored.AccessToken
	requireConnectionEqual(t, c.removing(base, base), stored)
	for i := range n {
		require.ErrorIs(t, other[i], bankplaid.ErrAttemptConflict)
	}
	requireRecentLinks(t, s, user, slices.Repeat([]time.Time{base}, n+1)...)
}

func testStore_ConcurrentClaimAndConflict(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()

	// One connection, claimed for an attempt that can take it on and for one
	// that cannot. Whichever is first has it, so the one that is told to
	// disconnect it never does so under the other.
	for range 10 {
		user := model.MustGenerateUserID()
		answered := newClaim(user)
		_, err := s.RefuseAttempt(ctx, user, answered.key, bankplaid.AnswerDenied, base)
		require.NoError(t, err)
		fresh := newClaim(user)
		fresh.item = answered.item
		var claimErr, conflictErr error
		together(
			func() { _, claimErr = s.ClaimConnection(ctx, fresh.claim(), base) },
			func() { _, conflictErr = s.ClaimConnection(ctx, answered.claim(), base) },
		)
		requireRecentLinks(t, s, user, base)
		if claimErr == nil {
			require.ErrorIs(t, conflictErr, bankplaid.ErrConnectionClaimed)
			requireState(t, s, fresh.item, bankplaid.ConnectionPending)
			requireStoredAttempt(t, s, &bankplaid.Attempt{UserID: user, Key: fresh.key, ItemID: fresh.item, CreatedAt: base})
			continue
		}
		require.ErrorIs(t, claimErr, bankplaid.ErrConnectionClaimed)
		require.ErrorIs(t, conflictErr, bankplaid.ErrAttemptConflict)
		requireStoredConnection(t, s, answered.removing(base, base))
		_, err = s.GetAttempt(ctx, user, fresh.key)
		require.ErrorIs(t, err, bankplaid.ErrAttemptNotFound)
	}
}

func testStore_NewLink(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	c := mustClaim(t, s, model.MustGenerateUserID(), base)
	savings := newAccount("")
	savings.Type = bankplaid.AccountTypeSavings
	completion := c.completion(newInstitutionID(), at(time.Second), newAccount("persistent"), savings)
	consent := at(90 * 24 * time.Hour)
	completion.ConsentExpiresAt = &consent
	itemCreatedAt := at(-time.Minute)
	completion.ItemCreatedAt = &itemCreatedAt

	completed, err := s.CompleteLink(ctx, completion, at(2*time.Second))
	require.NoError(t, err)
	require.Nil(t, completed.Replaced)
	link := completed.Link
	require.NotZero(t, link.ID)
	require.Len(t, link.Accounts, 2)
	require.NotZero(t, link.Accounts[0].ID)
	require.NotEqual(t, link.Accounts[0].ID, link.Accounts[1].ID)
	requireLinkEqual(t, &bankplaid.BankLink{
		ID:              link.ID,
		UserID:          c.user,
		InstitutionID:   completion.InstitutionID,
		InstitutionName: completion.InstitutionName,
		ItemID:          c.item,
		LinkedAt:        at(2 * time.Second),
		Accounts: []*bankplaid.BankAccount{
			{ID: link.Accounts[0].ID, SharedAccount: completion.Accounts[0], LinkedAt: at(2 * time.Second)},
			{ID: link.Accounts[1].ID, SharedAccount: completion.Accounts[1], LinkedAt: at(2 * time.Second)},
		},
		ConsentExpiresAt: &consent,
		ReadAt:           at(time.Second),
		Version:          1,
	}, link)

	links := requireLinked(t, s, c.user, 1)
	requireLinkEqual(t, link, links[0])
	requireStoredLink(t, s, link)
	requireStoredConnection(t, s, &bankplaid.Connection{
		ItemID:        c.item,
		UserID:        c.user,
		Attempt:       c.key,
		InstitutionID: completion.InstitutionID,
		AccessToken:   c.token,
		State:         bankplaid.ConnectionLinked,
		ClaimedAt:     base,
		ItemCreatedAt: &itemCreatedAt,
	})
	requireStoredAttempt(t, s, &bankplaid.Attempt{
		UserID: c.user, Key: c.key, ItemID: c.item,
		Answer: bankplaid.AnswerOK, LinkID: link.ID,
		CreatedAt: base, AnsweredAt: at(2 * time.Second),
	})
	requireRecentLinks(t, s, c.user, base)
}

func testStore_CompleteAgain(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	institution := newInstitutionID()
	c, completed := mustLink(t, s, user, institution, base)

	for _, bank := range []string{institution, newInstitutionID()} {
		_, err := s.CompleteLink(ctx, c.completion(bank, at(time.Minute)), at(time.Minute))
		require.ErrorIs(t, err, bankplaid.ErrAttemptAnswered)
	}
	requireStoredLink(t, s, completed.Link)
	requireLinked(t, s, user, 1)
	requireRecentLinks(t, s, user, base)

	// So it is once the link is gone.
	_, err := s.RemoveLink(ctx, user, completed.Link.ID, c.item)
	require.NoError(t, err)
	_, err = s.CompleteLink(ctx, c.completion(institution, at(time.Minute)), at(time.Minute))
	require.ErrorIs(t, err, bankplaid.ErrAttemptAnswered)
	requireLinked(t, s, user, 0)
}

func testStore_CompleteWithoutClaim(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	c := newClaim(user)
	_, err := s.CompleteLink(ctx, c.completion(newInstitutionID(), base), base)
	require.ErrorIs(t, err, bankplaid.ErrAttemptNotFound)
	requireLinked(t, s, user, 0)
	requireRecentLinks(t, s, user)
}

func testStore_LimitReached(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	mustLinkNew(t, s, user, bankplaid.MaxBankLinks, base)
	before, err := s.GetUsage(ctx, user)
	require.NoError(t, err)
	require.True(t, before.AtLimit())

	c := mustClaim(t, s, user, at(time.Minute))
	completion := c.completion(newInstitutionID(), at(time.Minute))
	for range 2 {
		_, err = s.CompleteLink(ctx, completion, at(time.Minute))
		require.ErrorIs(t, err, bankplaid.ErrLimitReached)
	}
	requireLinked(t, s, user, bankplaid.MaxBankLinks)
	requireRecentLinks(t, s, user, append(before.RecentLinks, at(time.Minute))...)
	requireState(t, s, c.item, bankplaid.ConnectionPending)
	requireStoredAttempt(t, s, &bankplaid.Attempt{UserID: user, Key: c.key, ItemID: c.item, CreatedAt: at(time.Minute)})

	refused, err := s.RefuseAttempt(ctx, user, c.key, bankplaid.AnswerLimitReached, at(2*time.Minute))
	require.NoError(t, err)
	require.Equal(t, bankplaid.AnswerLimitReached, refused.Attempt.Answer)
	require.Equal(t, c.item, refused.Attempt.ItemID)
	requireConnectionEqual(t, c.removing(at(time.Minute), at(2*time.Minute)), refused.Removing)
	requireStoredConnection(t, s, refused.Removing)
	requireLinked(t, s, user, bankplaid.MaxBankLinks)
	requireRecentLinks(t, s, user, append(before.RecentLinks, at(time.Minute))...)
}

func testStore_ConcurrentCompletesAndRemovesUnderLimit(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// None gets in another's way, and each is counted.
	const n = bankplaid.MaxBankLinks
	var (
		fs        []func()
		completed [n]*bankplaid.CompletedLink
		errs      [n]error
	)
	for i := range n {
		completion := mustClaim(t, s, user, base).completion(newInstitutionID(), base)
		fs = append(fs, func() { completed[i], errs[i] = s.CompleteLink(ctx, completion, base) })
	}
	together(fs...)
	for i := range n {
		require.NoError(t, errs[i])
	}
	requireLinked(t, s, user, n)
	requireRecentLinks(t, s, user, slices.Repeat([]time.Time{base}, n)...)

	fs = nil
	for i := range n {
		link := completed[i].Link
		fs = append(fs, func() { _, errs[i] = s.RemoveLink(ctx, user, link.ID, link.ItemID) })
	}
	together(fs...)
	for i := range n {
		require.NoError(t, errs[i])
	}
	requireLinked(t, s, user, 0)
	requireRecentLinks(t, s, user, slices.Repeat([]time.Time{base}, n)...)
}

func testStore_ConcurrentCompletesAtLastPlace(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	mustLinkNew(t, s, user, bankplaid.MaxBankLinks-1, base)

	const n = 6
	var (
		fs     []func()
		claims [n]claimed
		errs   [n]error
	)
	for i := range n {
		claims[i] = mustClaim(t, s, user, at(time.Minute))
		completion := claims[i].completion(newInstitutionID(), at(time.Minute))
		fs = append(fs, func() { _, errs[i] = s.CompleteLink(ctx, completion, at(time.Minute)) })
	}
	together(fs...)

	var won int
	for i := range n {
		if errs[i] == nil {
			won++
			requireState(t, s, claims[i].item, bankplaid.ConnectionLinked)
			continue
		}
		require.ErrorIs(t, errs[i], bankplaid.ErrLimitReached)
		requireState(t, s, claims[i].item, bankplaid.ConnectionPending)
	}
	require.Equal(t, 1, won)
	requireLinked(t, s, user, bankplaid.MaxBankLinks)
	usage, err := s.GetUsage(ctx, user)
	require.NoError(t, err)
	require.Len(t, usage.RecentLinks, bankplaid.MaxBankLinks-1+n, "each claim, whether or not it was linked")
}

func testStore_ConcurrentCompletesOfOneAttempt(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c := mustClaim(t, s, user, base)
	institution := newInstitutionID()

	const n = 6
	var (
		fs   []func()
		errs [n]error
	)
	for i := range n {
		completion := c.completion(institution, base)
		fs = append(fs, func() { _, errs[i] = s.CompleteLink(ctx, completion, base) })
	}
	together(fs...)

	var won int
	for _, err := range errs {
		if err == nil {
			won++
			continue
		}
		require.ErrorIs(t, err, bankplaid.ErrAttemptAnswered)
	}
	require.Equal(t, 1, won)
	links := requireLinked(t, s, user, 1)
	require.Equal(t, uint64(1), links[0].Version)
	requireRecentLinks(t, s, user, base)
}

func testStore_ConcurrentCompletesAtSameBank(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()

	// The bank is new to the user, who has no link yet, or room for one more:
	// then the one that lands second is still carried over, not refused.
	for _, held := range []int{0, bankplaid.MaxBankLinks - 1} {
		for range 4 {
			user := model.MustGenerateUserID()
			mustLinkNew(t, s, user, held, base)
			institution := newInstitutionID()
			claims := [2]claimed{mustClaim(t, s, user, base), mustClaim(t, s, user, base)}
			var (
				completed [2]*bankplaid.CompletedLink
				errs      [2]error
				fs        []func()
			)
			for i, c := range claims {
				completion := c.completion(institution, at(time.Minute), newAccount("persistent"))
				fs = append(fs, func() { completed[i], errs[i] = s.CompleteLink(ctx, completion, at(time.Minute)) })
			}
			together(fs...)
			require.NoError(t, errs[0])
			require.NoError(t, errs[1])

			first, second := 0, 1
			if completed[first].Replaced != nil {
				first, second = second, first
			}
			require.Nil(t, completed[first].Replaced)
			require.NotNil(t, completed[second].Replaced)
			require.Equal(t, claims[first].item, completed[second].Replaced.ItemID)
			require.Equal(t, claims[first].token, completed[second].Replaced.AccessToken)
			require.Equal(t, completed[first].Link.ID, completed[second].Link.ID)
			require.Equal(t, completed[first].Link.Accounts[0].ID, completed[second].Link.Accounts[0].ID)

			requireLinked(t, s, user, held+1)
			requireStoredLink(t, s, completed[second].Link)
			require.Equal(t, claims[second].item, completed[second].Link.ItemID)
			requireState(t, s, claims[second].item, bankplaid.ConnectionLinked)
			requireStoredConnection(t, s, completed[second].Replaced)
			requireState(t, s, claims[first].item, bankplaid.ConnectionRemoving)
			for i, c := range claims {
				attempt, err := s.GetAttempt(ctx, user, c.key)
				require.NoError(t, err)
				require.Equal(t, bankplaid.AnswerOK, attempt.Answer)
				require.Equal(t, completed[i].Link.ID, attempt.LinkID)
			}
		}
	}
}

func testStore_CarryOver(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	institution := newInstitutionID()

	old, first := mustLink(t, s, user, institution, base, newAccount("kept"), newAccount(""), newAccount("gone"))
	consent := at(24 * time.Hour)
	broken, _, err := s.RecordRead(ctx, user, first.Link.ID, &bankplaid.LinkRead{
		ItemID:           old.item,
		StartedAt:        at(time.Minute),
		ItemError:        &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLoginRequired},
		ConsentExpiresAt: &consent,
	})
	require.NoError(t, err)
	broken, _, err = s.RecordRead(ctx, user, first.Link.ID, &bankplaid.LinkRead{ItemID: old.item, StartedAt: at(2 * time.Minute), Unreachable: true})
	require.NoError(t, err)
	broken, _, err = s.RecordDisconnect(ctx, user, first.Link.ID, old.item, at(48*time.Hour))
	require.NoError(t, err)
	require.NotNil(t, broken.ItemError)
	require.NotNil(t, broken.ConsentExpiresAt)
	require.NotNil(t, broken.DisconnectsAt)
	require.True(t, broken.Unreachable)

	// On the new connection every account has a new Plaid ID, so only the one
	// the bank gives a persistent ID for is known to be the same.
	now := at(time.Hour)
	c := mustClaim(t, s, user, now)
	again, added := newAccount("kept"), newAccount("")
	again.Name = "Renamed"
	completion := c.completion(institution, now, added, again)
	completion.InstitutionName = "Bank, renamed"
	completed, err := s.CompleteLink(ctx, completion, now)
	require.NoError(t, err)

	requireLinkEqual(t, &bankplaid.BankLink{
		ID:              first.Link.ID,
		UserID:          user,
		InstitutionID:   institution,
		InstitutionName: "Bank, renamed",
		ItemID:          c.item,
		LinkedAt:        base,
		Accounts: []*bankplaid.BankAccount{
			{ID: first.Link.Accounts[0].ID, SharedAccount: again, LinkedAt: base},
			{ID: completed.Link.Accounts[1].ID, SharedAccount: added, LinkedAt: now},
		},
		ReadAt:  now,
		Version: broken.Version + 1,
	}, completed.Link)
	for _, held := range first.Link.Accounts {
		require.NotEqual(t, held.ID, completed.Link.Accounts[1].ID)
	}
	requireStoredLink(t, s, completed.Link)
	requireLinked(t, s, user, 1)
	requireRecentLinks(t, s, user, base, now)

	replaced := &bankplaid.Connection{
		ItemID:        old.item,
		UserID:        user,
		Attempt:       old.key,
		InstitutionID: institution,
		AccessToken:   old.token,
		State:         bankplaid.ConnectionRemoving,
		ClaimedAt:     base,
		CleanupDueAt:  &now,
	}
	requireConnectionEqual(t, replaced, completed.Replaced)
	requireStoredConnection(t, s, replaced)
	requireState(t, s, c.item, bankplaid.ConnectionLinked)
	requireStoredAttempt(t, s, &bankplaid.Attempt{
		UserID: user, Key: c.key, ItemID: c.item,
		Answer: bankplaid.AnswerOK, LinkID: first.Link.ID,
		CreatedAt: now, AnsweredAt: now,
	})
}

func testStore_CarryOverAtLimit(t *testing.T, s bankplaid.Store) {
	user := model.MustGenerateUserID()
	links := mustLinkNew(t, s, user, bankplaid.MaxBankLinks, base)

	for i, held := range links {
		_, completed := mustLink(t, s, user, held.InstitutionID, at(time.Hour+time.Duration(i)*time.Second))
		require.Equal(t, held.ID, completed.Link.ID)
		require.Equal(t, held.ItemID, completed.Replaced.ItemID)
		requireLinked(t, s, user, bankplaid.MaxBankLinks)
	}
}

func testStore_Superseded(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	institution := newInstitutionID()

	// The server fails part-way through one attempt, and the user links the
	// bank again instead. Their app tries the first once more hours later.
	older := mustClaim(t, s, user, base)
	newer, completed := mustLink(t, s, user, institution, at(time.Minute))
	running, err := s.GetConnection(ctx, newer.item)
	require.NoError(t, err)
	pending, err := s.GetConnection(ctx, older.item)
	require.NoError(t, err)

	later := at(8 * time.Hour)
	for range 2 {
		got, err := s.CompleteLink(ctx, older.completion(institution, later), later)
		require.ErrorIs(t, err, bankplaid.ErrSuperseded)
		require.Nil(t, got)
		requireStoredLink(t, s, completed.Link)
		requireStoredConnection(t, s, running)
		requireStoredConnection(t, s, pending)
		requireStoredAttempt(t, s, &bankplaid.Attempt{UserID: user, Key: older.key, ItemID: older.item, CreatedAt: base})
		requireLinked(t, s, user, 1)
		requireRecentLinks(t, s, user, base, at(time.Minute))
	}

	// What is then disconnected is the connection left over, not the one the
	// link runs on.
	refused, err := s.RefuseAttempt(ctx, user, older.key, bankplaid.AnswerInvalidPublicToken, later)
	require.NoError(t, err)
	require.Equal(t, bankplaid.AnswerInvalidPublicToken, refused.Attempt.Answer)
	requireConnectionEqual(t, older.removing(base, later), refused.Removing)
	requireStoredConnection(t, s, refused.Removing)
	requireStoredConnection(t, s, running)
	requireStoredLink(t, s, completed.Link)
	requireLinked(t, s, user, 1)
	requireRecentLinks(t, s, user, base, at(time.Minute))

	// Once answered, it is answered, whatever else is so.
	_, err = s.CompleteLink(ctx, older.completion(institution, later), later)
	require.ErrorIs(t, err, bankplaid.ErrAttemptAnswered)
}

func testStore_SupersededOnlyAtTheBank(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// It is the bank that was linked again that counts: at another an older
	// attempt still links, and a user at the limit is told of the limit only
	// where the bank is a new one.
	older := [3]claimed{mustClaim(t, s, user, base), mustClaim(t, s, user, base), mustClaim(t, s, user, base)}
	links := mustLinkNew(t, s, user, bankplaid.MaxBankLinks-1, at(time.Minute))
	completed, err := s.CompleteLink(ctx, older[0].completion(newInstitutionID(), at(time.Hour)), at(time.Hour))
	require.NoError(t, err)
	require.Nil(t, completed.Replaced)
	requireLinked(t, s, user, bankplaid.MaxBankLinks)
	_, err = s.CompleteLink(ctx, older[1].completion(links[0].InstitutionID, at(time.Hour)), at(time.Hour))
	require.ErrorIs(t, err, bankplaid.ErrSuperseded)
	_, err = s.CompleteLink(ctx, older[1].completion(newInstitutionID(), at(time.Hour)), at(time.Hour))
	require.ErrorIs(t, err, bankplaid.ErrLimitReached)

	// With the link removed, nothing is left to tell that the attempt came
	// before it.
	removed, err := s.RemoveLink(ctx, user, links[1].ID, links[1].ItemID)
	require.NoError(t, err)
	require.True(t, removed)
	completed, err = s.CompleteLink(ctx, older[2].completion(links[1].InstitutionID, at(time.Hour)), at(time.Hour))
	require.NoError(t, err)
	require.NotEqual(t, links[1].ID, completed.Link.ID)
	requireLinked(t, s, user, bankplaid.MaxBankLinks)
}

func testStore_SupersededOnlyByLater(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()

	// It is when the connections were made that counts, and not when either was
	// linked. Plaid says when, and is not overruled by when they were claimed,
	// which decides only where it says nothing of one, or the same of both.
	made := func(d time.Duration) *time.Time { return ptr(at(d)) }
	for name, tc := range map[string]struct {
		runningMade, resumedMade *time.Time
		resumedClaimed           time.Duration // the running one is claimed at base
		superseded               bool
	}{
		"not known, claimed a moment before":      {nil, nil, -time.Nanosecond, true},
		"not known, claimed at once":              {nil, nil, 0, false},
		"not known, claimed a moment after":       {nil, nil, time.Nanosecond, false},
		"made before, claimed after":              {made(0), made(-time.Second), time.Hour / 2, true},
		"made before, claimed before":             {made(0), made(-time.Second), -time.Hour, true},
		"made after, claimed before":              {made(0), made(time.Second), -time.Hour, false},
		"made after, claimed after":               {made(0), made(time.Second), time.Hour / 2, false},
		"made at once, claimed before":            {made(0), made(0), -time.Nanosecond, true},
		"made at once, claimed after":             {made(0), made(0), time.Nanosecond, false},
		"running's not known, claimed before":     {nil, made(time.Second), -time.Nanosecond, true},
		"running's not known, claimed after":      {nil, made(-time.Second), time.Nanosecond, false},
		"resumed one's not known, claimed before": {made(-time.Second), nil, -time.Nanosecond, true},
		"resumed one's not known, claimed after":  {made(time.Second), nil, time.Nanosecond, false},
	} {
		user := model.MustGenerateUserID()
		institution := newInstitutionID()
		resumed := mustClaim(t, s, user, at(tc.resumedClaimed))
		running := mustClaim(t, s, user, base)
		completion := running.completion(institution, at(time.Minute))
		completion.ItemCreatedAt = tc.runningMade
		first, err := s.CompleteLink(ctx, completion, at(time.Minute))
		require.NoError(t, err)

		completion = resumed.completion(institution, at(time.Hour))
		completion.ItemCreatedAt = tc.resumedMade
		completed, err := s.CompleteLink(ctx, completion, at(time.Hour))
		if tc.superseded {
			require.ErrorIs(t, err, bankplaid.ErrSuperseded, name)
			requireStoredLink(t, s, first.Link)
			pending, err := s.GetConnection(ctx, resumed.item)
			require.NoError(t, err)
			require.Equal(t, bankplaid.ConnectionPending, pending.State)
			require.Nil(t, pending.ItemCreatedAt, "nothing is written")
			continue
		}
		require.NoError(t, err, name)
		require.Equal(t, first.Link.ID, completed.Link.ID)
		require.Equal(t, resumed.item, completed.Link.ItemID)
		require.Equal(t, running.item, completed.Replaced.ItemID)
		requireTimePtr(t, tc.runningMade, completed.Replaced.ItemCreatedAt)
		requireStoredConnection(t, s, completed.Replaced)
		requireStoredLink(t, s, completed.Link)
		requireLinked(t, s, user, 1)
	}
}

func testStore_ConcurrentCompletesOfOlderAndNewer(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()

	// By when they were claimed, and by when Plaid made them, with the older one
	// claimed last.
	for i := range 24 {
		user := model.MustGenerateUserID()
		institution := newInstitutionID()
		older, newer := mustClaim(t, s, user, base), mustClaim(t, s, user, at(time.Minute))
		olderCompletion, newerCompletion := older.completion(institution, at(time.Hour)), newer.completion(institution, at(time.Hour))
		if i%2 == 1 {
			older, newer = newer, older
			olderCompletion, newerCompletion = newerCompletion, olderCompletion
			olderCompletion.ItemCreatedAt, newerCompletion.ItemCreatedAt = ptr(at(-time.Hour)), ptr(at(-time.Minute))
		}
		var (
			ofOlder, ofNewer   *bankplaid.CompletedLink
			olderErr, newerErr error
		)
		together(
			func() { ofOlder, olderErr = s.CompleteLink(ctx, olderCompletion, at(time.Hour)) },
			func() { ofNewer, newerErr = s.CompleteLink(ctx, newerCompletion, at(time.Hour)) },
		)

		// The newer one has the last word whichever lands first.
		require.NoError(t, newerErr)
		require.Equal(t, newer.item, requireLinked(t, s, user, 1)[0].ItemID)
		requireStoredLink(t, s, ofNewer.Link)
		if olderErr == nil {
			require.Nil(t, ofOlder.Replaced)
			require.Equal(t, ofOlder.Link.ID, ofNewer.Link.ID)
			require.Equal(t, older.item, ofNewer.Replaced.ItemID)
			requireState(t, s, older.item, bankplaid.ConnectionRemoving)
			continue
		}
		require.ErrorIs(t, olderErr, bankplaid.ErrSuperseded)
		require.Nil(t, ofNewer.Replaced)
		requireState(t, s, older.item, bankplaid.ConnectionPending)
	}
}

func testStore_RefuseBeforeClaim(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	for _, answer := range []bankplaid.Answer{
		bankplaid.AnswerDenied, bankplaid.AnswerKYCRequired, bankplaid.AnswerLimitReached,
		bankplaid.AnswerInvalidPublicToken, bankplaid.AnswerNoEligibleAccounts, bankplaid.AnswerRateLimited,
	} {
		key := newKey()
		want := &bankplaid.Attempt{UserID: user, Key: key, Answer: answer, CreatedAt: base, AnsweredAt: base}
		got, err := s.RefuseAttempt(ctx, user, key, answer, base)
		require.NoError(t, err)
		requireAttemptEqual(t, want, got.Attempt)
		require.Nil(t, got.Removing)
		requireStoredAttempt(t, s, want)
	}
	requireLinked(t, s, user, 0)
	requireRecentLinks(t, s, user)
}

func testStore_RefuseAfterClaim(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c := mustClaim(t, s, user, base)

	now := at(time.Minute)
	want := &bankplaid.Attempt{
		UserID: user, Key: c.key, ItemID: c.item,
		Answer:    bankplaid.AnswerKYCRequired,
		CreatedAt: base, AnsweredAt: now,
	}
	got, err := s.RefuseAttempt(ctx, user, c.key, bankplaid.AnswerKYCRequired, now)
	require.NoError(t, err)
	requireAttemptEqual(t, want, got.Attempt)
	requireConnectionEqual(t, c.removing(base, now), got.Removing)
	requireStoredAttempt(t, s, want)
	requireStoredConnection(t, s, got.Removing)

	// A repeat changes nothing and leaves nothing to disconnect, nor does it
	// need the connection to be there.
	got, err = s.RefuseAttempt(ctx, user, c.key, bankplaid.AnswerKYCRequired, at(time.Hour))
	require.NoError(t, err)
	requireAttemptEqual(t, want, got.Attempt)
	require.Nil(t, got.Removing)
	requireStoredConnection(t, s, c.removing(base, now))
	require.NoError(t, s.DeleteConnection(ctx, c.item))
	got, err = s.RefuseAttempt(ctx, user, c.key, bankplaid.AnswerKYCRequired, at(time.Hour))
	require.NoError(t, err)
	requireAttemptEqual(t, want, got.Attempt)
	require.Nil(t, got.Removing)
}

func testStore_AnswersStand(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// A link made is not refused, and the connection it runs on is not handed
	// out to be disconnected.
	c, completed := mustLink(t, s, user, newInstitutionID(), base)
	got, err := s.RefuseAttempt(ctx, user, c.key, bankplaid.AnswerNoEligibleAccounts, at(time.Minute))
	require.NoError(t, err)
	require.Equal(t, bankplaid.AnswerOK, got.Attempt.Answer)
	require.Equal(t, completed.Link.ID, got.Attempt.LinkID)
	require.Nil(t, got.Removing)
	requireStoredAttempt(t, s, got.Attempt)
	requireState(t, s, c.item, bankplaid.ConnectionLinked)
	requireLinked(t, s, user, 1)
	requireRecentLinks(t, s, user, base)

	// A refusal is neither linked over nor refused otherwise, whether or not
	// the attempt had claimed a connection.
	before, after := newClaim(user), mustClaim(t, s, user, base)
	for _, c := range []claimed{before, after} {
		refused, err := s.RefuseAttempt(ctx, user, c.key, bankplaid.AnswerDenied, at(time.Second))
		require.NoError(t, err)
		_, err = s.CompleteLink(ctx, c.completion(newInstitutionID(), at(time.Minute)), at(time.Minute))
		require.ErrorIs(t, err, bankplaid.ErrAttemptAnswered)
		got, err := s.RefuseAttempt(ctx, user, c.key, bankplaid.AnswerNoEligibleAccounts, at(time.Minute))
		require.NoError(t, err)
		requireAttemptEqual(t, refused.Attempt, got.Attempt)
		require.Nil(t, got.Removing)
		requireStoredAttempt(t, s, refused.Attempt)
	}
	requireState(t, s, after.item, bankplaid.ConnectionRemoving)
	requireLinked(t, s, user, 1)
	requireRecentLinks(t, s, user, base, base)
}

func testStore_ConcurrentCompleteAndRefuse(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()

	for range 10 {
		user := model.MustGenerateUserID()
		c := mustClaim(t, s, user, base)
		answer := bankplaid.AnswerDenied
		var (
			completed              *bankplaid.CompletedLink
			refused                *bankplaid.RefusedAttempt
			completeErr, refuseErr error
		)
		completion := c.completion(newInstitutionID(), base)
		together(
			func() { completed, completeErr = s.CompleteLink(ctx, completion, base) },
			func() { refused, refuseErr = s.RefuseAttempt(ctx, user, c.key, answer, base) },
		)
		require.NoError(t, refuseErr)
		requireStoredAttempt(t, s, refused.Attempt)
		requireRecentLinks(t, s, user, base)
		if completeErr == nil {
			require.Equal(t, bankplaid.AnswerOK, refused.Attempt.Answer)
			require.Equal(t, completed.Link.ID, refused.Attempt.LinkID)
			require.Nil(t, refused.Removing)
			requireState(t, s, c.item, bankplaid.ConnectionLinked)
			requireLinked(t, s, user, 1)
			continue
		}
		require.ErrorIs(t, completeErr, bankplaid.ErrAttemptAnswered)
		require.Equal(t, answer, refused.Attempt.Answer)
		requireConnectionEqual(t, c.removing(base, base), refused.Removing)
		requireStoredConnection(t, s, refused.Removing)
		requireLinked(t, s, user, 0)
	}
}

func testStore_ConcurrentClaimAndRefuse(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()

	for range 10 {
		c := newClaim(model.MustGenerateUserID())
		var (
			refused             *bankplaid.RefusedAttempt
			claimErr, refuseErr error
		)
		together(
			func() { _, claimErr = s.ClaimConnection(ctx, c.claim(), base) },
			func() { refused, refuseErr = s.RefuseAttempt(ctx, c.user, c.key, bankplaid.AnswerDenied, base) },
		)
		require.NoError(t, refuseErr)
		require.Equal(t, bankplaid.AnswerDenied, refused.Attempt.Answer)
		requireStoredAttempt(t, s, refused.Attempt)
		// Either way the connection is to be removed, and one of the two is
		// told so. It was made, so it counts.
		requireStoredConnection(t, s, c.removing(base, base))
		requireRecentLinks(t, s, c.user, base)
		if claimErr == nil {
			require.Equal(t, c.item, refused.Attempt.ItemID)
			requireConnectionEqual(t, c.removing(base, base), refused.Removing)
			continue
		}
		require.ErrorIs(t, claimErr, bankplaid.ErrAttemptConflict)
		require.Empty(t, refused.Attempt.ItemID)
		require.Nil(t, refused.Removing)
	}
}

func testStore_ConcurrentRefusals(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c := mustClaim(t, s, user, base)

	const n = 6
	var (
		fs   []func()
		got  [n]*bankplaid.RefusedAttempt
		errs [n]error
	)
	for i := range n {
		fs = append(fs, func() {
			got[i], errs[i] = s.RefuseAttempt(ctx, user, c.key, bankplaid.AnswerNoEligibleAccounts, base)
		})
	}
	together(fs...)
	var removing int
	for i := range n {
		require.NoError(t, errs[i])
		requireStoredAttempt(t, s, got[i].Attempt)
		if got[i].Removing != nil {
			removing++
			requireStoredConnection(t, s, got[i].Removing)
		}
	}
	require.Equal(t, 1, removing)
	requireRecentLinks(t, s, user, base)
}

// testStore_RecentLinks checks that a connection counts when it is claimed, once,
// whatever its attempt is answered and whatever becomes of the link.
func testStore_RecentLinks(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	institution := newInstitutionID()
	var want []time.Time
	claim := func() claimed {
		t.Helper()
		want = append(want, at(time.Duration(len(want)+1)*time.Minute))
		c := mustClaim(t, s, user, want[len(want)-1])
		requireRecentLinks(t, s, user, want...)
		return c
	}

	// Answered long after, it counts from when it was claimed.
	later := at(time.Hour)
	var link *bankplaid.BankLink
	for range 2 { // a new link, and one carried over
		completed, err := s.CompleteLink(ctx, claim().completion(institution, later), later)
		require.NoError(t, err)
		link = completed.Link
		requireRecentLinks(t, s, user, want...)
	}
	for _, answer := range []bankplaid.Answer{
		bankplaid.AnswerDenied, bankplaid.AnswerKYCRequired, bankplaid.AnswerLimitReached,
		bankplaid.AnswerInvalidPublicToken, bankplaid.AnswerNoEligibleAccounts,
	} {
		c := claim()
		for range 2 {
			_, err := s.RefuseAttempt(ctx, user, c.key, answer, later)
			require.NoError(t, err)
		}
		requireRecentLinks(t, s, user, want...)
	}
	claim() // and is left unfinished
	requireLinked(t, s, user, 1)

	removed, err := s.RemoveLink(ctx, user, link.ID, link.ItemID)
	require.NoError(t, err)
	require.True(t, removed)
	requireLinked(t, s, user, 0)
	requireRecentLinks(t, s, user, want...)
}

func testStore_RecentLinksKeepsLast(t *testing.T, s bankplaid.Store) {
	user := model.MustGenerateUserID()
	institution := newInstitutionID()

	var all []time.Time
	for i := range bankplaid.MaxRecentLinks + 2 {
		now := at(time.Duration(i) * time.Minute)
		mustLink(t, s, user, institution, now)
		all = append(all, now)
	}
	requireRecentLinks(t, s, user, all[2:]...)
	usage, err := s.GetUsage(context.Background(), user)
	require.NoError(t, err)
	require.True(t, usage.IsRateLimited(all[len(all)-1]))
	require.False(t, usage.AtLimit())
}

func testStore_LinksOrder(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// Linked in the reverse of the order of their institution IDs, with two at
	// the same moment.
	var want []bankplaid.LinkID
	for i, institution := range []string{"ins_9", "ins_5", "ins_1"} {
		_, completed := mustLink(t, s, user, institution, at(time.Duration(i)*time.Minute))
		want = append(want, completed.Link.ID)
	}
	_, tied := mustLink(t, s, user, "ins_0", at(2*time.Minute))
	want = slices.Insert(want, 2, tied.Link.ID)
	// A carry-over keeps a link's place.
	mustLink(t, s, user, "ins_9", at(time.Hour))

	links, err := s.GetLinks(ctx, user)
	require.NoError(t, err)
	var got []bankplaid.LinkID
	for _, link := range links {
		got = append(got, link.ID)
	}
	require.Equal(t, want, got)
}

func testStore_FarConsentExpiry(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// A date a bank may give for a consent that never ends, past what epoch
	// nanos can hold, and past the last year there is once taken to UTC.
	never := time.Date(9999, 12, 31, 23, 59, 59, 0, time.FixedZone("", -8*60*60))
	c := mustClaim(t, s, user, base)
	completion := c.completion(newInstitutionID(), base)
	completion.ConsentExpiresAt = &never
	completed, err := s.CompleteLink(ctx, completion, base)
	require.NoError(t, err)
	requireTimePtr(t, &never, completed.Link.ConsentExpiresAt)
	requireStoredLink(t, s, completed.Link)

	// What is read back can be written again.
	read, _, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(time.Minute), Unreachable: true})
	require.NoError(t, err)
	requireTimePtr(t, &never, read.ConsentExpiresAt)
	requireStoredLink(t, s, read)

	// So is a disconnect announced for then.
	announced, _, err := s.RecordDisconnect(ctx, user, completed.Link.ID, c.item, never)
	require.NoError(t, err)
	requireTimePtr(t, &never, announced.DisconnectsAt)
	requireStoredLink(t, s, announced)
}

func testStore_RecordHealthyRead(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	kept, gone := newAccount(""), newAccount("")
	c, completed := mustLink(t, s, user, newInstitutionID(), base, kept, gone)

	// The link was in trouble, and the read finds it well again.
	_, _, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{
		ItemID:    c.item,
		StartedAt: at(time.Minute),
		ItemError: &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLoginRequired},
	})
	require.NoError(t, err)
	_, _, err = s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(2 * time.Minute), Unreachable: true})
	require.NoError(t, err)

	kept.Name, kept.Mask = "Renamed", "1111"
	added := newAccount("persistent")
	consent := at(90 * 24 * time.Hour)
	got, _, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{
		ItemID:           c.item,
		StartedAt:        at(3 * time.Minute),
		ConsentExpiresAt: &consent,
		AccountsKnown:    true,
		Accounts:         []bankplaid.SharedAccount{added, kept},
	})
	require.NoError(t, err)

	want := completed.Link.Clone()
	want.Accounts = []*bankplaid.BankAccount{
		{ID: completed.Link.Accounts[0].ID, SharedAccount: kept, LinkedAt: base},
		{ID: got.Accounts[1].ID, SharedAccount: added, LinkedAt: at(3 * time.Minute)},
	}
	want.ConsentExpiresAt = &consent
	want.ReadAt = at(3 * time.Minute)
	want.Version = 4
	requireLinkEqual(t, want, got)
	requireStoredLink(t, s, want)

	// Only the link is written.
	requireLinked(t, s, user, 1)
	requireRecentLinks(t, s, user, base)
}

func testStore_RecordItemError(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c, completed := mustLink(t, s, user, newInstitutionID(), base, newAccount(""), newAccount(""))

	itemError := &plaid.ItemError{
		ErrorType:       plaid.ErrorTypeItemError,
		ErrorCode:       plaid.CodeItemLoginRequired,
		ErrorCodeReason: "OAUTH_CONSENT_EXPIRED",
	}
	got, _, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(time.Minute), ItemError: itemError})
	require.NoError(t, err)

	want := completed.Link.Clone()
	want.ItemError = itemError
	want.ReadAt = at(time.Minute)
	want.Version = 2
	requireLinkEqual(t, want, got)
	requireStoredLink(t, s, want)
}

func testStore_RecordUnreachable(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c, completed := mustLink(t, s, user, newInstitutionID(), base, newAccount(""), newAccount(""))
	consent := at(time.Hour)
	before, _, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{
		ItemID:           c.item,
		StartedAt:        at(time.Minute),
		ItemError:        &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLocked},
		ConsentExpiresAt: &consent,
	})
	require.NoError(t, err)

	got, _, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(2 * time.Minute), Unreachable: true})
	require.NoError(t, err)
	want := before.Clone()
	want.Unreachable = true
	want.Version = 3
	requireLinkEqual(t, want, got)
	requireStoredLink(t, s, want)
}

func testStore_RecordAnswerAfterLaterFailure(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	account, added := newAccount(""), newAccount("")
	c, completed := mustLink(t, s, user, newInstitutionID(), base, account)

	// A read started later fails while one started before it is under way,
	// whose answer is still the newest there is.
	_, _, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(2 * time.Minute), Unreachable: true})
	require.NoError(t, err)
	got, _, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{
		ItemID: c.item, StartedAt: at(time.Minute), AccountsKnown: true, Accounts: []bankplaid.SharedAccount{account, added},
	})
	require.NoError(t, err)
	want := completed.Link.Clone()
	want.Accounts = append(want.Accounts, &bankplaid.BankAccount{ID: got.Accounts[1].ID, SharedAccount: added, LinkedAt: at(time.Minute)})
	want.ReadAt = at(time.Minute)
	want.Version = 3
	requireLinkEqual(t, want, got)
	requireStoredLink(t, s, want)

	// One that failed but was started before that answer says nothing of it.
	got, _, err = s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(time.Minute - time.Nanosecond), Unreachable: true})
	require.NoError(t, err)
	requireLinkEqual(t, want, got)
	requireStoredLink(t, s, want)
}

func testStore_RecordNoAccounts(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	account := newAccount("persistent")
	c, completed := mustLink(t, s, user, newInstitutionID(), base, account)

	got, _, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(time.Minute), AccountsKnown: true})
	require.NoError(t, err)
	require.Empty(t, got.Accounts)
	requireStoredLink(t, s, got)
	requireLinked(t, s, user, 1)

	// An account shared again after it was dropped is a new one.
	got, _, err = s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{
		ItemID: c.item, StartedAt: at(2 * time.Minute), AccountsKnown: true, Accounts: []bankplaid.SharedAccount{account},
	})
	require.NoError(t, err)
	require.Len(t, got.Accounts, 1)
	require.NotEqual(t, completed.Link.Accounts[0].ID, got.Accounts[0].ID)
	requireTime(t, at(2*time.Minute), got.Accounts[0].LinkedAt)
	requireStoredLink(t, s, got)
}

func testStore_RecordStaleByTime(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c, completed := mustLink(t, s, user, newInstitutionID(), base)
	latest, _, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(2 * time.Minute)})
	require.NoError(t, err)

	got, changed, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{
		ItemID:        c.item,
		StartedAt:     at(2*time.Minute - time.Nanosecond),
		ItemError:     &plaid.ItemError{ErrorCode: plaid.CodeItemLoginRequired},
		AccountsKnown: true,
	})
	require.NoError(t, err)
	require.False(t, changed)
	requireLinkEqual(t, latest, got)
	requireStoredLink(t, s, latest)
}

func testStore_RecordStaleByItem(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	institution := newInstitutionID()
	old, _ := mustLink(t, s, user, institution, base)
	_, completed := mustLink(t, s, user, institution, at(time.Minute))

	got, changed, err := s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{
		ItemID:    old.item,
		StartedAt: at(time.Hour),
		ItemError: &plaid.ItemError{ErrorCode: plaid.CodeItemNotFound},
	})
	require.NoError(t, err)
	require.False(t, changed)
	requireLinkEqual(t, completed.Link, got)
	requireStoredLink(t, s, completed.Link)
}

func testStore_RecordNoLink(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c, completed := mustLink(t, s, user, newInstitutionID(), base)
	read := &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(time.Minute)}

	requireNoLink := func(id bankplaid.LinkID) {
		t.Helper()
		_, _, err := s.RecordRead(ctx, user, id, read)
		require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
		_, _, err = s.RecordDisconnect(ctx, user, id, c.item, at(time.Hour))
		require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
		_, _, err = s.ClearDisconnect(ctx, user, id, c.item)
		require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
	}
	requireNoLink(bankplaid.NewLinkID())

	removed, err := s.RemoveLink(ctx, user, completed.Link.ID, c.item)
	require.NoError(t, err)
	require.True(t, removed)
	requireNoLink(completed.Link.ID)
	requireLinked(t, s, user, 0)
}

func testStore_ConcurrentReadsLeaveNewest(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	account := newAccount("")
	c, completed := mustLink(t, s, user, newInstitutionID(), base, account)

	const n = 10
	var (
		fs   []func()
		errs [n]error
	)
	named := func(i int) bankplaid.SharedAccount {
		a := account
		a.Name = fmt.Sprintf("Read %d", i)
		return a
	}
	for i := range n {
		read := &bankplaid.LinkRead{
			ItemID:        c.item,
			StartedAt:     at(time.Duration(i+1) * time.Second),
			AccountsKnown: true,
			Accounts:      []bankplaid.SharedAccount{named(i)},
		}
		fs = append(fs, func() { _, _, errs[i] = s.RecordRead(ctx, user, completed.Link.ID, read) })
	}
	slices.Reverse(fs)
	together(fs...)
	for _, err := range errs {
		require.NoError(t, err)
	}

	got, err := s.GetLink(ctx, user, completed.Link.ID)
	require.NoError(t, err)
	requireTime(t, at(n*time.Second), got.ReadAt)
	require.Len(t, got.Accounts, 1)
	require.Equal(t, named(n-1), got.Accounts[0].SharedAccount)
	require.Equal(t, completed.Link.Accounts[0].ID, got.Accounts[0].ID)
	require.LessOrEqual(t, got.Version, uint64(1+n))
}

// testStore_ReportsChanges checks that each write that can change a link says
// whether it did, which is what a LinkObserver is told of: a read that finds
// what the link holds is written, for its time, and changes nothing.
func testStore_ReportsChanges(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	account, added := newAccount(""), newAccount("")
	c, completed := mustLink(t, s, user, newInstitutionID(), base, account)
	id := completed.Link.ID
	version := completed.Link.Version

	// record records a read of the link, and requires it to have been written
	// or not, and to have changed the link or not.
	record := func(read bankplaid.LinkRead, written, changed bool) *bankplaid.BankLink {
		t.Helper()
		if read.ItemID == "" {
			read.ItemID = c.item
		}
		got, gotChanged, err := s.RecordRead(ctx, user, id, &read)
		require.NoError(t, err)
		require.Equal(t, changed, gotChanged, "changed")
		if written {
			version++
		}
		require.Equal(t, version, got.Version, "written")
		requireStoredLink(t, s, got)
		return got
	}
	both := []bankplaid.SharedAccount{account, added}
	locked := &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLocked}
	consent := at(90 * 24 * time.Hour)

	// Read again as it is, with or without its accounts.
	got := record(bankplaid.LinkRead{StartedAt: at(time.Minute), AccountsKnown: true, Accounts: []bankplaid.SharedAccount{account}}, true, false)
	requireTime(t, at(time.Minute), got.ReadAt)
	record(bankplaid.LinkRead{StartedAt: at(2 * time.Minute)}, true, false)

	// Accounts added, and found again.
	record(bankplaid.LinkRead{StartedAt: at(3 * time.Minute), AccountsKnown: true, Accounts: both}, true, true)
	record(bankplaid.LinkRead{StartedAt: at(4 * time.Minute), AccountsKnown: true, Accounts: both}, true, false)

	// A problem, and the same again.
	record(bankplaid.LinkRead{StartedAt: at(5 * time.Minute), ItemError: locked}, true, true)
	record(bankplaid.LinkRead{StartedAt: at(6 * time.Minute), ItemError: locked}, true, false)

	// No answer, and none again.
	record(bankplaid.LinkRead{StartedAt: at(7 * time.Minute), Unreachable: true}, true, true)
	record(bankplaid.LinkRead{StartedAt: at(8 * time.Minute), Unreachable: true}, true, false)

	// Well again, with a new end to the consent, and the account removed.
	record(bankplaid.LinkRead{StartedAt: at(9 * time.Minute), AccountsKnown: true, Accounts: both}, true, true)
	record(bankplaid.LinkRead{StartedAt: at(10 * time.Minute), ConsentExpiresAt: &consent}, true, true)
	got = record(bankplaid.LinkRead{StartedAt: at(11 * time.Minute), ConsentExpiresAt: &consent, AccountsKnown: true, Accounts: both[1:]}, true, true)
	require.Len(t, got.Accounts, 1)

	// Stale, by time or connection: nothing written.
	record(bankplaid.LinkRead{StartedAt: at(time.Minute), ItemError: locked, AccountsKnown: true}, false, false)
	record(bankplaid.LinkRead{ItemID: newItemID(), StartedAt: at(time.Hour), ItemError: locked}, false, false)

	// An announced disconnect recorded, moved and cleared; again, or of
	// another connection, it changes nothing.
	announce := func(itemID string, at time.Time, changed bool) {
		t.Helper()
		_, gotChanged, err := s.RecordDisconnect(ctx, user, id, itemID, at)
		require.NoError(t, err)
		require.Equal(t, changed, gotChanged)
	}
	announce(c.item, at(time.Hour), true)
	announce(c.item, at(time.Hour), false)
	announce(newItemID(), at(2*time.Hour), false)
	announce(c.item, at(2*time.Hour), true)
	clearAnnounced := func(itemID string, changed bool) {
		t.Helper()
		_, gotChanged, err := s.ClearDisconnect(ctx, user, id, itemID)
		require.NoError(t, err)
		require.Equal(t, changed, gotChanged)
	}
	clearAnnounced(newItemID(), false)
	clearAnnounced(c.item, true)
	clearAnnounced(c.item, false)

	// A link removed, once.
	removed, err := s.RemoveLink(ctx, user, id, c.item)
	require.NoError(t, err)
	require.True(t, removed)
	removed, err = s.RemoveLink(ctx, user, id, c.item)
	require.NoError(t, err)
	require.False(t, removed)
}

// testStore_ConcurrentChangeReportedOnce makes the same change to a link many
// times at once, and checks that only the write that made it says it changed
// the link.
func testStore_ConcurrentChangeReportedOnce(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	const n = 8
	for _, tc := range []struct {
		name   string
		change func(user *commonpb.UserId, link *bankplaid.BankLink) (bool, error)
	}{
		{"read", func(user *commonpb.UserId, link *bankplaid.BankLink) (bool, error) {
			// Each with the same account added, which keeps the ID the first
			// gave it.
			read := &bankplaid.LinkRead{
				ItemID: link.ItemID, StartedAt: at(time.Minute), AccountsKnown: true,
				Accounts: []bankplaid.SharedAccount{link.Accounts[0].SharedAccount, {
					PlaidAccountID: "added-" + link.ItemID, Name: "Added", Type: bankplaid.AccountTypeSavings,
				}},
			}
			_, changed, err := s.RecordRead(ctx, user, link.ID, read)
			return changed, err
		}},
		{"announce disconnect", func(user *commonpb.UserId, link *bankplaid.BankLink) (bool, error) {
			_, changed, err := s.RecordDisconnect(ctx, user, link.ID, link.ItemID, at(time.Hour))
			return changed, err
		}},
		{"remove", func(user *commonpb.UserId, link *bankplaid.BankLink) (bool, error) {
			return s.RemoveLink(ctx, user, link.ID, link.ItemID)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			user := model.MustGenerateUserID()
			_, completed := mustLink(t, s, user, newInstitutionID(), base)
			var (
				fs      []func()
				changed [n]bool
				errs    [n]error
			)
			for i := range n {
				fs = append(fs, func() { changed[i], errs[i] = tc.change(user, completed.Link) })
			}
			together(fs...)
			for _, err := range errs {
				require.NoError(t, err)
			}
			require.Equal(t, 1, len(slices.DeleteFunc(changed[:], func(c bool) bool { return !c })))
		})
	}
}

func testStore_RecordDisconnect(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c, completed := mustLink(t, s, user, newInstitutionID(), base)
	want := completed.Link.Clone()
	// The last one announced counts, later or sooner, and nothing else of the
	// link changes. The same one again writes nothing, and changes nothing.
	announced := at(7 * 24 * time.Hour)
	for _, announced := range []time.Time{announced, announced.Add(time.Hour), announced.Add(-time.Hour)} {
		want.DisconnectsAt = &announced
		want.Version++
		for i := range 2 {
			got, changed, err := s.RecordDisconnect(ctx, user, want.ID, c.item, announced)
			require.NoError(t, err)
			require.Equal(t, i == 0, changed)
			requireLinkEqual(t, want, got)
			requireStoredLink(t, s, want)
		}
	}

	requireLinked(t, s, user, 1)
	requireRecentLinks(t, s, user, base)
}

func testStore_ClearDisconnect(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c, completed := mustLink(t, s, user, newInstitutionID(), base)

	// There is none to clear.
	got, changed, err := s.ClearDisconnect(ctx, user, completed.Link.ID, c.item)
	require.NoError(t, err)
	require.False(t, changed)
	requireLinkEqual(t, completed.Link, got)

	_, _, err = s.RecordDisconnect(ctx, user, completed.Link.ID, c.item, at(time.Hour))
	require.NoError(t, err)
	want := completed.Link.Clone()
	want.Version += 2
	for i := range 2 {
		got, changed, err = s.ClearDisconnect(ctx, user, completed.Link.ID, c.item)
		require.NoError(t, err)
		require.Equal(t, i == 0, changed)
		requireLinkEqual(t, want, got)
		requireStoredLink(t, s, want)
	}
}

// testStore_DisconnectOfAnotherConnection checks that what is announced of a
// connection is recorded and cleared only while the link runs on it.
func testStore_DisconnectOfAnotherConnection(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	institution := newInstitutionID()
	old, _ := mustLink(t, s, user, institution, base)
	c, completed := mustLink(t, s, user, institution, at(time.Minute))

	got, changed, err := s.RecordDisconnect(ctx, user, completed.Link.ID, old.item, at(time.Hour))
	require.NoError(t, err)
	require.False(t, changed)
	requireLinkEqual(t, completed.Link, got)
	requireStoredLink(t, s, completed.Link)

	announced, changed, err := s.RecordDisconnect(ctx, user, completed.Link.ID, c.item, at(time.Hour))
	require.NoError(t, err)
	require.True(t, changed)
	require.NotNil(t, announced.DisconnectsAt)
	got, changed, err = s.ClearDisconnect(ctx, user, completed.Link.ID, old.item)
	require.NoError(t, err)
	require.False(t, changed)
	requireLinkEqual(t, announced, got)
	requireStoredLink(t, s, announced)
}

func testStore_DisconnectThatDidNotHappen(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c, completed := mustLink(t, s, user, newInstitutionID(), base)
	announced := at(time.Hour)
	_, _, err := s.RecordDisconnect(ctx, user, completed.Link.ID, c.item, announced)
	require.NoError(t, err)
	read := func(read bankplaid.LinkRead) *bankplaid.BankLink {
		t.Helper()
		read.ItemID = c.item
		got, _, err := s.RecordRead(ctx, user, completed.Link.ID, &read)
		require.NoError(t, err)
		requireStoredLink(t, s, got)
		return got
	}

	requireTimePtr(t, &announced, read(bankplaid.LinkRead{StartedAt: announced}).DisconnectsAt)
	requireTimePtr(t, &announced, read(bankplaid.LinkRead{StartedAt: announced.Add(time.Second), Unreachable: true}).DisconnectsAt)
	requireTimePtr(t, &announced, read(bankplaid.LinkRead{
		StartedAt: announced.Add(time.Second),
		ItemError: &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLoginRequired},
	}).DisconnectsAt)
	require.Nil(t, read(bankplaid.LinkRead{StartedAt: announced.Add(2 * time.Second)}).DisconnectsAt)
}

// testStore_ConcurrentDisconnectAndRead checks that a read and an announcement
// that land at once both do, and that an announcement sent twice is recorded
// once.
func testStore_ConcurrentDisconnectAndRead(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	for range 8 {
		user := model.MustGenerateUserID()
		c, completed := mustLink(t, s, user, newInstitutionID(), base)
		errs := make([]error, 3)
		announce := func(i int) func() {
			return func() { _, _, errs[i] = s.RecordDisconnect(ctx, user, completed.Link.ID, c.item, at(time.Hour)) }
		}
		together(announce(0), announce(1), func() {
			_, _, errs[2] = s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(time.Minute)})
		})
		for _, err := range errs {
			require.NoError(t, err)
		}
		want := completed.Link.Clone()
		want.DisconnectsAt, want.ReadAt, want.Version = ptr(at(time.Hour)), at(time.Minute), 3
		requireStoredLink(t, s, want)
	}
}

func testStore_RemoveLink(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	c, completed := mustLink(t, s, user, newInstitutionID(), base)
	_, other := mustLink(t, s, user, newInstitutionID(), base)

	_, err := s.RemoveLink(ctx, user, completed.Link.ID, other.Link.ItemID)
	require.ErrorIs(t, err, bankplaid.ErrLinkChanged)
	requireLinked(t, s, user, 2)

	removed, err := s.RemoveLink(ctx, user, completed.Link.ID, c.item)
	require.NoError(t, err)
	require.True(t, removed)
	_, err = s.GetLink(ctx, user, completed.Link.ID)
	require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
	requireNoConnection(t, s, c.item)
	links := requireLinked(t, s, user, 1)
	requireLinkEqual(t, other.Link, links[0])
	// The attempt is still remembered, with the link it was given.
	attempt, err := s.GetAttempt(ctx, user, c.key)
	require.NoError(t, err)
	require.Equal(t, completed.Link.ID, attempt.LinkID)

	removed, err = s.RemoveLink(ctx, user, completed.Link.ID, c.item)
	require.NoError(t, err)
	require.False(t, removed)
	requireLinked(t, s, user, 1)
}

func testStore_RemoveMakesRoom(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	links := mustLinkNew(t, s, user, bankplaid.MaxBankLinks, base)

	c := mustClaim(t, s, user, at(time.Minute))
	completion := c.completion(newInstitutionID(), at(time.Minute))
	_, err := s.CompleteLink(ctx, completion, at(time.Minute))
	require.ErrorIs(t, err, bankplaid.ErrLimitReached)

	removed, err := s.RemoveLink(ctx, user, links[0].ID, links[0].ItemID)
	require.NoError(t, err)
	require.True(t, removed)
	_, err = s.CompleteLink(ctx, completion, at(time.Minute))
	require.NoError(t, err)
	requireLinked(t, s, user, bankplaid.MaxBankLinks)
}

func testStore_RemoveAfterCarryOver(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	institution := newInstitutionID()
	old, _ := mustLink(t, s, user, institution, base)
	_, completed := mustLink(t, s, user, institution, at(time.Minute))

	_, err := s.RemoveLink(ctx, user, completed.Link.ID, old.item)
	require.ErrorIs(t, err, bankplaid.ErrLinkChanged)
	requireStoredLink(t, s, completed.Link)
	requireLinked(t, s, user, 1)
	requireState(t, s, old.item, bankplaid.ConnectionRemoving)
}

func testStore_ConcurrentRemoves(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	links := mustLinkNew(t, s, user, 2, base)

	const n = 8
	var (
		fs      []func()
		removed [n]bool
		errs    [n]error
	)
	for i := range n {
		fs = append(fs, func() { removed[i], errs[i] = s.RemoveLink(ctx, user, links[0].ID, links[0].ItemID) })
	}
	together(fs...)
	var won int
	for i := range n {
		require.NoError(t, errs[i])
		if removed[i] {
			won++
		}
	}
	require.Equal(t, 1, won)
	left := requireLinked(t, s, user, 1)
	requireLinkEqual(t, links[1], left[0])
	requireNoConnection(t, s, links[0].ItemID)
}

func testStore_ConcurrentRemoveAndCarryOver(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()

	for range 8 {
		user := model.MustGenerateUserID()
		institution := newInstitutionID()
		old, first := mustLink(t, s, user, institution, base)
		c := mustClaim(t, s, user, at(time.Minute))
		var (
			completed              *bankplaid.CompletedLink
			removed                bool
			completeErr, removeErr error
		)
		completion := c.completion(institution, at(time.Minute))
		together(
			func() { completed, completeErr = s.CompleteLink(ctx, completion, at(time.Minute)) },
			func() { removed, removeErr = s.RemoveLink(ctx, user, first.Link.ID, old.item) },
		)
		require.NoError(t, completeErr)
		links := requireLinked(t, s, user, 1)
		requireLinkEqual(t, completed.Link, links[0])
		require.Equal(t, c.item, links[0].ItemID)
		if removeErr != nil {
			// Carried over first, so the link works and stays.
			require.ErrorIs(t, removeErr, bankplaid.ErrLinkChanged)
			require.Equal(t, first.Link.ID, completed.Link.ID)
			require.Equal(t, old.item, completed.Replaced.ItemID)
			requireState(t, s, old.item, bankplaid.ConnectionRemoving)
			continue
		}
		// Removed first, so the bank was linked anew.
		require.True(t, removed)
		require.NotEqual(t, first.Link.ID, completed.Link.ID)
		require.Nil(t, completed.Replaced)
		requireNoConnection(t, s, old.item)
	}
}

func testStore_ConcurrentRemoveAndRead(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()

	for range 8 {
		user := model.MustGenerateUserID()
		c, completed := mustLink(t, s, user, newInstitutionID(), base)
		var (
			removed            bool
			removeErr, readErr error
		)
		together(
			func() { removed, removeErr = s.RemoveLink(ctx, user, completed.Link.ID, c.item) },
			func() {
				_, _, readErr = s.RecordRead(ctx, user, completed.Link.ID, &bankplaid.LinkRead{ItemID: c.item, StartedAt: at(time.Minute)})
			},
		)
		require.NoError(t, removeErr)
		require.True(t, removed)
		if readErr != nil {
			require.ErrorIs(t, readErr, bankplaid.ErrLinkNotFound)
		}
		requireLinked(t, s, user, 0)
	}
}

func testStore_LinkAgainAfterRemoval(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	institution := newInstitutionID()
	c, first := mustLink(t, s, user, institution, base, newAccount("persistent"))
	_, err := s.RemoveLink(ctx, user, first.Link.ID, c.item)
	require.NoError(t, err)

	_, second := mustLink(t, s, user, institution, at(time.Hour), newAccount("persistent"))
	require.Nil(t, second.Replaced)
	require.NotEqual(t, first.Link.ID, second.Link.ID)
	require.NotEqual(t, first.Link.Accounts[0].ID, second.Link.Accounts[0].ID)
	requireTime(t, at(time.Hour), second.Link.LinkedAt)
	requireLinked(t, s, user, 1)

	// The first link is not found under the second.
	_, err = s.GetLink(ctx, user, first.Link.ID)
	require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
	removed, err := s.RemoveLink(ctx, user, first.Link.ID, c.item)
	require.NoError(t, err)
	require.False(t, removed)
	requireStoredLink(t, s, second.Link)
}

func testStore_DeleteConnection(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	pending := mustClaim(t, s, user, base)
	require.ErrorIs(t, s.DeleteConnection(ctx, pending.item), bankplaid.ErrConnectionInUse)
	requireState(t, s, pending.item, bankplaid.ConnectionPending)

	linked, _ := mustLink(t, s, user, newInstitutionID(), base)
	require.ErrorIs(t, s.DeleteConnection(ctx, linked.item), bankplaid.ErrConnectionInUse)
	requireState(t, s, linked.item, bankplaid.ConnectionLinked)

	_, err := s.RefuseAttempt(ctx, user, pending.key, bankplaid.AnswerDenied, base)
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, s.DeleteConnection(ctx, pending.item))
		requireNoConnection(t, s, pending.item)
	}
	requireLinked(t, s, user, 1)
}

func testStore_CleanupListing(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	institution := newInstitutionID()

	// One replaced, one refused and one left pending, each due at its own time,
	// and made in another order than they are due.
	pending := mustClaim(t, s, user, at(-bankplaid.PendingCleanupDelay))
	refused := mustClaim(t, s, user, at(-2*time.Hour))
	replaced, _ := mustLink(t, s, user, institution, at(-3*time.Hour))
	linked, _ := mustLink(t, s, user, institution, at(-time.Hour))
	_, err := s.RefuseAttempt(ctx, user, refused.key, bankplaid.AnswerDenied, at(-2*time.Hour))
	require.NoError(t, err)

	requireListed(t, s, base, 10, refused.item, replaced.item, pending.item)
	requireListed(t, s, base, 3, refused.item, replaced.item, pending.item)
	requireListed(t, s, base, 2, refused.item, replaced.item)
	requireListed(t, s, base, 0)
	requireListed(t, s, at(-time.Nanosecond), 10, refused.item, replaced.item)
	requireListed(t, s, at(-time.Hour), 10, refused.item, replaced.item)
	requireListed(t, s, at(-2*time.Hour), 10, refused.item)
	requireListed(t, s, at(-3*time.Hour), 10)
	// However late it is, the connection a link runs on is not listed.
	requireListed(t, s, at(365*24*time.Hour), 10, refused.item, replaced.item, pending.item)
	requireState(t, s, linked.item, bankplaid.ConnectionLinked)

	// What is listed is the whole connection.
	due, err := s.GetConnectionsDueForCleanup(ctx, base, 10)
	require.NoError(t, err)
	require.Len(t, due, 3)
	for _, connection := range due {
		requireStoredConnection(t, s, connection)
	}

	require.NoError(t, s.DeleteConnection(ctx, refused.item))
	_, err = s.CompleteLink(ctx, pending.completion(newInstitutionID(), base), base)
	require.NoError(t, err)
	requireListed(t, s, base, 10, replaced.item)
}

// testStore_ClaimForCleanup checks that a connection due is put off, and that
// nothing else about it changes: it can still be linked, refused or deleted as
// before.
func testStore_ClaimForCleanup(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	claim := func(itemID string, asOf, until time.Time) *bankplaid.Connection {
		t.Helper()
		before, err := s.GetConnection(ctx, itemID)
		require.NoError(t, err)
		before.CleanupDueAt = &until
		connection, err := s.ClaimForCleanup(ctx, itemID, asOf, until)
		require.NoError(t, err)
		requireConnectionEqual(t, before, connection)
		requireStoredConnection(t, s, before)
		return connection
	}
	refuse := func(itemID string, asOf time.Time) {
		t.Helper()
		before, beforeErr := s.GetConnection(ctx, itemID)
		_, err := s.ClaimForCleanup(ctx, itemID, asOf, asOf.Add(time.Hour))
		require.ErrorIs(t, err, bankplaid.ErrNotDueForCleanup)
		after, afterErr := s.GetConnection(ctx, itemID)
		require.Equal(t, beforeErr, afterErr)
		if beforeErr == nil {
			requireConnectionEqual(t, before, after)
		}
	}

	// One being removed, due at base.
	removing := mustClaim(t, s, user, at(-time.Hour))
	_, err := s.RefuseAttempt(ctx, user, removing.key, bankplaid.AnswerDenied, base)
	require.NoError(t, err)
	refuse(removing.item, at(-time.Nanosecond))
	claim(removing.item, base, at(time.Hour))
	requireState(t, s, removing.item, bankplaid.ConnectionRemoving)
	refuse(removing.item, base)
	refuse(removing.item, at(time.Hour-time.Nanosecond))
	requireListed(t, s, at(time.Hour-time.Nanosecond), 10)
	requireListed(t, s, at(time.Hour), 10, removing.item)
	claim(removing.item, at(2*time.Hour), at(3*time.Hour))
	require.NoError(t, s.DeleteConnection(ctx, removing.item))
	refuse(removing.item, at(24*time.Hour))
	requireNoConnection(t, s, removing.item)

	// Two pending, of which one is then linked and the other refused.
	toLink := mustClaim(t, s, user, at(-bankplaid.PendingCleanupDelay))
	toRefuse := mustClaim(t, s, user, at(-bankplaid.PendingCleanupDelay))
	for _, c := range []claimed{toLink, toRefuse} {
		refuse(c.item, at(-time.Nanosecond))
		claim(c.item, base, at(time.Hour))
		requireState(t, s, c.item, bankplaid.ConnectionPending)
	}
	_, err = s.CompleteLink(ctx, toLink.completion(newInstitutionID(), base), base)
	require.NoError(t, err)
	requireLinked(t, s, user, 1)
	refused, err := s.RefuseAttempt(ctx, user, toRefuse.key, bankplaid.AnswerInvalidPublicToken, base)
	require.NoError(t, err)
	requireConnectionEqual(t, toRefuse.removing(at(-bankplaid.PendingCleanupDelay), base), refused.Removing)
	requireListed(t, s, base, 10, toRefuse.item)

	// One a link runs on is never due, nor is one that does not exist.
	refuse(toLink.item, at(365*24*time.Hour))
	requireState(t, s, toLink.item, bankplaid.ConnectionLinked)
	for _, itemID := range []string{newItemID(), ""} {
		refuse(itemID, at(365*24*time.Hour))
		requireNoConnection(t, s, itemID)
	}
}

func testStore_ClaimForCleanupAtOnce(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	for range 10 {
		c := mustClaim(t, s, user, at(-bankplaid.PendingCleanupDelay))
		errs := make([]error, 5)
		var fs []func()
		for i := range errs {
			fs = append(fs, func() { _, errs[i] = s.ClaimForCleanup(ctx, c.item, base, at(time.Hour)) })
		}
		together(fs...)
		got := 0
		for _, err := range errs {
			if err == nil {
				got++
				continue
			}
			require.ErrorIs(t, err, bankplaid.ErrNotDueForCleanup)
		}
		require.Equal(t, 1, got)
	}
}

func testStore_UsersAreIsolated(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	a, b := model.MustGenerateUserID(), model.MustGenerateUserID()
	institution := newInstitutionID()

	ca, ofA := mustLink(t, s, a, institution, base)
	_, ofB := mustLink(t, s, b, institution, at(time.Minute))
	require.Nil(t, ofB.Replaced)
	require.NotEqual(t, ofA.Link.ID, ofB.Link.ID)
	requireLinkEqual(t, ofA.Link, requireLinked(t, s, a, 1)[0])
	requireLinkEqual(t, ofB.Link, requireLinked(t, s, b, 1)[0])
	requireRecentLinks(t, s, a, base)
	requireRecentLinks(t, s, b, at(time.Minute))

	// Nothing of a's is b's to read or change.
	_, err := s.GetLink(ctx, b, ofA.Link.ID)
	require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
	_, err = s.GetAttempt(ctx, b, ca.key)
	require.ErrorIs(t, err, bankplaid.ErrAttemptNotFound)
	_, _, err = s.RecordRead(ctx, b, ofA.Link.ID, &bankplaid.LinkRead{ItemID: ca.item, StartedAt: at(time.Hour)})
	require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
	_, _, err = s.RecordDisconnect(ctx, b, ofA.Link.ID, ca.item, at(time.Hour))
	require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
	removed, err := s.RemoveLink(ctx, b, ofA.Link.ID, ca.item)
	require.NoError(t, err)
	require.False(t, removed)
	pending := mustClaim(t, s, a, base)
	_, err = s.RefuseAttempt(ctx, b, pending.key, bankplaid.AnswerDenied, base)
	require.NoError(t, err)
	requireState(t, s, pending.item, bankplaid.ConnectionPending)
	stolen := pending.completion(newInstitutionID(), base)
	stolen.UserID = model.MustGenerateUserID()
	_, err = s.CompleteLink(ctx, stolen, base)
	require.ErrorIs(t, err, bankplaid.ErrAttemptNotFound)
	requireStoredLink(t, s, ofA.Link)

	removed, err = s.RemoveLink(ctx, a, ofA.Link.ID, ca.item)
	require.NoError(t, err)
	require.True(t, removed)
	requireLinked(t, s, a, 0)
	requireLinkEqual(t, ofB.Link, requireLinked(t, s, b, 1)[0])
}

func testStore_ReturnsCopies(t *testing.T, s bankplaid.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	institution := newInstitutionID()
	copyOf := func(u *commonpb.UserId) *commonpb.UserId { return &commonpb.UserId{Value: slices.Clone(u.Value)} }

	// Each scribble changes everything in a record that a copy would share.
	scribbleConnection := func(c *bankplaid.Connection) {
		c.UserID.Value[0] ^= 0xff
		c.AccessToken[0] ^= 0xff
		c.State = "scribbled"
		if c.ItemCreatedAt != nil {
			*c.ItemCreatedAt = time.Time{}
		}
		if c.CleanupDueAt != nil {
			*c.CleanupDueAt = time.Time{}
		}
	}
	scribbleAttempt := func(a *bankplaid.Attempt) {
		a.UserID.Value[0] ^= 0xff
		a.Answer = "scribbled"
	}
	scribbleLink := func(l *bankplaid.BankLink) {
		l.UserID.Value[0] ^= 0xff
		l.InstitutionName = "scribbled"
		l.Accounts[0].Name = "scribbled"
		if l.ItemError != nil {
			l.ItemError.ErrorCode = "scribbled"
		}
		if l.ConsentExpiresAt != nil {
			*l.ConsentExpiresAt = time.Time{}
		}
		if l.DisconnectsAt != nil {
			*l.DisconnectsAt = time.Time{}
		}
	}

	// Claiming: the claim given, what it returns, and what is read back.
	c := newClaim(user)
	claim := &bankplaid.ConnectionClaim{UserID: copyOf(user), Attempt: c.key, ItemID: c.item, AccessToken: slices.Clone(c.token)}
	connection, err := s.ClaimConnection(ctx, claim, base)
	require.NoError(t, err)
	want := connection.Clone()
	claim.UserID.Value[0] ^= 0xff
	claim.AccessToken[0] ^= 0xff
	requireConnectionEqual(t, want, connection)
	scribbleConnection(connection)
	connection, err = s.ClaimConnection(ctx, c.claim(), base)
	require.NoError(t, err)
	requireConnectionEqual(t, want, connection)
	scribbleConnection(connection)
	connection, err = s.GetConnection(ctx, c.item)
	require.NoError(t, err)
	scribbleConnection(connection)
	requireStoredConnection(t, s, want)
	attempt, err := s.GetAttempt(ctx, user, c.key)
	require.NoError(t, err)
	scribbleAttempt(attempt)
	attempt, err = s.GetAttempt(ctx, user, c.key)
	require.NoError(t, err)
	require.Equal(t, bankplaid.AnswerNone, attempt.Answer)

	// Completing: the completion given, and the link returned.
	consent, itemCreatedAt := at(time.Hour), at(-time.Hour)
	completion := c.completion(institution, base)
	completion.UserID = copyOf(user)
	completion.ConsentExpiresAt = &consent
	completion.ItemCreatedAt = &itemCreatedAt
	completed, err := s.CompleteLink(ctx, completion, base)
	require.NoError(t, err)
	wantLink := completed.Link.Clone()
	completion.UserID.Value[0] ^= 0xff
	completion.Accounts[0].Name = "scribbled"
	consent, itemCreatedAt = time.Time{}, time.Time{}
	requireLinkEqual(t, wantLink, completed.Link)
	scribbleLink(completed.Link)
	requireStoredLink(t, s, wantLink)

	// Recording a read, and reading links.
	consent = at(2 * time.Hour)
	itemError := &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLocked}
	link, _, err := s.RecordRead(ctx, user, wantLink.ID, &bankplaid.LinkRead{
		ItemID: c.item, StartedAt: at(time.Minute), ItemError: itemError, ConsentExpiresAt: &consent,
	})
	require.NoError(t, err)
	wantLink = link.Clone()
	itemError.ErrorCode = "scribbled"
	consent = time.Time{}
	requireLinkEqual(t, wantLink, link)
	scribbleLink(link)

	// An announced disconnect.
	link, _, err = s.RecordDisconnect(ctx, user, wantLink.ID, c.item, at(3*time.Hour))
	require.NoError(t, err)
	wantLink = link.Clone()
	scribbleLink(link)
	requireStoredLink(t, s, wantLink)

	links, err := s.GetLinks(ctx, user)
	require.NoError(t, err)
	scribbleLink(links[0])
	link, err = s.GetLink(ctx, user, wantLink.ID)
	require.NoError(t, err)
	scribbleLink(link)
	requireStoredLink(t, s, wantLink)

	usage, err := s.GetUsage(ctx, user)
	require.NoError(t, err)
	usage.LinkCount, usage.RecentLinks[0] = 0, time.Time{}
	requireLinked(t, s, user, 1)
	requireRecentLinks(t, s, user, base)

	// What is replaced, what is listed, and a refusal.
	_, again := mustLink(t, s, user, institution, at(2*time.Minute))
	want = again.Replaced.Clone()
	requireTimePtr(t, ptr(at(-time.Hour)), want.ItemCreatedAt)
	scribbleConnection(again.Replaced)
	requireStoredConnection(t, s, want)
	require.Eventually(t, func() bool {
		due, err := s.GetConnectionsDueForCleanup(ctx, at(2*time.Minute), 1)
		if err != nil || len(due) == 0 {
			return false
		}
		scribbleConnection(due[0])
		return true
	}, listedTimeout, listedInterval)
	requireStoredConnection(t, s, want)
	taken, err := s.ClaimForCleanup(ctx, want.ItemID, at(2*time.Minute), at(time.Hour))
	require.NoError(t, err)
	want = taken.Clone()
	scribbleConnection(taken)
	requireStoredConnection(t, s, want)
	refusedUser := copyOf(user)
	refused, err := s.RefuseAttempt(ctx, refusedUser, newKey(), bankplaid.AnswerDenied, base)
	require.NoError(t, err)
	wantAttempt := refused.Attempt.Clone()
	refusedUser.Value[0] ^= 0xff
	requireAttemptEqual(t, wantAttempt, refused.Attempt)
	scribbleAttempt(refused.Attempt)
	requireStoredAttempt(t, s, wantAttempt)
	repeated, err := s.RefuseAttempt(ctx, user, wantAttempt.Key, bankplaid.AnswerDenied, base)
	require.NoError(t, err)
	scribbleAttempt(repeated.Attempt)
	requireStoredAttempt(t, s, wantAttempt)
	pending := mustClaim(t, s, user, base)
	refused, err = s.RefuseAttempt(ctx, user, pending.key, bankplaid.AnswerDenied, base)
	require.NoError(t, err)
	scribbleConnection(refused.Removing)
	requireStoredConnection(t, s, pending.removing(base, base))

	// A connection recorded for a conflict.
	conflicted := newClaim(user)
	conflicted.key = pending.key
	claim = &bankplaid.ConnectionClaim{UserID: copyOf(user), Attempt: conflicted.key, ItemID: conflicted.item, AccessToken: slices.Clone(conflicted.token)}
	_, err = s.ClaimConnection(ctx, claim, base)
	require.ErrorIs(t, err, bankplaid.ErrAttemptConflict)
	claim.UserID.Value[0] ^= 0xff
	claim.AccessToken[0] ^= 0xff
	requireStoredConnection(t, s, conflicted.removing(base, base))
}
