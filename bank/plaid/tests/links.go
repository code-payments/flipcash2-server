package tests

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"google.golang.org/protobuf/proto"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/account"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/plaid"
	"github.com/code-payments/flipcash2-server/plaid/plaidtest"
)

// RunLinksTests runs the shared test suite of Links, as other services use
// them, over accounts, store and tokens, each test against fresh fakes of Plaid
// and Coinbase. Links are tested as the Bank server is built on them, since
// banks are linked through it. teardown resets the store, and is called after
// each test that has used it.
func RunLinksTests(t *testing.T, accounts account.Store, store bankplaid.Store, tokens bankplaid.TokenCipher, teardown func()) {
	deps := serverDeps{accounts: accounts, store: store, tokens: tokens, teardown: teardown}
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, deps serverDeps)
	}{
		{"GetLinks", testLinks_GetLinks},
		{"GetAccount", testLinks_GetAccount},
		{"ReadLink", testLinks_ReadLink},

		{"ProcessorToken", testLinks_ProcessorToken},
		{"ProcessorTokenErrorCodes", testLinks_ProcessorTokenErrorCodes},
		{"ProcessorTokenReadAgain", testLinks_ProcessorTokenReadAgain},
		{"ProcessorTokenAtPlaid", testLinks_ProcessorTokenAtPlaid},
		{"ProcessorTokenLinkedAgain", testLinks_ProcessorTokenLinkedAgain},
		{"ProcessorTokenOvertaken", testLinks_ProcessorTokenOvertaken},

		{"Observed", testLinks_Observed},
		{"NotObserved", testLinks_NotObserved},
		{"NoObserver", testLinks_NoObserver},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.run(t, deps)
		})
	}
}

// linkChange is what a LinkObserver was told once.
type linkChange struct {
	userID string // the raw bytes
	linkID bankplaid.LinkID
}

// recordedChanges is a LinkObserver that keeps what it is told.
type recordedChanges struct {
	mu   sync.Mutex
	told []linkChange
}

func (r *recordedChanges) LinkChanged(ctx context.Context, userID *commonpb.UserId, linkID bankplaid.LinkID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.told = append(r.told, linkChange{userID: string(userID.GetValue()), linkID: linkID})
}

// take returns what it was told since it was last asked, and forgets it.
func (r *recordedChanges) take() []linkChange {
	r.mu.Lock()
	defer r.mu.Unlock()
	told := r.told
	r.told = nil
	return told
}

// requireOnce requires it to have been told of one change since it was last
// asked: to the user's link with the ID.
func (r *recordedChanges) requireOnce(t *testing.T, u testUser, id *bankplaidpb.BankLinkId) {
	t.Helper()
	require.Equal(t, []linkChange{{userID: string(u.id.Value), linkID: bankplaid.LinkID(id.Value)}}, r.take())
}

// requireNone requires it to have been told of nothing since it was last asked.
func (r *recordedChanges) requireNone(t *testing.T) {
	t.Helper()
	require.Empty(t, r.take())
}

// observe has the links tell a recorder of each change from now on.
func (e *serverEnv) observe() *recordedChanges {
	r := &recordedChanges{}
	e.links.SetObserver(r)
	return r
}

// readLink has Links read one of a user's links, as a payout service does.
func (e *serverEnv) readLink(u testUser, id *bankplaidpb.BankLinkId) (*bankplaid.BankLink, error) {
	return e.links.ReadLink(e.ctx, u.id, bankplaid.LinkID(id.Value))
}

// testLinks_GetLinks checks that a user's links are got as Flipcash holds them,
// in the order they are listed, with no call to Plaid however old they are.
func testLinks_GetLinks(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	links, err := env.links.GetLinks(env.ctx, u.id)
	require.NoError(t, err)
	require.Empty(t, links)

	banks := env.linkBanks(u, 3)
	other := env.newUser()
	env.linkBank(other, plaidtest.ItemSpec{InstitutionID: env.newBank()})
	env.clock.Advance(time.Hour)
	env.plaid.AddAccount(banks[0].itemID, plaidtest.AccountSpec{Subtype: plaid.AccountSubtypeSavings})
	env.plaid.SetItemError(banks[1].itemID, plaid.CodeItemLoginRequired)
	reads, decrypts := env.count("GetAccounts"), env.count("Decrypt")

	stored, err := env.store.GetLinks(env.ctx, u.id)
	require.NoError(t, err)
	links, err = env.links.GetLinks(env.ctx, u.id)
	require.NoError(t, err)
	require.Len(t, links, len(banks))
	for i, link := range links {
		requireLinkEqual(t, stored[i], link)
		require.Equal(t, banks[i].link.Id.Value, link.ID[:])
		require.Len(t, link.Accounts, 1)
		require.Nil(t, link.ItemError)
	}
	require.Equal(t, reads, env.count("GetAccounts"))
	require.Equal(t, decrypts, env.count("Decrypt"))

	// Once read, they are got as read, in the same order as listed.
	listed := env.mustList(u)
	links, err = env.links.GetLinks(env.ctx, u.id)
	require.NoError(t, err)
	require.Len(t, links, len(listed))
	for i, link := range links {
		require.Equal(t, listed[i].Id.Value, link.ID[:])
	}
	require.Len(t, links[0].Accounts, 2)
	require.Equal(t, plaid.CodeItemLoginRequired, links[1].ItemError.ErrorCode)

	env.failNext("GetLinks")
	_, err = env.links.GetLinks(env.ctx, u.id)
	require.ErrorIs(t, err, errInjected)
}

// testLinks_GetAccount checks that an account and its link are got as Flipcash
// holds them, only by their user and with no call to Plaid, and that the
// account's messages are built as the Bank service shows them.
func testLinks_GetAccount(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
	bank := env.linkBank(u, plaidtest.ItemSpec{
		InstitutionID: env.newBank(),
		Accounts:      []plaidtest.AccountSpec{{}, {Subtype: plaid.AccountSubtypeSavings}},
	})
	other := env.newUser()
	theirs := env.linkBank(other, plaidtest.ItemSpec{InstitutionID: env.newBank()})
	env.clock.Advance(time.Hour)
	reads, decrypts := env.count("GetAccounts"), env.count("Decrypt")

	for _, want := range bank.link.Accounts {
		link, account, err := env.links.GetAccount(env.ctx, u.id, bankplaid.AccountID(want.Id.Value))
		require.NoError(t, err)
		require.Equal(t, want.Id.Value, account.ID[:])
		require.Contains(t, link.Accounts, account)
		requireProtoEqual(t, bank.link.Id, bankplaid.LinkIDProto(link.ID))
		requireProtoEqual(t, bank.link.Institution, bankplaid.InstitutionProto(link))
		requireProtoEqual(t, want, bankplaid.AccountProto(account))
	}

	unknown := bankplaid.NewAccountID()
	for _, tc := range []struct {
		user testUser
		id   []byte
	}{
		{u, unknown[:]},
		{u, theirs.link.Accounts[0].Id.Value},
		{other, bank.link.Accounts[0].Id.Value},
	} {
		link, account, err := env.links.GetAccount(env.ctx, tc.user.id, bankplaid.AccountID(tc.id))
		require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
		require.Nil(t, link)
		require.Nil(t, account)
	}
	require.Equal(t, reads, env.count("GetAccounts"))
	require.Equal(t, decrypts, env.count("Decrypt"))

	env.failNext("GetLinks")
	_, _, err := env.links.GetAccount(env.ctx, u.id, bankplaid.AccountID(bank.link.Accounts[0].Id.Value))
	require.ErrorIs(t, err, errInjected)
	require.NotErrorIs(t, err, bankplaid.ErrAccountNotFound)

	env.mustRemove(u, bank.link.Id)
	_, _, err = env.links.GetAccount(env.ctx, u.id, bankplaid.AccountID(bank.link.Accounts[0].Id.Value))
	require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
}

// testLinks_ReadLink checks that a link is read from Plaid at once however
// fresh, and recorded as any read is: a problem, no answer, and a link gone.
func testLinks_ReadLink(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
	// Each read decrypts the token once, whatever comes of it.
	read := env.count("Decrypt")
	// readLink reads the link, which is to be there, and checks that it was
	// read once.
	readLink := func() *bankplaid.BankLink {
		t.Helper()
		link, err := env.readLink(u, bank.link.Id)
		require.NoError(t, err)
		read++
		require.Equal(t, read, env.count("Decrypt"))
		requireLinkEqual(t, env.storedLink(u), link)
		return link
	}

	// Fresh, and read all the same.
	requireTime(t, env.clock.Now(), env.storedLink(u).ReadAt)
	link := readLink()
	requireProtoEqual(t, bank.link, env.mustListOne(u))
	env.plaid.AddAccount(bank.itemID, plaidtest.AccountSpec{Subtype: plaid.AccountSubtypeSavings})
	link = readLink()
	require.Len(t, link.Accounts, 2)
	added := env.mustListOne(u)
	require.Len(t, added.Accounts, 2)

	// A problem is recorded, and shown without another read.
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	link = readLink()
	require.Equal(t, plaid.CodeItemLoginRequired, link.ItemError.ErrorCode)
	requireProtoEqual(t, withAction(added, bankplaidpb.BankLink_RECONNECT), env.mustListOne(u))
	require.Equal(t, read, env.count("Decrypt"))
	env.plaid.ClearItemError(bank.itemID)
	require.Nil(t, readLink().ItemError)

	// No answer is no error, and TRY_LATER, with what the link held.
	for _, fail := range []func(){
		func() { env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError) },
		func() { env.failNext("Decrypt") },
	} {
		fail()
		link = readLink()
		require.True(t, link.Unreachable)
		require.Len(t, link.Accounts, 2)
		require.False(t, readLink().Unreachable)
	}
	require.Len(t, env.logs.FilterMessageSnippet("Got no answer from plaid").FilterLevelExact(zapcore.WarnLevel).All(), 2)

	// A link that is not the user's is not found, and Plaid is not asked.
	other := env.newUser()
	unknown := bankplaid.NewLinkID()
	for _, tc := range []struct {
		user testUser
		id   *bankplaidpb.BankLinkId
	}{
		{u, &bankplaidpb.BankLinkId{Value: unknown[:]}},
		{other, bank.link.Id},
	} {
		link, err := env.readLink(tc.user, tc.id)
		require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
		require.Nil(t, link)
	}
	require.Equal(t, read, env.count("Decrypt"))

	// A store that fails is no link not found.
	for _, method := range []string{"GetLink", "GetConnection", "RecordRead"} {
		env.failNext(method)
		_, err := env.readLink(u, bank.link.Id)
		require.ErrorIs(t, err, errInjected, method)
		require.NotErrorIs(t, err, bankplaid.ErrLinkNotFound, method)
	}
	env.requireHooksUsed()
	read = env.count("Decrypt")

	// One gone at Plaid is removed, and is not found from then on.
	env.plaid.RemoveItem(bank.itemID)
	link, err := env.readLink(u, bank.link.Id)
	require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
	require.Nil(t, link)
	requireLinked(t, env.store, u.id, 0)
	requireNoConnection(t, env.store, bank.itemID)
	_, err = env.readLink(u, bank.link.Id)
	require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
	require.Equal(t, read+1, env.count("Decrypt"))
}

// requireSaysNothing requires err to be a failure that says nothing about the
// account: none of the three a payout service answers the user with.
func requireSaysNothing(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	for _, learned := range []error{bankplaid.ErrAccountNotFound, bankplaid.ErrLinkNeedsAction, bankplaid.ErrAccountRefused} {
		require.NotErrorIs(t, err, learned)
	}
}

// withAction is link with another next action.
func withAction(link *bankplaidpb.BankLink, action bankplaidpb.BankLink_NextAction) *bankplaidpb.BankLink {
	out := proto.Clone(link).(*bankplaidpb.BankLink)
	out.NextAction = action
	return out
}

// testLinks_ProcessorToken checks that a processor token is made for the
// account asked for, on the connection its link runs on, and that making one
// reads and records nothing.
func testLinks_ProcessorToken(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{Accounts: []plaidtest.AccountSpec{{}, {Subtype: plaid.AccountSubtypeSavings}}})
	require.Len(t, bank.link.Accounts, 2)
	plaidIDs := env.plaid.AccountIDs(bank.itemID)
	env.clock.Advance(time.Hour)
	version, read := env.storedLink(u).Version, env.count("GetAccounts")

	var made []plaidtest.ProcessorToken
	for i, account := range bank.link.Accounts {
		token, err := env.processorToken(u, account.Id)
		require.NoError(t, err)
		require.True(t, strings.HasPrefix(token.Token, tokenPrefixes[3]), "a token of another shape than the log check looks for")
		require.Equal(t, bankplaid.ProcessorToken{
			Token:          token.Token,
			LinkID:         bankplaid.LinkID(bank.link.Id.Value),
			ItemID:         bank.itemID,
			PlaidAccountID: plaidIDs[i],
		}, *token)
		made = append(made, plaidtest.ProcessorToken{Token: token.Token, ItemID: bank.itemID, AccountID: plaidIDs[i], Processor: testProcessor})

		again, err := env.processorToken(u, account.Id)
		require.NoError(t, err)
		require.Equal(t, token, again)
	}
	require.ElementsMatch(t, made, env.plaid.ProcessorTokens(bank.itemID))
	require.Equal(t, read, env.count("GetAccounts"))
	require.Equal(t, version, env.storedLink(u).Version)

	// An account that is no one's, or another user's, is not found, and Plaid
	// is not asked.
	other := env.newUser()
	theirs := env.linkBank(other, plaidtest.ItemSpec{InstitutionID: env.newBank()})
	asked := env.count("CreateProcessorToken")
	unknown := bankplaid.NewAccountID()
	for _, tc := range []struct {
		user testUser
		id   *bankplaidpb.BankAccountId
	}{
		{u, &bankplaidpb.BankAccountId{Value: unknown[:]}},
		{u, theirs.link.Accounts[0].Id},
		{other, bank.link.Accounts[0].Id},
	} {
		token, err := env.processorToken(tc.user, tc.id)
		require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
		require.Nil(t, token)
	}
	require.Equal(t, asked, env.count("CreateProcessorToken"))
	_, err := env.processorToken(other, theirs.link.Accounts[0].Id)
	require.NoError(t, err)

	// A store or a cipher that fails says nothing about the account, and
	// changes nothing.
	for _, method := range []string{"GetLinks", "GetConnection", "Decrypt"} {
		env.failNext(method)
		_, err := env.processorToken(u, bank.link.Accounts[0].Id)
		require.ErrorIs(t, err, errInjected, method)
		requireSaysNothing(t, err)
	}
	env.beforeNext("Decrypt", func(context.Context) error { return bankplaid.ErrTokenUnreadable })
	_, err = env.processorToken(u, bank.link.Accounts[0].Id)
	require.ErrorIs(t, err, bankplaid.ErrTokenUnreadable)
	requireSaysNothing(t, err)
	env.requireHooksUsed()
	stored := env.storedLink(u)
	require.Equal(t, version, stored.Version)
	require.False(t, stored.Unreachable)

	// One the user removed is not found.
	env.mustRemove(u, bank.link.Id)
	_, err = env.processorToken(u, bank.link.Accounts[0].Id)
	require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
}

// testLinks_ProcessorTokenErrorCodes fails the making of a processor token
// with each of Plaid's error codes the fake knows, and checks what is returned
// and what the link shows after: a problem with the link or its bank is
// recorded on it, and what says nothing about either changes nothing, TRY_LATER
// included. What a refused account is read again for is
// testLinks_ProcessorTokenReadAgain's.
func testLinks_ProcessorTokenErrorCodes(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	for _, code := range plaidtest.ErrorCodes() {
		kind, ok := codeKinds[code]
		require.True(t, ok, "no expectation for %s", code)

		t.Run(code, func(t *testing.T) {
			env := shared.in(t)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
			// Not so long that a list would read the link again by now.
			env.clock.Advance(30 * time.Second)
			version, read := env.storedLink(u).Version, env.count("GetAccounts")

			env.plaid.FailNextOn(processorCreate, code)
			token, err := env.processorToken(u, bank.link.Accounts[0].Id)
			require.Nil(t, token)
			switch {
			case kind == codeGone:
				require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
				requireLinked(t, env.store, u.id, 0)
				requireNoConnection(t, env.store, bank.itemID)
				return

			case kind == codeNoAccounts, code == plaid.CodeInvalidAccountID:
				// Read again at once, and the account is still shared.
				require.ErrorIs(t, err, bankplaid.ErrAccountRefused)
				require.Equal(t, read+1, env.count("GetAccounts"))
				requireProtoEqual(t, bank.link, env.mustListOne(u))
				require.Equal(t, read+1, env.count("GetAccounts"))
				return

			case kind == codeSaysNothing:
				requireSaysNothing(t, err)
				require.True(t, plaid.IsCode(err, code), "%v", err)
				require.Equal(t, version, env.storedLink(u).Version)
				// Not TRY_LATER, which a list would read again at once.
				requireProtoEqual(t, bank.link, env.mustListOne(u))
				require.Equal(t, read, env.count("GetAccounts"))
				return
			}

			// A problem with the link or its bank: recorded as a read started
			// when the call was, which found it, with the accounts kept.
			require.ErrorIs(t, err, bankplaid.ErrLinkNeedsAction)
			require.Equal(t, read, env.count("GetAccounts"))
			stored := env.storedLink(u)
			require.Equal(t, version+1, stored.Version)
			require.Equal(t, code, stored.ItemError.ErrorCode)
			require.False(t, stored.Unreachable)
			requireTime(t, env.clock.Now(), stored.ReadAt)
			require.Len(t, stored.Accounts, 1)

			want := map[codeKind]bankplaidpb.BankLink_NextAction{
				codeReconnect: bankplaidpb.BankLink_RECONNECT,
				codeFixAtBank: bankplaidpb.BankLink_FIX_AT_BANK,
				codeRemove:    bankplaidpb.BankLink_REMOVE,
				codeBankDown:  bankplaidpb.BankLink_TRY_LATER,
			}[kind]
			if want == bankplaidpb.BankLink_TRY_LATER {
				// Which is read again at once, however fresh, and the bank is
				// up again.
				requireProtoEqual(t, bank.link, env.mustListOne(u))
				require.Equal(t, read+1, env.count("GetAccounts"))
				return
			}
			requireProtoEqual(t, withAction(bank.link, want), env.mustListOne(u))
			requireProtoEqual(t, withAction(bank.link, want), env.mustGetLink(u, bank.link.Id))
			require.Equal(t, read, env.count("GetAccounts"))

			// What the user does about it is an update, which reads it again.
			requireProtoEqual(t, bank.link, env.requireUpdated(u, bank.link.Id))
			_, err = env.processorToken(u, bank.link.Accounts[0].Id)
			require.NoError(t, err)
		})
	}
}

// testLinks_ProcessorTokenReadAgain has Plaid refuse to make a processor
// token for an account, or find no accounts, and checks that the link is read
// again at once and that what the read finds decides.
func testLinks_ProcessorTokenReadAgain(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	for _, tc := range []struct {
		name string
		// read has the read of the link find something, given the Plaid IDs of
		// its two accounts, the first of which a token is asked for.
		read func(env *serverEnv, itemID string, plaidIDs []string)
		// want is what is returned, nil for an error that says nothing.
		want error
		// then is the link as listed after, given it as it was; nil for none.
		then func(link *bankplaidpb.BankLink) *bankplaidpb.BankLink
	}{
		{
			name: "still shared",
			read: func(*serverEnv, string, []string) {},
			want: bankplaid.ErrAccountRefused,
			then: func(link *bankplaidpb.BankLink) *bankplaidpb.BankLink { return link },
		},
		{
			name: "no longer shared",
			read: func(env *serverEnv, itemID string, plaidIDs []string) { env.plaid.RemoveAccount(itemID, plaidIDs[0]) },
			want: bankplaid.ErrAccountNotFound,
			then: func(link *bankplaidpb.BankLink) *bankplaidpb.BankLink {
				out := proto.Clone(link).(*bankplaidpb.BankLink)
				out.Accounts = out.Accounts[1:]
				return out
			},
		},
		{
			name: "no accounts",
			read: func(env *serverEnv, _ string, _ []string) { env.plaid.FailNextOn(accountsGet, plaid.CodeNoAccounts) },
			want: bankplaid.ErrAccountNotFound,
			then: func(link *bankplaidpb.BankLink) *bankplaidpb.BankLink {
				out := withAction(link, bankplaidpb.BankLink_CHOOSE_ACCOUNT)
				out.Accounts = nil
				return out
			},
		},
		{
			name: "a problem",
			read: func(env *serverEnv, _ string, _ []string) {
				env.plaid.FailNextOn(accountsGet, plaid.CodeItemLoginRequired)
			},
			want: bankplaid.ErrLinkNeedsAction,
			then: func(link *bankplaidpb.BankLink) *bankplaidpb.BankLink {
				return withAction(link, bankplaidpb.BankLink_RECONNECT)
			},
		},
		{
			name: "bank down",
			read: func(env *serverEnv, _ string, _ []string) {
				env.plaid.FailNextOn(accountsGet, plaid.CodeInstitutionDown)
			},
			want: bankplaid.ErrLinkNeedsAction,
		},
		{
			name: "gone",
			read: func(env *serverEnv, _ string, _ []string) { env.plaid.FailNextOn(accountsGet, plaid.CodeItemNotFound) },
			want: bankplaid.ErrAccountNotFound,
		},
		{
			name: "no answer",
			read: func(env *serverEnv, _ string, _ []string) {
				env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
			},
		},
	} {
		for _, refusal := range []string{plaid.CodeInvalidAccountID, plaid.CodeNoAccounts} {
			t.Run(tc.name+" "+refusal, func(t *testing.T) {
				env := shared.in(t)
				u := env.newUser()
				bank := env.linkBank(u, plaidtest.ItemSpec{
					InstitutionID: env.newBank(),
					Accounts:      []plaidtest.AccountSpec{{}, {Subtype: plaid.AccountSubtypeSavings}},
				})
				read := env.count("GetAccounts")

				env.plaid.FailNextOn(processorCreate, refusal)
				tc.read(env, bank.itemID, env.plaid.AccountIDs(bank.itemID))
				token, err := env.processorToken(u, bank.link.Accounts[0].Id)
				require.Nil(t, token)
				require.Equal(t, read+1, env.count("GetAccounts"), "read again at once, however fresh")
				if tc.want == nil {
					requireSaysNothing(t, err)
				} else {
					require.ErrorIs(t, err, tc.want)
				}

				switch tc.name {
				case "gone":
					requireLinked(t, env.store, u.id, 0)
					requireNoConnection(t, env.store, bank.itemID)
					return
				case "bank down", "no answer":
					// As any read with that answer leaves it: TRY_LATER, with
					// the accounts kept.
					stored := env.storedLink(u)
					require.Len(t, stored.Accounts, 2)
					require.Equal(t, tc.name == "no answer", stored.Unreachable)
					require.Equal(t, tc.name == "bank down", stored.ItemError != nil)
					return
				}
				requireProtoEqual(t, tc.then(bank.link), env.mustListOne(u))
				require.Equal(t, read+1, env.count("GetAccounts"))
			})
		}
	}
}

// testLinks_ProcessorTokenAtPlaid changes an account, or its connection, at
// Plaid as the bank, the user or Plaid would, and checks what asking for a
// processor token for the account then comes to.
func testLinks_ProcessorTokenAtPlaid(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	twoAccounts := func(institutionID string, first plaidtest.AccountSpec) plaidtest.ItemSpec {
		return plaidtest.ItemSpec{InstitutionID: institutionID, Accounts: []plaidtest.AccountSpec{first, {Subtype: plaid.AccountSubtypeSavings}}}
	}

	t.Run("account no longer shared", func(t *testing.T) {
		env := shared.in(t)
		u := env.newUser()
		bank := env.linkBank(u, twoAccounts(env.newBank(), plaidtest.AccountSpec{}))
		env.plaid.RemoveAccount(bank.itemID, env.plaid.AccountIDs(bank.itemID)[0])

		_, err := env.processorToken(u, bank.link.Accounts[0].Id)
		require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
		link := env.mustListOne(u)
		require.Len(t, link.Accounts, 1)
		requireProtoEqual(t, bank.link.Accounts[1], link.Accounts[0])
		_, err = env.processorToken(u, bank.link.Accounts[1].Id)
		require.NoError(t, err)
	})

	t.Run("account cannot move money", func(t *testing.T) {
		env := shared.in(t)
		u := env.newUser()
		bank := env.linkBank(u, twoAccounts(env.newBank(), plaidtest.AccountSpec{NotPayable: true}))
		for range 2 {
			_, err := env.processorToken(u, bank.link.Accounts[0].Id)
			require.ErrorIs(t, err, bankplaid.ErrAccountRefused)
			requireProtoEqual(t, bank.link, env.mustListOne(u))
		}
		_, err := env.processorToken(u, bank.link.Accounts[1].Id)
		require.NoError(t, err)
	})

	t.Run("account under another id", func(t *testing.T) {
		env := shared.in(t)
		u := env.newUser()
		bank := env.linkBank(u, twoAccounts(env.newBank(), plaidtest.AccountSpec{}))
		env.plaid.ChangeAccountID(bank.itemID, env.plaid.AccountIDs(bank.itemID)[0])

		// Nothing tells it is the same account: it is another one to Flipcash.
		_, err := env.processorToken(u, bank.link.Accounts[0].Id)
		require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
		link := env.mustListOne(u)
		require.Len(t, link.Accounts, 2)
		require.NotEqual(t, bank.link.Accounts[0].Id.Value, link.Accounts[1].Id.Value)
		token, err := env.processorToken(u, link.Accounts[1].Id)
		require.NoError(t, err)
		require.Equal(t, env.plaid.AccountIDs(bank.itemID)[0], token.PlaidAccountID)
	})

	t.Run("account under another id, persistent", func(t *testing.T) {
		env := shared.in(t)
		u := env.newUser()
		bank := env.linkBank(u, twoAccounts(plaidtest.TANInstitutionID, plaidtest.AccountSpec{}))
		changed := env.plaid.ChangeAccountID(bank.itemID, env.plaid.AccountIDs(bank.itemID)[0])
		asked := env.count("CreateProcessorToken")

		// The read matches it by its persistent ID, and it is asked for again
		// under the new one.
		token, err := env.processorToken(u, bank.link.Accounts[0].Id)
		require.NoError(t, err)
		require.Equal(t, changed, token.PlaidAccountID)
		require.Equal(t, asked+2, env.count("CreateProcessorToken"))
		requireProtoEqual(t, bank.link, env.mustListOne(u))
	})

	t.Run("connection needs the user", func(t *testing.T) {
		env := shared.in(t)
		u := env.newUser()
		bank := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
		env.plaid.SetItemError(bank.itemID, plaid.CodeItemLocked)

		_, err := env.processorToken(u, bank.link.Accounts[0].Id)
		require.ErrorIs(t, err, bankplaid.ErrLinkNeedsAction)
		requireProtoEqual(t, withAction(bank.link, bankplaidpb.BankLink_FIX_AT_BANK), env.mustListOne(u))

		env.plaid.ClearItemError(bank.itemID)
		requireProtoEqual(t, bank.link, env.requireUpdated(u, bank.link.Id))
		_, err = env.processorToken(u, bank.link.Accounts[0].Id)
		require.NoError(t, err)
	})

	t.Run("connection gone", func(t *testing.T) {
		env := shared.in(t)
		u := env.newUser()
		gone := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
		stays := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
		env.plaid.RemoveItem(gone.itemID)

		_, err := env.processorToken(u, gone.link.Accounts[0].Id)
		require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
		requireNoConnection(t, env.store, gone.itemID)
		requireProtoEqual(t, stays.link, env.mustListOne(u))
		env.requireLinkNotFound(u, gone.link.Id)
		_, err = env.processorToken(u, gone.link.Accounts[0].Id)
		require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
	})
}

// testLinks_ProcessorTokenLinkedAgain has the user link the bank again while
// a processor token is made, so that the connection in hand is no longer the
// one the link runs on, and checks that it goes on with the link as it now
// stands: on which the account is not found, unless the bank gives persistent
// account IDs, when the token is made on the new connection.
func testLinks_ProcessorTokenLinkedAgain(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	for _, at := range []string{"GetConnection", "CreateProcessorToken", "RecordRead"} {
		for _, persistent := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s persistent=%t", at, persistent), func(t *testing.T) {
				env := shared.in(t)
				u := env.newUser()
				bankID := newInstitutionID()
				env.plaid.AddInstitution(bankID, "Bank "+bankID, persistent)
				first := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: bankID})
				env.clock.Advance(time.Hour)

				var second linked
				env.beforeNext(at, func(context.Context) error {
					env.clock.Advance(time.Second)
					second = env.linkBank(u, plaidtest.ItemSpec{InstitutionID: bankID})
					return nil
				})
				if at == "RecordRead" {
					// Recorded only for a problem, found on the first connection.
					env.plaid.FailNextOn(processorCreate, plaid.CodeItemLoginRequired)
				}
				token, err := env.processorToken(u, first.link.Accounts[0].Id)
				env.requireHooksUsed()
				require.Equal(t, first.link.Id.Value, second.link.Id.Value)

				if persistent {
					require.NoError(t, err)
					require.Equal(t, first.link.Accounts[0].Id.Value, second.link.Accounts[0].Id.Value)
					require.Equal(t, second.itemID, token.ItemID)
					require.Equal(t, env.plaid.AccountIDs(second.itemID)[0], token.PlaidAccountID)
				} else {
					require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
					require.Nil(t, token)
				}
				// Nothing the first connection said is held against the link.
				requireProtoEqual(t, second.link, env.mustListOne(u))
				env.requireLive(second.itemID)
			})
		}
	}
}

// testLinks_ProcessorTokenOvertaken has Plaid fail a processor token with a
// problem with the link while a read started after the call is recorded, and
// checks that the newer read decides: the token is asked for again when that
// read found the link working, and the link needs action when it found the
// problem too.
func testLinks_ProcessorTokenOvertaken(t *testing.T, deps serverDeps) {
	shared := newServerEnv(t, deps)
	for _, stillBroken := range []bool{false, true} {
		t.Run(fmt.Sprintf("still broken=%t", stillBroken), func(t *testing.T) {
			env := shared.in(t)
			u := env.newUser()
			bank := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
			env.clock.Advance(time.Hour)

			env.plaid.FailNextOn(processorCreate, plaid.CodeItemLoginRequired)
			env.beforeNext("CreateProcessorToken", func(context.Context) error {
				env.clock.Advance(time.Second)
				if stillBroken {
					env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
				}
				_, err := env.readLink(u, bank.link.Id)
				return err
			})
			token, err := env.processorToken(u, bank.link.Accounts[0].Id)
			env.requireHooksUsed()

			if stillBroken {
				require.ErrorIs(t, err, bankplaid.ErrLinkNeedsAction)
				require.Nil(t, token)
				requireProtoEqual(t, withAction(bank.link, bankplaidpb.BankLink_RECONNECT), env.mustListOne(u))
				return
			}
			require.NoError(t, err)
			require.Equal(t, bank.itemID, token.ItemID)
			requireProtoEqual(t, bank.link, env.mustListOne(u))
		})
	}
}

// testLinks_Observed has a link change in each way a LinkObserver is told of,
// through the RPCs, Plaid's webhooks and Links, and checks that each change is
// told exactly once, of the link it was made to.
func testLinks_Observed(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	told := env.observe()
	u := env.newUser()
	institutionID := env.newBank()

	// Linked.
	bank := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: institutionID})
	id := bank.link.Id
	told.requireOnce(t, u, id)

	// Accounts added, by a list; removed, by a get; replaced, by ReadLink.
	env.plaid.AddAccount(bank.itemID, plaidtest.AccountSpec{Subtype: plaid.AccountSubtypeSavings})
	env.clock.Advance(time.Minute)
	require.Len(t, env.mustListOne(u).Accounts, 2)
	told.requireOnce(t, u, id)
	env.plaid.RemoveAccount(bank.itemID, env.plaid.AccountIDs(bank.itemID)[1])
	env.clock.Advance(time.Minute)
	require.Len(t, env.mustGetLink(u, id).Accounts, 1)
	told.requireOnce(t, u, id)
	env.plaid.ChangeAccountID(bank.itemID, env.plaid.AccountIDs(bank.itemID)[0])
	link, err := env.readLink(u, id)
	require.NoError(t, err)
	require.NotEqual(t, bank.link.Accounts[0].Id.Value, link.Accounts[0].ID[:])
	told.requireOnce(t, u, id)

	// Plaid not answering, and answering again; the bank down, and up again.
	env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
	_, err = env.readLink(u, id)
	require.NoError(t, err)
	told.requireOnce(t, u, id)
	requireAction(t, bankplaidpb.BankLink_NONE, env.mustListOne(u))
	told.requireOnce(t, u, id)
	env.plaid.FailNextOn(accountsGet, plaid.CodeInstitutionDown)
	_, err = env.readLink(u, id)
	require.NoError(t, err)
	told.requireOnce(t, u, id)
	_, err = env.readLink(u, id)
	require.NoError(t, err)
	told.requireOnce(t, u, id)

	// A problem found by a webhook, and repaired by an update.
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	env.sendItem(bank.itemID, plaid.WebhookCodeError)
	told.requireOnce(t, u, id)
	env.plaid.ClearItemError(bank.itemID)
	env.requireUpdated(u, id)
	told.requireOnce(t, u, id)

	// A problem Plaid reported when a processor token was made, and repaired.
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLocked)
	_, err = env.processorToken(u, bank.link.Accounts[0].Id)
	require.ErrorIs(t, err, bankplaid.ErrAccountNotFound) // its ID was replaced above
	told.requireNone(t)
	_, err = env.processorToken(u, &bankplaidpb.BankAccountId{Value: link.Accounts[0].ID[:]})
	require.ErrorIs(t, err, bankplaid.ErrLinkNeedsAction)
	told.requireOnce(t, u, id)
	env.plaid.ClearItemError(bank.itemID)
	env.requireUpdated(u, id)
	told.requireOnce(t, u, id)

	// A new end to the user's consent, by a webhook.
	consent := env.clock.Now().Add(300 * 24 * time.Hour).Truncate(time.Second)
	env.plaid.SetConsentExpirationTime(bank.itemID, &consent)
	env.sendItem(bank.itemID, plaid.WebhookCodeConsentUpdated)
	told.requireOnce(t, u, id)

	// A disconnect announced, and cleared by an update, which reads nothing
	// new.
	require.Equal(t, http.StatusOK, env.sendDisconnect(bank.itemID, plaid.DisconnectReasonMigration, env.clock.Now().Add(7*24*time.Hour)))
	told.requireOnce(t, u, id)
	requireAction(t, bankplaidpb.BankLink_RENEW, env.mustListOne(u))
	requireAction(t, bankplaidpb.BankLink_NONE, env.requireUpdated(u, id))
	told.requireOnce(t, u, id)

	// Carried over to a new connection.
	env.clock.Advance(time.Second)
	again := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: institutionID})
	require.Equal(t, id.Value, again.link.Id.Value)
	told.requireOnce(t, u, id)

	// Removed by the user.
	env.mustRemove(u, id)
	told.requireOnce(t, u, id)

	// Gone at Plaid, found by any of what reads or uses a link.
	for name, find := range map[string]func(u testUser, bank linked){
		"list": func(u testUser, _ linked) {
			env.clock.Advance(time.Minute)
			require.Empty(t, env.mustList(u))
		},
		"get": func(u testUser, bank linked) {
			env.clock.Advance(time.Minute)
			env.requireLinkNotFound(u, bank.link.Id)
		},
		"read": func(u testUser, bank linked) {
			_, err := env.readLink(u, bank.link.Id)
			require.ErrorIs(t, err, bankplaid.ErrLinkNotFound)
		},
		"update": func(u testUser, bank linked) {
			resp, err := env.completeUpdate(u, bank.link.Id)
			require.NoError(t, err)
			require.Equal(t, bankplaidpb.CompleteBankUpdateResponse_NOT_FOUND, resp.Result)
		},
		"start update": func(u testUser, bank linked) {
			resp, err := env.startUpdate(u, bank.link.Id)
			require.NoError(t, err)
			require.Equal(t, bankplaidpb.StartBankUpdateResponse_NOT_FOUND, resp.Result)
		},
		"webhook": func(_ testUser, bank linked) { env.sendItem(bank.itemID, plaid.WebhookCodeError) },
		"processor token": func(u testUser, bank linked) {
			_, err := env.processorToken(u, bank.link.Accounts[0].Id)
			require.ErrorIs(t, err, bankplaid.ErrAccountNotFound)
		},
	} {
		u := env.newUser()
		bank := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
		told.requireOnce(t, u, bank.link.Id)
		env.plaid.RemoveItem(bank.itemID)
		find(u, bank)
		requireLinked(t, env.store, u.id, 0)
		told.requireOnce(t, u, bank.link.Id)
		find(u, bank)
		require.Empty(t, told.take(), name)
	}
}

// testLinks_NotObserved does what changes no link, or nothing more than was
// changed already, and checks that the LinkObserver is told of none of it.
func testLinks_NotObserved(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	told := env.observe()
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
	id := bank.link.Id
	told.requireOnce(t, u, id)

	// The link read, fresh or not, and Plaid saying what it said before.
	_, err := env.startLink(u)
	require.NoError(t, err)
	env.mustListOne(u)
	env.mustGetLink(u, id)
	env.clock.Advance(time.Minute)
	env.mustListOne(u)
	env.clock.Advance(time.Minute)
	env.mustGetLink(u, id)
	_, err = env.readLink(u, id)
	require.NoError(t, err)
	env.requireUpdated(u, id)
	_, err = env.startUpdate(u, id)
	require.NoError(t, err)
	env.sendItem(bank.itemID, plaid.WebhookCodeLoginRepaired)
	require.Equal(t, http.StatusOK, env.send(plaidtest.AuthWebhook(bank.itemID, env.plaid.AccountIDs(bank.itemID)...)))
	require.Equal(t, http.StatusOK, env.send(plaidtest.ItemWebhook(bank.itemID, "WEBHOOK_UPDATE_ACKNOWLEDGED", nil)))
	told.requireNone(t)

	// A request retried once it was done.
	env.requireCompletes(u, bank.key, bank.publicToken, completeOK)
	told.requireNone(t)
	at := env.clock.Now().Add(7 * 24 * time.Hour).Truncate(time.Second)
	require.Equal(t, http.StatusOK, env.sendDisconnect(bank.itemID, plaid.DisconnectReasonMigration, at))
	told.requireOnce(t, u, id)
	require.Equal(t, http.StatusOK, env.sendDisconnect(bank.itemID, plaid.DisconnectReasonMigration, at))
	told.requireNone(t)

	// No answer from Plaid, again: once told, the link is TRY_LATER already.
	env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
	_, err = env.readLink(u, id)
	require.NoError(t, err)
	told.requireOnce(t, u, id)
	env.plaid.FailNextOn(accountsGet, plaid.CodeInternalServerError)
	_, err = env.readLink(u, id)
	require.NoError(t, err)
	told.requireNone(t)
	_, err = env.readLink(u, id)
	require.NoError(t, err)
	told.requireOnce(t, u, id)

	// A processor token made, or a failure that says nothing of the link.
	_, err = env.processorToken(u, bank.link.Accounts[0].Id)
	require.NoError(t, err)
	env.plaid.FailNextOn(processorCreate, plaid.CodeInternalServerError)
	_, err = env.processorToken(u, bank.link.Accounts[0].Id)
	requireSaysNothing(t, err)
	told.requireNone(t)

	// Links refused, which leave the user's as they are; and the connection
	// a carry-over left behind, which the Worker cleans up.
	publicToken, _ := env.plaid.CreatePublicToken(creditOnly(""))
	env.requireCompletes(u, newKey(), publicToken, completeNoEligibleAccounts)
	env.plaid.FailNextOn(exchange, plaid.CodeInvalidPublicToken)
	publicToken, _ = env.plaid.CreatePublicToken(plaidtest.ItemSpec{})
	env.requireCompletes(u, newKey(), publicToken, completeInvalidPublicToken)
	told.requireNone(t)
	env.failNext("RemoveItem")
	env.clock.Advance(time.Second)
	env.linkBank(u, plaidtest.ItemSpec{InstitutionID: bank.link.Institution.Id})
	told.requireOnce(t, u, id)
	env.requireLeftOver(bank.itemID)
	env.tick(1, bank.itemID)
	env.requireDisconnected(bank.itemID)
	told.requireNone(t)

	// A change whose write landed but was not known to have is not told,
	// then or later: what the observer misses.
	env.plaid.SetItemError(env.storedLink(u).ItemID, plaid.CodeItemLoginRequired)
	env.loseNext("RecordRead")
	_, err = env.readLink(u, id)
	require.ErrorIs(t, err, errInjected)
	require.Equal(t, plaid.CodeItemLoginRequired, env.storedLink(u).ItemError.ErrorCode)
	_, err = env.readLink(u, id)
	require.NoError(t, err)
	told.requireNone(t)

	// A link removed that is no more, or never was.
	env.mustRemove(u, id)
	told.requireOnce(t, u, id)
	env.mustRemove(u, id)
	unknown := bankplaid.NewLinkID()
	env.mustRemove(u, &bankplaidpb.BankLinkId{Value: unknown[:]})
	told.requireNone(t)
}

// testLinks_NoObserver checks that links change as ever with no observer, or
// one set while they are in use, and that one set to nil tells no one.
func testLinks_NoObserver(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
	env.plaid.AddAccount(bank.itemID, plaidtest.AccountSpec{Subtype: plaid.AccountSubtypeSavings})
	link, err := env.readLink(u, bank.link.Id)
	require.NoError(t, err)
	require.Len(t, link.Accounts, 2)
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	env.sendItem(bank.itemID, plaid.WebhookCodeError)
	requireAction(t, bankplaidpb.BankLink_RECONNECT, env.mustListOne(u))

	// Set while links change.
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for i := range 8 {
		wg.Go(func() { env.links.SetObserver(&recordedChanges{}) })
		wg.Go(func() {
			if i%2 == 0 {
				env.plaid.SetItemError(bank.itemID, plaid.CodeItemLocked)
			} else {
				env.plaid.ClearItemError(bank.itemID)
			}
			_, err := env.readLink(u, bank.link.Id)
			mu.Lock()
			defer mu.Unlock()
			errs = append(errs, err)
		})
	}
	wg.Wait()
	require.NoError(t, errors.Join(errs...))

	// Told until it is set to nil.
	env.plaid.ClearItemError(bank.itemID)
	env.requireUpdated(u, bank.link.Id)
	told := env.observe()
	env.plaid.SetItemError(bank.itemID, plaid.CodeItemLoginRequired)
	env.requireUpdated(u, bank.link.Id)
	told.requireOnce(t, u, bank.link.Id)
	env.links.SetObserver(nil)
	env.plaid.ClearItemError(bank.itemID)
	requireAction(t, bankplaidpb.BankLink_NONE, env.requireUpdated(u, bank.link.Id))
	env.mustRemove(u, bank.link.Id)
	told.requireNone(t)
	requireLinked(t, env.store, u.id, 0)
}
