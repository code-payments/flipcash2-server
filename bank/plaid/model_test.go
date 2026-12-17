package plaid

import (
	"bytes"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
)

var (
	linkedAt = time.Unix(1_700_000_000, 123_456_789).UTC()
	now      = linkedAt.Add(time.Hour)
)

func shared(plaidID, persistentID string) SharedAccount {
	return SharedAccount{
		PlaidAccountID:      plaidID,
		PersistentAccountID: persistentID,
		Name:                "Plaid Checking",
		Mask:                "0000",
		Type:                AccountTypeChecking,
	}
}

func held(plaidID, persistentID string) *BankAccount {
	return &BankAccount{ID: NewAccountID(), SharedAccount: shared(plaidID, persistentID), LinkedAt: linkedAt}
}

// TestLimits pins the limits and how they stand to each other. An attempt is
// promised an answer for a day, and the connection it claimed is not cleaned up
// while it is.
func TestLimits(t *testing.T) {
	require.Equal(t, 5, MaxBankLinks)
	require.Equal(t, 16, MaxAccountsPerLink)
	require.Equal(t, 10, MaxRecentLinks)
	require.Equal(t, 24*time.Hour, RecentLinkWindow)
	require.GreaterOrEqual(t, AttemptRetention, 24*time.Hour)
	require.GreaterOrEqual(t, PendingCleanupDelay, AttemptRetention)
}

func TestReconcileAccounts(t *testing.T) {
	a, b, c := held("a", ""), held("b", "persistent-b"), held("c", "persistent-c")
	d, e := held("d", "persistent"), held("e", "persistent")
	renamed := shared("a", "")
	renamed.Name, renamed.Mask, renamed.Type = "Renamed", "1111", AccountTypeSavings

	// want is an account expected: the held one it is, or nil for a new one,
	// and what it now holds.
	type want struct {
		is     *BankAccount
		shared SharedAccount
	}
	for name, tc := range map[string]struct {
		held   []*BankAccount
		shared []SharedAccount
		want   []want
	}{
		"nothing held": {
			shared: []SharedAccount{shared("x", ""), shared("y", "")},
			want:   []want{{nil, shared("x", "")}, {nil, shared("y", "")}},
		},
		"nothing shared": {
			held: []*BankAccount{a, b},
		},
		"the same account takes what Plaid reports now": {
			held:   []*BankAccount{a},
			shared: []SharedAccount{renamed},
			want:   []want{{a, renamed}},
		},
		"held ones keep their order and new ones follow": {
			held:   []*BankAccount{a, b, c},
			shared: []SharedAccount{shared("y", ""), shared("c", "persistent-c"), shared("x", ""), shared("a", "")},
			want:   []want{{a, shared("a", "")}, {c, shared("c", "persistent-c")}, {nil, shared("y", "")}, {nil, shared("x", "")}},
		},
		"a persistent id outlives the plaid id": {
			held:   []*BankAccount{a, b},
			shared: []SharedAccount{shared("a2", ""), shared("b2", "persistent-b")},
			want:   []want{{b, shared("b2", "persistent-b")}, {nil, shared("a2", "")}},
		},
		"no persistent id is not a match": {
			held:   []*BankAccount{a},
			shared: []SharedAccount{shared("a2", "")},
			want:   []want{{nil, shared("a2", "")}},
		},
		// c is held first, and the account that is b now has c's persistent ID.
		"the plaid id wins over the persistent id": {
			held:   []*BankAccount{c, b},
			shared: []SharedAccount{shared("x", "persistent-b"), shared("b", "persistent-c")},
			want:   []want{{b, shared("b", "persistent-c")}, {nil, shared("x", "persistent-b")}},
		},
		"one shared account is one held account": {
			held:   []*BankAccount{d, e},
			shared: []SharedAccount{shared("f", "persistent")},
			want:   []want{{d, shared("f", "persistent")}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			heldBefore := cloneAccounts(tc.held)
			sharedBefore := append([]SharedAccount(nil), tc.shared...)

			got := ReconcileAccounts(tc.held, tc.shared, now)
			require.NotNil(t, got)
			require.Len(t, got, len(tc.want))
			ids := make(map[AccountID]bool)
			for i, w := range tc.want {
				require.Equal(t, w.shared, got[i].SharedAccount)
				require.False(t, ids[got[i].ID])
				ids[got[i].ID] = true
				if w.is == nil {
					for _, h := range tc.held {
						require.NotEqual(t, h.ID, got[i].ID)
					}
					require.Equal(t, now, got[i].LinkedAt)
					continue
				}
				require.Equal(t, w.is.ID, got[i].ID)
				require.Equal(t, linkedAt, got[i].LinkedAt)
			}

			// What is returned is neither of what was given, which is as it was.
			for _, account := range got {
				account.Name = "scribbled"
			}
			require.Equal(t, heldBefore, tc.held)
			require.Equal(t, sharedBefore, tc.shared)
		})
	}
}

func TestReconcileAccounts_Cap(t *testing.T) {
	var all []SharedAccount
	for i := range MaxAccountsPerLink + 3 {
		all = append(all, shared("account-"+strconv.Itoa(i), ""))
	}
	got := ReconcileAccounts(nil, all, now)
	require.Len(t, got, MaxAccountsPerLink)
	for i, account := range got {
		require.Equal(t, all[i], account.SharedAccount)
	}

	// One held is not pushed out by new ones, wherever Plaid lists it.
	last := held(all[len(all)-1].PlaidAccountID, "")
	got = ReconcileAccounts([]*BankAccount{last}, all, now)
	require.Len(t, got, MaxAccountsPerLink)
	require.Equal(t, last.ID, got[0].ID)
	require.Equal(t, all[0], got[1].SharedAccount)
}

func newTestLink() *BankLink {
	consent := now.Add(24 * time.Hour)
	return &BankLink{
		ID:               NewLinkID(),
		UserID:           model.MustGenerateUserID(),
		InstitutionID:    "ins_1",
		InstitutionName:  "Bank",
		ItemID:           "item",
		LinkedAt:         linkedAt,
		Accounts:         []*BankAccount{held("a", ""), held("b", "")},
		ItemError:        &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLoginRequired},
		ConsentExpiresAt: &consent,
		DisconnectsAt:    ptr(now.Add(72 * time.Hour)),
		ReadAt:           now,
		Version:          3,
	}
}

func TestLinkRead_Apply(t *testing.T) {
	consent := now.Add(48 * time.Hour)
	itemError := &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLocked}
	later := now.Add(time.Minute)

	for name, tc := range map[string]struct {
		read LinkRead
		// want changes a link as the read should; nil for a stale read.
		want func(l *BankLink)
	}{
		"healthy": {
			read: LinkRead{ItemID: "item", StartedAt: later, ConsentExpiresAt: &consent, AccountsKnown: true, Accounts: []SharedAccount{shared("b", "")}},
			want: func(l *BankLink) {
				l.ReadAt, l.Unreachable, l.ItemError, l.ConsentExpiresAt = later, false, nil, &consent
				l.Accounts = l.Accounts[1:]
			},
		},
		"no accounts shared": {
			read: LinkRead{ItemID: "item", StartedAt: later, AccountsKnown: true},
			want: func(l *BankLink) {
				l.ReadAt, l.Unreachable, l.ItemError, l.ConsentExpiresAt = later, false, nil, nil
				l.Accounts = []*BankAccount{}
			},
		},
		"accounts not known": {
			read: LinkRead{ItemID: "item", StartedAt: later, ItemError: itemError, Accounts: []SharedAccount{shared("x", "")}},
			want: func(l *BankLink) {
				l.ReadAt, l.Unreachable, l.ItemError, l.ConsentExpiresAt = later, false, itemError, nil
			},
		},
		"unreachable": {
			read: LinkRead{ItemID: "item", StartedAt: later, Unreachable: true, ItemError: itemError, AccountsKnown: true},
			want: func(l *BankLink) { l.Unreachable = true },
		},
		"started with the last read": {
			read: LinkRead{ItemID: "item", StartedAt: now, Unreachable: true},
			want: func(l *BankLink) { l.Unreachable = true },
		},
		"started before the last read": {
			read: LinkRead{ItemID: "item", StartedAt: now.Add(-time.Nanosecond), AccountsKnown: true},
		},
		"unreachable and started before the last read": {
			read: LinkRead{ItemID: "item", StartedAt: now.Add(-time.Nanosecond), Unreachable: true},
		},
		"another connection": {
			read: LinkRead{ItemID: "other", StartedAt: later, AccountsKnown: true},
		},
	} {
		for _, unreachable := range []bool{false, true} {
			t.Run(name+" "+strconv.FormatBool(unreachable), func(t *testing.T) {
				link := newTestLink()
				link.Unreachable = unreachable
				want := link.Clone()
				if tc.want != nil {
					tc.want(want)
				}
				require.Equal(t, tc.want != nil, tc.read.Apply(link))
				require.Equal(t, want, link)
			})
		}
	}

	// An answer is recorded though a read started after it has failed.
	link := newTestLink()
	require.True(t, (&LinkRead{ItemID: "item", StartedAt: later, Unreachable: true}).Apply(link))
	require.Equal(t, now, link.ReadAt)
	require.True(t, (&LinkRead{ItemID: "item", StartedAt: later.Add(-time.Second), AccountsKnown: true}).Apply(link))
	require.Equal(t, later.Add(-time.Second), link.ReadAt)
	require.False(t, link.Unreachable)
	require.Empty(t, link.Accounts)

	// The link shares nothing with the read.
	link = newTestLink()
	read := LinkRead{ItemID: "item", StartedAt: later, ItemError: itemError, ConsentExpiresAt: &consent}
	require.True(t, read.Apply(link))
	require.NotSame(t, itemError, link.ItemError)
	require.NotSame(t, &consent, link.ConsentExpiresAt)
}

// TestLinkRead_Apply_AnnouncedDisconnect checks that only a read that finds the
// connection working after the time Plaid announced ends the announcement.
func TestLinkRead_Apply_AnnouncedDisconnect(t *testing.T) {
	itemError := &plaid.ItemError{ErrorType: plaid.ErrorTypeItemError, ErrorCode: plaid.CodeItemLoginRequired}
	for name, tc := range map[string]struct {
		read  LinkRead
		after time.Duration
		ended bool
	}{
		"before":                 {LinkRead{AccountsKnown: true}, -time.Nanosecond, false},
		"at":                     {LinkRead{AccountsKnown: true}, 0, false},
		"after":                  {LinkRead{AccountsKnown: true, Accounts: []SharedAccount{shared("a", "")}}, time.Nanosecond, true},
		"after, no accounts":     {LinkRead{AccountsKnown: true}, time.Nanosecond, true},
		"after, with a problem":  {LinkRead{ItemError: itemError}, time.Hour, false},
		"after, unreachable":     {LinkRead{Unreachable: true}, time.Hour, false},
		"after, on another item": {LinkRead{ItemID: "other", AccountsKnown: true}, time.Hour, false},
	} {
		link := newTestLink()
		announced := *link.DisconnectsAt
		read := tc.read
		if read.ItemID == "" {
			read.ItemID = link.ItemID
		}
		read.StartedAt = announced.Add(tc.after)
		read.Apply(link)
		if tc.ended {
			require.Nil(t, link.DisconnectsAt, name)
		} else {
			require.Equal(t, &announced, link.DisconnectsAt, name)
		}
	}
}

func TestBankLink_AnnounceDisconnect(t *testing.T) {
	soon, later := now.Add(time.Hour), now.Add(2*time.Hour)
	for name, tc := range map[string]struct {
		held   *time.Time
		itemID string
		at     time.Time
		want   *time.Time
	}{
		"none held":          {nil, "item", soon, &soon},
		"put off":            {&soon, "item", later, &later},
		"brought forward":    {&later, "item", soon, &soon},
		"the same":           {&soon, "item", soon, &soon},
		"another connection": {nil, "other", soon, nil},
	} {
		link := newTestLink()
		link.DisconnectsAt = cloneTime(tc.held)
		want := link.Clone()
		want.DisconnectsAt = tc.want
		require.Equal(t, tc.held != tc.want, link.AnnounceDisconnect(tc.itemID, tc.at), name)
		require.Equal(t, want, link, name)
	}
}

func TestBankLink_ClearDisconnect(t *testing.T) {
	link := newTestLink()
	before := link.Clone()
	require.False(t, link.ClearDisconnect("other"))
	require.Equal(t, before, link)
	require.True(t, link.ClearDisconnect("item"))
	before.DisconnectsAt = nil
	require.Equal(t, before, link)
	require.False(t, link.ClearDisconnect("item"))
}

func TestBankLink_ChangedFrom(t *testing.T) {
	// Each field a link holds, with a change to it. A field added to BankLink
	// is to be added here, and counted by ChangedFrom unless it says when the
	// link was read or written.
	changes := map[string]func(l *BankLink){
		"ID":              func(l *BankLink) { l.ID = NewLinkID() },
		"UserID":          func(l *BankLink) { l.UserID = model.MustGenerateUserID() },
		"InstitutionID":   func(l *BankLink) { l.InstitutionID = "ins_2" },
		"InstitutionName": func(l *BankLink) { l.InstitutionName = "Renamed" },
		"ItemID":          func(l *BankLink) { l.ItemID = "other" },
		"LinkedAt":        func(l *BankLink) { l.LinkedAt = l.LinkedAt.Add(time.Nanosecond) },
		"Accounts":        func(l *BankLink) { l.Accounts = l.Accounts[1:] },
		"ItemError":       func(l *BankLink) { l.ItemError.ErrorCode = plaid.CodeItemLocked },
		"ConsentExpiresAt": func(l *BankLink) {
			*l.ConsentExpiresAt = l.ConsentExpiresAt.Add(time.Nanosecond)
		},
		"DisconnectsAt": func(l *BankLink) { l.DisconnectsAt = nil },
		"Unreachable":   func(l *BankLink) { l.Unreachable = true },
	}
	unchanged := map[string]func(l *BankLink){
		"ReadAt":  func(l *BankLink) { l.ReadAt = l.ReadAt.Add(time.Minute) },
		"Version": func(l *BankLink) { l.Version++ },
	}
	fields := reflect.TypeFor[BankLink]()
	require.Equal(t, fields.NumField(), len(changes)+len(unchanged))
	for i := range fields.NumField() {
		name := fields.Field(i).Name
		require.True(t, changes[name] != nil || unchanged[name] != nil, "no case for %s", name)
	}

	for name, change := range changes {
		before := newTestLink()
		link := before.Clone()
		change(link)
		require.True(t, link.ChangedFrom(before), name)
		require.True(t, before.ChangedFrom(link), name)
	}
	for name, change := range unchanged {
		before := newTestLink()
		link := before.Clone()
		change(link)
		require.False(t, link.ChangedFrom(before), name)
	}

	// Within an account, each of what it holds counts, and their order.
	for name, change := range map[string]func(a *BankAccount){
		"ID":                  func(a *BankAccount) { a.ID = NewAccountID() },
		"PlaidAccountID":      func(a *BankAccount) { a.PlaidAccountID = "x" },
		"PersistentAccountID": func(a *BankAccount) { a.PersistentAccountID = "x" },
		"Name":                func(a *BankAccount) { a.Name = "Renamed" },
		"Mask":                func(a *BankAccount) { a.Mask = "9999" },
		"Type":                func(a *BankAccount) { a.Type = AccountTypeSavings },
		"LinkedAt":            func(a *BankAccount) { a.LinkedAt = a.LinkedAt.Add(time.Nanosecond) },
	} {
		before := newTestLink()
		link := before.Clone()
		change(link.Accounts[1])
		require.True(t, link.ChangedFrom(before), name)
	}
	before := newTestLink()
	link := before.Clone()
	slices.Reverse(link.Accounts)
	require.True(t, link.ChangedFrom(before))

	// A time is the instant it names, and none is none.
	link = before.Clone()
	link.LinkedAt = link.LinkedAt.In(time.FixedZone("", 3600))
	*link.ConsentExpiresAt = link.ConsentExpiresAt.Local()
	link.Accounts[0].LinkedAt = link.Accounts[0].LinkedAt.In(time.FixedZone("", -3600))
	require.False(t, link.ChangedFrom(before))
	link.ItemError, link.ConsentExpiresAt, link.DisconnectsAt = nil, nil, nil
	require.True(t, link.ChangedFrom(before))
	require.True(t, before.ChangedFrom(link))
	require.False(t, link.ChangedFrom(link.Clone()))
	link.Accounts = nil
	require.True(t, link.ChangedFrom(before))
	require.False(t, link.ChangedFrom(link.Clone()))
}

func TestLinkCompletion_Link(t *testing.T) {
	expires := now.Add(24 * time.Hour)
	completion := &LinkCompletion{
		UserID:           model.MustGenerateUserID(),
		InstitutionID:    "ins_56",
		InstitutionName:  "Chase",
		Accounts:         []SharedAccount{shared("a", "persistent-a"), shared("b", "")},
		ConsentExpiresAt: &expires,
		ReadAt:           now.Add(-time.Second),
	}

	link := completion.Link(nil, "item-1", now)
	require.NotZero(t, link.ID)
	require.Len(t, link.Accounts, 2)
	require.Equal(t, &BankLink{
		ID:               link.ID,
		UserID:           completion.UserID,
		InstitutionID:    "ins_56",
		InstitutionName:  "Chase",
		ItemID:           "item-1",
		LinkedAt:         now,
		Accounts:         link.Accounts,
		ConsentExpiresAt: &expires,
		ReadAt:           completion.ReadAt,
		Version:          1,
	}, link)

	// What Plaid reported of the old connection goes with it.
	earlier := link.Clone()
	earlier.Version = 7
	earlier.ItemError = &plaid.ItemError{ErrorCode: plaid.CodeItemLoginRequired}
	earlier.Unreachable = true
	earlier.DisconnectsAt = ptr(now.Add(time.Hour))
	before := earlier.Clone()
	completion.ConsentExpiresAt = nil
	completion.Accounts = []SharedAccount{shared("a2", "persistent-a"), shared("b2", "")}

	later := now.Add(time.Hour)
	carried := completion.Link(earlier, "item-2", later)
	require.Equal(t, before, earlier)
	require.Equal(t, earlier.ID, carried.ID)
	require.Equal(t, now, carried.LinkedAt)
	require.Equal(t, "item-2", carried.ItemID)
	require.Equal(t, uint64(8), carried.Version)
	require.Nil(t, carried.ItemError)
	require.Nil(t, carried.ConsentExpiresAt)
	require.Nil(t, carried.DisconnectsAt)
	require.False(t, carried.Unreachable)
	require.Equal(t, earlier.Accounts[0].ID, carried.Accounts[0].ID)
	require.NotEqual(t, earlier.Accounts[1].ID, carried.Accounts[1].ID)
	require.Equal(t, later, carried.Accounts[1].LinkedAt)

	// It shares nothing with what it was made from.
	user := append([]byte(nil), completion.UserID.Value...)
	completion.ConsentExpiresAt = &expires
	carried = completion.Link(earlier, "item-2", later)
	carried.UserID.Value[0] ^= 0xff
	carried.Accounts[0].Name = "scribbled"
	*carried.ConsentExpiresAt = time.Time{}
	require.Equal(t, user, completion.UserID.Value)
	require.Equal(t, now.Add(24*time.Hour), expires)
	require.Equal(t, before, earlier)
}

func TestLinkCompletion_Connection(t *testing.T) {
	dueAt, createdAt := now, linkedAt
	claimed := &Connection{
		ItemID: "item", UserID: model.MustGenerateUserID(), Attempt: IdempotencyKey{1}, AccessToken: EncryptedToken("token"),
		State: ConnectionPending, ClaimedAt: now, CleanupDueAt: &dueAt,
	}
	before := claimed.Clone()
	completion := &LinkCompletion{InstitutionID: "ins_56", ItemCreatedAt: &createdAt}

	linked := completion.Connection(claimed)
	want := before.Clone()
	want.State, want.InstitutionID, want.ItemCreatedAt, want.CleanupDueAt = ConnectionLinked, "ins_56", ptr(linkedAt), nil
	require.Equal(t, want, linked)

	// It shares nothing with what it was made from.
	linked.UserID.Value[0] ^= 0xff
	*linked.ItemCreatedAt = time.Time{}
	require.Equal(t, before, claimed)
	require.Equal(t, linkedAt, createdAt)

	completion.ItemCreatedAt = nil
	require.Nil(t, completion.Connection(claimed).ItemCreatedAt)
}

func TestConnection_Supersedes(t *testing.T) {
	// made is a connection made at Plaid, and claimed, so long after now; a nil
	// time is one Plaid did not say.
	made := func(createdAt *time.Duration, claimedAt time.Duration) *Connection {
		c := &Connection{ClaimedAt: now.Add(claimedAt)}
		if createdAt != nil {
			c.ItemCreatedAt = ptr(now.Add(*createdAt))
		}
		return c
	}
	const s = time.Second
	for name, tc := range map[string]struct {
		running, other *Connection
		want           bool
	}{
		// Plaid's word goes, whenever either was claimed.
		"made later":                   {made(ptr(s), 0), made(ptr(0*s), 0), true},
		"made later, claimed earlier":  {made(ptr(s), 0), made(ptr(0*s), s), true},
		"made earlier":                 {made(ptr(0*s), 0), made(ptr(s), 0), false},
		"made earlier, claimed later":  {made(ptr(0*s), s), made(ptr(s), 0), false},
		"same second, claimed later":   {made(ptr(s), 1), made(ptr(s), 0), true},
		"same second, claimed at once": {made(ptr(s), 0), made(ptr(s), 0), false},
		"same second, claimed earlier": {made(ptr(s), 0), made(ptr(s), 1), false},

		// Where it said nothing of one, when they were claimed decides, and
		// never one's claim against the other's making.
		"neither known, claimed later":         {made(nil, 1), made(nil, 0), true},
		"neither known, claimed at once":       {made(nil, 0), made(nil, 0), false},
		"neither known, claimed earlier":       {made(nil, 0), made(nil, 1), false},
		"running not known, claimed later":     {made(nil, 2*s), made(ptr(3*s), s), true},
		"running not known, claimed earlier":   {made(nil, 2*s), made(ptr(s), 3*s), false},
		"finishing not known, claimed earlier": {made(ptr(s), 3*s), made(nil, 2*s), true},
		"finishing not known, claimed later":   {made(ptr(3*s), s), made(nil, 2*s), false},
	} {
		require.Equal(t, tc.want, tc.running.Supersedes(tc.other), name)
	}
}

func TestUsage_AtLimit(t *testing.T) {
	require.False(t, (&Usage{}).AtLimit())
	require.False(t, (&Usage{LinkCount: MaxBankLinks - 1}).AtLimit())
	require.True(t, (&Usage{LinkCount: MaxBankLinks}).AtLimit())
}

func TestUsage_IsRateLimited(t *testing.T) {
	// times is n links, the first at the time and the rest a second apart.
	times := func(first time.Time, n int) []time.Time {
		var out []time.Time
		for i := range n {
			out = append(out, first.Add(time.Duration(i)*time.Second))
		}
		return out
	}
	require.False(t, (&Usage{}).IsRateLimited(now))
	require.False(t, (&Usage{RecentLinks: times(now.Add(-time.Hour), MaxRecentLinks-1)}).IsRateLimited(now))
	require.True(t, (&Usage{RecentLinks: times(now.Add(-time.Hour), MaxRecentLinks)}).IsRateLimited(now))

	// The limit passes the moment the oldest is RecentLinkWindow old.
	usage := &Usage{RecentLinks: times(now, MaxRecentLinks)}
	require.True(t, usage.IsRateLimited(now.Add(RecentLinkWindow-time.Nanosecond)))
	require.False(t, usage.IsRateLimited(now.Add(RecentLinkWindow)))
}

func TestAddRecentLink(t *testing.T) {
	var recent []time.Time
	for i := range MaxRecentLinks + 3 {
		before := append([]time.Time(nil), recent...)
		added := AddRecentLink(recent, now.Add(time.Duration(i)*time.Second))
		require.Equal(t, before, append([]time.Time(nil), recent...))
		require.Len(t, added, min(i+1, MaxRecentLinks))
		require.Equal(t, now.Add(time.Duration(i)*time.Second), added[len(added)-1])
		recent = added
	}
	require.Equal(t, now.Add(3*time.Second), recent[0])

	// It leaves what it was given alone even where that has room to grow.
	roomy := append(make([]time.Time, 0, 4), now)
	AddRecentLink(roomy, now.Add(time.Second))
	require.Zero(t, roomy[:2][1])
}

func TestAnswer_IsRefusal(t *testing.T) {
	for _, answer := range []Answer{AnswerDenied, AnswerKYCRequired, AnswerLimitReached, AnswerInvalidPublicToken, AnswerNoEligibleAccounts, AnswerRateLimited} {
		require.True(t, answer.IsRefusal(), answer)
	}
	for _, answer := range []Answer{AnswerNone, AnswerOK, "other"} {
		require.False(t, answer.IsRefusal(), answer)
	}
}

func TestValidate(t *testing.T) {
	user := model.MustGenerateUserID()
	shortUser := &commonpb.UserId{Value: user.Value[:model.UserIDSize-1]}

	claim := func(mutate func(c *ConnectionClaim)) error {
		c := &ConnectionClaim{UserID: user, ItemID: "item", AccessToken: EncryptedToken("token")}
		mutate(c)
		return c.Validate()
	}
	completion := func(mutate func(c *LinkCompletion)) error {
		c := &LinkCompletion{
			UserID: user, InstitutionID: "ins_1", InstitutionName: "Bank",
			Accounts: []SharedAccount{shared("a", ""), shared("b", "")}, ReadAt: now,
		}
		mutate(c)
		return c.Validate()
	}
	read := func(mutate func(r *LinkRead)) error {
		r := &LinkRead{ItemID: "item", StartedAt: now, AccountsKnown: true, Accounts: []SharedAccount{shared("a", ""), shared("b", "")}}
		mutate(r)
		return r.Validate()
	}

	for name, err := range map[string]error{
		"claim":      claim(func(*ConnectionClaim) {}),
		"completion": completion(func(*LinkCompletion) {}),
		"completion, longest texts": completion(func(c *LinkCompletion) {
			c.InstitutionID, c.InstitutionName = strings.Repeat("é", 64), strings.Repeat("é", 256)
			c.Accounts[0].Name, c.Accounts[0].Mask = strings.Repeat("é", 256), strings.Repeat("é", 4)
		}),
		"completion, no account name": completion(func(c *LinkCompletion) { c.Accounts[0].Name, c.Accounts[0].Mask = "", "" }),
		"completion, savings":         completion(func(c *LinkCompletion) { c.Accounts[0].Type = AccountTypeSavings }),
		"completion, same persistent": completion(func(c *LinkCompletion) { c.Accounts = []SharedAccount{shared("a", "p"), shared("b", "p")} }),
		"completion, item creation":   completion(func(c *LinkCompletion) { c.ItemCreatedAt = ptr(now) }),
		"read":                        read(func(*LinkRead) {}),
		"read, no accounts":           read(func(r *LinkRead) { r.Accounts = nil }),
		"refusal":                     ValidateRefusal(user, AnswerDenied),
	} {
		require.NoError(t, err, name)
	}

	for name, err := range map[string]error{
		"claim, no user":                  claim(func(c *ConnectionClaim) { c.UserID = nil }),
		"claim, short user":               claim(func(c *ConnectionClaim) { c.UserID = shortUser }),
		"claim, no item":                  claim(func(c *ConnectionClaim) { c.ItemID = "" }),
		"claim, no token":                 claim(func(c *ConnectionClaim) { c.AccessToken = EncryptedToken{} }),
		"completion, short user":          completion(func(c *LinkCompletion) { c.UserID = shortUser }),
		"completion, no institution":      completion(func(c *LinkCompletion) { c.InstitutionID = "" }),
		"completion, long institution":    completion(func(c *LinkCompletion) { c.InstitutionID = strings.Repeat("é", 65) }),
		"completion, no name":             completion(func(c *LinkCompletion) { c.InstitutionName = "" }),
		"completion, long name":           completion(func(c *LinkCompletion) { c.InstitutionName = strings.Repeat("é", 257) }),
		"completion, long account name":   completion(func(c *LinkCompletion) { c.Accounts[1].Name = strings.Repeat("é", 257) }),
		"completion, long account mask":   completion(func(c *LinkCompletion) { c.Accounts[1].Mask = strings.Repeat("é", 5) }),
		"completion, no accounts":         completion(func(c *LinkCompletion) { c.Accounts = nil }),
		"completion, zero item creation":  completion(func(c *LinkCompletion) { c.ItemCreatedAt = &time.Time{} }),
		"completion, no read time":        completion(func(c *LinkCompletion) { c.ReadAt = time.Time{} }),
		"completion, account with no id":  completion(func(c *LinkCompletion) { c.Accounts[1].PlaidAccountID = "" }),
		"completion, account of no type":  completion(func(c *LinkCompletion) { c.Accounts[1].Type = "" }),
		"completion, account of odd type": completion(func(c *LinkCompletion) { c.Accounts[1].Type = "money market" }),
		"completion, the same account":    completion(func(c *LinkCompletion) { c.Accounts[1].PlaidAccountID = "a" }),
		"read, no item":                   read(func(r *LinkRead) { r.ItemID = "" }),
		"read, no time":                   read(func(r *LinkRead) { r.StartedAt = time.Time{} }),
		"read, long account name":         read(func(r *LinkRead) { r.Accounts[1].Name = strings.Repeat("é", 257) }),
		"read, the same account":          read(func(r *LinkRead) { r.Accounts[1].PlaidAccountID = "a" }),
		"refusal, short user":             ValidateRefusal(shortUser, AnswerDenied),
		"refusal, no answer":              ValidateRefusal(user, AnswerNone),
		"refusal, not a refusal":          ValidateRefusal(user, AnswerOK),
		"refusal, not an answer":          ValidateRefusal(user, "other"),
	} {
		require.ErrorIs(t, err, ErrInvalidRecord, name)
	}

	// A refused claim does not say what its token is.
	require.NotContains(t, claim(func(c *ConnectionClaim) { c.ItemID, c.AccessToken = "", EncryptedToken("secret") }).Error(), "secret")
}

func TestClone(t *testing.T) {
	require.Nil(t, (*BankLink)(nil).Clone())
	require.Nil(t, (*Connection)(nil).Clone())
	require.Nil(t, (*Attempt)(nil).Clone())

	// What is wanted is copied by hand, since a Clone that shared something
	// would share it with every clone.
	link := newTestLink()
	userID, consent, disconnect, itemError := bytes.Clone(link.UserID.Value), *link.ConsentExpiresAt, *link.DisconnectsAt, *link.ItemError
	want := *link
	want.ConsentExpiresAt, want.DisconnectsAt, want.ItemError = &consent, &disconnect, &itemError
	want.Accounts = nil
	for _, a := range link.Accounts {
		account := *a
		want.Accounts = append(want.Accounts, &account)
	}
	c := link.Clone()
	require.Equal(t, link, c)
	c.UserID.Value[0] ^= 0xff
	c.Accounts[0].Name = "scribbled"
	c.Accounts[1] = nil
	c.ItemError.ErrorCode = "scribbled"
	*c.ConsentExpiresAt, *c.DisconnectsAt = time.Time{}, time.Time{}
	require.Equal(t, &want, link)
	require.Equal(t, userID, link.UserID.Value)
	// What is absent stays so.
	link.Accounts, link.ItemError, link.ConsentExpiresAt, link.DisconnectsAt = nil, nil, nil, nil
	require.Equal(t, link, link.Clone())

	user := model.MustGenerateUserID()
	userID = bytes.Clone(user.Value)
	newConnection := func() *Connection {
		return &Connection{
			ItemID: "item", UserID: user, AccessToken: EncryptedToken("token"),
			State: ConnectionPending, ClaimedAt: linkedAt, ItemCreatedAt: ptr(linkedAt), CleanupDueAt: ptr(now),
		}
	}
	connection := newConnection()
	cc := connection.Clone()
	require.Equal(t, connection, cc)
	cc.UserID.Value[0] ^= 0xff
	cc.AccessToken[0] ^= 0xff
	*cc.ItemCreatedAt = time.Time{}
	*cc.CleanupDueAt = time.Time{}
	require.Equal(t, newConnection(), connection)
	require.Equal(t, userID, connection.UserID.Value)
	connection.ItemCreatedAt, connection.CleanupDueAt = nil, nil
	require.Equal(t, connection, connection.Clone())

	attempt := &Attempt{UserID: user, Answer: AnswerOK, LinkID: NewLinkID(), CreatedAt: linkedAt, AnsweredAt: now}
	ca := attempt.Clone()
	require.Equal(t, attempt, ca)
	ca.UserID.Value[0] ^= 0xff
	require.Equal(t, userID, attempt.UserID.Value)
}
