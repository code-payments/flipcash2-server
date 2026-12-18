package tests

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/offramp/coinbase"
)

// RunStoreTests runs the shared coinbase.Store test suite against s. teardown
// is called after each test to reset the store.
func RunStoreTests(t *testing.T, s coinbase.Store, teardown func()) {
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, s coinbase.Store)
	}{
		{"NothingStored", testStore_NothingStored},
		{"RefusesInvalidInput", testStore_RefusesInvalidInput},

		{"AchAgreement", testStore_AchAgreement},
		{"ConcurrentAchAgreements", testStore_ConcurrentAchAgreements},
		{"CoinbaseAccount", testStore_CoinbaseAccount},
		{"ConcurrentCoinbaseAccounts", testStore_ConcurrentCoinbaseAccounts},
		{"DepositAddress", testStore_DepositAddress},
		{"ConcurrentDepositAddresses", testStore_ConcurrentDepositAddresses},
		{"UserAndBankAccounts", testStore_UserAndBankAccounts},

		{"EnableLease", testStore_EnableLease},
		{"ConcurrentEnableLeases", testStore_ConcurrentEnableLeases},
		{"FinishEnable", testStore_FinishEnable},
		{"FinishEnableRelink", testStore_FinishEnableRelink},
		{"ReleaseEnableLease", testStore_ReleaseEnableLease},
		{"UpdateBankAccount", testStore_UpdateBankAccount},
		{"UpdateBankAccountRules", testStore_UpdateBankAccountRules},
		{"UpdateBankAccountRelink", testStore_UpdateBankAccountRelink},
		{"DeleteBankAccount", testStore_DeleteBankAccount},
		{"ConcurrentAccountWrites", testStore_ConcurrentAccountWrites},
		{"DeleteWhileTaking", testStore_DeleteWhileTaking},

		{"CreatePayout", testStore_CreatePayout},
		{"CreatePayoutAgain", testStore_CreatePayoutAgain},
		{"CreatePayoutDepositAddress", testStore_CreatePayoutDepositAddress},
		{"ConcurrentCreatePayouts", testStore_ConcurrentCreatePayouts},
		{"ListPayouts", testStore_ListPayouts},
		{"UpdatePayout", testStore_UpdatePayout},
		{"UpdatePayoutRules", testStore_UpdatePayoutRules},
		{"ConcurrentUpdatePayouts", testStore_ConcurrentUpdatePayouts},
		{"Transfers", testStore_Transfers},
		{"ConcurrentTransfers", testStore_ConcurrentTransfers},
		{"PayoutMoves", testStore_PayoutMoves},
		{"PayoutMoneyRules", testStore_PayoutMoneyRules},

		{"DueListing", testStore_DueListing},
		{"Claim", testStore_Claim},
		{"ConcurrentClaims", testStore_ConcurrentClaims},
		{"Nudge", testStore_Nudge},
		{"NudgeSurvivesUpdate", testStore_NudgeSurvivesUpdate},
		{"ConcurrentNudgeAndUpdate", testStore_ConcurrentNudgeAndUpdate},

		{"Sweep", testStore_Sweep},
		{"ConcurrentSweeps", testStore_ConcurrentSweeps},

		{"UsersAreIsolated", testStore_UsersAreIsolated},
		{"ReturnsCopies", testStore_ReturnsCopies},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer teardown()
			tc.run(t, s)
		})
	}
}

// listedTimeout bounds how long the due listings may trail a write: the
// DynamoDB store reads a GSI, which is eventually consistent.
const (
	listedTimeout  = 5 * time.Second
	listedInterval = 20 * time.Millisecond
)

// base is the time the tests count from. It has nanoseconds set, so a store
// that kept less would fail the comparisons.
var base = time.Now().UTC().Truncate(time.Second).Add(123_456_789 * time.Nanosecond)

// at is d after base.
func at(d time.Duration) time.Time { return base.Add(d) }

func ptr[T any](v T) *T { return &v }

func newAccountID() bankplaid.AccountID { return bankplaid.AccountID(uuid.New()) }
func newLinkID() bankplaid.LinkID       { return bankplaid.LinkID(uuid.New()) }

func newSwapID() coinbase.SwapID {
	var id coinbase.SwapID
	_, _ = rand.Read(id[:])
	return id
}

// newCoinbaseID is a new ID of Coinbase's of the kind, as in "transfer".
func newCoinbaseID(kind string) string { return kind + "_" + uuid.NewString() }

func newAddress() string {
	var key [32]byte
	_, _ = rand.Read(key[:])
	return base58.Encode(key[:])
}

// achAt is a user's agreement to the ACH authorization, at base plus d.
func achAt(d time.Duration) coinbase.AchAgreement {
	return coinbase.AchAgreement{VersionID: "ach-2026-12", AgreedAt: at(d), IPAddress: "192.0.2.1", UserAgent: "Flipcash/1.0"}
}

// versionAt is what a bank account keeps of achAt(d).
func versionAt(d time.Duration) coinbase.AchVersion {
	return achAt(d).Version()
}

// enabledWith is an enable's outcome with the payment method, made on a new
// Plaid connection, under a new Plaid account ID.
func enabledWith(paymentMethodID string, ach coinbase.AchVersion) *coinbase.EnableOutcome {
	return &coinbase.EnableOutcome{PaymentMethodID: paymentMethodID, ItemID: newItemID(), PlaidAccountID: newPlaidAccountID(), Ach: ach}
}

// newItemID is a new ID of Plaid's for a connection.
func newItemID() string { return strings.ReplaceAll(uuid.NewString(), "-", "") }

// newPlaidAccountID is a new ID of Plaid's for an account on a connection.
func newPlaidAccountID() string { return "acct_" + strings.ReplaceAll(uuid.NewString(), "-", "") }

func refusedBy(by coinbase.RefusedBy, code string) *coinbase.EnableOutcome {
	return &coinbase.EnableOutcome{RefusedBy: by, Refusal: code}
}

// relinkOn is an enable's outcome that the account's bank must be linked
// again, the account not to be enabled on the Plaid connection itemID under
// plaidAccountID.
func relinkOn(itemID, plaidAccountID string) *coinbase.EnableOutcome {
	return &coinbase.EnableOutcome{RelinkRequired: true, ItemID: itemID, PlaidAccountID: plaidAccountID}
}

// newPayout is a payout of the user's just started at startedAt, due a minute
// later.
func newPayout(user *commonpb.UserId, startedAt time.Time) *coinbase.Payout {
	return &coinbase.Payout{
		ID:     coinbase.NewPayoutID(startedAt),
		UserID: user,
		SwapID: newSwapID(),
		Account: coinbase.PaidAccount{
			ID:              newAccountID(),
			LinkID:          newLinkID(),
			Name:            "Plaid Checking",
			Mask:            "0000",
			Type:            bankplaid.AccountTypeChecking,
			LinkedAt:        startedAt.Add(-time.Hour),
			InstitutionID:   "ins_" + uuid.NewString(),
			InstitutionName: "Bank",
		},
		DepositAddress: addressOf(user),
		AmountCents:    10_000,
		// An address of the range set aside for documentation.
		RequesterIPAddress: "192.0.2.1",
		Status:             coinbase.PayoutAwaitingDeposit,
		Step:               "awaiting_deposit",
		StartedAt:          startedAt,
		DueAt:              ptr(startedAt.Add(time.Minute)),
	}
}

// created is p as CreatePayout records it.
func created(p *coinbase.Payout) *coinbase.Payout {
	out := p.Clone()
	out.Version = 1
	out.UpdatedAt = p.StartedAt
	return out
}

// mustCreate records p, its user set up first (see mustSetUp).
func mustCreate(t *testing.T, s coinbase.Store, p *coinbase.Payout) *coinbase.Payout {
	t.Helper()
	mustSetUp(t, s, p.UserID)
	got, ok, err := s.CreatePayout(context.Background(), p)
	require.NoError(t, err)
	require.True(t, ok)
	requirePayout(t, created(p), got)
	return got
}

func mustTake(t *testing.T, s coinbase.Store, user *commonpb.UserId, id bankplaid.AccountID, link bankplaid.LinkID, now time.Time) *coinbase.BankAccount {
	t.Helper()
	account, err := s.TakeEnableLease(context.Background(), user, id, link, now, now.Add(time.Minute))
	require.NoError(t, err)
	return account
}

// mustEnable records a new account of the user's, enabled at now.
func mustEnable(t *testing.T, s coinbase.Store, user *commonpb.UserId, now time.Time) *coinbase.BankAccount {
	t.Helper()
	taken := mustTake(t, s, user, newAccountID(), newLinkID(), now)
	account, err := s.FinishEnable(context.Background(), user, taken.ID, taken.Version, enabledWith(newCoinbaseID("paymentMethod"), versionAt(-time.Hour)), now)
	require.NoError(t, err)
	return account
}

// mustSetUp records the user with the Coinbase account and deposit address
// that are theirs in these tests (coinbaseAccountOf, addressOf,
// addressIDOf), the address active, as many times as it is called.
func mustSetUp(t *testing.T, s coinbase.Store, user *commonpb.UserId) *coinbase.User {
	t.Helper()
	ctx := context.Background()
	_, err := s.SetCoinbaseAccount(ctx, user, coinbaseAccountOf(user))
	require.NoError(t, err)
	u, err := s.SetDepositAddress(ctx, user, addressOf(user), addressIDOf(user), true)
	require.NoError(t, err)
	return u
}

// addressIDOf is Coinbase's ID of the user's deposit address in these tests.
func addressIDOf(user *commonpb.UserId) string {
	return "depositDestination_" + hex.EncodeToString(user.Value)
}

// coinbaseAccountOf is the user's Coinbase account in these tests.
func coinbaseAccountOf(user *commonpb.UserId) string {
	return "account_" + hex.EncodeToString(user.Value)
}

// addressOf is the user's deposit address in these tests: their ID twice, in
// base58.
func addressOf(user *commonpb.UserId) string {
	return base58.Encode(append(slices.Clone(user.Value), user.Value...))
}

// markPaid makes p PAID: its deposit and withdrawal known, made up if it has
// none, and the bank paid the whole amount. Its due time is the caller's.
func markPaid(p *coinbase.Payout) {
	if p.DepositTransferID == "" {
		p.DepositTransferID = newCoinbaseID("transfer")
	}
	if p.WithdrawalTransferID == "" {
		p.WithdrawalTransferID, p.WithdrawalAttempt = newCoinbaseID("transfer"), max(p.WithdrawalAttempt, 1)
	}
	p.Status, p.BankAmountCents = coinbase.PayoutPaid, ptr(p.AmountCents)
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

// The canonical forms below make records that are the same compare equal
// whichever store they came from: times as UTC instants, user IDs as fresh
// messages.

func canonTime(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return time.Unix(0, t.UnixNano()).UTC()
}

func canonTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	return ptr(canonTime(*t))
}

func canonUserID(u *commonpb.UserId) *commonpb.UserId {
	if u == nil {
		return nil
	}
	return &commonpb.UserId{Value: bytes.Clone(u.Value)}
}

func canonAch(a *coinbase.AchAgreement) *coinbase.AchAgreement {
	if a == nil {
		return nil
	}
	c := *a
	c.AgreedAt = canonTime(a.AgreedAt)
	return &c
}

func canonAchVersion(v *coinbase.AchVersion) *coinbase.AchVersion {
	if v == nil {
		return nil
	}
	return &coinbase.AchVersion{VersionID: v.VersionID, AgreedAt: canonTime(v.AgreedAt)}
}

func canonUser(u *coinbase.User) *coinbase.User {
	if u == nil {
		return nil
	}
	c := u.Clone()
	c.UserID = canonUserID(u.UserID)
	c.Ach = canonAch(u.Ach)
	return c
}

func canonAccount(a *coinbase.BankAccount) *coinbase.BankAccount {
	if a == nil {
		return nil
	}
	c := a.Clone()
	c.UserID = canonUserID(a.UserID)
	c.Ach = canonAchVersion(a.Ach)
	c.EnablingUntil = canonTimePtr(a.EnablingUntil)
	c.DueAt = canonTimePtr(a.DueAt)
	c.CreatedAt = canonTime(a.CreatedAt)
	c.UpdatedAt = canonTime(a.UpdatedAt)
	return c
}

func canonPayout(p *coinbase.Payout) *coinbase.Payout {
	if p == nil {
		return nil
	}
	c := p.Clone()
	c.UserID = canonUserID(p.UserID)
	c.Account.LinkedAt = canonTime(p.Account.LinkedAt)
	c.StartedAt = canonTime(p.StartedAt)
	c.UpdatedAt = canonTime(p.UpdatedAt)
	c.DueAt = canonTimePtr(p.DueAt)
	return c
}

func canonSweep(s *coinbase.Sweep) *coinbase.Sweep {
	c := s.Clone()
	c.LastStartedAt = canonTimePtr(s.LastStartedAt)
	c.HeldUntil = canonTimePtr(s.HeldUntil)
	return c
}

func requireUser(t *testing.T, want, got *coinbase.User) {
	t.Helper()
	require.Equal(t, canonUser(want), canonUser(got))
}

func requireAccount(t *testing.T, want, got *coinbase.BankAccount) {
	t.Helper()
	require.Equal(t, canonAccount(want), canonAccount(got))
}

func requirePayout(t *testing.T, want, got *coinbase.Payout) {
	t.Helper()
	require.Equal(t, canonPayout(want), canonPayout(got))
}

func requireSweep(t *testing.T, want, got *coinbase.Sweep) {
	t.Helper()
	require.Equal(t, canonSweep(want), canonSweep(got))
}

func requireStoredUser(t *testing.T, s coinbase.Store, want *coinbase.User) {
	t.Helper()
	got, err := s.GetUser(context.Background(), want.UserID)
	require.NoError(t, err)
	requireUser(t, want, got)
}

func requireStoredAccount(t *testing.T, s coinbase.Store, want *coinbase.BankAccount) {
	t.Helper()
	got, err := s.GetBankAccount(context.Background(), want.UserID, want.ID)
	require.NoError(t, err)
	requireAccount(t, want, got)
}

func requireStoredPayout(t *testing.T, s coinbase.Store, want *coinbase.Payout) {
	t.Helper()
	got, err := s.GetPayout(context.Background(), want.UserID, want.ID)
	require.NoError(t, err)
	requirePayout(t, want, got)
}

// requirePayoutsDue waits for the payout listing to be want, in order.
func requirePayoutsDue(t *testing.T, s coinbase.Store, asOf time.Time, limit int, want ...coinbase.PayoutID) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		due, err := s.GetPayoutsDue(context.Background(), asOf, limit)
		require.NoError(c, err)
		got := []coinbase.PayoutID{}
		for _, p := range due {
			got = append(got, p.ID)
		}
		require.Equal(c, append([]coinbase.PayoutID{}, want...), got)
	}, listedTimeout, listedInterval)
}

// requireAccountsDue waits for the bank account listing to be want, in order.
func requireAccountsDue(t *testing.T, s coinbase.Store, asOf time.Time, limit int, want ...bankplaid.AccountID) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		due, err := s.GetBankAccountsDue(context.Background(), asOf, limit)
		require.NoError(c, err)
		got := []bankplaid.AccountID{}
		for _, a := range due {
			got = append(got, a.ID)
		}
		require.Equal(c, append([]bankplaid.AccountID{}, want...), got)
	}, listedTimeout, listedInterval)
}

func testStore_NothingStored(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	_, err := s.GetUser(ctx, user)
	require.ErrorIs(t, err, coinbase.ErrUserNotFound)
	_, err = s.GetUserByCoinbaseAccount(ctx, newCoinbaseID("account"))
	require.ErrorIs(t, err, coinbase.ErrUserNotFound)
	u, accounts, err := s.GetUserAndBankAccounts(ctx, user)
	require.NoError(t, err)
	require.Nil(t, u)
	require.Empty(t, accounts)

	id := newAccountID()
	_, err = s.GetBankAccount(ctx, user, id)
	require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound)
	_, err = s.FinishEnable(ctx, user, id, 1, enabledWith(newCoinbaseID("paymentMethod"), versionAt(0)), base)
	require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound)
	_, err = s.ReleaseEnableLease(ctx, user, id, 1, base)
	require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound)
	require.NoError(t, s.DeleteBankAccount(ctx, user, id, 1))
	require.ErrorIs(t, s.NudgeBankAccount(ctx, user, id, base), coinbase.ErrBankAccountNotFound)
	_, err = s.ClaimBankAccount(ctx, user, id, base, at(time.Hour))
	require.ErrorIs(t, err, coinbase.ErrNotDue)

	p := newPayout(user, base)
	_, err = s.GetPayout(ctx, user, p.ID)
	require.ErrorIs(t, err, coinbase.ErrPayoutNotFound)
	_, err = s.GetPayoutBySwap(ctx, p.SwapID)
	require.ErrorIs(t, err, coinbase.ErrPayoutNotFound)
	_, err = s.GetPayoutByTransfer(ctx, newCoinbaseID("transfer"))
	require.ErrorIs(t, err, coinbase.ErrPayoutNotFound)
	_, err = s.UpdatePayout(ctx, created(p), base)
	require.ErrorIs(t, err, coinbase.ErrPayoutNotFound)
	require.ErrorIs(t, s.NudgePayout(ctx, user, p.ID, base), coinbase.ErrPayoutNotFound)
	_, err = s.ClaimPayout(ctx, user, p.ID, base, at(time.Hour))
	require.ErrorIs(t, err, coinbase.ErrNotDue)
	payouts, err := s.ListPayouts(ctx, user, nil, 10)
	require.NoError(t, err)
	require.Empty(t, payouts)

	requirePayoutsDue(t, s, at(365*24*time.Hour), 10)
	requireAccountsDue(t, s, at(365*24*time.Hour), 10)

	sweep, err := s.GetSweep(ctx)
	require.NoError(t, err)
	requireSweep(t, &coinbase.Sweep{}, sweep)
	_, err = s.FinishSweep(ctx, 0, base)
	require.ErrorIs(t, err, coinbase.ErrStale)

	_, err = s.MarkDepositAddressActive(ctx, user, addressOf(user), addressIDOf(user))
	require.ErrorIs(t, err, coinbase.ErrDepositAddressMismatch)

	// Reading, and refusing, made nothing.
	_, err = s.GetUser(ctx, user)
	require.ErrorIs(t, err, coinbase.ErrUserNotFound)
	_, err = s.GetBankAccount(ctx, user, id)
	require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound)
}

func testStore_RefusesInvalidInput(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	short := &commonpb.UserId{Value: user.Value[:15]}

	// Users.
	_, err := s.RecordAchAgreement(ctx, short, achAt(0))
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	for name, change := range map[string]func(*coinbase.AchAgreement){
		"no version":         func(a *coinbase.AchAgreement) { a.VersionID = "" },
		"long version":       func(a *coinbase.AchAgreement) { a.VersionID = strings.Repeat("é", coinbase.MaxAchVersionIDLength+1) },
		"no time":            func(a *coinbase.AchAgreement) { a.AgreedAt = time.Time{} },
		"no ip":              func(a *coinbase.AchAgreement) { a.IPAddress = "" },
		"short ipv4":         func(a *coinbase.AchAgreement) { a.IPAddress = "192.0.2" },
		"ip with port":       func(a *coinbase.AchAgreement) { a.IPAddress = "192.0.2.1:443" },
		"ip with zone":       func(a *coinbase.AchAgreement) { a.IPAddress = "fe80::1%eth0" },
		"leading zero":       func(a *coinbase.AchAgreement) { a.IPAddress = "192.0.2.01" },
		"ip with spaces":     func(a *coinbase.AchAgreement) { a.IPAddress = " 192.0.2.1" },
		"host name":          func(a *coinbase.AchAgreement) { a.IPAddress = "localhost" },
		"no user agent":      func(a *coinbase.AchAgreement) { a.UserAgent = "" },
		"blank user agent":   func(a *coinbase.AchAgreement) { a.UserAgent = " \t\r\n " },
		"invalid user agent": func(a *coinbase.AchAgreement) { a.UserAgent = "Flipcash/1.0 \xff" },
		"long user agent":    func(a *coinbase.AchAgreement) { a.UserAgent = strings.Repeat("a", coinbase.MaxUserAgentLength+1) },
		"long rune user agent": func(a *coinbase.AchAgreement) {
			a.UserAgent = strings.Repeat("é", coinbase.MaxUserAgentLength/2) + "a"
		},
	} {
		ach := achAt(0)
		change(&ach)
		_, err := s.RecordAchAgreement(ctx, user, ach)
		require.ErrorIs(t, err, coinbase.ErrInvalidRecord, name)
	}
	_, err = s.GetUser(ctx, user)
	require.ErrorIs(t, err, coinbase.ErrUserNotFound)
	_, err = s.SetCoinbaseAccount(ctx, short, newCoinbaseID("account"))
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	for _, id := range []string{"", "account with spaces", strings.Repeat("a", coinbase.MaxCoinbaseIDLength+1), "account#1"} {
		_, err := s.SetCoinbaseAccount(ctx, user, id)
		require.ErrorIs(t, err, coinbase.ErrInvalidRecord, "%q", id)
	}
	_, err = s.SetDepositAddress(ctx, short, newAddress(), newCoinbaseID("depositDestination"), true)
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	_, err = s.MarkDepositAddressActive(ctx, short, newAddress(), newCoinbaseID("depositDestination"))
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	for name, address := range map[string][2]string{
		"not base58": {"0OIl", newCoinbaseID("depositDestination")},
		"short":      {base58.Encode(make([]byte, 31)), newCoinbaseID("depositDestination")},
		"no id":      {newAddress(), ""},
	} {
		for _, active := range []bool{false, true} {
			_, err := s.SetDepositAddress(ctx, user, address[0], address[1], active)
			require.ErrorIs(t, err, coinbase.ErrInvalidRecord, name)
		}
	}
	_, err = s.GetUser(ctx, user)
	require.ErrorIs(t, err, coinbase.ErrUserNotFound)

	// Bank accounts.
	id, link := newAccountID(), newLinkID()
	for name, take := range map[string]func() error{
		"user": func() error { _, err := s.TakeEnableLease(ctx, short, id, link, base, at(time.Minute)); return err },
		"account": func() error {
			_, err := s.TakeEnableLease(ctx, user, bankplaid.AccountID{}, link, base, at(time.Minute))
			return err
		},
		"link": func() error {
			_, err := s.TakeEnableLease(ctx, user, id, bankplaid.LinkID{}, base, at(time.Minute))
			return err
		},
		"until": func() error { _, err := s.TakeEnableLease(ctx, user, id, link, base, base); return err },
	} {
		require.ErrorIs(t, take(), coinbase.ErrInvalidRecord, name)
	}
	_, err = s.GetBankAccount(ctx, user, id)
	require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound)

	taken := mustTake(t, s, user, id, link, base)
	_, err = s.TakeEnableLease(ctx, user, id, newLinkID(), at(time.Hour), at(2*time.Hour))
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord, "another link")
	for name, outcome := range map[string]*coinbase.EnableOutcome{
		"neither":        {},
		"both":           {PaymentMethodID: newCoinbaseID("paymentMethod"), Ach: versionAt(0), RefusedBy: coinbase.RefusedByCoinbase, Refusal: "invalid_request"},
		"payment method": enabledWith("payment method", versionAt(0)),
		"no ach":         enabledWith(newCoinbaseID("paymentMethod"), coinbase.AchVersion{}),
		"no item id":     {PaymentMethodID: newCoinbaseID("paymentMethod"), PlaidAccountID: newPlaidAccountID(), Ach: versionAt(0)},
		"long item id":   {PaymentMethodID: newCoinbaseID("paymentMethod"), ItemID: strings.Repeat("a", coinbase.MaxItemIDLength+1), PlaidAccountID: newPlaidAccountID(), Ach: versionAt(0)},
		"item id only":   {ItemID: newItemID(), PlaidAccountID: newPlaidAccountID()},
		"refusal item":   {RefusedBy: coinbase.RefusedByPlaid, Refusal: "NO_AUTH_ACCOUNTS", ItemID: newItemID()},

		"no plaid account id":       {PaymentMethodID: newCoinbaseID("paymentMethod"), ItemID: newItemID(), Ach: versionAt(0)},
		"long plaid account id":     {PaymentMethodID: newCoinbaseID("paymentMethod"), ItemID: newItemID(), PlaidAccountID: strings.Repeat("a", coinbase.MaxPlaidAccountIDLength+1), Ach: versionAt(0)},
		"invalid plaid account":     {PaymentMethodID: newCoinbaseID("paymentMethod"), ItemID: newItemID(), PlaidAccountID: "\xff", Ach: versionAt(0)},
		"refusal plaid account":     {RefusedBy: coinbase.RefusedByPlaid, Refusal: "NO_AUTH_ACCOUNTS", PlaidAccountID: newPlaidAccountID()},
		"relink no plaid account":   {RelinkRequired: true, ItemID: newItemID()},
		"refused by":                refusedBy("bank", "invalid_request"),
		"no refusal":                refusedBy(coinbase.RefusedByPlaid, ""),
		"free text":                 refusedBy(coinbase.RefusedByCoinbase, "Account holder name does not match"),
		"long refusal":              refusedBy(coinbase.RefusedByCoinbase, strings.Repeat("a", coinbase.MaxRefusalLength+1)),
		"refusal ach":               {RefusedBy: coinbase.RefusedByPlaid, Refusal: "NO_AUTH_ACCOUNTS", Ach: versionAt(0)},
		"relink enabled":            {PaymentMethodID: newCoinbaseID("paymentMethod"), ItemID: newItemID(), PlaidAccountID: newPlaidAccountID(), Ach: versionAt(0), RelinkRequired: true},
		"relink refused":            {RefusedBy: coinbase.RefusedByCoinbase, Refusal: "invalid_request", RelinkRequired: true},
		"relink no item":            {RelinkRequired: true, PlaidAccountID: newPlaidAccountID()},
		"relink long":               {RelinkRequired: true, ItemID: strings.Repeat("a", coinbase.MaxItemIDLength+1), PlaidAccountID: newPlaidAccountID()},
		"relink ach":                {RelinkRequired: true, ItemID: newItemID(), PlaidAccountID: newPlaidAccountID(), Ach: versionAt(0)},
		"relink long plaid account": {RelinkRequired: true, ItemID: newItemID(), PlaidAccountID: strings.Repeat("a", coinbase.MaxPlaidAccountIDLength+1)},
	} {
		_, err := s.FinishEnable(ctx, user, id, taken.Version, outcome, base)
		require.ErrorIs(t, err, coinbase.ErrInvalidRecord, name)
	}
	for name, mutate := range map[string]func(a *coinbase.BankAccount){
		"user":      func(a *coinbase.BankAccount) { a.UserID = short },
		"state":     func(a *coinbase.BankAccount) { a.State = "other" },
		"no method": func(a *coinbase.BankAccount) { a.State = coinbase.BankAccountEnabled; a.Ach = ptr(versionAt(0)) },
		"no ach": func(a *coinbase.BankAccount) {
			a.State, a.PaymentMethodID = coinbase.BankAccountEnabled, newCoinbaseID("paymentMethod")
		},
		"repair":        func(a *coinbase.BankAccount) { a.State = coinbase.BankAccountNeedsRepair },
		"stray refusal": func(a *coinbase.BankAccount) { a.RefusedBy, a.Refusal = coinbase.RefusedByPlaid, "NO_AUTH_ACCOUNTS" },
		"zero due":      func(a *coinbase.BankAccount) { a.DueAt = &time.Time{} },
		"payment method": func(a *coinbase.BankAccount) {
			a.State, a.PaymentMethodID, a.ItemID, a.PlaidAccountID = coinbase.BankAccountNeedsRepair, "payment method", newItemID(), newPlaidAccountID()
		},
		"stray item id": func(a *coinbase.BankAccount) { a.ItemID, a.PlaidAccountID = newItemID(), newPlaidAccountID() },
		"no item id": func(a *coinbase.BankAccount) {
			a.State, a.PaymentMethodID, a.PlaidAccountID, a.Ach = coinbase.BankAccountEnabled, newCoinbaseID("paymentMethod"), newPlaidAccountID(), ptr(versionAt(0))
		},
		"long item id": func(a *coinbase.BankAccount) {
			a.State, a.PaymentMethodID, a.ItemID, a.PlaidAccountID = coinbase.BankAccountNeedsRepair, newCoinbaseID("paymentMethod"), strings.Repeat("a", coinbase.MaxItemIDLength+1), newPlaidAccountID()
		},
		// Plaid's ID of the account goes with the connection.
		"stray plaid account id": func(a *coinbase.BankAccount) { a.PlaidAccountID = newPlaidAccountID() },
		"no plaid account id": func(a *coinbase.BankAccount) {
			a.State, a.PaymentMethodID, a.ItemID, a.Ach = coinbase.BankAccountEnabled, newCoinbaseID("paymentMethod"), newItemID(), ptr(versionAt(0))
		},
		"long plaid account id": func(a *coinbase.BankAccount) {
			a.State, a.PaymentMethodID, a.ItemID, a.PlaidAccountID = coinbase.BankAccountNeedsRepair, newCoinbaseID("paymentMethod"), newItemID(), strings.Repeat("a", coinbase.MaxPlaidAccountIDLength+1)
		},
		// Not enabled, it keeps no payment method, nor the connection of one.
		"not enabled payment method": func(a *coinbase.BankAccount) {
			a.PaymentMethodID, a.ItemID, a.PlaidAccountID = newCoinbaseID("paymentMethod"), newItemID(), newPlaidAccountID()
		},
		// To be linked again, it has the connection it cannot be enabled on,
		// and its Plaid account ID there.
		"relink no item id": func(a *coinbase.BankAccount) {
			a.State, a.PlaidAccountID = coinbase.BankAccountRelinkRequired, newPlaidAccountID()
		},
		"relink no plaid account id": func(a *coinbase.BankAccount) {
			a.State, a.ItemID = coinbase.BankAccountRelinkRequired, newItemID()
		},
		"relink payment method no item id": func(a *coinbase.BankAccount) {
			a.State, a.PaymentMethodID, a.PlaidAccountID = coinbase.BankAccountRelinkRequired, newCoinbaseID("paymentMethod"), newPlaidAccountID()
		},
		"relink long item id": func(a *coinbase.BankAccount) {
			a.State, a.ItemID, a.PlaidAccountID = coinbase.BankAccountRelinkRequired, strings.Repeat("a", coinbase.MaxItemIDLength+1), newPlaidAccountID()
		},
	} {
		update := taken.Clone()
		mutate(update)
		_, err := s.UpdateBankAccount(ctx, update, base)
		require.ErrorIs(t, err, coinbase.ErrInvalidRecord, name)
	}
	requireStoredAccount(t, s, taken)

	// Payouts.
	for name, mutate := range map[string]func(p *coinbase.Payout){
		"user":             func(p *coinbase.Payout) { p.UserID = short },
		"id version":       func(p *coinbase.Payout) { p.ID = coinbase.PayoutID(uuid.New()) },
		"id time":          func(p *coinbase.Payout) { p.ID = coinbase.NewPayoutID(p.StartedAt.Add(time.Millisecond)) },
		"no start":         func(p *coinbase.Payout) { p.StartedAt = time.Time{} },
		"swap":             func(p *coinbase.Payout) { p.SwapID = coinbase.SwapID{} },
		"account":          func(p *coinbase.Payout) { p.Account.ID = bankplaid.AccountID{} },
		"link":             func(p *coinbase.Payout) { p.Account.LinkID = bankplaid.LinkID{} },
		"account name":     func(p *coinbase.Payout) { p.Account.Name = strings.Repeat("é", bankplaid.MaxAccountNameLength+1) },
		"account mask":     func(p *coinbase.Payout) { p.Account.Mask = "00000" },
		"account type":     func(p *coinbase.Payout) { p.Account.Type = "money market" },
		"account linked":   func(p *coinbase.Payout) { p.Account.LinkedAt = time.Time{} },
		"institution":      func(p *coinbase.Payout) { p.Account.InstitutionID = "" },
		"institution name": func(p *coinbase.Payout) { p.Account.InstitutionName = "" },
		"deposit address":  func(p *coinbase.Payout) { p.DepositAddress = "0OIl" },
		"amount":           func(p *coinbase.Payout) { p.AmountCents = 0 },
		"no ip":            func(p *coinbase.Payout) { p.RequesterIPAddress = "" },
		"ip short":         func(p *coinbase.Payout) { p.RequesterIPAddress = "192.0.2" },
		"ip port":          func(p *coinbase.Payout) { p.RequesterIPAddress = "192.0.2.1:443" },
		"ip zone":          func(p *coinbase.Payout) { p.RequesterIPAddress = "fe80::1%eth0" },
		"ip leading zero":  func(p *coinbase.Payout) { p.RequesterIPAddress = "192.0.2.01" },
		"ip host name":     func(p *coinbase.Payout) { p.RequesterIPAddress = "localhost" },
		"status":           func(p *coinbase.Payout) { p.Status = "other" },
		"step":             func(p *coinbase.Payout) { p.Step = coinbase.PayoutStep(strings.Repeat("a", coinbase.MaxStepLength+1)) },
		"not due":          func(p *coinbase.Payout) { p.DueAt = nil },
		"zero due":         func(p *coinbase.Payout) { p.DueAt = &time.Time{} },
		"return reason":    func(p *coinbase.Payout) { p.ReturnReason = coinbase.ReturnReasonNotPaid },
		"bank amount":      func(p *coinbase.Payout) { p.BankAmountCents = ptr(uint64(9_900)) },
		"returned amount":  func(p *coinbase.Payout) { p.ReturnedAmountCents = ptr(uint64(9_900)) },
		"transfer id":      func(p *coinbase.Payout) { p.DepositTransferID = "transfer id" },
		// Valid payouts, but not new ones.
		"paying":     func(p *coinbase.Payout) { p.Status = coinbase.PayoutPaying },
		"transfer":   func(p *coinbase.Payout) { p.DepositTransferID = newCoinbaseID("transfer") },
		"withdrawal": func(p *coinbase.Payout) { p.WithdrawalAttempt = 1 },
		"version":    func(p *coinbase.Payout) { p.Version = 1 },
		"nudges":     func(p *coinbase.Payout) { p.Nudges = 1 },
	} {
		p := newPayout(user, base)
		mutate(p)
		_, _, err := s.CreatePayout(ctx, p)
		require.ErrorIs(t, err, coinbase.ErrInvalidRecord, name)
		_, err = s.GetPayoutBySwap(ctx, p.SwapID)
		require.ErrorIs(t, err, coinbase.ErrPayoutNotFound, name)
	}
	payouts, err := s.ListPayouts(ctx, user, nil, 10)
	require.NoError(t, err)
	require.Empty(t, payouts)

	// Leases and claims that end before they start.
	p := mustCreate(t, s, newPayout(user, base))
	_, err = s.ClaimPayout(ctx, user, p.ID, at(time.Hour), at(time.Hour))
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	_, err = s.ClaimBankAccount(ctx, user, id, at(time.Hour), at(time.Hour))
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	_, err = s.TakeSweep(ctx, base, base)
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	sweep, err := s.TakeSweep(ctx, base, at(time.Minute))
	require.NoError(t, err)
	_, err = s.FinishSweep(ctx, sweep.Version, time.Time{})
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	requireStoredPayout(t, s, p)
	stored, err := s.GetSweep(ctx)
	require.NoError(t, err)
	requireSweep(t, sweep, stored)
}

func testStore_AchAgreement(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// The first makes the user, its IP address and user agent kept exactly as
	// given: neither is ever normalized.
	first := achAt(0)
	first.IPAddress, first.UserAgent = "2001:DB8:0:0::1", "  Flipcash/1.0 (iPhone; iOS 18.2) é  "
	got, err := s.RecordAchAgreement(ctx, user, first)
	require.NoError(t, err)
	want := &coinbase.User{UserID: user, Ach: ptr(first), Version: 1}
	requireUser(t, want, got)
	requireStoredUser(t, s, want)
	require.Equal(t, "2001:DB8:0:0::1", got.Ach.IPAddress)

	// The longest user agent is kept whole.
	longest := achAt(-time.Hour)
	longest.UserAgent = strings.Repeat("a", coinbase.MaxUserAgentLength)
	other := model.MustGenerateUserID()
	got, err = s.RecordAchAgreement(ctx, other, longest)
	require.NoError(t, err)
	requireStoredUser(t, s, &coinbase.User{UserID: other, Ach: &longest, Version: 1})

	// Again, or one made before, changes nothing, whatever it was made from.
	sameTime := first
	sameTime.VersionID, sameTime.IPAddress, sameTime.UserAgent = "ach-2027-01", "198.51.100.7", "Other/2.0"
	earlier := achAt(-time.Nanosecond)
	earlier.IPAddress, earlier.UserAgent = "203.0.113.9", "Earlier/0.9"
	for _, ach := range []coinbase.AchAgreement{first, sameTime, earlier, {VersionID: "ach-2026-01", AgreedAt: at(-time.Hour), IPAddress: "::1", UserAgent: "x"}} {
		got, err = s.RecordAchAgreement(ctx, user, ach)
		require.NoError(t, err)
		requireUser(t, want, got)
	}
	requireStoredUser(t, s, want)

	// A later one replaces it whole, whatever its version: the IP address and
	// user agent are the later one's.
	later := coinbase.AchAgreement{VersionID: "ach-2027-01", AgreedAt: at(time.Nanosecond), IPAddress: "198.51.100.7", UserAgent: "Flipcash/2.0"}
	got, err = s.RecordAchAgreement(ctx, user, later)
	require.NoError(t, err)
	want = &coinbase.User{UserID: user, Ach: &later, Version: 2}
	requireUser(t, want, got)
	requireStoredUser(t, s, want)

	// It keeps what else the user has, and leaves it alone.
	account := newCoinbaseID("account")
	_, err = s.SetCoinbaseAccount(ctx, user, account)
	require.NoError(t, err)
	got, err = s.RecordAchAgreement(ctx, user, achAt(time.Hour))
	require.NoError(t, err)
	want = &coinbase.User{UserID: user, CoinbaseAccountID: account, Ach: ptr(achAt(time.Hour)), Version: 4}
	requireUser(t, want, got)
	requireStoredUser(t, s, want)
}

func testStore_ConcurrentAchAgreements(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// Each from its own request, so the latest's IP address and user agent
	// must be kept with it.
	agreement := func(i int) coinbase.AchAgreement {
		ach := achAt(time.Duration(i) * time.Second)
		ach.IPAddress, ach.UserAgent = fmt.Sprintf("192.0.2.%d", i+1), fmt.Sprintf("Flipcash/1.%d", i)
		return ach
	}
	var fs []func()
	errs := make([]error, 8)
	for i := range errs {
		fs = append(fs, func() { _, errs[i] = s.RecordAchAgreement(ctx, user, agreement(i)) })
	}
	together(fs...)
	for _, err := range errs {
		require.NoError(t, err)
	}
	stored, err := s.GetUser(ctx, user)
	require.NoError(t, err)
	require.Equal(t, canonAch(ptr(agreement(7))), canonAch(stored.Ach))
	require.GreaterOrEqual(t, stored.Version, uint64(1))
	require.LessOrEqual(t, stored.Version, uint64(len(errs)))
}

func testStore_CoinbaseAccount(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user, other := model.MustGenerateUserID(), model.MustGenerateUserID()
	account := newCoinbaseID("account")

	// Set on a user with no record, it makes one.
	got, err := s.SetCoinbaseAccount(ctx, user, account)
	require.NoError(t, err)
	want := &coinbase.User{UserID: user, CoinbaseAccountID: account, Version: 1}
	requireUser(t, want, got)
	requireStoredUser(t, s, want)
	found, err := s.GetUserByCoinbaseAccount(ctx, account)
	require.NoError(t, err)
	requireUser(t, want, found)

	// The same again changes nothing, and another is refused.
	got, err = s.SetCoinbaseAccount(ctx, user, account)
	require.NoError(t, err)
	requireUser(t, want, got)
	another := newCoinbaseID("account")
	_, err = s.SetCoinbaseAccount(ctx, user, another)
	require.ErrorIs(t, err, coinbase.ErrAlreadySet)
	_, err = s.GetUserByCoinbaseAccount(ctx, another)
	require.ErrorIs(t, err, coinbase.ErrUserNotFound)
	requireStoredUser(t, s, want)

	// Another user cannot have it, and is not made.
	_, err = s.SetCoinbaseAccount(ctx, other, account)
	require.ErrorIs(t, err, coinbase.ErrCoinbaseAccountInUse)
	_, err = s.GetUser(ctx, other)
	require.ErrorIs(t, err, coinbase.ErrUserNotFound)
	found, err = s.GetUserByCoinbaseAccount(ctx, account)
	require.NoError(t, err)
	requireUser(t, want, found)

	// A user with a record gets it on that record.
	_, err = s.RecordAchAgreement(ctx, other, achAt(0))
	require.NoError(t, err)
	got, err = s.SetCoinbaseAccount(ctx, other, another)
	require.NoError(t, err)
	wantOther := &coinbase.User{UserID: other, CoinbaseAccountID: another, Ach: ptr(achAt(0)), Version: 2}
	requireUser(t, wantOther, got)
	found, err = s.GetUserByCoinbaseAccount(ctx, another)
	require.NoError(t, err)
	requireUser(t, wantOther, found)
}

func testStore_ConcurrentCoinbaseAccounts(t *testing.T, s coinbase.Store) {
	ctx := context.Background()

	// One user, many accounts: one is set.
	user := model.MustGenerateUserID()
	accounts := make([]string, 8)
	errs := make([]error, len(accounts))
	var fs []func()
	for i := range accounts {
		accounts[i] = newCoinbaseID("account")
		fs = append(fs, func() { _, errs[i] = s.SetCoinbaseAccount(ctx, user, accounts[i]) })
	}
	together(fs...)
	stored, err := s.GetUser(ctx, user)
	require.NoError(t, err)
	require.Equal(t, uint64(1), stored.Version)
	for i, err := range errs {
		_, lookupErr := s.GetUserByCoinbaseAccount(ctx, accounts[i])
		if accounts[i] == stored.CoinbaseAccountID {
			require.NoError(t, err)
			require.NoError(t, lookupErr)
			continue
		}
		require.ErrorIs(t, err, coinbase.ErrAlreadySet)
		require.ErrorIs(t, lookupErr, coinbase.ErrUserNotFound)
	}

	// One account, many users: one has it.
	account := newCoinbaseID("account")
	users := make([]*commonpb.UserId, 8)
	fs = nil
	for i := range users {
		users[i] = model.MustGenerateUserID()
		fs = append(fs, func() { _, errs[i] = s.SetCoinbaseAccount(ctx, users[i], account) })
	}
	together(fs...)
	owner, err := s.GetUserByCoinbaseAccount(ctx, account)
	require.NoError(t, err)
	for i, err := range errs {
		_, getErr := s.GetUser(ctx, users[i])
		if bytes.Equal(users[i].Value, owner.UserID.Value) {
			require.NoError(t, err)
			require.NoError(t, getErr)
			continue
		}
		require.ErrorIs(t, err, coinbase.ErrCoinbaseAccountInUse)
		require.ErrorIs(t, getErr, coinbase.ErrUserNotFound)
	}
}

func testStore_DepositAddress(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	address, addressID := newAddress(), newCoinbaseID("depositDestination")

	// Not before the Coinbase account, and none to mark active.
	_, err := s.SetDepositAddress(ctx, user, address, addressID, true)
	require.ErrorIs(t, err, coinbase.ErrNoCoinbaseAccount)
	_, err = s.RecordAchAgreement(ctx, user, achAt(0))
	require.NoError(t, err)
	_, err = s.SetDepositAddress(ctx, user, address, addressID, false)
	require.ErrorIs(t, err, coinbase.ErrNoCoinbaseAccount)
	account := newCoinbaseID("account")
	_, err = s.SetCoinbaseAccount(ctx, user, account)
	require.NoError(t, err)
	_, err = s.MarkDepositAddressActive(ctx, user, address, addressID)
	require.ErrorIs(t, err, coinbase.ErrDepositAddressMismatch)

	// Set as Coinbase made it, not active yet.
	got, err := s.SetDepositAddress(ctx, user, address, addressID, false)
	require.NoError(t, err)
	want := &coinbase.User{
		UserID:            user,
		CoinbaseAccountID: account,
		DepositAddress:    address,
		DepositAddressID:  addressID,
		Ach:               ptr(achAt(0)),
		Version:           3,
	}
	requireUser(t, want, got)
	requireStoredUser(t, s, want)

	// The same again changes nothing, and any other is refused, set or
	// marked active.
	got, err = s.SetDepositAddress(ctx, user, address, addressID, false)
	require.NoError(t, err)
	requireUser(t, want, got)
	others := map[string][2]string{
		"address": {newAddress(), addressID},
		"id":      {address, newCoinbaseID("depositDestination")},
		"both":    {newAddress(), newCoinbaseID("depositDestination")},
	}
	for name, other := range others {
		for _, active := range []bool{false, true} {
			_, err := s.SetDepositAddress(ctx, user, other[0], other[1], active)
			require.ErrorIs(t, err, coinbase.ErrAlreadySet, name)
		}
		_, err := s.MarkDepositAddressActive(ctx, user, other[0], other[1])
		require.ErrorIs(t, err, coinbase.ErrDepositAddressMismatch, name)
	}
	requireStoredUser(t, s, want)

	// Marked active once: marked again, or set again either way, it changes
	// nothing, its version included, and is never marked not active.
	got, err = s.MarkDepositAddressActive(ctx, user, address, addressID)
	require.NoError(t, err)
	want.DepositAddressActive, want.Version = true, 4
	requireUser(t, want, got)
	requireStoredUser(t, s, want)
	got, err = s.MarkDepositAddressActive(ctx, user, address, addressID)
	require.NoError(t, err)
	requireUser(t, want, got)
	for _, active := range []bool{false, true} {
		got, err = s.SetDepositAddress(ctx, user, address, addressID, active)
		require.NoError(t, err)
		requireUser(t, want, got)
	}
	for name, other := range others {
		_, err := s.MarkDepositAddressActive(ctx, user, other[0], other[1])
		require.ErrorIs(t, err, coinbase.ErrDepositAddressMismatch, name)
	}
	requireStoredUser(t, s, want)

	// Set active from the start, or set again active once it was not: it is
	// active, each a change of one version.
	for name, sets := range map[string][]bool{"at once": {true}, "later": {false, true}} {
		other := model.MustGenerateUserID()
		otherAccount := newCoinbaseID("account")
		_, err := s.SetCoinbaseAccount(ctx, other, otherAccount)
		require.NoError(t, err, name)
		otherAddress, otherID := newAddress(), newCoinbaseID("depositDestination")
		for _, active := range sets {
			_, err := s.SetDepositAddress(ctx, other, otherAddress, otherID, active)
			require.NoError(t, err, name)
		}
		requireStoredUser(t, s, &coinbase.User{
			UserID:               other,
			CoinbaseAccountID:    otherAccount,
			DepositAddress:       otherAddress,
			DepositAddressID:     otherID,
			DepositAddressActive: true,
			Version:              uint64(1 + len(sets)),
		})
	}
}

// testStore_ConcurrentDepositAddresses checks that of addresses set at once
// one is the user's, and that an address marked active at once, by marks and
// by sets, is marked once.
func testStore_ConcurrentDepositAddresses(t *testing.T, s coinbase.Store) {
	ctx := context.Background()

	user := model.MustGenerateUserID()
	_, err := s.SetCoinbaseAccount(ctx, user, newCoinbaseID("account"))
	require.NoError(t, err)
	addresses := make([][2]string, 8)
	errs := make([]error, len(addresses))
	var fs []func()
	for i := range addresses {
		addresses[i] = [2]string{newAddress(), newCoinbaseID("depositDestination")}
		fs = append(fs, func() { _, errs[i] = s.SetDepositAddress(ctx, user, addresses[i][0], addresses[i][1], i%2 == 0) })
	}
	together(fs...)
	stored, err := s.GetUser(ctx, user)
	require.NoError(t, err)
	require.Equal(t, uint64(2), stored.Version)
	set := 0
	for i, err := range errs {
		if addresses[i][0] != stored.DepositAddress {
			require.ErrorIs(t, err, coinbase.ErrAlreadySet)
			continue
		}
		set++
		require.NoError(t, err)
		require.Equal(t, addresses[i][1], stored.DepositAddressID)
		require.Equal(t, i%2 == 0, stored.DepositAddressActive)
	}
	require.Equal(t, 1, set)

	other := model.MustGenerateUserID()
	_, err = s.SetCoinbaseAccount(ctx, other, newCoinbaseID("account"))
	require.NoError(t, err)
	address, addressID := newAddress(), newCoinbaseID("depositDestination")
	_, err = s.SetDepositAddress(ctx, other, address, addressID, false)
	require.NoError(t, err)
	fs = nil
	for i := range errs {
		fs = append(fs, func() {
			if i%2 == 0 {
				_, errs[i] = s.MarkDepositAddressActive(ctx, other, address, addressID)
			} else {
				_, errs[i] = s.SetDepositAddress(ctx, other, address, addressID, true)
			}
		})
	}
	together(fs...)
	for _, err := range errs {
		require.NoError(t, err)
	}
	stored, err = s.GetUser(ctx, other)
	require.NoError(t, err)
	require.True(t, stored.DepositAddressActive)
	require.Equal(t, uint64(3), stored.Version)
}

func testStore_UserAndBankAccounts(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// Accounts without a user record.
	var accounts []*coinbase.BankAccount
	for i := range 4 {
		accounts = append(accounts, mustEnable(t, s, user, at(time.Duration(i)*time.Second)))
	}
	slices.SortFunc(accounts, func(a, b *coinbase.BankAccount) int { return bytes.Compare(a.ID[:], b.ID[:]) })
	requireBoth := func(wantUser *coinbase.User) {
		t.Helper()
		u, got, err := s.GetUserAndBankAccounts(ctx, user)
		require.NoError(t, err)
		requireUser(t, wantUser, u)
		require.Len(t, got, len(accounts))
		for i := range accounts {
			requireAccount(t, accounts[i], got[i])
		}
	}
	requireBoth(nil)

	// With one, and payouts, which are not read.
	u := mustSetUp(t, s, user)
	mustCreate(t, s, newPayout(user, base))
	requireBoth(u)

	// Another user's are not theirs.
	other := model.MustGenerateUserID()
	mustEnable(t, s, other, base)
	mustSetUp(t, s, other)
	requireBoth(u)
}

func testStore_EnableLease(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	id, link := newAccountID(), newLinkID()

	// The first take makes the account.
	got, err := s.TakeEnableLease(ctx, user, id, link, base, at(time.Minute))
	require.NoError(t, err)
	want := &coinbase.BankAccount{
		UserID:        user,
		ID:            id,
		LinkID:        link,
		State:         coinbase.BankAccountNotEnabled,
		EnableAttempt: 1,
		EnablingUntil: ptr(at(time.Minute)),
		CreatedAt:     base,
		UpdatedAt:     base,
		Version:       1,
	}
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)

	// Held until it ends.
	for _, now := range []time.Time{base, at(time.Minute - time.Nanosecond)} {
		_, err := s.TakeEnableLease(ctx, user, id, link, now, now.Add(time.Hour))
		require.ErrorIs(t, err, coinbase.ErrLeaseHeld)
	}
	requireStoredAccount(t, s, want)

	// Then it is taken again, for another attempt.
	got, err = s.TakeEnableLease(ctx, user, id, link, at(time.Minute), at(2*time.Minute))
	require.NoError(t, err)
	want.EnableAttempt, want.EnablingUntil, want.UpdatedAt, want.Version = 2, ptr(at(2*time.Minute)), at(time.Minute), 2
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)

	// The account keeps the link it was made on.
	_, err = s.TakeEnableLease(ctx, user, id, newLinkID(), at(time.Hour), at(2*time.Hour))
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	requireStoredAccount(t, s, want)

	// Taken after an enable finished, it keeps what that enable recorded.
	finished, err := s.FinishEnable(ctx, user, id, got.Version, enabledWith(newCoinbaseID("paymentMethod"), versionAt(0)), at(time.Minute))
	require.NoError(t, err)
	got, err = s.TakeEnableLease(ctx, user, id, link, at(time.Minute), at(time.Hour))
	require.NoError(t, err)
	want = finished.Clone()
	want.EnableAttempt, want.EnablingUntil, want.Version = 3, ptr(at(time.Hour)), finished.Version+1
	requireAccount(t, want, got)
}

func testStore_ConcurrentEnableLeases(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	for _, existing := range []bool{false, true} {
		id, link := newAccountID(), newLinkID()
		if existing {
			taken := mustTake(t, s, user, id, link, base)
			_, err := s.ReleaseEnableLease(ctx, user, id, taken.Version, base)
			require.NoError(t, err)
		}
		errs := make([]error, 8)
		var fs []func()
		for i := range errs {
			fs = append(fs, func() { _, errs[i] = s.TakeEnableLease(ctx, user, id, link, base, at(time.Minute)) })
		}
		together(fs...)
		got := 0
		for _, err := range errs {
			if err == nil {
				got++
				continue
			}
			require.ErrorIs(t, err, coinbase.ErrLeaseHeld)
		}
		require.Equal(t, 1, got)
		stored, err := s.GetBankAccount(ctx, user, id)
		require.NoError(t, err)
		if existing {
			require.Equal(t, uint64(2), stored.EnableAttempt)
			require.Equal(t, uint64(3), stored.Version)
		} else {
			require.Equal(t, uint64(1), stored.EnableAttempt)
			require.Equal(t, uint64(1), stored.Version)
		}
	}
}

func testStore_FinishEnable(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	id, link := newAccountID(), newLinkID()
	taken := mustTake(t, s, user, id, link, base)

	// Enabled, on the Plaid connection the payment method was made on.
	method := newCoinbaseID("paymentMethod")
	outcome := enabledWith(method, versionAt(0))
	_, err := s.FinishEnable(ctx, user, id, taken.Version+1, outcome, at(time.Second))
	require.ErrorIs(t, err, coinbase.ErrStale)
	got, err := s.FinishEnable(ctx, user, id, taken.Version, outcome, at(time.Second))
	require.NoError(t, err)
	want := taken.Clone()
	want.State, want.PaymentMethodID, want.ItemID, want.PlaidAccountID, want.Ach = coinbase.BankAccountEnabled, method, outcome.ItemID, outcome.PlaidAccountID, ptr(versionAt(0))
	want.EnablingUntil, want.UpdatedAt, want.Version = nil, at(time.Second), taken.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)

	// Finished once: again, the lease is no longer held.
	_, err = s.FinishEnable(ctx, user, id, taken.Version, enabledWith(method, versionAt(0)), at(time.Second))
	require.ErrorIs(t, err, coinbase.ErrStale)
	_, err = s.FinishEnable(ctx, user, id, got.Version, enabledWith(method, versionAt(0)), at(time.Second))
	require.ErrorIs(t, err, coinbase.ErrStale)
	requireStoredAccount(t, s, want)

	// Refused, on a later attempt: the refusal replaces the state, and what
	// was learned before is kept.
	taken = mustTake(t, s, user, id, link, at(time.Minute))
	got, err = s.FinishEnable(ctx, user, id, taken.Version, refusedBy(coinbase.RefusedByCoinbase, "account_ownership_mismatch"), at(2*time.Minute))
	require.NoError(t, err)
	want = taken.Clone()
	want.State, want.RefusedBy, want.Refusal = coinbase.BankAccountRefused, coinbase.RefusedByCoinbase, "account_ownership_mismatch"
	want.EnablingUntil, want.UpdatedAt, want.Version = nil, at(2*time.Minute), taken.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)
	require.Equal(t, method, got.PaymentMethodID)
	require.Equal(t, outcome.ItemID, got.ItemID, "the payment method's connection is kept with it")
	require.Equal(t, outcome.PlaidAccountID, got.PlaidAccountID, "and its plaid account id")

	// Enabled again, the refusal is gone, and the new payment method and the
	// connection it was made on replace the old.
	taken = mustTake(t, s, user, id, link, at(time.Hour))
	other := newCoinbaseID("paymentMethod")
	again := enabledWith(other, versionAt(time.Hour))
	got, err = s.FinishEnable(ctx, user, id, taken.Version, again, at(time.Hour))
	require.NoError(t, err)
	want = taken.Clone()
	want.State, want.PaymentMethodID, want.ItemID, want.PlaidAccountID, want.Ach, want.RefusedBy, want.Refusal = coinbase.BankAccountEnabled, other, again.ItemID, again.PlaidAccountID, ptr(versionAt(time.Hour)), "", ""
	want.EnablingUntil, want.Version = nil, taken.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)
	require.NotEqual(t, outcome.ItemID, got.ItemID)
	require.NotEqual(t, outcome.PlaidAccountID, got.PlaidAccountID)

	// Enabled again on the same connection, under another Plaid account ID,
	// as when Plaid gave the account a new one: that replaces the old.
	taken = mustTake(t, s, user, id, link, at(2*time.Hour))
	renumbered := &coinbase.EnableOutcome{PaymentMethodID: newCoinbaseID("paymentMethod"), ItemID: again.ItemID, PlaidAccountID: newPlaidAccountID(), Ach: versionAt(time.Hour)}
	got, err = s.FinishEnable(ctx, user, id, taken.Version, renumbered, at(2*time.Hour))
	require.NoError(t, err)
	want = taken.Clone()
	want.PaymentMethodID, want.PlaidAccountID = renumbered.PaymentMethodID, renumbered.PlaidAccountID
	want.EnablingUntil, want.Version = nil, taken.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)

	// A lease that ran out and was taken by another is lost to its first
	// holder.
	first := mustTake(t, s, user, id, link, at(3*time.Hour))
	second := mustTake(t, s, user, id, link, at(3*time.Hour+time.Minute))
	_, err = s.FinishEnable(ctx, user, id, first.Version, refusedBy(coinbase.RefusedByPlaid, "NO_AUTH_ACCOUNTS"), at(4*time.Hour))
	require.ErrorIs(t, err, coinbase.ErrStale)
	requireStoredAccount(t, s, second)
	_, err = s.FinishEnable(ctx, user, id, second.Version, refusedBy(coinbase.RefusedByPlaid, "NO_AUTH_ACCOUNTS"), at(4*time.Hour))
	require.NoError(t, err)
}

// testStore_FinishEnableRelink checks an enable that finds the account's bank
// must be linked again: it is recorded with the token's connection and Plaid
// account ID, keeping the payment method of an earlier enable only if it was
// made with both, and the agreement that was enabled under; and what later
// enables make of it.
func testStore_FinishEnableRelink(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// finish takes the account's lease at now and finishes with outcome, and
	// requires the account to be as taken, changed by change.
	finish := func(a *coinbase.BankAccount, outcome *coinbase.EnableOutcome, now time.Time, change func(want *coinbase.BankAccount)) *coinbase.BankAccount {
		t.Helper()
		taken := mustTake(t, s, user, a.ID, a.LinkID, now)
		got, err := s.FinishEnable(ctx, user, a.ID, taken.Version, outcome, now)
		require.NoError(t, err)
		want := taken.Clone()
		change(want)
		want.EnablingUntil, want.Version = nil, taken.Version+1
		requireAccount(t, want, got)
		requireStoredAccount(t, s, want)
		return got
	}

	// Never enabled: with the token's connection and Plaid account ID, with
	// no payment method.
	item, plaidAccount := newItemID(), newPlaidAccountID()
	relinked := finish(&coinbase.BankAccount{ID: newAccountID(), LinkID: newLinkID()}, relinkOn(item, plaidAccount), base, func(want *coinbase.BankAccount) {
		want.State, want.ItemID, want.PlaidAccountID = coinbase.BankAccountRelinkRequired, item, plaidAccount
	})

	// Refused once its bank was linked again: with no payment method, the
	// connection it could not be enabled on goes, and the Plaid account ID.
	finish(relinked, refusedBy(coinbase.RefusedByCoinbase, "processor_token_rejected"), at(time.Minute), func(want *coinbase.BankAccount) {
		want.State, want.ItemID, want.PlaidAccountID = coinbase.BankAccountRefused, "", ""
		want.RefusedBy, want.Refusal = coinbase.RefusedByCoinbase, "processor_token_rejected"
	})

	// Enabled on one connection and found to be linked again on another: the
	// payment method of the first goes, and the agreement stays.
	enabled := mustEnable(t, s, user, base)
	other := newItemID()
	got := finish(enabled, relinkOn(other, enabled.PlaidAccountID), at(time.Minute), func(want *coinbase.BankAccount) {
		want.State, want.PaymentMethodID, want.ItemID = coinbase.BankAccountRelinkRequired, "", other
	})
	require.Equal(t, canonAchVersion(enabled.Ach), canonAchVersion(got.Ach), "the agreement stays")

	// On the same connection under another Plaid account ID, as when Plaid
	// gave the account a new one: the payment method of the old one goes too.
	enabled = mustEnable(t, s, user, base)
	renumbered := newPlaidAccountID()
	got = finish(enabled, relinkOn(enabled.ItemID, renumbered), at(time.Minute), func(want *coinbase.BankAccount) {
		want.State, want.PaymentMethodID, want.PlaidAccountID = coinbase.BankAccountRelinkRequired, "", renumbered
	})
	require.Equal(t, canonAchVersion(enabled.Ach), canonAchVersion(got.Ach), "the agreement stays")

	// With the connection and Plaid account ID of its payment method, that is
	// kept.
	enabled = mustEnable(t, s, user, base)
	kept := finish(enabled, relinkOn(enabled.ItemID, enabled.PlaidAccountID), at(time.Minute), func(want *coinbase.BankAccount) {
		want.State = coinbase.BankAccountRelinkRequired
	})
	require.Equal(t, enabled.PaymentMethodID, kept.PaymentMethodID)

	// Refused then, it keeps them, as any refusal does; found to be linked
	// again after, on another connection, the refusal goes, and they do.
	refused := finish(kept, refusedBy(coinbase.RefusedByPlaid, "NO_AUTH_ACCOUNTS"), at(2*time.Minute), func(want *coinbase.BankAccount) {
		want.State, want.RefusedBy, want.Refusal = coinbase.BankAccountRefused, coinbase.RefusedByPlaid, "NO_AUTH_ACCOUNTS"
	})
	again, againAccount := newItemID(), newPlaidAccountID()
	last := finish(refused, relinkOn(again, againAccount), at(3*time.Minute), func(want *coinbase.BankAccount) {
		want.State, want.PaymentMethodID, want.ItemID, want.PlaidAccountID = coinbase.BankAccountRelinkRequired, "", again, againAccount
		want.RefusedBy, want.Refusal = "", ""
	})

	// Enabled at last, on a new connection.
	outcome := enabledWith(newCoinbaseID("paymentMethod"), versionAt(time.Hour))
	finish(last, outcome, at(time.Hour), func(want *coinbase.BankAccount) {
		want.State, want.PaymentMethodID, want.ItemID, want.PlaidAccountID, want.Ach = coinbase.BankAccountEnabled, outcome.PaymentMethodID, outcome.ItemID, outcome.PlaidAccountID, ptr(versionAt(time.Hour))
	})
}

func testStore_ReleaseEnableLease(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	enabled := mustEnable(t, s, user, base)

	_, err := s.ReleaseEnableLease(ctx, user, enabled.ID, enabled.Version, at(time.Second))
	require.ErrorIs(t, err, coinbase.ErrStale, "no lease")

	taken := mustTake(t, s, user, enabled.ID, enabled.LinkID, at(time.Minute))
	_, err = s.ReleaseEnableLease(ctx, user, enabled.ID, enabled.Version, at(time.Second))
	require.ErrorIs(t, err, coinbase.ErrStale, "before the lease")
	got, err := s.ReleaseEnableLease(ctx, user, enabled.ID, taken.Version, at(2*time.Minute))
	require.NoError(t, err)
	want := taken.Clone()
	want.EnablingUntil, want.UpdatedAt, want.Version = nil, at(2*time.Minute), taken.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)
	_, err = s.ReleaseEnableLease(ctx, user, enabled.ID, taken.Version, at(2*time.Minute))
	require.ErrorIs(t, err, coinbase.ErrStale, "again")

	// It can be taken again at once.
	again := mustTake(t, s, user, enabled.ID, enabled.LinkID, at(2*time.Minute))
	require.Equal(t, uint64(3), again.EnableAttempt)
}

func testStore_UpdateBankAccount(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	enabled := mustEnable(t, s, user, base)

	// Needs repair, and due.
	update := enabled.Clone()
	update.State, update.DueAt = coinbase.BankAccountNeedsRepair, ptr(at(time.Hour))
	got, err := s.UpdateBankAccount(ctx, update, at(time.Second))
	require.NoError(t, err)
	want := update.Clone()
	want.UpdatedAt, want.Version = at(time.Second), enabled.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)

	// The same again is stale, and the same from the version it made is a
	// no-op.
	_, err = s.UpdateBankAccount(ctx, update, at(2*time.Second))
	require.ErrorIs(t, err, coinbase.ErrStale)
	got, err = s.UpdateBankAccount(ctx, want, at(2*time.Second))
	require.NoError(t, err)
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)

	// The due time moving alone moves neither the version nor UpdatedAt.
	update = want.Clone()
	update.DueAt = ptr(at(2 * time.Hour))
	got, err = s.UpdateBankAccount(ctx, update, at(3*time.Second))
	require.NoError(t, err)
	want.DueAt = ptr(at(2 * time.Hour))
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)

	// Enabled again, out of the queue.
	update = want.Clone()
	update.State, update.DueAt = coinbase.BankAccountEnabled, nil
	got, err = s.UpdateBankAccount(ctx, update, at(4*time.Second))
	require.NoError(t, err)
	want.State, want.DueAt, want.UpdatedAt, want.Version = coinbase.BankAccountEnabled, nil, at(4*time.Second), want.Version+1
	requireAccount(t, want, got)

	// Not enabled, with its payment method dropped, and the connection and
	// Plaid account ID it was made with, which must go too.
	update = want.Clone()
	update.State, update.PaymentMethodID, update.Ach = coinbase.BankAccountNotEnabled, "", nil
	_, err = s.UpdateBankAccount(ctx, update, at(5*time.Second))
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	update.ItemID = ""
	_, err = s.UpdateBankAccount(ctx, update, at(5*time.Second))
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord, "the plaid account id kept")
	update.PlaidAccountID = ""
	got, err = s.UpdateBankAccount(ctx, update, at(5*time.Second))
	require.NoError(t, err)
	want.State, want.PaymentMethodID, want.ItemID, want.PlaidAccountID, want.Ach, want.UpdatedAt, want.Version = coinbase.BankAccountNotEnabled, "", "", "", nil, at(5*time.Second), want.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)

	// A refused account can be updated out of it, but not into it.
	taken := mustTake(t, s, user, want.ID, want.LinkID, at(time.Hour))
	refused, err := s.FinishEnable(ctx, user, want.ID, taken.Version, refusedBy(coinbase.RefusedByPlaid, "NO_AUTH_ACCOUNTS"), at(time.Hour))
	require.NoError(t, err)
	update = refused.Clone()
	update.DueAt = ptr(at(2 * time.Hour))
	got, err = s.UpdateBankAccount(ctx, update, at(time.Hour))
	require.NoError(t, err, "staying refused")
	require.Equal(t, refused.Version, got.Version)
	update = got.Clone()
	update.State, update.RefusedBy, update.Refusal = coinbase.BankAccountNotEnabled, "", ""
	got, err = s.UpdateBankAccount(ctx, update, at(time.Hour))
	require.NoError(t, err)
	require.Equal(t, coinbase.BankAccountNotEnabled, got.State)
	require.Equal(t, refused.Version+1, got.Version)

	// One deleted is not found.
	require.NoError(t, s.DeleteBankAccount(ctx, user, got.ID, got.Version))
	_, err = s.UpdateBankAccount(ctx, got, at(time.Hour))
	require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound)
}

func testStore_UpdateBankAccountRules(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	enabled := mustEnable(t, s, user, base)
	held := mustTake(t, s, user, enabled.ID, enabled.LinkID, at(time.Minute))

	for name, mutate := range map[string]func(a *coinbase.BankAccount){
		"link":     func(a *coinbase.BankAccount) { a.LinkID = newLinkID() },
		"created":  func(a *coinbase.BankAccount) { a.CreatedAt = a.CreatedAt.Add(time.Second) },
		"attempt":  func(a *coinbase.BankAccount) { a.EnableAttempt++ },
		"lease":    func(a *coinbase.BankAccount) { a.EnablingUntil = ptr(at(time.Hour)) },
		"no lease": func(a *coinbase.BankAccount) { a.EnablingUntil = nil },
		"refused": func(a *coinbase.BankAccount) {
			a.State, a.RefusedBy, a.Refusal = coinbase.BankAccountRefused, coinbase.RefusedByPlaid, "X"
		},
		"user":       func(a *coinbase.BankAccount) { a.UserID = model.MustGenerateUserID() },
		"account id": func(a *coinbase.BankAccount) { a.ID = newAccountID() },
		// The connection and Plaid account ID are the payment method's, and
		// change only with it.
		"item id":          func(a *coinbase.BankAccount) { a.ItemID = newItemID() },
		"plaid account id": func(a *coinbase.BankAccount) { a.PlaidAccountID = newPlaidAccountID() },
	} {
		update := held.Clone()
		mutate(update)
		_, err := s.UpdateBankAccount(ctx, update, at(time.Hour))
		if name == "user" || name == "account id" {
			// Another record, of which there is none.
			require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound, name)
			continue
		}
		require.ErrorIs(t, err, coinbase.ErrInvalidRecord, name)
	}
	requireStoredAccount(t, s, held)

	// An update while the lease is held keeps it, and moves the version, so
	// the holder reads again and finishes at the new one.
	update := held.Clone()
	update.State, update.DueAt = coinbase.BankAccountNeedsRepair, ptr(at(time.Hour))
	got, err := s.UpdateBankAccount(ctx, update, at(time.Minute))
	require.NoError(t, err)
	want := update.Clone()
	want.UpdatedAt, want.Version = at(time.Minute), held.Version+1
	requireAccount(t, want, got)
	require.Equal(t, enabled.ItemID, got.ItemID, "an account that needs repair keeps its connection")
	require.Equal(t, enabled.PlaidAccountID, got.PlaidAccountID, "and its plaid account id")
	_, err = s.FinishEnable(ctx, user, held.ID, held.Version, enabledWith(enabled.PaymentMethodID, versionAt(0)), at(time.Minute))
	require.ErrorIs(t, err, coinbase.ErrStale)
	finished, err := s.FinishEnable(ctx, user, held.ID, got.Version, enabledWith(enabled.PaymentMethodID, versionAt(0)), at(time.Minute))
	require.NoError(t, err)

	// A payment method an update gives the account comes with the connection
	// and Plaid account ID it was made with, or either alone.
	update = finished.Clone()
	update.PaymentMethodID, update.ItemID = newCoinbaseID("paymentMethod"), newItemID()
	got, err = s.UpdateBankAccount(ctx, update, at(time.Hour))
	require.NoError(t, err)
	want = update.Clone()
	want.UpdatedAt, want.Version = at(time.Hour), finished.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)
	update = got.Clone()
	update.PaymentMethodID, update.PlaidAccountID = newCoinbaseID("paymentMethod"), newPlaidAccountID()
	got, err = s.UpdateBankAccount(ctx, update, at(2*time.Hour))
	require.NoError(t, err)
	want = update.Clone()
	want.UpdatedAt, want.Version = at(2*time.Hour), update.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)
}

// testStore_UpdateBankAccountRelink checks what an update makes of an account
// whose bank must be linked again: the upkeep's move of one whose payment
// method Coinbase will never use, which keeps it and its connection, and none
// that has it not enabled on that connection.
func testStore_UpdateBankAccountRelink(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	requireRefused := func(account *coinbase.BankAccount, mutations map[string]func(a *coinbase.BankAccount)) {
		t.Helper()
		for name, mutate := range mutations {
			update := account.Clone()
			mutate(update)
			_, err := s.UpdateBankAccount(ctx, update, at(time.Hour))
			require.ErrorIs(t, err, coinbase.ErrInvalidRecord, name)
		}
		requireStoredAccount(t, s, account)
	}

	// To be linked again, on its payment method's connection, keeping it.
	enabled := mustEnable(t, s, user, base)
	update := enabled.Clone()
	update.State = coinbase.BankAccountRelinkRequired
	got, err := s.UpdateBankAccount(ctx, update, at(time.Second))
	require.NoError(t, err)
	want := update.Clone()
	want.UpdatedAt, want.Version = at(time.Second), enabled.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)

	// Not enabled, it would keep the payment method, which one not enabled
	// never does; nor is it to be linked again from another connection.
	requireRefused(got, map[string]func(a *coinbase.BankAccount){
		"not enabled":      func(a *coinbase.BankAccount) { a.State = coinbase.BankAccountNotEnabled },
		"other connection": func(a *coinbase.BankAccount) { a.ItemID = newItemID() },
		"other account id": func(a *coinbase.BankAccount) { a.PlaidAccountID = newPlaidAccountID() },
	})

	// One an enable found must be linked again has no payment method, and
	// keeps its connection until it is given one.
	taken := mustTake(t, s, user, newAccountID(), newLinkID(), base)
	relinked, err := s.FinishEnable(ctx, user, taken.ID, taken.Version, relinkOn(newItemID(), newPlaidAccountID()), base)
	require.NoError(t, err)
	requireRefused(relinked, map[string]func(a *coinbase.BankAccount){
		"not enabled": func(a *coinbase.BankAccount) {
			a.State, a.ItemID, a.PlaidAccountID = coinbase.BankAccountNotEnabled, "", ""
		},
		"other connection": func(a *coinbase.BankAccount) { a.ItemID = newItemID() },
		"other account id": func(a *coinbase.BankAccount) { a.PlaidAccountID = newPlaidAccountID() },
	})
	update = relinked.Clone()
	update.State, update.PaymentMethodID, update.ItemID, update.PlaidAccountID, update.Ach = coinbase.BankAccountEnabled, newCoinbaseID("paymentMethod"), newItemID(), newPlaidAccountID(), ptr(versionAt(0))
	got, err = s.UpdateBankAccount(ctx, update, at(time.Second))
	require.NoError(t, err)
	want = update.Clone()
	want.UpdatedAt, want.Version = at(time.Second), relinked.Version+1
	requireAccount(t, want, got)
	requireStoredAccount(t, s, want)

	// Nor does an update make an account to be linked again from a
	// connection it has no payment method of.
	fresh := mustTake(t, s, user, newAccountID(), newLinkID(), base)
	released, err := s.ReleaseEnableLease(ctx, user, fresh.ID, fresh.Version, base)
	require.NoError(t, err)
	requireRefused(released, map[string]func(a *coinbase.BankAccount){
		"relink": func(a *coinbase.BankAccount) {
			a.State, a.ItemID, a.PlaidAccountID = coinbase.BankAccountRelinkRequired, newItemID(), newPlaidAccountID()
		},
	})
}

func testStore_DeleteBankAccount(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	enabled := mustEnable(t, s, user, base)
	kept := mustEnable(t, s, user, base)

	require.ErrorIs(t, s.DeleteBankAccount(ctx, user, enabled.ID, enabled.Version-1), coinbase.ErrStale)
	requireStoredAccount(t, s, enabled)
	require.NoError(t, s.DeleteBankAccount(ctx, user, enabled.ID, enabled.Version))
	_, err := s.GetBankAccount(ctx, user, enabled.ID)
	require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound)
	require.NoError(t, s.DeleteBankAccount(ctx, user, enabled.ID, enabled.Version))
	requireStoredAccount(t, s, kept)

	// Enabled again, it starts over.
	again := mustTake(t, s, user, enabled.ID, enabled.LinkID, at(time.Hour))
	require.Equal(t, uint64(1), again.Version)
	require.Equal(t, uint64(1), again.EnableAttempt)
	require.Empty(t, again.PaymentMethodID)
}

// testStore_ConcurrentAccountWrites checks that of the writes made at once
// from one version of a bank account, updates and finishes alike, one lands.
func testStore_ConcurrentAccountWrites(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	for _, kinds := range [][]string{{"update"}, {"finish"}, {"update", "finish"}} {
		enabled := mustEnable(t, s, user, base)
		held := mustTake(t, s, user, enabled.ID, enabled.LinkID, at(time.Minute))
		errs := make([]error, 8)
		var fs []func()
		for i := range errs {
			switch kinds[i%len(kinds)] {
			case "update":
				update := held.Clone()
				update.State, update.DueAt = coinbase.BankAccountNeedsRepair, ptr(at(time.Duration(i)*time.Hour))
				fs = append(fs, func() { _, errs[i] = s.UpdateBankAccount(ctx, update, at(time.Minute)) })
			case "finish":
				outcome := enabledWith(newCoinbaseID("paymentMethod"), versionAt(time.Duration(i)*time.Second))
				fs = append(fs, func() { _, errs[i] = s.FinishEnable(ctx, user, held.ID, held.Version, outcome, at(time.Minute)) })
			}
		}
		together(fs...)
		landed := 0
		for _, err := range errs {
			if err == nil {
				landed++
				continue
			}
			require.ErrorIs(t, err, coinbase.ErrStale, kinds)
		}
		require.Equal(t, 1, landed, kinds)
		stored, err := s.GetBankAccount(ctx, user, held.ID)
		require.NoError(t, err)
		require.Equal(t, held.Version+1, stored.Version, kinds)
	}
}

// testStore_DeleteWhileTaking checks that a delete racing a lease take
// either lands first, and the take makes the account anew, or loses to it.
func testStore_DeleteWhileTaking(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	for range 10 {
		enabled := mustEnable(t, s, user, base)
		var deleteErr, takeErr error
		var taken *coinbase.BankAccount
		together(
			func() { deleteErr = s.DeleteBankAccount(ctx, user, enabled.ID, enabled.Version) },
			func() {
				taken, takeErr = s.TakeEnableLease(ctx, user, enabled.ID, enabled.LinkID, at(time.Hour), at(2*time.Hour))
			},
		)
		require.NoError(t, takeErr)
		stored, err := s.GetBankAccount(ctx, user, enabled.ID)
		require.NoError(t, err)
		requireAccount(t, taken, stored)
		if deleteErr == nil {
			// The account was taken anew, with nothing of the one deleted.
			require.Equal(t, uint64(1), stored.Version)
			require.Equal(t, uint64(1), stored.EnableAttempt)
			require.Empty(t, stored.PaymentMethodID)
			continue
		}
		require.ErrorIs(t, deleteErr, coinbase.ErrStale)
		require.Equal(t, enabled.Version+1, stored.Version)
		require.Equal(t, enabled.EnableAttempt+1, stored.EnableAttempt)
		require.Equal(t, enabled.PaymentMethodID, stored.PaymentMethodID)
	}
}

func testStore_CreatePayout(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	p := newPayout(user, base)
	p.Account.Name, p.Account.Mask = "", "" // as a bank may give them
	p.Step = ""
	got := mustCreate(t, s, p)
	requireStoredPayout(t, s, got)
	bySwap, err := s.GetPayoutBySwap(ctx, p.SwapID)
	require.NoError(t, err)
	requirePayout(t, got, bySwap)

	// Everything the payout can hold is kept, the requester's IP address as
	// it was given.
	full := newPayout(user, at(time.Second))
	full.Account.Type = bankplaid.AccountTypeSavings
	full.Step = "é-step"
	full.RequesterIPAddress = "2001:DB8:0:0::1"
	stored := mustCreate(t, s, full)
	update := stored.Clone()
	update.Status = coinbase.PayoutReturned
	update.DepositTransferID = newCoinbaseID("transfer")
	update.WithdrawalTransferID = newCoinbaseID("transfer")
	update.ReturnTransferID = newCoinbaseID("transfer")
	update.WalletTransferID = newCoinbaseID("transfer")
	update.WithdrawalAttempt = 2
	update.WalletAttempt = 3
	update.BankAmountCents = ptr(uint64(9_950))
	update.ReturnedAmountCents = ptr(uint64(9_900))
	update.ReturnReason = coinbase.ReturnReasonSentBack
	update.DueAt = nil
	got, err = s.UpdatePayout(ctx, update, at(time.Hour))
	require.NoError(t, err)
	want := update.Clone()
	want.UpdatedAt, want.Version = at(time.Hour), 2
	requirePayout(t, want, got)
	requireStoredPayout(t, s, want)
	stored, err = s.GetPayout(ctx, user, full.ID)
	require.NoError(t, err)
	require.Equal(t, "2001:DB8:0:0::1", stored.RequesterIPAddress, "the address is kept as given, and once the payout ends")
}

// testStore_CreatePayoutDepositAddress checks that a payout is created only
// with its user's deposit address, and only once that is active.
func testStore_CreatePayoutDepositAddress(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	refused := func(name string) {
		t.Helper()
		p := newPayout(user, base)
		if name == "another address" {
			p.DepositAddress = newAddress()
		}
		_, _, err := s.CreatePayout(ctx, p)
		require.ErrorIs(t, err, coinbase.ErrDepositAddressMismatch, name)
		_, err = s.GetPayoutBySwap(ctx, p.SwapID)
		require.ErrorIs(t, err, coinbase.ErrPayoutNotFound, name)
		payouts, err := s.ListPayouts(ctx, user, nil, 10)
		require.NoError(t, err)
		require.Empty(t, payouts, name)
	}

	refused("no user")
	_, err := s.SetCoinbaseAccount(ctx, user, coinbaseAccountOf(user))
	require.NoError(t, err)
	refused("no address")
	_, err = s.SetDepositAddress(ctx, user, addressOf(user), addressIDOf(user), false)
	require.NoError(t, err)
	refused("address not active")
	mustSetUp(t, s, user)
	refused("another address")

	p := newPayout(user, base)
	got, ok, err := s.CreatePayout(ctx, p)
	require.NoError(t, err)
	require.True(t, ok)
	requirePayout(t, created(p), got)
}

func testStore_CreatePayoutAgain(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user, other := model.MustGenerateUserID(), model.MustGenerateUserID()
	p := newPayout(user, base)
	mustCreate(t, s, p)
	update := created(p)
	update.Step = "moved on"
	first, err := s.UpdatePayout(ctx, update, at(time.Second))
	require.NoError(t, err)

	// The same again, or another of the user's with the same swap, gets the
	// first as it stands.
	again := newPayout(user, at(time.Minute))
	again.SwapID = p.SwapID
	for _, retry := range []*coinbase.Payout{p, again} {
		got, ok, err := s.CreatePayout(ctx, retry)
		require.NoError(t, err)
		require.False(t, ok)
		requirePayout(t, first, got)
	}
	_, err = s.GetPayout(ctx, user, again.ID)
	require.ErrorIs(t, err, coinbase.ErrPayoutNotFound)

	// Another user's with the same swap is refused.
	stolen := newPayout(other, at(time.Minute))
	stolen.SwapID = p.SwapID
	_, _, err = s.CreatePayout(ctx, stolen)
	require.ErrorIs(t, err, coinbase.ErrSwapClaimed)
	_, err = s.GetPayout(ctx, other, stolen.ID)
	require.ErrorIs(t, err, coinbase.ErrPayoutNotFound)
	payouts, err := s.ListPayouts(ctx, other, nil, 10)
	require.NoError(t, err)
	require.Empty(t, payouts)
	bySwap, err := s.GetPayoutBySwap(ctx, p.SwapID)
	require.NoError(t, err)
	requirePayout(t, first, bySwap)
}

func testStore_ConcurrentCreatePayouts(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	swap := newSwapID()

	// The same user, each with its own payout ID: one is created, and every
	// one gets it.
	user := model.MustGenerateUserID()
	mustSetUp(t, s, user)
	payouts := make([]*coinbase.Payout, 8)
	got := make([]*coinbase.Payout, len(payouts))
	made := make([]bool, len(payouts))
	errs := make([]error, len(payouts))
	var fs []func()
	for i := range payouts {
		payouts[i] = newPayout(user, at(time.Duration(i)*time.Millisecond))
		payouts[i].SwapID = swap
		fs = append(fs, func() { got[i], made[i], errs[i] = s.CreatePayout(ctx, payouts[i]) })
	}
	together(fs...)
	winner := slices.Index(made, true)
	require.GreaterOrEqual(t, winner, 0)
	for i := range payouts {
		require.NoError(t, errs[i])
		require.Equal(t, i == winner, made[i])
		requirePayout(t, created(payouts[winner]), got[i])
	}
	listed, err := s.ListPayouts(ctx, user, nil, 10)
	require.NoError(t, err)
	require.Len(t, listed, 1)

	// Different users: one has it.
	swap = newSwapID()
	fs = nil
	for i := range payouts {
		payouts[i] = newPayout(model.MustGenerateUserID(), base)
		payouts[i].SwapID = swap
		mustSetUp(t, s, payouts[i].UserID)
		fs = append(fs, func() { got[i], made[i], errs[i] = s.CreatePayout(ctx, payouts[i]) })
	}
	together(fs...)
	winner = slices.Index(made, true)
	require.GreaterOrEqual(t, winner, 0)
	for i := range payouts {
		if i == winner {
			require.NoError(t, errs[i])
			continue
		}
		require.ErrorIs(t, errs[i], coinbase.ErrSwapClaimed)
		_, err := s.GetPayout(ctx, payouts[i].UserID, payouts[i].ID)
		require.ErrorIs(t, err, coinbase.ErrPayoutNotFound)
	}
	bySwap, err := s.GetPayoutBySwap(ctx, swap)
	require.NoError(t, err)
	requirePayout(t, created(payouts[winner]), bySwap)
}

func testStore_ListPayouts(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user, other := model.MustGenerateUserID(), model.MustGenerateUserID()

	// Made in another order than they were started.
	var payouts []*coinbase.Payout
	for _, d := range []time.Duration{3, 1, 4, 0, 2} {
		payouts = append(payouts, mustCreate(t, s, newPayout(user, at(d*time.Second))))
	}
	mustCreate(t, s, newPayout(other, at(time.Hour)))
	slices.SortFunc(payouts, func(a, b *coinbase.Payout) int { return b.StartedAt.Compare(a.StartedAt) })

	list := func(cursor *coinbase.PayoutID, limit int) []*coinbase.Payout {
		t.Helper()
		got, err := s.ListPayouts(ctx, user, cursor, limit)
		require.NoError(t, err)
		return got
	}
	requireList := func(want []*coinbase.Payout, got []*coinbase.Payout) {
		t.Helper()
		require.Len(t, got, len(want))
		for i := range want {
			requirePayout(t, want[i], got[i])
		}
	}

	requireList(payouts, list(nil, 10))
	requireList(payouts, list(nil, 5))
	requireList(payouts[:2], list(nil, 2))
	requireList(payouts[2:4], list(&payouts[1].ID, 2))
	requireList(payouts[4:], list(&payouts[3].ID, 2))
	requireList(nil, list(&payouts[4].ID, 2))
	requireList(nil, list(nil, 0))

	// A cursor need not be a payout of theirs: it is a place in the order.
	between := coinbase.NewPayoutID(at(2*time.Second + time.Millisecond))
	requireList(payouts[2:], list(&between, 10))

	// Payouts started in the same millisecond are in the order of their IDs,
	// and paging through them, a page cut among them, lists each once.
	same := model.MustGenerateUserID()
	var oneMilli []*coinbase.Payout
	for range 7 {
		oneMilli = append(oneMilli, mustCreate(t, s, newPayout(same, base)))
	}
	slices.SortFunc(oneMilli, func(a, b *coinbase.Payout) int { return bytes.Compare(b.ID[:], a.ID[:]) })
	var (
		paged  []*coinbase.Payout
		cursor *coinbase.PayoutID
	)
	for range len(oneMilli) + 1 {
		page, err := s.ListPayouts(ctx, same, cursor, 2)
		require.NoError(t, err)
		if len(page) == 0 {
			break
		}
		paged = append(paged, page...)
		cursor = &page[len(page)-1].ID
	}
	requireList(oneMilli, paged)
}

func testStore_UpdatePayout(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	want := mustCreate(t, s, newPayout(user, base))

	step := func(now time.Time, change func(p *coinbase.Payout)) {
		t.Helper()
		update := want.Clone()
		change(update)
		got, err := s.UpdatePayout(ctx, update, now)
		require.NoError(t, err)
		want = update
		want.UpdatedAt, want.Version = now, want.Version+1
		requirePayout(t, want, got)
		requireStoredPayout(t, s, want)
	}

	step(at(time.Minute), func(p *coinbase.Payout) {
		p.Status, p.Step, p.DepositTransferID = coinbase.PayoutPaying, "withdrawing", newCoinbaseID("transfer")
		p.WithdrawalAttempt, p.DueAt = 1, ptr(at(2*time.Minute))
	})
	step(at(2*time.Minute), func(p *coinbase.Payout) {
		p.WithdrawalTransferID, p.BankAmountCents = newCoinbaseID("transfer"), ptr(uint64(9_950))
	})
	step(at(time.Hour), func(p *coinbase.Payout) {
		p.Status, p.Step, p.DueAt = coinbase.PayoutPaid, "paid", nil
	})

	// The same again is stale; from the version it made it is a no-op.
	stale := want.Clone()
	stale.Version--
	_, err := s.UpdatePayout(ctx, stale, at(2*time.Hour))
	require.ErrorIs(t, err, coinbase.ErrStale)
	got, err := s.UpdatePayout(ctx, want, at(2*time.Hour))
	require.NoError(t, err)
	requirePayout(t, want, got)
	requireStoredPayout(t, s, want)

	// The bank sends it back, days later.
	step(at(72*time.Hour), func(p *coinbase.Payout) {
		p.Status, p.ReturnReason, p.ReturnTransferID = coinbase.PayoutReturning, coinbase.ReturnReasonSentBack, newCoinbaseID("transfer")
		p.DueAt = ptr(at(72 * time.Hour))
	})

	// The due time moving alone moves neither the version nor UpdatedAt.
	update := want.Clone()
	update.DueAt = ptr(at(73 * time.Hour))
	got, err = s.UpdatePayout(ctx, update, at(73*time.Hour))
	require.NoError(t, err)
	want.DueAt = ptr(at(73 * time.Hour))
	requirePayout(t, want, got)
	requireStoredPayout(t, s, want)

	step(at(74*time.Hour), func(p *coinbase.Payout) {
		p.Status, p.WalletTransferID, p.WalletAttempt = coinbase.PayoutReturned, newCoinbaseID("transfer"), 1
		p.ReturnedAmountCents, p.DueAt = ptr(uint64(9_900)), nil
	})
	require.Equal(t, "192.0.2.1", want.RequesterIPAddress, "the requester's address outlives the payout")
}

func testStore_UpdatePayoutRules(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	refuse := func(p *coinbase.Payout, change func(p *coinbase.Payout), name string) {
		t.Helper()
		update := p.Clone()
		change(update)
		_, err := s.UpdatePayout(ctx, update, at(time.Hour))
		require.ErrorIs(t, err, coinbase.ErrInvalidRecord, name)
		requireStoredPayout(t, s, p)
	}

	p := mustCreate(t, s, newPayout(user, base))
	for name, change := range map[string]func(p *coinbase.Payout){
		"swap":            func(p *coinbase.Payout) { p.SwapID = newSwapID() },
		"account":         func(p *coinbase.Payout) { p.Account.Name = "another" },
		"deposit address": func(p *coinbase.Payout) { p.DepositAddress = newAddress() },
		"amount":          func(p *coinbase.Payout) { p.AmountCents++ },
		"requester ip":    func(p *coinbase.Payout) { p.RequesterIPAddress = "198.51.100.7" },
		// The same address written another way is another value: what is kept
		// is what was given.
		"requester ip form": func(p *coinbase.Payout) { p.RequesterIPAddress = "::ffff:192.0.2.1" },
		"started":           func(p *coinbase.Payout) { p.StartedAt = p.StartedAt.Add(time.Nanosecond) },
		"paid":              func(p *coinbase.Payout) { p.Status = coinbase.PayoutPaid },
		"returning":         func(p *coinbase.Payout) { p.Status = coinbase.PayoutReturning },
		"returned":          func(p *coinbase.Payout) { p.Status = coinbase.PayoutReturned },
		"bank amount":       func(p *coinbase.Payout) { p.BankAmountCents = ptr(uint64(1)) },
		"not due":           func(p *coinbase.Payout) { p.DueAt = nil },
	} {
		refuse(p, change, name)
	}

	// Moves are forward only, and may skip.
	for from, to := range map[coinbase.PayoutStatus][]coinbase.PayoutStatus{
		coinbase.PayoutAwaitingDeposit: {coinbase.PayoutPaying, coinbase.PayoutPaid, coinbase.PayoutReturning, coinbase.PayoutReturned, coinbase.PayoutCanceled},
		coinbase.PayoutPaying:          {coinbase.PayoutPaid, coinbase.PayoutReturning, coinbase.PayoutReturned},
		coinbase.PayoutPaid:            {coinbase.PayoutReturning, coinbase.PayoutReturned},
		coinbase.PayoutReturning:       {coinbase.PayoutReturned},
		coinbase.PayoutReturned:        nil,
		coinbase.PayoutCanceled:        nil,
	} {
		for _, status := range []coinbase.PayoutStatus{
			coinbase.PayoutAwaitingDeposit, coinbase.PayoutPaying, coinbase.PayoutPaid,
			coinbase.PayoutReturning, coinbase.PayoutReturned, coinbase.PayoutCanceled,
		} {
			require.Equal(t, from == status || slices.Contains(to, status), from.CanMoveTo(status), "%s to %s", from, status)
		}
	}
	canceled := p.Clone()
	canceled.Status, canceled.DueAt = coinbase.PayoutCanceled, nil
	canceled, err := s.UpdatePayout(ctx, canceled, at(time.Minute))
	require.NoError(t, err)
	refuse(canceled, func(p *coinbase.Payout) { p.Status, p.DueAt = coinbase.PayoutAwaitingDeposit, ptr(at(time.Hour)) }, "from canceled")

	paid := mustCreate(t, s, newPayout(user, at(time.Second)))
	markPaid(paid)
	paid.WithdrawalAttempt, paid.DueAt = 2, nil
	paid, err = s.UpdatePayout(ctx, paid, at(time.Minute))
	require.NoError(t, err)
	refuse(paid, func(p *coinbase.Payout) { p.Status, p.DueAt = coinbase.PayoutPaying, ptr(at(time.Hour)) }, "back to paying")
	refuse(paid, func(p *coinbase.Payout) { p.WithdrawalAttempt = 1 }, "attempt back")
	refuse(paid, func(p *coinbase.Payout) { p.BankAmountCents = nil }, "paid without bank amount")
	refuse(paid, func(p *coinbase.Payout) {
		p.Status, p.ReturnReason, p.BankAmountCents, p.DueAt = coinbase.PayoutReturning, coinbase.ReturnReasonNotPaid, nil, ptr(at(time.Hour))
	}, "not paid once paid")
	refuse(paid, func(p *coinbase.Payout) { p.Status, p.DueAt = coinbase.PayoutReturning, ptr(at(time.Hour)) }, "returning without reason")
	refuse(paid, func(p *coinbase.Payout) {
		p.Status, p.ReturnReason = coinbase.PayoutReturned, coinbase.ReturnReasonSentBack
	}, "returned without amount")
}

func testStore_ConcurrentUpdatePayouts(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	p := mustCreate(t, s, newPayout(user, base))

	errs := make([]error, 8)
	got := make([]*coinbase.Payout, len(errs))
	var fs []func()
	for i := range errs {
		update := p.Clone()
		update.Step = coinbase.PayoutStep("step " + string(rune('a'+i)))
		fs = append(fs, func() { got[i], errs[i] = s.UpdatePayout(ctx, update, at(time.Minute)) })
	}
	together(fs...)
	winner := -1
	for i, err := range errs {
		if err == nil {
			require.Equal(t, -1, winner, "two updates of one version landed")
			winner = i
			continue
		}
		require.ErrorIs(t, err, coinbase.ErrStale)
	}
	require.GreaterOrEqual(t, winner, 0)
	require.Equal(t, uint64(2), got[winner].Version)
	requireStoredPayout(t, s, got[winner])
}

// testStore_Transfers checks that every Coinbase transfer a payout records
// finds it, and is never another payout's.
func testStore_Transfers(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	p := mustCreate(t, s, newPayout(user, base))
	other := mustCreate(t, s, newPayout(user, at(time.Second)))

	save := func(p *coinbase.Payout, change func(p *coinbase.Payout)) (*coinbase.Payout, error) {
		update := p.Clone()
		change(update)
		return s.UpdatePayout(ctx, update, at(time.Minute))
	}
	mustSave := func(p *coinbase.Payout, change func(p *coinbase.Payout)) *coinbase.Payout {
		t.Helper()
		got, err := save(p, change)
		require.NoError(t, err)
		return got
	}
	requireFound := func(transferID string, want *coinbase.Payout) {
		t.Helper()
		got, err := s.GetPayoutByTransfer(ctx, transferID)
		require.NoError(t, err)
		requirePayout(t, want, got)
	}

	// The deposit, and the withdrawal of each attempt: the first still finds
	// the payout once a second replaces it.
	deposit, first, second := newCoinbaseID("transfer"), newCoinbaseID("transfer"), newCoinbaseID("transfer")
	p = mustSave(p, func(p *coinbase.Payout) { p.Status, p.DepositTransferID = coinbase.PayoutPaying, deposit })
	requireFound(deposit, p)
	p = mustSave(p, func(p *coinbase.Payout) { p.WithdrawalTransferID, p.WithdrawalAttempt = first, 1 })
	p = mustSave(p, func(p *coinbase.Payout) { p.WithdrawalTransferID, p.WithdrawalAttempt = second, 2 })
	for _, transferID := range []string{deposit, first, second} {
		requireFound(transferID, p)
	}

	// Another payout cannot record any of them, as any kind of transfer, and
	// is not changed.
	for _, transferID := range []string{deposit, first, second} {
		_, err := save(other, func(p *coinbase.Payout) { p.Status, p.DepositTransferID = coinbase.PayoutPaying, transferID })
		require.ErrorIs(t, err, coinbase.ErrTransferInUse)
		requireStoredPayout(t, s, other)
	}
	otherDeposit := newCoinbaseID("transfer")
	other = mustSave(other, func(p *coinbase.Payout) { p.Status, p.DepositTransferID = coinbase.PayoutPaying, otherDeposit })
	requireFound(otherDeposit, other)
	for _, transferID := range []string{first, second} {
		_, err := save(other, func(p *coinbase.Payout) { p.WithdrawalTransferID, p.WithdrawalAttempt = transferID, 1 })
		require.ErrorIs(t, err, coinbase.ErrTransferInUse)
		requireStoredPayout(t, s, other)
	}

	// A refused write records none of the others it would have: the
	// withdrawal here is p's, so the deposit is not recorded either.
	third := mustCreate(t, s, newPayout(user, at(2*time.Second)))
	unrecorded := newCoinbaseID("transfer")
	_, err := save(third, func(p *coinbase.Payout) {
		p.Status, p.DepositTransferID, p.WithdrawalTransferID, p.WithdrawalAttempt = coinbase.PayoutPaying, unrecorded, first, 1
	})
	require.ErrorIs(t, err, coinbase.ErrTransferInUse)
	_, err = s.GetPayoutByTransfer(ctx, unrecorded)
	require.ErrorIs(t, err, coinbase.ErrPayoutNotFound)

	// A payout may go back to a withdrawal it had, on a new attempt.
	p = mustSave(p, func(p *coinbase.Payout) { p.WithdrawalTransferID, p.WithdrawalAttempt = first, 3 })

	// The bank's return, and the transfer back to the wallet of each
	// attempt.
	returned, wallet, walletAgain := newCoinbaseID("transfer"), newCoinbaseID("transfer"), newCoinbaseID("transfer")
	p = mustSave(p, func(p *coinbase.Payout) {
		markPaid(p)
		p.Status, p.ReturnReason, p.ReturnTransferID = coinbase.PayoutReturning, coinbase.ReturnReasonSentBack, returned
	})
	p = mustSave(p, func(p *coinbase.Payout) { p.WalletTransferID, p.WalletAttempt = wallet, 1 })
	_, err = save(other, func(p *coinbase.Payout) {
		p.Status, p.ReturnReason, p.WalletTransferID, p.WalletAttempt = coinbase.PayoutReturning, coinbase.ReturnReasonNotPaid, wallet, 1
	})
	require.ErrorIs(t, err, coinbase.ErrTransferInUse)
	requireStoredPayout(t, s, other)
	p = mustSave(p, func(p *coinbase.Payout) { p.WalletTransferID, p.WalletAttempt = walletAgain, 2 })
	p = mustSave(p, func(p *coinbase.Payout) {
		p.Status, p.ReturnedAmountCents, p.DueAt = coinbase.PayoutReturned, ptr(uint64(9_900)), nil
	})

	// Every transfer p recorded still finds it.
	for _, transferID := range []string{deposit, first, second, returned, wallet, walletAgain} {
		requireFound(transferID, p)
	}
	requireFound(otherDeposit, other)

	// One write may record all four at once.
	all := []string{newCoinbaseID("transfer"), newCoinbaseID("transfer"), newCoinbaseID("transfer"), newCoinbaseID("transfer")}
	third = mustSave(third, func(p *coinbase.Payout) {
		p.Status, p.ReturnReason = coinbase.PayoutReturned, coinbase.ReturnReasonSentBack
		p.DepositTransferID, p.WithdrawalTransferID, p.ReturnTransferID, p.WalletTransferID = all[0], all[1], all[2], all[3]
		p.WithdrawalAttempt, p.WalletAttempt = 1, 1
		p.BankAmountCents, p.ReturnedAmountCents, p.DueAt = ptr(uint64(10_000)), ptr(uint64(9_900)), nil
	})
	for _, transferID := range all {
		requireFound(transferID, third)
	}
}

// testStore_ConcurrentTransfers checks that of two payouts recording one
// transfer at once, one has it.
func testStore_ConcurrentTransfers(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	for i := range 5 {
		a := mustCreate(t, s, newPayout(user, at(time.Duration(2*i)*time.Second)))
		b := mustCreate(t, s, newPayout(user, at(time.Duration(2*i+1)*time.Second)))
		transferID := newCoinbaseID("transfer")
		record := func(p *coinbase.Payout) func() error {
			update := p.Clone()
			update.Status, update.DepositTransferID = coinbase.PayoutPaying, transferID
			return func() error { _, err := s.UpdatePayout(ctx, update, at(time.Minute)); return err }
		}
		var errA, errB error
		recordA, recordB := record(a), record(b)
		together(func() { errA = recordA() }, func() { errB = recordB() })

		winner, loser := a, b
		if errA != nil {
			winner, loser = b, a
			require.ErrorIs(t, errA, coinbase.ErrTransferInUse)
			require.NoError(t, errB)
		} else {
			require.ErrorIs(t, errB, coinbase.ErrTransferInUse)
		}
		found, err := s.GetPayoutByTransfer(ctx, transferID)
		require.NoError(t, err)
		require.Equal(t, winner.ID, found.ID)
		requireStoredPayout(t, s, loser)
	}
}

// reach returns p moved to status, with reason for a return, as one update
// may move it: the transfers and amounts that status needs added to what p
// has, and due while under way.
func reach(p *coinbase.Payout, status coinbase.PayoutStatus, reason coinbase.ReturnReason) *coinbase.Payout {
	out := p.Clone()
	switch status {
	case coinbase.PayoutPaying:
		if out.DepositTransferID == "" {
			out.DepositTransferID = newCoinbaseID("transfer")
		}
	case coinbase.PayoutPaid:
		markPaid(out)
	case coinbase.PayoutReturning, coinbase.PayoutReturned:
		if reason == coinbase.ReturnReasonSentBack {
			markPaid(out)
			if out.ReturnTransferID == "" {
				out.ReturnTransferID = newCoinbaseID("transfer")
			}
		} else {
			out = reach(p, coinbase.PayoutPaying, reason)
			out.BankAmountCents = nil
		}
		out.ReturnReason = reason
		if status == coinbase.PayoutReturned {
			if out.WalletTransferID == "" {
				out.WalletTransferID, out.WalletAttempt = newCoinbaseID("transfer"), 1
			}
			out.ReturnedAmountCents = ptr(uint64(9_900))
		}
	}
	out.Status = status
	out.DueAt = nil
	if status.UnderWay() {
		out.DueAt = ptr(at(time.Hour))
	}
	return out
}

// testStore_PayoutMoves checks that every move the API's statuses allow can
// be recorded, as one update makes it.
func testStore_PayoutMoves(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	type state struct {
		status coinbase.PayoutStatus
		reason coinbase.ReturnReason
	}
	var (
		awaiting      = state{coinbase.PayoutAwaitingDeposit, ""}
		paying        = state{coinbase.PayoutPaying, ""}
		paid          = state{coinbase.PayoutPaid, ""}
		canceled      = state{coinbase.PayoutCanceled, ""}
		returningNot  = state{coinbase.PayoutReturning, coinbase.ReturnReasonNotPaid}
		returningSent = state{coinbase.PayoutReturning, coinbase.ReturnReasonSentBack}
		returnedNot   = state{coinbase.PayoutReturned, coinbase.ReturnReasonNotPaid}
		returnedSent  = state{coinbase.PayoutReturned, coinbase.ReturnReasonSentBack}
		allFrom       = map[state][]state{
			awaiting:      {paying, paid, returningNot, returningSent, returnedNot, returnedSent, canceled},
			paying:        {paid, returningNot, returningSent, returnedNot, returnedSent},
			paid:          {returningSent, returnedSent},
			returningNot:  {returnedNot},
			returningSent: {returnedSent},
		}
		started = 0
	)
	for from, tos := range allFrom {
		for _, to := range tos {
			name := string(from.status) + " " + string(from.reason) + " to " + string(to.status) + " " + string(to.reason)
			started++
			p := mustCreate(t, s, newPayout(user, at(time.Duration(started)*time.Second)))
			var err error
			if from != awaiting {
				p, err = s.UpdatePayout(ctx, reach(p, from.status, from.reason), at(time.Minute))
				require.NoError(t, err, name)
			}
			got, err := s.UpdatePayout(ctx, reach(p, to.status, to.reason), at(time.Hour))
			require.NoError(t, err, name)
			require.Equal(t, to.status, got.Status, name)
		}
	}

	// A withdrawal that failed before the bank was paid, with Coinbase's
	// estimate of the bank amount, then a return as not paid, without it.
	p := mustCreate(t, s, newPayout(user, at(time.Hour)))
	p, err := s.UpdatePayout(ctx, reach(p, coinbase.PayoutPaying, ""), at(time.Minute))
	require.NoError(t, err)
	update := p.Clone()
	update.WithdrawalTransferID, update.WithdrawalAttempt, update.BankAmountCents = newCoinbaseID("transfer"), 1, ptr(uint64(9_950))
	p, err = s.UpdatePayout(ctx, update, at(time.Minute))
	require.NoError(t, err)
	update = reach(p, coinbase.PayoutReturning, coinbase.ReturnReasonNotPaid)
	require.Nil(t, update.BankAmountCents)
	p, err = s.UpdatePayout(ctx, update, at(time.Hour))
	require.NoError(t, err)
	require.NotEmpty(t, p.WithdrawalTransferID, "the failed withdrawal stays recorded")
	_, err = s.UpdatePayout(ctx, reach(p, coinbase.PayoutReturned, coinbase.ReturnReasonNotPaid), at(2*time.Hour))
	require.NoError(t, err)
}

// testStore_PayoutMoneyRules checks the transfers and amounts each status
// allows, and that transfers once known are not lost.
func testStore_PayoutMoneyRules(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	started := 0
	payout := func(status coinbase.PayoutStatus, reason coinbase.ReturnReason) *coinbase.Payout {
		t.Helper()
		started++
		p := mustCreate(t, s, newPayout(user, at(time.Duration(started)*time.Second)))
		if status == coinbase.PayoutAwaitingDeposit {
			return p
		}
		p, err := s.UpdatePayout(ctx, reach(p, status, reason), at(time.Minute))
		require.NoError(t, err)
		return p
	}
	refuse := func(p *coinbase.Payout, name string, change func(p *coinbase.Payout)) {
		t.Helper()
		update := p.Clone()
		change(update)
		_, err := s.UpdatePayout(ctx, update, at(time.Hour))
		require.ErrorIs(t, err, coinbase.ErrInvalidRecord, name)
		requireStoredPayout(t, s, p)
	}
	newID := func() string { return newCoinbaseID("transfer") }

	awaiting := payout(coinbase.PayoutAwaitingDeposit, "")
	refuse(awaiting, "canceled with a deposit", func(p *coinbase.Payout) {
		p.Status, p.DepositTransferID, p.DueAt = coinbase.PayoutCanceled, newID(), nil
	})
	refuse(awaiting, "paying without a deposit", func(p *coinbase.Payout) { p.Status = coinbase.PayoutPaying })
	refuse(awaiting, "withdrawal before the deposit", func(p *coinbase.Payout) {
		p.DepositTransferID, p.WithdrawalTransferID, p.WithdrawalAttempt = newID(), newID(), 1
	})
	refuse(awaiting, "return before returning", func(p *coinbase.Payout) {
		p.Status, p.DepositTransferID, p.ReturnTransferID = coinbase.PayoutPaying, newID(), newID()
	})
	refuse(awaiting, "wallet transfer before returning", func(p *coinbase.Payout) {
		p.Status, p.DepositTransferID, p.WalletTransferID, p.WalletAttempt = coinbase.PayoutPaying, newID(), newID(), 1
	})
	refuse(awaiting, "withdrawal of no attempt", func(p *coinbase.Payout) {
		p.Status, p.DepositTransferID, p.WithdrawalTransferID = coinbase.PayoutPaying, newID(), newID()
	})
	refuse(awaiting, "one transfer twice", func(p *coinbase.Payout) {
		id := newID()
		p.Status, p.DepositTransferID, p.WithdrawalTransferID, p.WithdrawalAttempt = coinbase.PayoutPaying, id, id, 1
	})
	refuse(awaiting, "bank amount over the amount", func(p *coinbase.Payout) {
		p.Status, p.DepositTransferID, p.BankAmountCents = coinbase.PayoutPaying, newID(), ptr(p.AmountCents+1)
	})
	refuse(awaiting, "bank amount while awaiting", func(p *coinbase.Payout) { p.BankAmountCents = ptr(uint64(1)) })

	paying := payout(coinbase.PayoutPaying, "")
	refuse(paying, "paid without a withdrawal", func(p *coinbase.Payout) {
		p.Status, p.BankAmountCents, p.DueAt = coinbase.PayoutPaid, ptr(p.AmountCents), nil
	})
	refuse(paying, "deposit replaced", func(p *coinbase.Payout) { p.DepositTransferID = newID() })
	refuse(paying, "deposit cleared", func(p *coinbase.Payout) { p.DepositTransferID = "" })
	estimate := paying.Clone()
	estimate.WithdrawalTransferID, estimate.WithdrawalAttempt, estimate.BankAmountCents = newID(), 1, ptr(uint64(9_950))
	estimate, err := s.UpdatePayout(ctx, estimate, at(time.Minute))
	require.NoError(t, err, "an estimate while paying")
	refuse(estimate, "withdrawal replaced on the same attempt", func(p *coinbase.Payout) { p.WithdrawalTransferID = newID() })
	refuse(estimate, "withdrawal cleared", func(p *coinbase.Payout) { p.WithdrawalTransferID, p.WithdrawalAttempt = "", 2 })
	refuse(estimate, "not paid with a bank amount", func(p *coinbase.Payout) {
		p.Status, p.ReturnReason = coinbase.PayoutReturning, coinbase.ReturnReasonNotPaid
	})

	paid := payout(coinbase.PayoutPaid, "")
	refuse(paid, "sent back without a return", func(p *coinbase.Payout) {
		p.Status, p.ReturnReason, p.DueAt = coinbase.PayoutReturning, coinbase.ReturnReasonSentBack, ptr(at(time.Hour))
	})
	refuse(paid, "sent back without a bank amount", func(p *coinbase.Payout) {
		p.Status, p.ReturnReason, p.ReturnTransferID = coinbase.PayoutReturning, coinbase.ReturnReasonSentBack, newID()
		p.BankAmountCents, p.DueAt = nil, ptr(at(time.Hour))
	})

	sentBack := payout(coinbase.PayoutReturning, coinbase.ReturnReasonSentBack)
	refuse(sentBack, "return replaced", func(p *coinbase.Payout) { p.ReturnTransferID = newID() })
	refuse(sentBack, "return reason changed", func(p *coinbase.Payout) {
		p.ReturnReason, p.BankAmountCents = coinbase.ReturnReasonNotPaid, nil
	})
	refuse(sentBack, "returned without a wallet transfer", func(p *coinbase.Payout) {
		p.Status, p.ReturnedAmountCents, p.DueAt = coinbase.PayoutReturned, ptr(uint64(9_900)), nil
	})
	refuse(sentBack, "returned amount over the amount", func(p *coinbase.Payout) {
		p.Status, p.WalletTransferID, p.WalletAttempt = coinbase.PayoutReturned, newID(), 1
		p.ReturnedAmountCents, p.DueAt = ptr(p.AmountCents+1), nil
	})

	notPaid := payout(coinbase.PayoutReturning, coinbase.ReturnReasonNotPaid)
	walletFirst := notPaid.Clone()
	walletFirst.WalletTransferID, walletFirst.WalletAttempt = newID(), 1
	walletFirst, err = s.UpdatePayout(ctx, walletFirst, at(time.Minute))
	require.NoError(t, err)
	refuse(walletFirst, "wallet transfer replaced on the same attempt", func(p *coinbase.Payout) { p.WalletTransferID = newID() })
	refuse(walletFirst, "wallet transfer cleared", func(p *coinbase.Payout) { p.WalletTransferID, p.WalletAttempt = "", 2 })
	walletAgain := walletFirst.Clone()
	walletAgain.WalletTransferID, walletAgain.WalletAttempt = newID(), 2
	walletAgain, err = s.UpdatePayout(ctx, walletAgain, at(time.Minute))
	require.NoError(t, err, "a wallet transfer replaced by a new attempt")
	refuse(walletAgain, "wallet attempt back", func(p *coinbase.Payout) { p.WalletAttempt = 1 })
	refuse(walletAgain, "bank amount on not paid", func(p *coinbase.Payout) { p.BankAmountCents = ptr(uint64(1)) })
}

func testStore_DueListing(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	// Payouts due at their own times, made in another order.
	var payouts []*coinbase.Payout
	for _, d := range []time.Duration{3, 1, 2} {
		p := newPayout(user, at(d*time.Second))
		p.DueAt = ptr(at(d * time.Hour))
		payouts = append(payouts, mustCreate(t, s, p))
	}
	first, second, third := payouts[1], payouts[2], payouts[0]

	// Bank accounts: one due, one enabled with nothing to do.
	quiet := mustEnable(t, s, user, base)
	due := mustEnable(t, s, user, base)
	update := due.Clone()
	update.State, update.DueAt = coinbase.BankAccountNeedsRepair, ptr(at(90*time.Minute))
	due, err := s.UpdateBankAccount(ctx, update, base)
	require.NoError(t, err)

	requirePayoutsDue(t, s, at(3*time.Hour), 10, first.ID, second.ID, third.ID)
	requirePayoutsDue(t, s, at(3*time.Hour), 2, first.ID, second.ID)
	requirePayoutsDue(t, s, at(3*time.Hour), 0)
	requirePayoutsDue(t, s, at(3*time.Hour-time.Nanosecond), 10, first.ID, second.ID)
	requirePayoutsDue(t, s, at(time.Hour-time.Nanosecond), 10)
	requireAccountsDue(t, s, at(365*24*time.Hour), 10, due.ID)
	requireAccountsDue(t, s, at(90*time.Minute-time.Nanosecond), 10)

	// What is listed is the whole record.
	listed, err := s.GetPayoutsDue(ctx, at(time.Hour), 10)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	requirePayout(t, first, listed[0])
	accounts, err := s.GetBankAccountsDue(ctx, at(2*time.Hour), 10)
	require.NoError(t, err)
	require.Len(t, accounts, 1)
	requireAccount(t, due, accounts[0])

	// One that ends leaves the queue.
	canceled := second.Clone()
	canceled.Status, canceled.DueAt = coinbase.PayoutCanceled, nil
	_, err = s.UpdatePayout(ctx, canceled, base)
	require.NoError(t, err)
	requirePayoutsDue(t, s, at(365*24*time.Hour), 10, first.ID, third.ID)
	update = due.Clone()
	update.State, update.DueAt = coinbase.BankAccountEnabled, nil
	_, err = s.UpdateBankAccount(ctx, update, base)
	require.NoError(t, err)
	requireAccountsDue(t, s, at(365*24*time.Hour), 10)
	requireStoredAccount(t, s, quiet)
}

func testStore_Claim(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	p := mustCreate(t, s, newPayout(user, base)) // due a minute after base
	_, err := s.ClaimPayout(ctx, user, p.ID, at(time.Minute-time.Nanosecond), at(time.Hour))
	require.ErrorIs(t, err, coinbase.ErrNotDue)
	got, err := s.ClaimPayout(ctx, user, p.ID, at(time.Minute), at(time.Hour))
	require.NoError(t, err)
	want := p.Clone()
	want.DueAt = ptr(at(time.Hour))
	requirePayout(t, want, got)
	requireStoredPayout(t, s, want)
	requirePayoutsDue(t, s, at(time.Hour-time.Nanosecond), 10)
	requirePayoutsDue(t, s, at(time.Hour), 10, p.ID)

	// Taken on, it is not due until the claim ends.
	_, err = s.ClaimPayout(ctx, user, p.ID, at(time.Minute), at(time.Hour))
	require.ErrorIs(t, err, coinbase.ErrNotDue)
	got, err = s.ClaimPayout(ctx, user, p.ID, at(time.Hour), at(2*time.Hour))
	require.NoError(t, err)
	require.Equal(t, p.Version, got.Version)

	// The worker's update after its claim decides the next due time.
	update := got.Clone()
	markPaid(update)
	update.DueAt = nil
	got, err = s.UpdatePayout(ctx, update, at(time.Hour))
	require.NoError(t, err)
	require.Nil(t, got.DueAt)
	_, err = s.ClaimPayout(ctx, user, p.ID, at(365*24*time.Hour), at(366*24*time.Hour))
	require.ErrorIs(t, err, coinbase.ErrNotDue)

	// Bank accounts alike.
	account := mustEnable(t, s, user, base)
	_, err = s.ClaimBankAccount(ctx, user, account.ID, at(365*24*time.Hour), at(366*24*time.Hour))
	require.ErrorIs(t, err, coinbase.ErrNotDue, "not in the queue")
	accountUpdate := account.Clone()
	accountUpdate.State, accountUpdate.DueAt = coinbase.BankAccountNeedsRepair, ptr(at(time.Hour))
	account, err = s.UpdateBankAccount(ctx, accountUpdate, base)
	require.NoError(t, err)
	_, err = s.ClaimBankAccount(ctx, user, account.ID, at(time.Hour-time.Nanosecond), at(2*time.Hour))
	require.ErrorIs(t, err, coinbase.ErrNotDue)
	claimed, err := s.ClaimBankAccount(ctx, user, account.ID, at(time.Hour), at(2*time.Hour))
	require.NoError(t, err)
	wantAccount := account.Clone()
	wantAccount.DueAt = ptr(at(2 * time.Hour))
	requireAccount(t, wantAccount, claimed)
	requireStoredAccount(t, s, wantAccount)
}

func testStore_ConcurrentClaims(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	for i := range 5 {
		p := mustCreate(t, s, newPayout(user, at(time.Duration(i)*time.Second)))
		account := mustEnable(t, s, user, base)
		update := account.Clone()
		update.State, update.DueAt = coinbase.BankAccountNeedsRepair, ptr(base)
		_, err := s.UpdateBankAccount(ctx, update, base)
		require.NoError(t, err)

		payoutErrs, accountErrs := make([]error, 5), make([]error, 5)
		var fs []func()
		for j := range payoutErrs {
			fs = append(fs,
				func() { _, payoutErrs[j] = s.ClaimPayout(ctx, user, p.ID, at(time.Hour), at(2*time.Hour)) },
				func() {
					_, accountErrs[j] = s.ClaimBankAccount(ctx, user, account.ID, at(time.Hour), at(2*time.Hour))
				},
			)
		}
		together(fs...)
		for _, errs := range [][]error{payoutErrs, accountErrs} {
			got := 0
			for _, err := range errs {
				if err == nil {
					got++
					continue
				}
				require.ErrorIs(t, err, coinbase.ErrNotDue)
			}
			require.Equal(t, 1, got)
		}
	}
}

func testStore_Nudge(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	p := mustCreate(t, s, newPayout(user, base)) // due a minute after base
	want := p.Clone()

	// Earlier: due then. Later: no earlier than it was.
	require.NoError(t, s.NudgePayout(ctx, user, p.ID, at(time.Second)))
	want.DueAt, want.Nudges = ptr(at(time.Second)), 1
	requireStoredPayout(t, s, want)
	require.NoError(t, s.NudgePayout(ctx, user, p.ID, at(time.Hour)))
	want.Nudges = 2
	requireStoredPayout(t, s, want)
	requirePayoutsDue(t, s, at(time.Second), 10, p.ID)

	// A payout out of the queue is put back.
	update := want.Clone()
	markPaid(update)
	update.DueAt = nil
	paid, err := s.UpdatePayout(ctx, update, at(time.Minute))
	require.NoError(t, err)
	requirePayoutsDue(t, s, at(365*24*time.Hour), 10)
	require.NoError(t, s.NudgePayout(ctx, user, p.ID, at(72*time.Hour)))
	want = paid.Clone()
	want.DueAt, want.Nudges = ptr(at(72*time.Hour)), 3
	requireStoredPayout(t, s, want)
	requirePayoutsDue(t, s, at(72*time.Hour), 10, p.ID)

	// Bank accounts alike.
	account := mustEnable(t, s, user, base)
	require.NoError(t, s.NudgeBankAccount(ctx, user, account.ID, at(time.Hour)))
	wantAccount := account.Clone()
	wantAccount.DueAt, wantAccount.Nudges = ptr(at(time.Hour)), 1
	requireStoredAccount(t, s, wantAccount)
	require.NoError(t, s.NudgeBankAccount(ctx, user, account.ID, at(time.Minute)))
	wantAccount.DueAt, wantAccount.Nudges = ptr(at(time.Minute)), 2
	requireStoredAccount(t, s, wantAccount)
	requireAccountsDue(t, s, at(time.Minute), 10, account.ID)

	// A nudge moves no version, so a lease holder finishes as it would have.
	taken := mustTake(t, s, user, account.ID, account.LinkID, at(time.Hour))
	require.NoError(t, s.NudgeBankAccount(ctx, user, account.ID, at(time.Hour)))
	finished, err := s.FinishEnable(ctx, user, account.ID, taken.Version, enabledWith(account.PaymentMethodID, versionAt(0)), at(time.Hour))
	require.NoError(t, err)
	require.Equal(t, uint64(3), finished.Nudges)
	requireTimeEqual(t, at(time.Minute), *finished.DueAt)
}

func requireTimeEqual(t *testing.T, want, got time.Time) {
	t.Helper()
	require.True(t, want.Equal(got), "want %v, got %v", want, got)
}

// testStore_NudgeSurvivesUpdate checks that a nudge made after a record was
// read is not lost to an update made from that read.
func testStore_NudgeSurvivesUpdate(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	for name, tc := range map[string]struct {
		nudgeAt time.Time
		// wantDue is the update's due time, nil to leave the queue.
		wantDue *time.Time
		due     time.Time
	}{
		"out of the queue": {nudgeAt: at(time.Hour), wantDue: nil, due: at(time.Hour)},
		"later":            {nudgeAt: at(time.Hour), wantDue: ptr(at(2 * time.Hour)), due: at(time.Hour)},
		"earlier":          {nudgeAt: at(time.Hour), wantDue: ptr(at(30 * time.Minute)), due: at(30 * time.Minute)},
	} {
		// A payout, as a worker took it on.
		p := mustCreate(t, s, newPayout(user, at(time.Duration(len(name))*time.Second)))
		read, err := s.ClaimPayout(ctx, user, p.ID, at(time.Hour), at(3*time.Hour))
		require.NoError(t, err, name)
		require.NoError(t, s.NudgePayout(ctx, user, p.ID, tc.nudgeAt), name)
		update := read.Clone()
		markPaid(update)
		update.DueAt = tc.wantDue
		got, err := s.UpdatePayout(ctx, update, at(time.Minute))
		require.NoError(t, err, name)
		require.Equal(t, coinbase.PayoutPaid, got.Status, name)
		require.NotNil(t, got.DueAt, name)
		requireTimeEqual(t, tc.due, *got.DueAt)
		require.Equal(t, uint64(1), got.Nudges, name)
		requireStoredPayout(t, s, got)

		// The same of a bank account.
		account := mustEnable(t, s, user, base)
		require.NoError(t, s.NudgeBankAccount(ctx, user, account.ID, at(3*time.Hour)), name)
		readAccount, err := s.ClaimBankAccount(ctx, user, account.ID, at(3*time.Hour), at(4*time.Hour))
		require.NoError(t, err, name)
		require.NoError(t, s.NudgeBankAccount(ctx, user, account.ID, tc.nudgeAt), name)
		accountUpdate := readAccount.Clone()
		accountUpdate.State, accountUpdate.DueAt = coinbase.BankAccountNeedsRepair, tc.wantDue
		gotAccount, err := s.UpdateBankAccount(ctx, accountUpdate, at(time.Minute))
		require.NoError(t, err, name)
		require.Equal(t, coinbase.BankAccountNeedsRepair, gotAccount.State, name)
		require.NotNil(t, gotAccount.DueAt, name)
		requireTimeEqual(t, tc.due, *gotAccount.DueAt)
		requireStoredAccount(t, s, gotAccount)
	}

	// A nudge before the read is the reader's to act on, and the update's due
	// time stands.
	p := mustCreate(t, s, newPayout(user, at(time.Hour)))
	require.NoError(t, s.NudgePayout(ctx, user, p.ID, at(time.Hour)))
	read, err := s.GetPayout(ctx, user, p.ID)
	require.NoError(t, err)
	update := read.Clone()
	markPaid(update)
	update.DueAt = nil
	got, err := s.UpdatePayout(ctx, update, at(time.Hour))
	require.NoError(t, err)
	require.Nil(t, got.DueAt)
	requireStoredPayout(t, s, got)
}

// testStore_ConcurrentNudgeAndUpdate checks that a nudge racing the update of
// a worker that read the record before it is never lost, whichever lands
// first.
func testStore_ConcurrentNudgeAndUpdate(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()

	for i := range 10 {
		p := mustCreate(t, s, newPayout(user, at(time.Duration(i)*time.Second)))
		read, err := s.ClaimPayout(ctx, user, p.ID, at(time.Hour), at(2*time.Hour))
		require.NoError(t, err)
		update := read.Clone()
		markPaid(update)
		update.DueAt = nil

		var updateErr, nudgeErr error
		together(
			func() { _, updateErr = s.UpdatePayout(ctx, update, at(time.Hour)) },
			func() { nudgeErr = s.NudgePayout(ctx, user, p.ID, at(90*time.Minute)) },
		)
		require.NoError(t, updateErr)
		require.NoError(t, nudgeErr)
		stored, err := s.GetPayout(ctx, user, p.ID)
		require.NoError(t, err)
		require.Equal(t, coinbase.PayoutPaid, stored.Status)
		require.Equal(t, uint64(2), stored.Version)
		require.NotNil(t, stored.DueAt, "the nudge was lost")
		requireTimeEqual(t, at(90*time.Minute), *stored.DueAt)
	}
}

func testStore_Sweep(t *testing.T, s coinbase.Store) {
	ctx := context.Background()

	got, err := s.TakeSweep(ctx, base, at(time.Minute))
	require.NoError(t, err)
	want := &coinbase.Sweep{HeldUntil: ptr(at(time.Minute)), Version: 1}
	requireSweep(t, want, got)
	stored, err := s.GetSweep(ctx)
	require.NoError(t, err)
	requireSweep(t, want, stored)

	// The same take repeated after it landed finds the lease held, and
	// changes nothing.
	_, err = s.TakeSweep(ctx, base, at(time.Minute))
	require.ErrorIs(t, err, coinbase.ErrSweepHeld)
	stored, err = s.GetSweep(ctx)
	require.NoError(t, err)
	requireSweep(t, want, stored)

	// Held until it ends.
	for _, now := range []time.Time{base, at(time.Minute - time.Nanosecond)} {
		_, err := s.TakeSweep(ctx, now, now.Add(time.Hour))
		require.ErrorIs(t, err, coinbase.ErrSweepHeld)
	}

	// Finished by its holder alone.
	_, err = s.FinishSweep(ctx, got.Version+1, base)
	require.ErrorIs(t, err, coinbase.ErrStale)
	got, err = s.FinishSweep(ctx, got.Version, base)
	require.NoError(t, err)
	want = &coinbase.Sweep{LastStartedAt: ptr(base), Version: 2}
	requireSweep(t, want, got)
	_, err = s.FinishSweep(ctx, 1, base)
	require.ErrorIs(t, err, coinbase.ErrStale, "again")
	_, err = s.FinishSweep(ctx, got.Version, base)
	require.ErrorIs(t, err, coinbase.ErrStale, "not held")

	// Taken at once after; one that ran out is lost to its holder once
	// another takes it.
	first, err := s.TakeSweep(ctx, at(time.Second), at(time.Minute))
	require.NoError(t, err)
	second, err := s.TakeSweep(ctx, at(time.Minute), at(2*time.Minute))
	require.NoError(t, err)
	_, err = s.FinishSweep(ctx, first.Version, at(time.Second))
	require.ErrorIs(t, err, coinbase.ErrStale)

	// A sweep started before the last one finished is not recorded.
	_, err = s.FinishSweep(ctx, second.Version, at(-time.Second))
	require.ErrorIs(t, err, coinbase.ErrInvalidRecord)
	got, err = s.FinishSweep(ctx, second.Version, at(time.Minute))
	require.NoError(t, err)
	want = &coinbase.Sweep{LastStartedAt: ptr(at(time.Minute)), Version: 5}
	requireSweep(t, want, got)
	stored, err = s.GetSweep(ctx)
	require.NoError(t, err)
	requireSweep(t, want, stored)
}

func testStore_ConcurrentSweeps(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	for i := range 5 {
		now := at(time.Duration(i) * time.Hour)
		errs := make([]error, 5)
		var fs []func()
		for j := range errs {
			fs = append(fs, func() { _, errs[j] = s.TakeSweep(ctx, now, now.Add(time.Minute)) })
		}
		together(fs...)
		got := 0
		for _, err := range errs {
			if err == nil {
				got++
				continue
			}
			require.ErrorIs(t, err, coinbase.ErrSweepHeld)
		}
		require.Equal(t, 1, got)
	}
}

func testStore_UsersAreIsolated(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	a, b := model.MustGenerateUserID(), model.MustGenerateUserID()

	userA := mustSetUp(t, s, a)
	account := mustEnable(t, s, a, base)
	p := mustCreate(t, s, newPayout(a, base))

	// Nothing of a's is b's to read or change.
	_, err := s.GetUser(ctx, b)
	require.ErrorIs(t, err, coinbase.ErrUserNotFound)
	_, err = s.MarkDepositAddressActive(ctx, b, userA.DepositAddress, userA.DepositAddressID)
	require.ErrorIs(t, err, coinbase.ErrDepositAddressMismatch)
	u, accounts, err := s.GetUserAndBankAccounts(ctx, b)
	require.NoError(t, err)
	require.Nil(t, u)
	require.Empty(t, accounts)
	_, err = s.GetBankAccount(ctx, b, account.ID)
	require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound)
	_, err = s.FinishEnable(ctx, b, account.ID, account.Version, enabledWith(account.PaymentMethodID, versionAt(0)), base)
	require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound)
	require.NoError(t, s.DeleteBankAccount(ctx, b, account.ID, account.Version))
	require.ErrorIs(t, s.NudgeBankAccount(ctx, b, account.ID, base), coinbase.ErrBankAccountNotFound)
	_, err = s.ClaimBankAccount(ctx, b, account.ID, at(365*24*time.Hour), at(366*24*time.Hour))
	require.ErrorIs(t, err, coinbase.ErrNotDue)
	stolenAccount := account.Clone()
	stolenAccount.UserID = b
	_, err = s.UpdateBankAccount(ctx, stolenAccount, base)
	require.ErrorIs(t, err, coinbase.ErrBankAccountNotFound)

	_, err = s.GetPayout(ctx, b, p.ID)
	require.ErrorIs(t, err, coinbase.ErrPayoutNotFound)
	require.ErrorIs(t, s.NudgePayout(ctx, b, p.ID, base), coinbase.ErrPayoutNotFound)
	_, err = s.ClaimPayout(ctx, b, p.ID, at(time.Hour), at(2*time.Hour))
	require.ErrorIs(t, err, coinbase.ErrNotDue)
	stolen := p.Clone()
	stolen.UserID = b
	_, err = s.UpdatePayout(ctx, stolen, base)
	require.ErrorIs(t, err, coinbase.ErrPayoutNotFound)
	payouts, err := s.ListPayouts(ctx, b, nil, 10)
	require.NoError(t, err)
	require.Empty(t, payouts)

	// Taking b's own account with a's ID makes b's, and leaves a's.
	mine := mustTake(t, s, b, account.ID, account.LinkID, base)
	require.Equal(t, uint64(1), mine.Version)

	requireStoredUser(t, s, userA)
	requireStoredAccount(t, s, account)
	requireStoredPayout(t, s, p)
}

func testStore_ReturnsCopies(t *testing.T, s coinbase.Store) {
	ctx := context.Background()
	user := model.MustGenerateUserID()
	copyOf := func(u *commonpb.UserId) *commonpb.UserId { return &commonpb.UserId{Value: slices.Clone(u.Value)} }

	// Each scribble changes everything in a record that a copy would share.
	scribbleUser := func(u *coinbase.User) {
		u.UserID.Value[0] ^= 0xff
		u.CoinbaseAccountID = "scribbled"
		if u.Ach != nil {
			u.Ach.VersionID, u.Ach.IPAddress, u.Ach.UserAgent = "scribbled", "scribbled", "scribbled"
		}
	}
	scribbleAccount := func(a *coinbase.BankAccount) {
		a.UserID.Value[0] ^= 0xff
		a.State = "scribbled"
		if a.Ach != nil {
			a.Ach.VersionID = "scribbled"
		}
		if a.EnablingUntil != nil {
			*a.EnablingUntil = time.Time{}
		}
		if a.DueAt != nil {
			*a.DueAt = time.Time{}
		}
	}
	scribblePayout := func(p *coinbase.Payout) {
		p.UserID.Value[0] ^= 0xff
		p.Status = "scribbled"
		p.Account.Name = "scribbled"
		if p.BankAmountCents != nil {
			*p.BankAmountCents = 0
		}
		if p.ReturnedAmountCents != nil {
			*p.ReturnedAmountCents = 0
		}
		if p.DueAt != nil {
			*p.DueAt = time.Time{}
		}
	}

	// Users: what is given, and what is returned.
	given := copyOf(user)
	got, err := s.RecordAchAgreement(ctx, given, achAt(0))
	require.NoError(t, err)
	wantUser := got.Clone()
	given.Value[0] ^= 0xff
	scribbleUser(got)
	got, err = s.SetCoinbaseAccount(ctx, user, coinbaseAccountOf(user))
	require.NoError(t, err)
	scribbleUser(got)
	got = mustSetUp(t, s, user)
	wantUser = got.Clone()
	scribbleUser(got)
	got, err = s.GetUser(ctx, user)
	require.NoError(t, err)
	scribbleUser(got)
	got, err = s.GetUserByCoinbaseAccount(ctx, wantUser.CoinbaseAccountID)
	require.NoError(t, err)
	scribbleUser(got)
	requireStoredUser(t, s, wantUser)

	// Bank accounts.
	given = copyOf(user)
	account, err := s.TakeEnableLease(ctx, given, newAccountID(), newLinkID(), base, at(time.Minute))
	require.NoError(t, err)
	given.Value[0] ^= 0xff
	outcome := enabledWith(newCoinbaseID("paymentMethod"), versionAt(0))
	account, err = s.FinishEnable(ctx, user, account.ID, account.Version, outcome, base)
	require.NoError(t, err)
	outcome.Ach.VersionID = "scribbled"
	wantAccount := account.Clone()
	scribbleAccount(account)
	update := wantAccount.Clone()
	update.State, update.DueAt = coinbase.BankAccountNeedsRepair, ptr(at(time.Hour))
	account, err = s.UpdateBankAccount(ctx, update, base)
	require.NoError(t, err)
	wantAccount = account.Clone()
	scribbleAccount(update)
	scribbleAccount(account)
	requireStoredAccount(t, s, wantAccount)
	read, err := s.GetBankAccount(ctx, user, wantAccount.ID)
	require.NoError(t, err)
	scribbleAccount(read)
	u, accounts, err := s.GetUserAndBankAccounts(ctx, user)
	require.NoError(t, err)
	scribbleUser(u)
	scribbleAccount(accounts[0])
	requireStoredUser(t, s, wantUser)
	requireStoredAccount(t, s, wantAccount)
	require.Eventually(t, func() bool {
		due, err := s.GetBankAccountsDue(ctx, at(time.Hour), 1)
		if err != nil || len(due) == 0 {
			return false
		}
		scribbleAccount(due[0])
		return true
	}, listedTimeout, listedInterval)
	account, err = s.ClaimBankAccount(ctx, user, wantAccount.ID, at(time.Hour), at(2*time.Hour))
	require.NoError(t, err)
	wantAccount = account.Clone()
	scribbleAccount(account)
	requireStoredAccount(t, s, wantAccount)
	account, err = s.TakeEnableLease(ctx, user, wantAccount.ID, wantAccount.LinkID, at(time.Hour), at(2*time.Hour))
	require.NoError(t, err)
	version := account.Version
	scribbleAccount(account)
	account, err = s.ReleaseEnableLease(ctx, user, wantAccount.ID, version, at(time.Hour))
	require.NoError(t, err)
	wantAccount = account.Clone()
	scribbleAccount(account)
	requireStoredAccount(t, s, wantAccount)

	// Payouts.
	p := newPayout(copyOf(user), base)
	payout, _, err := s.CreatePayout(ctx, p)
	require.NoError(t, err)
	wantPayout := payout.Clone()
	scribblePayout(p)
	scribblePayout(payout)
	requireStoredPayout(t, s, wantPayout)
	update2 := wantPayout.Clone()
	markPaid(update2)
	payout, err = s.UpdatePayout(ctx, update2, base)
	require.NoError(t, err)
	wantPayout = payout.Clone()
	scribblePayout(update2)
	scribblePayout(payout)
	for _, read := range []func() (*coinbase.Payout, error){
		func() (*coinbase.Payout, error) { return s.GetPayout(ctx, user, wantPayout.ID) },
		func() (*coinbase.Payout, error) { return s.GetPayoutBySwap(ctx, wantPayout.SwapID) },
		func() (*coinbase.Payout, error) { return s.GetPayoutByTransfer(ctx, wantPayout.DepositTransferID) },
		func() (*coinbase.Payout, error) {
			listed, err := s.ListPayouts(ctx, user, nil, 1)
			if err != nil {
				return nil, err
			}
			return listed[0], nil
		},
		func() (*coinbase.Payout, error) {
			again, _, err := s.CreatePayout(ctx, newPayoutWithSwap(user, wantPayout.SwapID))
			return again, err
		},
	} {
		got, err := read()
		require.NoError(t, err)
		scribblePayout(got)
	}
	requireStoredPayout(t, s, wantPayout)
	require.Eventually(t, func() bool {
		due, err := s.GetPayoutsDue(ctx, at(time.Hour), 1)
		if err != nil || len(due) == 0 {
			return false
		}
		scribblePayout(due[0])
		return true
	}, listedTimeout, listedInterval)
	payout, err = s.ClaimPayout(ctx, user, wantPayout.ID, at(time.Hour), at(2*time.Hour))
	require.NoError(t, err)
	wantPayout = payout.Clone()
	scribblePayout(payout)
	requireStoredPayout(t, s, wantPayout)

	// The sweep.
	sweep, err := s.TakeSweep(ctx, base, at(time.Minute))
	require.NoError(t, err)
	wantSweep := sweep.Clone()
	*sweep.HeldUntil = time.Time{}
	stored, err := s.GetSweep(ctx)
	require.NoError(t, err)
	requireSweep(t, wantSweep, stored)
	*stored.HeldUntil = time.Time{}
	stored, err = s.GetSweep(ctx)
	require.NoError(t, err)
	requireSweep(t, wantSweep, stored)
}

// newPayoutWithSwap is a new payout of the user's with the swap.
func newPayoutWithSwap(user *commonpb.UserId, swap coinbase.SwapID) *coinbase.Payout {
	p := newPayout(user, at(time.Minute))
	p.SwapID = swap
	return p
}
