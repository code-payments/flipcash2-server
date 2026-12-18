package memory

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/offramp/coinbase"
)

// user is everything held for one user.
type user struct {
	// record is nil until something is recorded for the user.
	record   *coinbase.User
	accounts map[bankplaid.AccountID]*coinbase.BankAccount
	payouts  map[coinbase.PayoutID]*coinbase.Payout
}

// payoutKey finds a payout of any user's.
type payoutKey struct {
	user string
	id   coinbase.PayoutID
}

type memory struct {
	sync.Mutex

	// users maps a user ID to what is held for them.
	users map[string]*user
	// swaps, coinbaseAccounts and transfers are the lookups: a swap and a
	// transfer to their payout, and a Coinbase account to its user.
	swaps            map[coinbase.SwapID]payoutKey
	coinbaseAccounts map[string]string
	transfers        map[string]payoutKey

	sweep *coinbase.Sweep
}

// NewInMemory returns a coinbase.Store held in memory, for tests. It is safe
// for concurrent use and hands out copies of what it holds.
func NewInMemory() coinbase.Store {
	m := &memory{}
	m.reset()
	return m
}

func (m *memory) reset() {
	m.Lock()
	defer m.Unlock()

	m.users = make(map[string]*user)
	m.swaps = make(map[coinbase.SwapID]payoutKey)
	m.coinbaseAccounts = make(map[string]string)
	m.transfers = make(map[string]payoutKey)
	m.sweep = &coinbase.Sweep{}
}

// user returns what is held for the user, starting it when there is nothing
// yet. The caller holds the lock.
func (m *memory) user(userID *commonpb.UserId) *user {
	u, ok := m.users[string(userID.GetValue())]
	if !ok {
		u = &user{
			accounts: make(map[bankplaid.AccountID]*coinbase.BankAccount),
			payouts:  make(map[coinbase.PayoutID]*coinbase.Payout),
		}
		m.users[string(userID.GetValue())] = u
	}
	return u
}

// recordOf returns the user's record, or a new one for a user with none. The
// caller holds the lock.
func (u *user) recordOf(userID *commonpb.UserId) *coinbase.User {
	if u.record == nil {
		return coinbase.NewUser(userID)
	}
	return u.record
}

func (m *memory) GetUser(_ context.Context, userID *commonpb.UserId) (*coinbase.User, error) {
	m.Lock()
	defer m.Unlock()

	record := m.user(userID).record
	if record == nil {
		return nil, coinbase.ErrUserNotFound
	}
	return record.Clone(), nil
}

func (m *memory) GetUserByCoinbaseAccount(_ context.Context, accountID string) (*coinbase.User, error) {
	m.Lock()
	defer m.Unlock()

	owner, ok := m.coinbaseAccounts[accountID]
	if !ok {
		return nil, coinbase.ErrUserNotFound
	}
	return m.users[owner].record.Clone(), nil
}

func (m *memory) GetUserAndBankAccounts(_ context.Context, userID *commonpb.UserId) (*coinbase.User, []*coinbase.BankAccount, error) {
	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	accounts := make([]*coinbase.BankAccount, 0, len(u.accounts))
	for _, a := range u.accounts {
		accounts = append(accounts, a.Clone())
	}
	slices.SortFunc(accounts, func(a, b *coinbase.BankAccount) int { return bytes.Compare(a.ID[:], b.ID[:]) })
	return u.record.Clone(), accounts, nil
}

func (m *memory) RecordAchAgreement(_ context.Context, userID *commonpb.UserId, ach coinbase.AchAgreement) (*coinbase.User, error) {
	if err := coinbase.ValidateUserID(userID); err != nil {
		return nil, err
	}

	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	out, changed, err := u.recordOf(userID).AgreeAch(ach)
	if err != nil {
		return nil, err
	}
	if changed {
		u.record = out
	}
	return out.Clone(), nil
}

func (m *memory) SetCoinbaseAccount(_ context.Context, userID *commonpb.UserId, accountID string) (*coinbase.User, error) {
	if err := coinbase.ValidateUserID(userID); err != nil {
		return nil, err
	}

	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	out, changed, err := u.recordOf(userID).SetCoinbaseAccount(accountID)
	if err != nil {
		return nil, err
	}
	if !changed {
		return out, nil
	}
	if owner, ok := m.coinbaseAccounts[accountID]; ok && owner != string(userID.Value) {
		return nil, coinbase.ErrCoinbaseAccountInUse
	}
	u.record = out
	m.coinbaseAccounts[accountID] = string(userID.Value)
	return out.Clone(), nil
}

func (m *memory) SetDepositAddress(_ context.Context, userID *commonpb.UserId, address, addressID string, active bool) (*coinbase.User, error) {
	return m.changeUser(userID, func(u *coinbase.User) (*coinbase.User, bool, error) {
		return u.SetDepositAddress(address, addressID, active)
	})
}

func (m *memory) MarkDepositAddressActive(_ context.Context, userID *commonpb.UserId, address, addressID string) (*coinbase.User, error) {
	return m.changeUser(userID, func(u *coinbase.User) (*coinbase.User, bool, error) {
		return u.MarkDepositAddressActive(address, addressID)
	})
}

// changeUser replaces the user's record with what change makes of it, or of a
// new one for a user with none, when change says it changed.
func (m *memory) changeUser(userID *commonpb.UserId, change func(*coinbase.User) (*coinbase.User, bool, error)) (*coinbase.User, error) {
	if err := coinbase.ValidateUserID(userID); err != nil {
		return nil, err
	}

	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	out, changed, err := change(u.recordOf(userID))
	if err != nil {
		return nil, err
	}
	if changed {
		u.record = out
	}
	return out.Clone(), nil
}

func (m *memory) GetBankAccount(_ context.Context, userID *commonpb.UserId, id bankplaid.AccountID) (*coinbase.BankAccount, error) {
	m.Lock()
	defer m.Unlock()

	account, ok := m.user(userID).accounts[id]
	if !ok {
		return nil, coinbase.ErrBankAccountNotFound
	}
	return account.Clone(), nil
}

func (m *memory) TakeEnableLease(_ context.Context, userID *commonpb.UserId, id bankplaid.AccountID, linkID bankplaid.LinkID, now, until time.Time) (*coinbase.BankAccount, error) {
	if err := coinbase.ValidateAccountKey(userID, id); err != nil {
		return nil, err
	}

	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	stored, ok := u.accounts[id]
	if !ok {
		stored = coinbase.NewBankAccount(userID, id, linkID, now)
	}
	out, err := stored.TakeLease(linkID, now, until)
	if err != nil {
		return nil, err
	}
	u.accounts[id] = out
	return out.Clone(), nil
}

func (m *memory) FinishEnable(_ context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64, outcome *coinbase.EnableOutcome, now time.Time) (*coinbase.BankAccount, error) {
	if err := outcome.Validate(); err != nil {
		return nil, err
	}
	return m.changeAccount(userID, id, func(a *coinbase.BankAccount) (*coinbase.BankAccount, error) {
		return a.FinishEnable(version, outcome, now)
	})
}

func (m *memory) ReleaseEnableLease(_ context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64, now time.Time) (*coinbase.BankAccount, error) {
	return m.changeAccount(userID, id, func(a *coinbase.BankAccount) (*coinbase.BankAccount, error) {
		return a.ReleaseLease(version, now)
	})
}

func (m *memory) UpdateBankAccount(_ context.Context, account *coinbase.BankAccount, now time.Time) (*coinbase.BankAccount, error) {
	if err := account.Validate(); err != nil {
		return nil, err
	}
	return m.changeAccount(account.UserID, account.ID, func(a *coinbase.BankAccount) (*coinbase.BankAccount, error) {
		out, _, err := a.Update(account, now)
		return out, err
	})
}

// changeAccount replaces a bank account held with what change makes of it.
func (m *memory) changeAccount(userID *commonpb.UserId, id bankplaid.AccountID, change func(*coinbase.BankAccount) (*coinbase.BankAccount, error)) (*coinbase.BankAccount, error) {
	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	stored, ok := u.accounts[id]
	if !ok {
		return nil, coinbase.ErrBankAccountNotFound
	}
	out, err := change(stored)
	if err != nil {
		return nil, err
	}
	u.accounts[id] = out
	return out.Clone(), nil
}

func (m *memory) DeleteBankAccount(_ context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64) error {
	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	stored, ok := u.accounts[id]
	switch {
	case !ok:
		return nil
	case stored.Version != version:
		return coinbase.ErrStale
	}
	delete(u.accounts, id)
	return nil
}

func (m *memory) CreatePayout(_ context.Context, payout *coinbase.Payout) (*coinbase.Payout, bool, error) {
	created, err := payout.Created()
	if err != nil {
		return nil, false, err
	}

	m.Lock()
	defer m.Unlock()

	if claim, ok := m.swaps[payout.SwapID]; ok {
		if claim.user != string(payout.UserID.Value) {
			return nil, false, coinbase.ErrSwapClaimed
		}
		return m.users[claim.user].payouts[claim.id].Clone(), false, nil
	}
	u := m.user(payout.UserID)
	if u.record == nil || u.record.DepositAddress != payout.DepositAddress || !u.record.DepositAddressActive {
		return nil, false, coinbase.ErrDepositAddressMismatch
	}
	if _, ok := u.payouts[payout.ID]; ok {
		// Not reached but by a payout ID drawn twice.
		return nil, false, fmt.Errorf("payout %s exists already", payout.ID)
	}
	u.payouts[payout.ID] = created
	m.swaps[payout.SwapID] = payoutKey{user: string(payout.UserID.Value), id: payout.ID}
	return created.Clone(), true, nil
}

func (m *memory) GetPayout(_ context.Context, userID *commonpb.UserId, id coinbase.PayoutID) (*coinbase.Payout, error) {
	m.Lock()
	defer m.Unlock()

	return m.payout(payoutKey{user: string(userID.GetValue()), id: id})
}

func (m *memory) GetPayoutBySwap(_ context.Context, swapID coinbase.SwapID) (*coinbase.Payout, error) {
	m.Lock()
	defer m.Unlock()

	key, ok := m.swaps[swapID]
	if !ok {
		return nil, coinbase.ErrPayoutNotFound
	}
	return m.payout(key)
}

func (m *memory) GetPayoutByTransfer(_ context.Context, transferID string) (*coinbase.Payout, error) {
	m.Lock()
	defer m.Unlock()

	key, ok := m.transfers[transferID]
	if !ok {
		return nil, coinbase.ErrPayoutNotFound
	}
	return m.payout(key)
}

// payout returns a copy of a payout held. The caller holds the lock.
func (m *memory) payout(key payoutKey) (*coinbase.Payout, error) {
	u, ok := m.users[key.user]
	if !ok {
		return nil, coinbase.ErrPayoutNotFound
	}
	payout, ok := u.payouts[key.id]
	if !ok {
		return nil, coinbase.ErrPayoutNotFound
	}
	return payout.Clone(), nil
}

func (m *memory) ListPayouts(_ context.Context, userID *commonpb.UserId, cursor *coinbase.PayoutID, limit int) ([]*coinbase.Payout, error) {
	m.Lock()
	defer m.Unlock()

	payouts := []*coinbase.Payout{}
	for id, p := range m.user(userID).payouts {
		if cursor == nil || bytes.Compare(id[:], cursor[:]) < 0 {
			payouts = append(payouts, p.Clone())
		}
	}
	slices.SortFunc(payouts, func(a, b *coinbase.Payout) int { return bytes.Compare(b.ID[:], a.ID[:]) })
	return payouts[:min(len(payouts), max(limit, 0))], nil
}

func (m *memory) UpdatePayout(_ context.Context, payout *coinbase.Payout, now time.Time) (*coinbase.Payout, error) {
	if err := payout.Validate(); err != nil {
		return nil, err
	}

	m.Lock()
	defer m.Unlock()

	u := m.user(payout.UserID)
	stored, ok := u.payouts[payout.ID]
	if !ok {
		return nil, coinbase.ErrPayoutNotFound
	}
	out, _, err := stored.Update(payout, now)
	if err != nil {
		return nil, err
	}
	key := payoutKey{user: string(payout.UserID.Value), id: payout.ID}
	transfers := out.NewTransferIDs(stored)
	for _, transferID := range transfers {
		if held, ok := m.transfers[transferID]; ok && held != key {
			return nil, coinbase.ErrTransferInUse
		}
	}
	for _, transferID := range transfers {
		m.transfers[transferID] = key
	}
	u.payouts[payout.ID] = out
	return out.Clone(), nil
}

func (m *memory) GetPayoutsDue(_ context.Context, asOf time.Time, limit int) ([]*coinbase.Payout, error) {
	m.Lock()
	defer m.Unlock()

	var due []*coinbase.Payout
	for _, u := range m.users {
		for _, p := range u.payouts {
			if p.DueAt != nil && !p.DueAt.After(asOf) {
				due = append(due, p.Clone())
			}
		}
	}
	slices.SortFunc(due, func(a, b *coinbase.Payout) int {
		if c := a.DueAt.Compare(*b.DueAt); c != 0 {
			return c
		}
		return bytes.Compare(a.ID[:], b.ID[:])
	})
	return due[:min(len(due), max(limit, 0))], nil
}

func (m *memory) GetBankAccountsDue(_ context.Context, asOf time.Time, limit int) ([]*coinbase.BankAccount, error) {
	m.Lock()
	defer m.Unlock()

	var due []*coinbase.BankAccount
	for _, u := range m.users {
		for _, a := range u.accounts {
			if a.DueAt != nil && !a.DueAt.After(asOf) {
				due = append(due, a.Clone())
			}
		}
	}
	slices.SortFunc(due, func(a, b *coinbase.BankAccount) int {
		if c := a.DueAt.Compare(*b.DueAt); c != 0 {
			return c
		}
		return bytes.Compare(a.ID[:], b.ID[:])
	})
	return due[:min(len(due), max(limit, 0))], nil
}

func (m *memory) ClaimPayout(_ context.Context, userID *commonpb.UserId, id coinbase.PayoutID, asOf, until time.Time) (*coinbase.Payout, error) {
	if err := coinbase.ValidateClaim(asOf, until); err != nil {
		return nil, err
	}

	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	stored, ok := u.payouts[id]
	if !ok {
		return nil, coinbase.ErrNotDue
	}
	out, err := stored.Claim(asOf, until)
	if err != nil {
		return nil, err
	}
	u.payouts[id] = out
	return out.Clone(), nil
}

func (m *memory) ClaimBankAccount(_ context.Context, userID *commonpb.UserId, id bankplaid.AccountID, asOf, until time.Time) (*coinbase.BankAccount, error) {
	if err := coinbase.ValidateClaim(asOf, until); err != nil {
		return nil, err
	}

	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	stored, ok := u.accounts[id]
	if !ok {
		return nil, coinbase.ErrNotDue
	}
	out, err := stored.Claim(asOf, until)
	if err != nil {
		return nil, err
	}
	u.accounts[id] = out
	return out.Clone(), nil
}

func (m *memory) NudgePayout(_ context.Context, userID *commonpb.UserId, id coinbase.PayoutID, at time.Time) error {
	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	stored, ok := u.payouts[id]
	if !ok {
		return coinbase.ErrPayoutNotFound
	}
	u.payouts[id] = stored.Nudge(at)
	return nil
}

func (m *memory) NudgeBankAccount(_ context.Context, userID *commonpb.UserId, id bankplaid.AccountID, at time.Time) error {
	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	stored, ok := u.accounts[id]
	if !ok {
		return coinbase.ErrBankAccountNotFound
	}
	u.accounts[id] = stored.Nudge(at)
	return nil
}

func (m *memory) GetSweep(_ context.Context) (*coinbase.Sweep, error) {
	m.Lock()
	defer m.Unlock()

	return m.sweep.Clone(), nil
}

func (m *memory) TakeSweep(_ context.Context, now, until time.Time) (*coinbase.Sweep, error) {
	m.Lock()
	defer m.Unlock()

	out, err := m.sweep.Take(now, until)
	if err != nil {
		return nil, err
	}
	m.sweep = out
	return out.Clone(), nil
}

func (m *memory) FinishSweep(_ context.Context, version uint64, startedAt time.Time) (*coinbase.Sweep, error) {
	m.Lock()
	defer m.Unlock()

	out, err := m.sweep.Finish(version, startedAt)
	if err != nil {
		return nil, err
	}
	m.sweep = out
	return out.Clone(), nil
}
