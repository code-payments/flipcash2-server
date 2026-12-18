package memory

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
)

// user is everything held for one user but their connections.
type user struct {
	usage bankplaid.Usage
	// links maps an institution ID to the user's link there, which is what
	// makes it one per bank.
	links    map[string]*bankplaid.BankLink
	attempts map[bankplaid.IdempotencyKey]*bankplaid.Attempt
}

type memory struct {
	sync.Mutex

	// users maps a user ID to what is held for them.
	users map[string]*user
	// connections maps an Item ID to the connection.
	connections map[string]*bankplaid.Connection
}

// NewInMemory returns a bankplaid.Store held in memory, for tests. It is safe
// for concurrent use and hands out copies of what it holds. It never forgets
// an attempt.
func NewInMemory() bankplaid.Store {
	m := &memory{}
	m.reset()
	return m
}

func (m *memory) reset() {
	m.Lock()
	defer m.Unlock()

	m.users = make(map[string]*user)
	m.connections = make(map[string]*bankplaid.Connection)
}

// user returns what is held for the user, starting it when there is nothing
// yet. The caller holds the lock.
func (m *memory) user(userID *commonpb.UserId) *user {
	u, ok := m.users[string(userID.GetValue())]
	if !ok {
		u = &user{
			links:    make(map[string]*bankplaid.BankLink),
			attempts: make(map[bankplaid.IdempotencyKey]*bankplaid.Attempt),
		}
		m.users[string(userID.GetValue())] = u
	}
	return u
}

// link returns the user's link with the ID as it is held, or nil.
func (u *user) link(id bankplaid.LinkID) *bankplaid.BankLink {
	for _, l := range u.links {
		if l.ID == id {
			return l
		}
	}
	return nil
}

func (m *memory) GetAttempt(_ context.Context, userID *commonpb.UserId, key bankplaid.IdempotencyKey) (*bankplaid.Attempt, error) {
	m.Lock()
	defer m.Unlock()

	attempt, ok := m.user(userID).attempts[key]
	if !ok {
		return nil, bankplaid.ErrAttemptNotFound
	}
	return attempt.Clone(), nil
}

func (m *memory) ClaimConnection(_ context.Context, claim *bankplaid.ConnectionClaim, now time.Time) (*bankplaid.Connection, error) {
	if err := claim.Validate(); err != nil {
		return nil, err
	}

	m.Lock()
	defer m.Unlock()

	u := m.user(claim.UserID)
	attempt, recorded := u.attempts[claim.Attempt]
	if existing, ok := m.connections[claim.ItemID]; ok {
		mine := existing.Attempt == claim.Attempt && bytes.Equal(existing.UserID.Value, claim.UserID.Value)
		switch {
		case mine && recorded && attempt.ItemID == claim.ItemID:
			return existing.Clone(), nil
		case mine && recorded && existing.State == bankplaid.ConnectionRemoving:
			return nil, bankplaid.ErrAttemptConflict // left by an earlier conflict
		default:
			// Another attempt's, or this one's from before it was forgotten,
			// which nothing here does.
			return nil, bankplaid.ErrConnectionClaimed
		}
	}

	dueAt := now.Add(bankplaid.PendingCleanupDelay)
	connection := (&bankplaid.Connection{
		ItemID:       claim.ItemID,
		UserID:       claim.UserID,
		Attempt:      claim.Attempt,
		AccessToken:  claim.AccessToken,
		State:        bankplaid.ConnectionPending,
		ClaimedAt:    now,
		CleanupDueAt: &dueAt,
	}).Clone()
	m.connections[claim.ItemID] = connection
	if !recorded || attempt.ItemID != claim.ItemID {
		// Otherwise it was counted when the attempt claimed it.
		u.usage.RecentLinks = bankplaid.AddRecentLink(u.usage.RecentLinks, now)
	}
	if recorded {
		remove(connection, now)
		return nil, bankplaid.ErrAttemptConflict
	}
	u.attempts[claim.Attempt] = (&bankplaid.Attempt{
		UserID:    claim.UserID,
		Key:       claim.Attempt,
		ItemID:    claim.ItemID,
		CreatedAt: now,
	}).Clone()
	return connection.Clone(), nil
}

func (m *memory) CompleteLink(_ context.Context, completion *bankplaid.LinkCompletion, now time.Time) (*bankplaid.CompletedLink, error) {
	if err := completion.Validate(); err != nil {
		return nil, err
	}

	m.Lock()
	defer m.Unlock()

	u := m.user(completion.UserID)
	attempt, ok := u.attempts[completion.Attempt]
	switch {
	case !ok:
		return nil, bankplaid.ErrAttemptNotFound
	case attempt.Answer != bankplaid.AnswerNone:
		return nil, bankplaid.ErrAttemptAnswered
	}

	connection := completion.Connection(m.connections[attempt.ItemID])
	held := u.links[completion.InstitutionID]
	var replaced *bankplaid.Connection
	if held == nil {
		if u.usage.AtLimit() {
			return nil, bankplaid.ErrLimitReached
		}
		u.usage.LinkCount++
	} else {
		replaced = m.connections[held.ItemID]
		if replaced.Supersedes(connection) {
			return nil, bankplaid.ErrSuperseded
		}
		remove(replaced, now)
	}
	link := completion.Link(held, attempt.ItemID, now)
	u.links[completion.InstitutionID] = link
	m.connections[attempt.ItemID] = connection

	attempt.Answer = bankplaid.AnswerOK
	attempt.LinkID = link.ID
	attempt.AnsweredAt = now
	return &bankplaid.CompletedLink{Link: link.Clone(), Replaced: replaced.Clone()}, nil
}

func (m *memory) RefuseAttempt(_ context.Context, userID *commonpb.UserId, key bankplaid.IdempotencyKey, answer bankplaid.Answer, now time.Time) (*bankplaid.RefusedAttempt, error) {
	if err := bankplaid.ValidateRefusal(userID, answer); err != nil {
		return nil, err
	}

	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	attempt, ok := u.attempts[key]
	if !ok {
		attempt = (&bankplaid.Attempt{UserID: userID, Key: key, CreatedAt: now}).Clone()
		u.attempts[key] = attempt
	}
	if attempt.Answer != bankplaid.AnswerNone {
		return &bankplaid.RefusedAttempt{Attempt: attempt.Clone()}, nil
	}

	attempt.Answer = answer
	attempt.AnsweredAt = now
	var removing *bankplaid.Connection
	if attempt.ItemID != "" {
		removing = m.connections[attempt.ItemID]
		remove(removing, now)
	}
	return &bankplaid.RefusedAttempt{Attempt: attempt.Clone(), Removing: removing.Clone()}, nil
}

func (m *memory) GetLinks(_ context.Context, userID *commonpb.UserId) ([]*bankplaid.BankLink, error) {
	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	links := make([]*bankplaid.BankLink, 0, len(u.links))
	for _, l := range u.links {
		links = append(links, l.Clone())
	}
	slices.SortFunc(links, func(a, b *bankplaid.BankLink) int {
		if c := a.LinkedAt.Compare(b.LinkedAt); c != 0 {
			return c
		}
		return strings.Compare(a.InstitutionID, b.InstitutionID)
	})
	return links, nil
}

func (m *memory) GetLink(_ context.Context, userID *commonpb.UserId, id bankplaid.LinkID) (*bankplaid.BankLink, error) {
	m.Lock()
	defer m.Unlock()

	link := m.user(userID).link(id)
	if link == nil {
		return nil, bankplaid.ErrLinkNotFound
	}
	return link.Clone(), nil
}

func (m *memory) GetUsage(_ context.Context, userID *commonpb.UserId) (*bankplaid.Usage, error) {
	m.Lock()
	defer m.Unlock()

	usage := m.user(userID).usage
	return &bankplaid.Usage{
		LinkCount:   usage.LinkCount,
		RecentLinks: slices.Clone(usage.RecentLinks),
	}, nil
}

func (m *memory) RecordRead(_ context.Context, userID *commonpb.UserId, id bankplaid.LinkID, read *bankplaid.LinkRead) (*bankplaid.BankLink, bool, error) {
	if err := read.Validate(); err != nil {
		return nil, false, err
	}
	return m.changeLink(userID, id, read.Apply)
}

func (m *memory) RecordDisconnect(_ context.Context, userID *commonpb.UserId, id bankplaid.LinkID, itemID string, at time.Time) (*bankplaid.BankLink, bool, error) {
	return m.changeLink(userID, id, func(l *bankplaid.BankLink) bool { return l.AnnounceDisconnect(itemID, at) })
}

func (m *memory) ClearDisconnect(_ context.Context, userID *commonpb.UserId, id bankplaid.LinkID, itemID string) (*bankplaid.BankLink, bool, error) {
	return m.changeLink(userID, id, func(l *bankplaid.BankLink) bool { return l.ClearDisconnect(itemID) })
}

// changeLink runs change on a link, which reports whether to write it, and
// returns the link as it then stands, and whether that changed it.
func (m *memory) changeLink(userID *commonpb.UserId, id bankplaid.LinkID, change func(*bankplaid.BankLink) bool) (*bankplaid.BankLink, bool, error) {
	m.Lock()
	defer m.Unlock()

	link := m.user(userID).link(id)
	if link == nil {
		return nil, false, bankplaid.ErrLinkNotFound
	}
	before := link.Clone()
	if !change(link) {
		return link.Clone(), false, nil
	}
	link.Version++
	return link.Clone(), link.ChangedFrom(before), nil
}

func (m *memory) RemoveLink(_ context.Context, userID *commonpb.UserId, id bankplaid.LinkID, itemID string) (bool, error) {
	m.Lock()
	defer m.Unlock()

	u := m.user(userID)
	link := u.link(id)
	if link == nil {
		return false, nil
	}
	if link.ItemID != itemID {
		return false, bankplaid.ErrLinkChanged
	}
	delete(u.links, link.InstitutionID)
	delete(m.connections, itemID)
	u.usage.LinkCount--
	return true, nil
}

func (m *memory) GetConnection(_ context.Context, itemID string) (*bankplaid.Connection, error) {
	m.Lock()
	defer m.Unlock()

	connection, ok := m.connections[itemID]
	if !ok {
		return nil, bankplaid.ErrConnectionNotFound
	}
	return connection.Clone(), nil
}

func (m *memory) DeleteConnection(_ context.Context, itemID string) error {
	m.Lock()
	defer m.Unlock()

	connection, ok := m.connections[itemID]
	if !ok {
		return nil
	}
	if connection.State != bankplaid.ConnectionRemoving {
		return bankplaid.ErrConnectionInUse
	}
	delete(m.connections, itemID)
	return nil
}

func (m *memory) GetConnectionsDueForCleanup(_ context.Context, asOf time.Time, limit int) ([]*bankplaid.Connection, error) {
	m.Lock()
	defer m.Unlock()

	var due []*bankplaid.Connection
	for _, c := range m.connections {
		if c.CleanupDueAt != nil && !c.CleanupDueAt.After(asOf) {
			due = append(due, c.Clone())
		}
	}
	slices.SortFunc(due, func(a, b *bankplaid.Connection) int {
		return a.CleanupDueAt.Compare(*b.CleanupDueAt)
	})
	return due[:min(len(due), max(limit, 0))], nil
}

func (m *memory) ClaimForCleanup(_ context.Context, itemID string, asOf, until time.Time) (*bankplaid.Connection, error) {
	m.Lock()
	defer m.Unlock()

	connection, ok := m.connections[itemID]
	if !ok || connection.CleanupDueAt == nil || connection.CleanupDueAt.After(asOf) {
		return nil, bankplaid.ErrNotDueForCleanup
	}
	connection.CleanupDueAt = &until
	return connection.Clone(), nil
}

// remove marks a connection held as being removed, due for cleanup at now.
func remove(c *bankplaid.Connection, now time.Time) {
	c.State = bankplaid.ConnectionRemoving
	c.CleanupDueAt = &now
}
