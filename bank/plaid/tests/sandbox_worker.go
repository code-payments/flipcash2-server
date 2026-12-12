//go:build plaidsandbox

package tests

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
)

// ownConnections is a store whose cleanup listing has one user's connections
// only. The Sandbox suite's tests run at once over one store, where a worker
// whose clock is ahead would take the others' connections from them.
type ownConnections struct {
	bankplaid.Store
	user *commonpb.UserId
}

func (s *ownConnections) GetConnectionsDueForCleanup(ctx context.Context, asOf time.Time, _ int) ([]*bankplaid.Connection, error) {
	due, err := s.Store.GetConnectionsDueForCleanup(ctx, asOf, 1000)
	return slices.DeleteFunc(due, func(c *bankplaid.Connection) bool { return !bytes.Equal(c.UserID.Value, s.user.Value) }), err
}

// testSandbox_Worker checks that the worker disconnects at Plaid what was left
// behind, and not the bank that is linked.
func testSandbox_Worker(t *testing.T, s *sandboxSuite) {
	for _, tc := range []struct {
		name   string
		leave  func(e *sandboxEnv, u testUser, item *sandboxItem)
		change func(e *sandboxEnv, item *sandboxItem)
	}{
		{"not disconnected", (*sandboxEnv).leaveOverItem, nil},
		{"not disconnected, broken", (*sandboxEnv).leaveOverItem, (*sandboxEnv).resetLogin},
		{"not disconnected, gone", (*sandboxEnv).leaveOverItem, (*sandboxEnv).removeAtPlaid},
		{"abandoned", (*sandboxEnv).abandonItem, nil},
		{"abandoned, broken", (*sandboxEnv).abandonItem, (*sandboxEnv).resetLogin},
		{"abandoned, gone", (*sandboxEnv).abandonItem, (*sandboxEnv).removeAtPlaid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := s.newEnv(t)
			u := e.newUser()
			e.worker = e.newWorker(&ownConnections{Store: s.deps.store, user: u.id})
			kept, item := e.link(u, sandboxTANBank), e.create(sandboxBank)
			tc.leave(e, u, item)
			if tc.change == nil {
				e.requireAtPlaid(item)
			} else {
				tc.change(e, item)
			}

			e.clock.Advance(bankplaid.PendingCleanupDelay)
			for _, want := range []int{1, 0} {
				taken, err := e.worker.Process(e.ctx)
				require.NoError(t, err)
				require.Equal(t, want, taken)
				e.requireGone(item)
			}
			e.requireCleanupsFailed(0)
			due, err := (&ownConnections{Store: s.deps.store, user: u.id}).GetConnectionsDueForCleanup(e.ctx, e.clock.Now().Add(365*24*time.Hour), 0)
			require.NoError(t, err)
			require.Empty(t, due)

			e.requireAtPlaid(kept.item)
			requireLinked(t, s.deps.store, u.id, 1)
		})
	}
}

// leaveOverItem has an Item's connection marked as one to remove, and no one
// removing it.
func (e *sandboxEnv) leaveOverItem(u testUser, item *sandboxItem) {
	e.t.Helper()
	key := newKey()
	e.failNext("CompleteLink")
	_, err := e.complete(u, key, item.publicToken)
	requireInternal(e.t, err)
	refused, err := e.store.RefuseAttempt(e.ctx, u.id, key, bankplaid.AnswerDenied, e.clock.Now())
	require.NoError(e.t, err)
	require.NotNil(e.t, refused.Removing)
	e.requireLeftOver(refused.Removing.ItemID)
}

// abandonItem has the CompleteBankLink for an Item stop part-way.
func (e *sandboxEnv) abandonItem(u testUser, item *sandboxItem) {
	e.t.Helper()
	e.failNext("CompleteLink")
	_, err := e.complete(u, newKey(), item.publicToken)
	requireInternal(e.t, err)
	e.requireHooksUsed()
}
