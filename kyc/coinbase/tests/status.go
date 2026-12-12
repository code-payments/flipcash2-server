package tests

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	kyccoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/kyc/coinbase/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/kyc/coinbase"
)

// testStatusReader checks that StatusReader answers as GetKycState does, at
// each point in a verification.
func testStatusReader(t *testing.T, accounts account.Store, store coinbase.Store) {
	env := newServerEnv(t, accounts, store)
	reader := coinbase.NewStatusReader(store, env.fake.Client())

	requireReads := func(u testUser, want kyccoinbasepb.KycState_Status) {
		t.Helper()
		got, err := reader.GetStatus(env.ctx, u.id, product)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, want, env.mustGet(u).Status)
	}

	u := env.newUser(true)
	before := env.fake.Requests()
	status, err := reader.GetStatus(env.ctx, u.id, product)
	require.NoError(t, err)
	require.Equal(t, kyccoinbasepb.KycState_NOT_STARTED, status)
	require.Equal(t, before, env.fake.Requests(), "a user with no customer is not asked about")

	env.mustStart(u)
	requireReads(u, kyccoinbasepb.KycState_ACTION_REQUIRED)
	require.True(t, env.fake.Approve(env.customerID(u)))
	requireReads(u, kyccoinbasepb.KycState_VERIFIED)
	require.True(t, env.fake.Block(env.customerID(u)))
	requireReads(u, kyccoinbasepb.KycState_BLOCKED)
	require.False(t, env.fake.Approve(env.customerID(u)), "a block is final")

	// A failed read is an error, never a status.
	env.fake.FailNext(1, 503)
	_, err = reader.GetStatus(env.ctx, u.id, product)
	require.Error(t, err)
	cancelled, cancel := context.WithCancel(env.ctx)
	cancel()
	_, err = reader.GetStatus(cancelled, u.id, product)
	require.Error(t, err)

	_, err = reader.GetStatus(env.ctx, env.newUser(true).id, kyccoinbasepb.Product(99))
	require.Error(t, err, "a product with no capabilities")
}
