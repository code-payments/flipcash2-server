//go:build integration

package dynamodb

import (
	"testing"

	account_memory "github.com/code-payments/flipcash2-server/account/memory"
	"github.com/code-payments/flipcash2-server/offramp/coinbase/tests"
)

func TestOfframpCoinbase_DynamoDBServer(t *testing.T) {
	testStore := newTestStore(t)
	teardown := func() {
		testStore.reset()
	}
	tests.RunServerTests(t, account_memory.NewInMemory(), testStore, teardown)
}
