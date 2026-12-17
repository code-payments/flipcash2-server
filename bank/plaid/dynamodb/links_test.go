//go:build integration

package dynamodb

import (
	"testing"

	account_memory "github.com/code-payments/flipcash2-server/account/memory"
	bankplaid_memory "github.com/code-payments/flipcash2-server/bank/plaid/memory"
	"github.com/code-payments/flipcash2-server/bank/plaid/tests"
)

func TestBankPlaid_DynamoDBLinks(t *testing.T) {
	testStore := newTestStore(t)
	teardown := func() {
		testStore.reset()
	}
	tests.RunLinksTests(t, account_memory.NewInMemory(), testStore, bankplaid_memory.NewTokenCipher(), teardown)
}
