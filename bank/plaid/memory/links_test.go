package memory

import (
	"testing"

	account_memory "github.com/code-payments/flipcash2-server/account/memory"
	"github.com/code-payments/flipcash2-server/bank/plaid/tests"
)

func TestBankPlaid_MemoryLinks(t *testing.T) {
	testStore := NewInMemory()
	teardown := func() {
		testStore.(*memory).reset()
	}
	tests.RunLinksTests(t, account_memory.NewInMemory(), testStore, NewTokenCipher(), teardown)
}
