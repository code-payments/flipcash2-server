package memory

import (
	"testing"

	"github.com/code-payments/flipcash2-server/offramp/coinbase/tests"
)

func TestOfframpCoinbase_MemoryStore(t *testing.T) {
	testStore := NewInMemory()
	teardown := func() {
		testStore.(*memory).reset()
	}
	tests.RunStoreTests(t, testStore, teardown)
}
