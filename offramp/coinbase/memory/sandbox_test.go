//go:build cdpsandbox

// The cdpsandbox tag runs the Offramp server against Coinbase's CDP Sandbox.
// It needs a CDP Sandbox secret API key file (the JSON the CDP portal
// downloads, with `id` and `privateKey`), named by CDP_SANDBOX_KEY_FILE:
//
//	CDP_SANDBOX_KEY_FILE=/path/to/cdp_api_key.json go test -tags cdpsandbox -count=1 -v -run Sandbox ./offramp/coinbase/memory/
//
// It submits only Coinbase's Sandbox magic values and placeholders, and moves
// no money. Each path creates Coinbase customers and deletes them when it
// ends, pass or fail, their payment methods with them, and says at the end how
// many it created and deleted. Coinbase has no way to delete an account, so
// each run leaves behind the account of each user who enabled a bank account,
// five in all, named offramp-<hex user id>, with its deposit address. It logs
// IDs and nothing it submitted. Stopping it by hand leaves the customers of
// the path then running: delete those its log says it created.
package memory

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	account_memory "github.com/code-payments/flipcash2-server/account/memory"
	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/offramp/coinbase/tests"
)

func TestOfframpCoinbase_MemorySandbox(t *testing.T) {
	path := os.Getenv("CDP_SANDBOX_KEY_FILE")
	if path == "" {
		t.Fatal("CDP_SANDBOX_KEY_FILE is not set: set it to the path of a CDP Sandbox API key file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading CDP_SANDBOX_KEY_FILE: %v", err)
	}
	key, err := cdp.ParseAPIKeyJSON(data)
	require.NoError(t, err)

	testStore := NewInMemory()
	teardown := func() {
		testStore.(*memory).reset()
	}
	tests.RunSandboxTests(t, account_memory.NewInMemory(), testStore, key, teardown)
}
