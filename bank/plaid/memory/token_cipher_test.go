package memory

import (
	"testing"

	"github.com/code-payments/flipcash2-server/bank/plaid/tests"
)

func TestBankPlaid_MemoryTokenCipher(t *testing.T) {
	tests.RunTokenCipherTests(t, NewTokenCipher())
}
