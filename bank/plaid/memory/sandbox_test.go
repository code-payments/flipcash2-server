//go:build plaidsandbox

// The plaidsandbox tag runs the Bank server against Plaid's real Sandbox. It
// needs Sandbox API keys, and never runs against Production:
//
//	PLAID_CLIENT_ID=... PLAID_SECRET=... go test -tags plaidsandbox -count=1 -v -run Sandbox ./bank/plaid/memory/
//
// PLAID_REDIRECT_URI and PLAID_ANDROID_PACKAGE_NAME are optional, as for
// package plaid's own Sandbox test.
//
// The tests of Plaid's webhooks (-run Sandbox/Webhook for them alone) are
// skipped unless Plaid can reach them, which takes a public address that
// forwards to this machine, such as a tunnel's:
//
//   - PLAID_WEBHOOK_URL is that address, without a trailing slash, as in
//     https://example.com;
//   - PLAID_WEBHOOK_LISTEN is the local address it forwards to, as in
//     127.0.0.1:8080, which the tests listen on.
//
// It creates Items with Plaid's test users at Sandbox institutions only,
// removes every one of them, pass or fail, and says at the end how many it
// created and removed. Nothing it logs carries a token. Stopping it by hand
// leaves the Items of the tests then running: let it end.
package memory

import (
	"net/http"
	"os"
	"testing"
	"time"

	account_memory "github.com/code-payments/flipcash2-server/account/memory"
	"github.com/code-payments/flipcash2-server/bank/plaid/tests"
	"github.com/code-payments/flipcash2-server/plaid"
)

func TestBankPlaid_MemorySandbox(t *testing.T) {
	clientID, secret := os.Getenv("PLAID_CLIENT_ID"), os.Getenv("PLAID_SECRET")
	if clientID == "" || secret == "" {
		t.Fatal("PLAID_CLIENT_ID and PLAID_SECRET must be set to Plaid Sandbox API keys")
	}

	testStore := NewInMemory()
	teardown := func() {
		testStore.(*memory).reset()
	}
	tests.RunSandboxTests(t, account_memory.NewInMemory(), testStore, NewTokenCipher(), plaid.Config{
		BaseURL:    plaid.SandboxBaseURL,
		ClientID:   clientID,
		Secret:     secret,
		HTTPClient: &http.Client{Timeout: 30 * time.Second},
		Link: plaid.LinkConfig{
			ClientName:         "Flipcash",
			RedirectURI:        os.Getenv("PLAID_REDIRECT_URI"),
			AndroidPackageName: os.Getenv("PLAID_ANDROID_PACKAGE_NAME"),
		},
	}, tests.SandboxWebhookConfig{
		URL:    os.Getenv("PLAID_WEBHOOK_URL"),
		Listen: os.Getenv("PLAID_WEBHOOK_LISTEN"),
	}, teardown)
}
