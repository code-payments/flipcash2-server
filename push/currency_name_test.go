package push

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"

	ocp_common "github.com/code-payments/ocp-server/ocp/common"
	ocp_data "github.com/code-payments/ocp-server/ocp/data"
	ocp_currency "github.com/code-payments/ocp-server/ocp/data/currency"
)

// currencyMetadataProvider answers GetCurrencyMetadata from a fixed record or
// error and counts the calls; every other Provider method is left to the nil
// embedded interface, which resolveCurrencyName never calls.
type currencyMetadataProvider struct {
	ocp_data.Provider

	name  string
	err   error
	calls int
}

func (p *currencyMetadataProvider) GetCurrencyMetadata(_ context.Context, _ string) (*ocp_currency.MetadataRecord, error) {
	p.calls++
	if p.err != nil {
		return nil, p.err
	}
	return &ocp_currency.MetadataRecord{Name: p.name}, nil
}

func newTestMint(t *testing.T) *commonpb.PublicKey {
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	return &commonpb.PublicKey{Value: pub}
}

func TestResolveCurrencyName(t *testing.T) {
	ctx := context.Background()

	t.Run("a launched currency's name is read once and then held", func(t *testing.T) {
		mint := newTestMint(t)
		provider := &currencyMetadataProvider{name: "Jeffy"}

		for range 3 {
			name, err := resolveCurrencyName(ctx, provider, mint)
			require.NoError(t, err)
			assert.Equal(t, "Jeffy", name)
		}
		assert.Equal(t, 1, provider.calls)
	})

	t.Run("errors are not held", func(t *testing.T) {
		mint := newTestMint(t)
		provider := &currencyMetadataProvider{err: ocp_currency.ErrNotFound}

		_, err := resolveCurrencyName(ctx, provider, mint)
		require.True(t, errors.Is(err, ocp_currency.ErrNotFound))

		provider.err = nil
		provider.name = "Later"
		name, err := resolveCurrencyName(ctx, provider, mint)
		require.NoError(t, err)
		assert.Equal(t, "Later", name)
		assert.Equal(t, 2, provider.calls)
	})

	t.Run("the core mint is named without a read", func(t *testing.T) {
		provider := &currencyMetadataProvider{}
		name, err := resolveCurrencyName(ctx, provider, &commonpb.PublicKey{Value: ocp_common.CoreMintAccount.PublicKey().ToBytes()})
		require.NoError(t, err)
		assert.Equal(t, ocp_common.CoreMintName, name)
		assert.Zero(t, provider.calls)
	})
}

func TestRenderCashPushAmount(t *testing.T) {
	coreMint := &commonpb.PublicKey{Value: ocp_common.CoreMintAccount.PublicKey().ToBytes()}
	launchedMint := newTestMint(t)
	cash := func(currency string, mint *commonpb.PublicKey) *messagingpb.CashContent {
		return &messagingpb.CashContent{TotalAmount: &commonpb.CryptoPaymentAmount{Currency: currency, Mint: mint}}
	}
	for _, tc := range []struct {
		name         string
		currency     string
		mint         *commonpb.PublicKey
		currencyName string
		want         string
	}{
		{"core mint in USD", "usd", coreMint, ocp_common.CoreMintName, "$5.00"},
		{"core mint in EUR", "eur", coreMint, ocp_common.CoreMintName, "€5.00"},
		{"launched currency", "usd", launchedMint, "Jeffy", "$5.00 of Jeffy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, renderCashPushAmount(cash(tc.currency, tc.mint), 5, tc.currencyName))
		})
	}
}
