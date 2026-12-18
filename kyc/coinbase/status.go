package coinbase

import (
	"context"
	"errors"
	"fmt"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	kyccoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/kyc/coinbase/v1"

	"github.com/code-payments/flipcash2-server/cdp/customers"
)

// StatusReader tells other packages where a user stands with Coinbase for a
// product, for what only a verified user may do. It is the status GetKycState
// answers with, read from Coinbase each time for a user who has a customer and
// so as current, and no more: what is still required of a user is for the Kyc
// service to tell them.
//
// It is not behind the Kyc service's staff gate. Whoever uses it has its own.
type StatusReader struct {
	store        Store
	cdpCustomers *customers.Client
}

// NewStatusReader returns a StatusReader over the store and the Customers API
// client the Kyc server uses.
func NewStatusReader(store Store, cdpCustomers *customers.Client) *StatusReader {
	return &StatusReader{store: store, cdpCustomers: cdpCustomers}
}

// GetStatus returns the user's status for a product: NOT_STARTED, with no call
// to Coinbase, for one who has no customer. Its errors are safe to log (see
// customers.Error), and say nothing about the user.
func (r *StatusReader) GetStatus(ctx context.Context, userID *commonpb.UserId, product kyccoinbasepb.Product) (kyccoinbasepb.KycState_Status, error) {
	var customer *customers.Customer
	record, err := r.store.GetCustomer(ctx, userID)
	switch {
	case err == nil:
		customer, err = r.cdpCustomers.Get(ctx, record.CustomerID)
		if err != nil {
			return kyccoinbasepb.KycState_UNKNOWN, fmt.Errorf("failed to get coinbase customer: %w", err)
		}
	case !errors.Is(err, ErrNotFound):
		return kyccoinbasepb.KycState_UNKNOWN, fmt.Errorf("failed to get coinbase customer record: %w", err)
	}

	// The notes are about what Coinbase lists, which the Kyc server logs.
	state, _, err := deriveState(product, customer)
	if err != nil {
		return kyccoinbasepb.KycState_UNKNOWN, err
	}
	return state.Status, nil
}
