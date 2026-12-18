package coinbase

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/cdp/payments"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

// depositAddressReadTimeout bounds reading again from Coinbase a deposit
// address that is not active yet, which the options wait for (see "Payout
// options" in the package comment).
const depositAddressReadTimeout = 2 * time.Second

// GetPayoutOptions returns the caller's payout options (see "Payout options"
// in the package comment).
func (s *Server) GetPayoutOptions(ctx context.Context, req *offrampcoinbasepb.GetPayoutOptionsRequest) (*offrampcoinbasepb.GetPayoutOptionsResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	log := s.requestLog(userID)

	if allowed, err := s.staffOnly(ctx, userID); err != nil {
		return nil, s.failed(ctx, log, "get payout options", err)
	} else if !allowed {
		return &offrampcoinbasepb.GetPayoutOptionsResponse{Result: offrampcoinbasepb.GetPayoutOptionsResponse_DENIED}, nil
	}

	options, err := s.payoutOptions(ctx, log, userID)
	if err != nil {
		return nil, s.failed(ctx, log, "get payout options", err)
	}
	return &offrampcoinbasepb.GetPayoutOptionsResponse{PayoutOptions: options}, nil
}

// payoutOptions returns the user's options as Flipcash holds them now, with
// their deposit address once it is active (see readyDepositAddress).
func (s *Server) payoutOptions(ctx context.Context, log *zap.Logger, userID *commonpb.UserId) (*offrampcoinbasepb.PayoutOptions, error) {
	var (
		user    *User
		records []*BankAccount
		links   []*bankplaid.BankLink
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() (err error) {
		user, records, err = s.store.GetUserAndBankAccounts(ocp_metrics.NewGoroutineContext(gctx), userID)
		if err != nil {
			return fmt.Errorf("getting offramp records: %w", err)
		}
		return nil
	})
	g.Go(func() (err error) {
		links, err = s.links.GetLinks(ocp_metrics.NewGoroutineContext(gctx), userID)
		return err
	})
	if err := g.Wait(); err != nil {
		return nil, err
	}

	byID := make(map[bankplaid.AccountID]*BankAccount, len(records))
	for _, record := range records {
		byID[record.ID] = record
	}
	options := &offrampcoinbasepb.PayoutOptions{
		BankAccounts:     []*offrampcoinbasepb.PayoutAccount{},
		AchAuthorization: s.config.AchAuthorization.toProto(),
		MinAmount:        optionalUSDProto(s.config.MinPayoutCents),
		MaxAmount:        optionalUSDProto(s.config.MaxPayoutCents),
	}
	for _, link := range links {
		for _, account := range link.Accounts {
			options.BankAccounts = append(options.BankAccounts, payoutAccountProto(link, account, accountState(byID[account.ID], link, account)))
		}
	}
	if address := s.readyDepositAddress(ctx, log, user); address != "" {
		key, err := depositAddressProto(address)
		if err != nil {
			return nil, err
		}
		options.DepositAddress = key
	}
	return options, nil
}

// readyDepositAddress returns the user's deposit address once it is active,
// and empty until then: one recorded active at once, and one recorded not
// active yet only once Coinbase, asked again, says it is now, and it is
// recorded so. user is as read, nil for a user nothing is recorded for.
// Nothing that goes wrong here fails the options: the address is left unset,
// and the failure logged (see "Payout options" in the package comment).
func (s *Server) readyDepositAddress(ctx context.Context, log *zap.Logger, user *User) string {
	switch {
	case user == nil || user.DepositAddress == "":
		return ""
	case user.DepositAddressActive:
		return user.DepositAddress
	}
	log = log.With(zap.String("deposit_address_id", user.DepositAddressID))

	read, cancel := context.WithTimeout(ctx, depositAddressReadTimeout)
	defer cancel()
	address, err := s.payments.GetDepositAddress(read, user.CoinbaseAccountID, user.DepositAddressID)
	switch {
	case err != nil:
		// A caller who stopped waiting, or whose deadline is shorter than
		// the read's, is no failure of the read.
		if ctx.Err() == nil {
			log.Warn("Failed to read a deposit address not active yet from Coinbase; it is left unset", zap.Error(err))
		}
		return ""
	case address.Status == payments.DepositAddressStatusPending:
		return ""
	case address.Status != payments.DepositAddressStatusActive:
		// Inactive: Coinbase never made it ready.
		log.Warn("Coinbase holds the deposit address neither active nor pending; it is left unset, and nothing replaces it yet",
			zap.String("status", string(address.Status)))
		return ""
	}
	if _, err := s.store.MarkDepositAddressActive(ctx, user.UserID, address.Address, address.ID); err != nil {
		if ctx.Err() == nil {
			log.Warn("Failed to record a deposit address active; it is left unset", zap.Error(err))
		}
		return ""
	}
	return address.Address
}

// accountState is where one of a user's linked accounts stands for payouts,
// from its record here, nil for none, and the account and the link it is on
// as Flipcash holds them (see "Payout options" in the package comment). It is
// the one place that is decided, for whatever shows an account's status or
// checks it.
func accountState(record *BankAccount, link *bankplaid.BankLink, account *bankplaid.BankAccount) BankAccountState {
	if record == nil {
		return BankAccountNotEnabled
	}
	switch record.State {
	case BankAccountEnabled, BankAccountNeedsRepair, BankAccountRelinkRequired:
		if record.ItemID != link.ItemID || record.PlaidAccountID != account.PlaidAccountID {
			return BankAccountNotEnabled
		}
	}
	return record.State
}
