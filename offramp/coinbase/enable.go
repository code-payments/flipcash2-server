package coinbase

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	kyccoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/kyc/coinbase/v1"
	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/cdp"
	"github.com/code-payments/flipcash2-server/cdp/payments"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

const (
	// coinbaseProcessor is Coinbase, as Plaid names it for processor tokens.
	coinbaseProcessor = "coinbase"

	// enableLease is how long an enable holds its bank account's lease: more
	// than enableTimeout and finishTimeout together, with room for the clocks
	// of the servers to differ, so that the lease does not run out under an
	// enable still at work.
	enableLease = 3 * time.Minute

	// enableTimeout bounds the work an enable does under the lease: the
	// user's Coinbase account and deposit address, the processor token, and
	// the tries of the payment method, each call within its client's own
	// timeout.
	enableTimeout = 2 * time.Minute

	// finishTimeout bounds recording what an enable learned, or letting go of
	// its lease, once its work is done or out of time.
	finishTimeout = 15 * time.Second

	// maxPaymentMethodTries bounds the tries of the payment method within an
	// enable, the first included. paymentMethodRetryDelay is the wait before
	// the second, doubled before each one after.
	maxPaymentMethodTries   = 3
	paymentMethodRetryDelay = 250 * time.Millisecond

	// maxFinishTries bounds the tries of recording an enable's outcome, or
	// letting go of its lease.
	maxFinishTries = 3

	// refusalNoProcessorToken is the code of an account refused because Plaid
	// will not make a processor token for it (bankplaid.ErrAccountRefused).
	refusalNoProcessorToken = "no_processor_token"
)

// The domains of the hashes the user's Coinbase resources are named by (see
// "Idempotency keys" in the package comment). Each is its own, so that no two
// names of different things are ever the same.
const (
	depositAddressKeyDomain = "flipcash-offramp-coinbase-deposit-address-minute-key-v1"
	paymentMethodKeyDomain  = "flipcash-offramp-coinbase-payment-method-key-v1"
)

var (
	// errDepositAddressNotReady is wrapped, with what Coinbase answered, by an
	// enable's error when the user's deposit address cannot be had yet: their
	// Coinbase account is not ready for one, or another enable is making it
	// under the same key (see "The user's Coinbase account" in the package
	// comment).
	errDepositAddressNotReady = errors.New("deposit address cannot be had yet")

	// errTokenMoved is wrapped, with what Coinbase answered, by an enable's
	// error when Coinbase rejected the processor token and the link, read
	// again, has moved on from the token's Item, or Plaid has given the
	// account another ID: the enable is to be made again, on a new token (see
	// "Enabling a bank account" in the package comment).
	errTokenMoved = errors.New("bank account's processor token is no longer its link's")

	// errPaymentMethodKeyRefused is wrapped, with what Coinbase answered, by
	// an enable's error when Coinbase refused the payment method's
	// idempotency key as one it holds for another request, which the key is
	// made never to be (see "Idempotency keys" in the package comment).
	errPaymentMethodKeyRefused = errors.New("coinbase holds the payment method's idempotency key for another request")
)

// ProcessorTokenSource makes a processor token that lets Coinbase reach one of
// a user's linked bank accounts, as bankplaid.Links.CreateProcessorToken does
// for Plaid's coinbase processor, whose errors it returns too. Like Plaid, it
// gives the same token for an account each time while its ItemID and
// PlaidAccountID are the same: the payment method's idempotency key stands for
// the token by the two (see "Idempotency keys" in the package comment), and
// Coinbase refuses a key sent again with another token in the request.
type ProcessorTokenSource func(ctx context.Context, userID *commonpb.UserId, accountID bankplaid.AccountID) (*bankplaid.ProcessorToken, error)

// WithProcessorTokenSource has EnableBankAccount get its processor tokens from
// source, in place of the Links the server is built on. It is for a suite run
// against Coinbase's Sandbox alone: Plaid's Sandbox cannot make a token
// Coinbase's takes, so such a suite hands it Coinbase's synthetic
// processor-sandbox-<uuid> tokens instead. Nothing else may use it: a token
// from anywhere but Plaid enables an account Plaid never vouched for.
func WithProcessorTokenSource(source ProcessorTokenSource) ServerOption {
	return func(s *Server) { s.processorTokens = source }
}

// EnableBankAccount registers one of the caller's linked bank accounts with
// Coinbase (see "Enabling a bank account" in the package comment).
func (s *Server) EnableBankAccount(ctx context.Context, req *offrampcoinbasepb.EnableBankAccountRequest) (*offrampcoinbasepb.EnableBankAccountResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	accountID := bankplaid.AccountID(req.BankAccountId.Value)
	log := s.requestLog(userID).With(zap.Stringer("bank_account_id", accountID))

	refusal, err := s.refusalToEnable(ctx, userID)
	if err != nil {
		return nil, s.failed(ctx, log, "enable bank account", err)
	} else if refusal != offrampcoinbasepb.EnableBankAccountResponse_OK {
		return &offrampcoinbasepb.EnableBankAccountResponse{Result: refusal}, nil
	}

	link, account, user, record, err := s.readForEnable(ctx, userID, accountID)
	if errors.Is(err, bankplaid.ErrAccountNotFound) {
		return &offrampcoinbasepb.EnableBankAccountResponse{Result: offrampcoinbasepb.EnableBankAccountResponse_NOT_FOUND}, nil
	} else if err != nil {
		return nil, s.failed(ctx, log, "enable bank account", err)
	}
	if result, settled := settledAnswer(accountState(record, link, account)); settled {
		return s.answerEnable(ctx, log, userID, result)
	}
	if user.Ach == nil || user.Ach.VersionID != s.config.AchAuthorization.VersionID {
		return &offrampcoinbasepb.EnableBankAccountResponse{Result: offrampcoinbasepb.EnableBankAccountResponse_AUTHORIZATION_REQUIRED}, nil
	}

	customer, err := s.kycStore.GetCustomer(ctx, userID)
	if err != nil {
		// A verified user has a customer, and a record is never deleted.
		return nil, s.failed(ctx, log, "enable bank account", fmt.Errorf("getting coinbase customer record: %w", err))
	}
	var requesterIP netip.Addr
	if user.CoinbaseAccountID == "" || user.DepositAddress == "" {
		if requesterIP, err = s.resolveRequesterIP(ctx, log); err != nil {
			return nil, err
		}
	}

	now := s.now()
	taken, err := s.store.TakeEnableLease(ctx, userID, accountID, link.ID, now, now.Add(enableLease))
	if errors.Is(err, ErrLeaseHeld) {
		log.Info("Bank account is being enabled by another request")
		return nil, status.Error(codes.Aborted, "bank account is being enabled")
	} else if err != nil {
		return nil, s.failed(ctx, log, "enable bank account", fmt.Errorf("taking enabling lease: %w", err))
	}
	attempt := &enableAttempt{
		log:         log.With(zap.Uint64("enable_attempt", taken.EnableAttempt)),
		userID:      userID,
		accountID:   accountID,
		customerID:  customer.CustomerID,
		user:        user,
		ach:         *user.Ach,
		requesterIP: requesterIP,
		taken:       taken,
	}

	// From here on the enable goes on whether or not the client waits for
	// it, so that what Coinbase makes for it is recorded.
	work, cancelWork := context.WithTimeout(context.WithoutCancel(ctx), enableTimeout)
	defer cancelWork()
	var done enableDone
	if result, settled := settledAnswer(accountState(taken, link, account)); settled {
		// Another enable settled the account since it was read.
		done.result = result
	} else {
		done, err = s.enable(work, attempt)
	}

	ending, cancelEnding := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancelEnding()
	if done.outcome == nil {
		s.releaseEnable(ending, attempt)
	} else if err := s.finishEnable(ending, attempt, done.outcome); err != nil {
		return nil, s.failed(ctx, attempt.log, "record bank account enable", err)
	}
	switch {
	case errors.Is(err, errDepositAddressNotReady):
		attempt.log.Info("Deposit address cannot be had yet; the client tries again", zap.Error(err))
		return nil, status.Error(codes.Unavailable, "deposit address is not ready yet")
	case errors.Is(err, errTokenMoved):
		attempt.log.Info("Bank account's link moved on from its processor token during the enable; the client tries again", zap.Error(err))
		return nil, status.Error(codes.Aborted, "bank account changed while it was being enabled")
	case errors.Is(err, errPaymentMethodKeyRefused):
		// A warning of its own, which names the fault: the key is made never
		// to be sent with another request.
		attempt.log.Warn("Coinbase refused the payment method's idempotency key as one it holds for another request; check what the key is made of", zap.Error(err))
		return nil, failure(ctx, "enable bank account")
	case err != nil:
		return nil, s.failed(ctx, attempt.log, "enable bank account", err)
	}
	if done.inactive {
		// Best effort, the answer standing either way: the account is
		// recorded as Coinbase made it.
		if err := s.store.NudgeBankAccount(ending, userID, accountID, s.now()); err != nil {
			attempt.log.Warn("Failed to make a bank account with an inactive payment method due", zap.Error(err))
		}
	}
	return s.answerEnable(ctx, attempt.log, userID, done.result)
}

// refusalToEnable is the answer to a user who may not enable a bank account
// (DENIED or KYC_REQUIRED), and OK to one who may.
func (s *Server) refusalToEnable(ctx context.Context, userID *commonpb.UserId) (offrampcoinbasepb.EnableBankAccountResponse_Result, error) {
	if allowed, err := s.staffOnly(ctx, userID); err != nil {
		return 0, err
	} else if !allowed {
		return offrampcoinbasepb.EnableBankAccountResponse_DENIED, nil
	}

	kycStatus, err := s.kyc.GetStatus(ctx, userID, kyccoinbasepb.Product_PRODUCT_OFFRAMP)
	if err != nil {
		return 0, fmt.Errorf("getting kyc status: %w", err)
	}
	switch kycStatus {
	case kyccoinbasepb.KycState_VERIFIED:
		return offrampcoinbasepb.EnableBankAccountResponse_OK, nil
	case kyccoinbasepb.KycState_BLOCKED:
		return offrampcoinbasepb.EnableBankAccountResponse_DENIED, nil
	}
	return offrampcoinbasepb.EnableBankAccountResponse_KYC_REQUIRED, nil
}

// readForEnable reads, at the same time, the user's account and the link it is
// on as Flipcash holds them, and what is recorded here of the user and of the
// account: a user nothing is recorded for at Version 0, and a nil record for
// an account never enabled. It is bankplaid.ErrAccountNotFound when the user
// has no such account.
func (s *Server) readForEnable(ctx context.Context, userID *commonpb.UserId, accountID bankplaid.AccountID) (*bankplaid.BankLink, *bankplaid.BankAccount, *User, *BankAccount, error) {
	var (
		link    *bankplaid.BankLink
		account *bankplaid.BankAccount
		user    *User
		records []*BankAccount
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() (err error) {
		link, account, err = s.links.GetAccount(ocp_metrics.NewGoroutineContext(gctx), userID, accountID)
		return err
	})
	g.Go(func() (err error) {
		user, records, err = s.store.GetUserAndBankAccounts(ocp_metrics.NewGoroutineContext(gctx), userID)
		if err != nil {
			return fmt.Errorf("getting offramp records: %w", err)
		}
		return nil
	})
	if err := g.Wait(); err != nil {
		return nil, nil, nil, nil, err
	}
	if user == nil {
		user = NewUser(userID)
	}
	for _, record := range records {
		if record.ID == accountID {
			return link, account, user, record, nil
		}
	}
	return link, account, user, nil, nil
}

// settledAnswer is the answer to an enable of an account in state that asks
// nothing of Plaid or Coinbase, and true, or false for an account to go on
// with.
func settledAnswer(state BankAccountState) (offrampcoinbasepb.EnableBankAccountResponse_Result, bool) {
	switch state {
	case BankAccountEnabled:
		return offrampcoinbasepb.EnableBankAccountResponse_OK, true
	case BankAccountNeedsRepair:
		return offrampcoinbasepb.EnableBankAccountResponse_BANK_LINK_NEEDS_ACTION, true
	case BankAccountRelinkRequired:
		return offrampcoinbasepb.EnableBankAccountResponse_RELINK_REQUIRED, true
	}
	return 0, false
}

// answerEnable answers an enable with result, and with the user's options as
// they now stand when it is OK.
func (s *Server) answerEnable(ctx context.Context, log *zap.Logger, userID *commonpb.UserId, result offrampcoinbasepb.EnableBankAccountResponse_Result) (*offrampcoinbasepb.EnableBankAccountResponse, error) {
	if result != offrampcoinbasepb.EnableBankAccountResponse_OK {
		return &offrampcoinbasepb.EnableBankAccountResponse{Result: result}, nil
	}
	options, err := s.payoutOptions(ctx, log, userID)
	if err != nil {
		return nil, s.failed(ctx, log, "get payout options", err)
	}
	return &offrampcoinbasepb.EnableBankAccountResponse{PayoutOptions: options}, nil
}

// enableAttempt is one enable of a user's bank account, which holds the
// account's lease.
type enableAttempt struct {
	log *zap.Logger

	userID     *commonpb.UserId
	accountID  bankplaid.AccountID
	customerID string

	// user is as read before the lease was taken, and ach their latest
	// agreement then, of the version the server holds.
	user *User
	ach  AchAgreement

	// requesterIP is the address of the request, valid when the user had no
	// Coinbase account or no deposit address when it was read.
	requesterIP netip.Addr

	// taken is the account as the lease was taken.
	taken *BankAccount
}

// enableDone is what an enable comes to: its answer, and what to record of
// the account, nil for nothing, in which case its lease is let go.
type enableDone struct {
	result  offrampcoinbasepb.EnableBankAccountResponse_Result
	outcome *EnableOutcome

	// inactive is whether the payment method Coinbase made is not active.
	inactive bool
}

// enable does what an enable does under its lease (see "Enabling a bank
// account" in the package comment). An error says nothing was learned about
// the account.
func (s *Server) enable(ctx context.Context, a *enableAttempt) (enableDone, error) {
	if result, err := s.setUpCoinbase(ctx, a); err != nil || result != offrampcoinbasepb.EnableBankAccountResponse_OK {
		return enableDone{result: result}, err
	}

	token, err := s.processorTokens(ctx, a.userID, a.accountID)
	switch {
	case errors.Is(err, bankplaid.ErrAccountNotFound):
		return enableDone{result: offrampcoinbasepb.EnableBankAccountResponse_NOT_FOUND}, nil
	case errors.Is(err, bankplaid.ErrLinkNeedsAction):
		return enableDone{result: offrampcoinbasepb.EnableBankAccountResponse_BANK_LINK_NEEDS_ACTION}, nil
	case errors.Is(err, bankplaid.ErrAccountRefused):
		a.log.Info("Plaid will not let Coinbase reach a bank account")
		return enableDone{
			result:  offrampcoinbasepb.EnableBankAccountResponse_ACCOUNT_REFUSED,
			outcome: &EnableOutcome{RefusedBy: RefusedByPlaid, Refusal: refusalNoProcessorToken},
		}, nil
	case err != nil:
		return enableDone{}, fmt.Errorf("making processor token: %w", err)
	}

	method, err := s.createPaymentMethod(ctx, a, token)
	if err == nil {
		done := enableDone{
			result:   offrampcoinbasepb.EnableBankAccountResponse_OK,
			outcome:  &EnableOutcome{PaymentMethodID: method.ID, ItemID: token.ItemID, PlaidAccountID: token.PlaidAccountID, Ach: a.ach.Version()},
			inactive: !method.Active,
		}
		if done.inactive {
			a.log.Warn("Coinbase made a payment method that is not active", zap.String("payment_method_id", method.ID))
		}
		return done, nil
	}

	switch refusal := coinbaseRefusal(err); {
	case refusal == string(payments.ErrorTypeProcessorTokenRejected):
		return s.tokenRejected(ctx, a, token, err)
	case refusal != "":
		a.log.Info("Coinbase refused a bank account", zap.Error(err))
		return enableDone{
			result:  offrampcoinbasepb.EnableBankAccountResponse_ACCOUNT_REFUSED,
			outcome: &EnableOutcome{RefusedBy: RefusedByCoinbase, Refusal: refusal},
		}, nil
	case cdp.HasType(err, payments.ErrorTypeCustomerNotAuthorized):
		a.log.Info("Coinbase does not hold the user verified for a payment method", zap.Error(err))
		return enableDone{result: offrampcoinbasepb.EnableBankAccountResponse_KYC_REQUIRED}, nil
	case cdp.HasType(err, payments.ErrorTypeLinkProviderNotEnabled), cdp.IsInvalidRequest(err):
		return enableDone{}, fmt.Errorf("coinbase refused the payment method request, a fault of the deployment or the server: %w", err)
	case cdp.HasType(err, cdp.ErrorTypeIdempotency):
		// The key stands for the token (see "Idempotency keys" in the package
		// comment), so Coinbase holding it for another request is a fault of
		// how it is made.
		return enableDone{}, fmt.Errorf("%w: %w", errPaymentMethodKeyRefused, err)
	case cdp.HasType(err, cdp.ErrorTypeAlreadyExists):
		// The token made a payment method that was never recorded, under
		// another key (see "Orphan payment methods" in the package comment):
		// the account cannot be enabled with the token.
		a.log.Warn("Coinbase already has a payment method from the bank account's token, which was never recorded; the account is recorded as to be linked again",
			zap.String("item_id", token.ItemID), zap.Error(err))
		return enableDone{
			result:  offrampcoinbasepb.EnableBankAccountResponse_RELINK_REQUIRED,
			outcome: &EnableOutcome{RelinkRequired: true, ItemID: token.ItemID, PlaidAccountID: token.PlaidAccountID},
		}, nil
	case payments.MayHaveCreatedPaymentMethod(err):
		return enableDone{}, fmt.Errorf("creating payment method, which coinbase may have made all the same (see \"Orphan payment methods\"): %w", err)
	}
	return enableDone{}, fmt.Errorf("creating payment method: %w", err)
}

// tokenRejected answers an enable whose payment method Coinbase refused with
// processor_token_rejected, which says only that the token did not reach the
// account, once the token's link is read again: the link or the account may
// be gone, the connection may need the user, or the link may have moved on
// from the token since it was made (see "Enabling a bank account" in the
// package comment). Only a link that is fine and still the token's has the
// account refused.
func (s *Server) tokenRejected(ctx context.Context, a *enableAttempt, token *bankplaid.ProcessorToken, rejected error) (enableDone, error) {
	link, err := s.links.ReadLink(ctx, a.userID, token.LinkID)
	switch {
	case errors.Is(err, bankplaid.ErrLinkNotFound):
		a.log.Info("Coinbase rejected a processor token whose bank link is gone", zap.Error(rejected))
		return enableDone{result: offrampcoinbasepb.EnableBankAccountResponse_NOT_FOUND}, nil
	case err != nil:
		return enableDone{}, fmt.Errorf("reading bank link after coinbase rejected its processor token (%w): %w", rejected, err)
	case link.Unreachable:
		// Whether the account is still shared, and how, is not known.
		return enableDone{}, fmt.Errorf("plaid gave no answer about the bank link after coinbase rejected its processor token: %w", rejected)
	}
	var account *bankplaid.BankAccount
	if i := slices.IndexFunc(link.Accounts, func(held *bankplaid.BankAccount) bool { return held.ID == a.accountID }); i >= 0 {
		account = link.Accounts[i]
	}
	switch {
	case account == nil:
		a.log.Info("Coinbase rejected a processor token whose bank account is no longer shared", zap.Error(rejected))
		return enableDone{result: offrampcoinbasepb.EnableBankAccountResponse_NOT_FOUND}, nil
	case link.HasProblem():
		a.log.Info("Coinbase rejected a processor token whose bank link needs action", zap.Error(rejected))
		return enableDone{result: offrampcoinbasepb.EnableBankAccountResponse_BANK_LINK_NEEDS_ACTION}, nil
	case link.ItemID != token.ItemID || account.PlaidAccountID != token.PlaidAccountID:
		return enableDone{}, fmt.Errorf("%w: %w", errTokenMoved, rejected)
	}
	a.log.Info("Coinbase refused a bank account", zap.Error(rejected))
	return enableDone{
		result:  offrampcoinbasepb.EnableBankAccountResponse_ACCOUNT_REFUSED,
		outcome: &EnableOutcome{RefusedBy: RefusedByCoinbase, Refusal: string(payments.ErrorTypeProcessorTokenRejected)},
	}, nil
}

// coinbaseRefusal is the refusal code of a payment method Coinbase refused
// for the account itself: its error type. It is empty for any other failure.
func coinbaseRefusal(err error) string {
	for _, refusal := range []cdp.ErrorType{
		payments.ErrorTypeAccountVerificationFailed,
		payments.ErrorTypeProcessorTokenRejected,
		payments.ErrorTypeUnsupportedAccount,
	} {
		if cdp.HasType(err, refusal) {
			return string(refusal)
		}
	}
	return ""
}

// setUpCoinbase makes sure the user has their account at Coinbase and its
// deposit address, both recorded, the address whether or not it is active yet
// (see "The user's Coinbase account" in the package comment). It is
// KYC_REQUIRED when Coinbase does not hold the user verified for an account
// or a deposit address, errDepositAddressNotReady when the address cannot be
// had yet, and otherwise OK.
func (s *Server) setUpCoinbase(ctx context.Context, a *enableAttempt) (offrampcoinbasepb.EnableBankAccountResponse_Result, error) {
	user := a.user
	if user.CoinbaseAccountID == "" {
		accountID, err := s.openCoinbaseAccount(ctx, a)
		if cdp.HasType(err, payments.ErrorTypeCustomerNotAuthorized) {
			a.log.Info("Coinbase does not hold the user verified for an account", zap.Error(err))
			return offrampcoinbasepb.EnableBankAccountResponse_KYC_REQUIRED, nil
		} else if err != nil {
			return 0, err
		}
		if user, err = s.store.SetCoinbaseAccount(ctx, a.userID, accountID); err != nil {
			return 0, fmt.Errorf("recording coinbase account: %w", err)
		}
	}
	if user.DepositAddress == "" {
		err := s.setUpDepositAddress(ctx, a, user.CoinbaseAccountID)
		if cdp.HasType(err, payments.ErrorTypeCustomerNotAuthorized) {
			a.log.Info("Coinbase does not hold the user verified for a deposit address", zap.Error(err))
			return offrampcoinbasepb.EnableBankAccountResponse_KYC_REQUIRED, nil
		} else if err != nil {
			return 0, err
		}
	}
	return offrampcoinbasepb.EnableBankAccountResponse_OK, nil
}

// openCoinbaseAccount returns the ID of the user's account at Coinbase: the
// one of the customer's that has the user's account name, or else a new one.
func (s *Server) openCoinbaseAccount(ctx context.Context, a *enableAttempt) (string, error) {
	name, err := accountName(a.userID)
	if err != nil {
		return "", err
	}
	if id, err := s.findCoinbaseAccount(ctx, a.customerID, name); err != nil || id != "" {
		return id, err
	}
	// A new key every time (see "The user's Coinbase account" in the package
	// comment): the name is what keeps the user to one account.
	account, err := s.payments.CreateAccount(ctx, uuid.NewString(), &payments.AccountInput{
		CustomerID:         a.customerID,
		Name:               name,
		RequesterIPAddress: a.requesterIP.Unmap().String(),
	})
	if cdp.HasType(err, cdp.ErrorTypeAlreadyExists) {
		// Made since it was listed, by another enable or by an earlier one
		// whose answer was lost.
		if id, listErr := s.findCoinbaseAccount(ctx, a.customerID, name); listErr != nil || id != "" {
			return id, listErr
		}
	}
	if err != nil {
		return "", fmt.Errorf("creating coinbase account: %w", err)
	}
	return account.ID, nil
}

// findCoinbaseAccount returns the ID of the customer's account with the name,
// made by an earlier enable that did not record it, or empty for none.
func (s *Server) findCoinbaseAccount(ctx context.Context, customerID, name string) (string, error) {
	accounts, err := s.payments.ListAccounts(ctx, customerID)
	if err != nil {
		return "", fmt.Errorf("listing coinbase accounts: %w", err)
	}
	for _, account := range accounts {
		if account.Name == name {
			return account.ID, nil
		}
	}
	return "", nil
}

// setUpDepositAddress records a deposit address of the user's Coinbase
// account, whatever its status: one the account has, made by an earlier
// enable that did not record it or by one under way, or else a new one. It is
// errDepositAddressNotReady when it cannot be had yet.
func (s *Server) setUpDepositAddress(ctx context.Context, a *enableAttempt, coinbaseAccountID string) error {
	address, err := s.findDepositAddress(ctx, coinbaseAccountID)
	if err != nil {
		return err
	}
	if address == nil {
		if address, err = s.createDepositAddress(ctx, a, coinbaseAccountID); err != nil {
			return err
		}
	}
	log := a.log.With(zap.String("deposit_address_id", address.ID))
	user, err := s.store.SetDepositAddress(ctx, a.userID, address.Address, address.ID, address.Status == payments.DepositAddressStatusActive)
	switch {
	case errors.Is(err, ErrAlreadySet):
		// Another enable recorded one made under another minute's key: the
		// one recorded is the user's, and this one is never used.
		log.Info("Another deposit address was recorded first, and stands")
	case err != nil:
		return fmt.Errorf("recording deposit address: %w", err)
	case !user.DepositAddressActive:
		log.Info("Deposit address is not active yet; it is shown once it is", zap.String("status", string(address.Status)))
	}
	return nil
}

// findDepositAddress returns the deposit address of the user's Coinbase
// account to record (usableAddress), or nil when it has none that may be
// used.
func (s *Server) findDepositAddress(ctx context.Context, coinbaseAccountID string) (*payments.DepositAddress, error) {
	addresses, err := s.payments.ListDepositAddresses(ctx, coinbaseAccountID)
	if err != nil {
		return nil, fmt.Errorf("listing deposit addresses: %w", err)
	}
	return usableAddress(addresses), nil
}

// createDepositAddress has Coinbase make a deposit address for the user's
// account, under the key of the minute (see "Idempotency keys" in the package
// comment).
func (s *Server) createDepositAddress(ctx context.Context, a *enableAttempt, coinbaseAccountID string) (*payments.DepositAddress, error) {
	address, err := s.payments.CreateDepositAddress(ctx, depositAddressKey(a.userID, s.now()), &payments.DepositAddressInput{
		AccountID:          coinbaseAccountID,
		RequesterIPAddress: a.requesterIP.Unmap().String(),
	})
	switch {
	case err == nil:
		return address, nil
	case cdp.HasType(err, payments.ErrorTypeAccountNotReady):
		return nil, fmt.Errorf("%w: coinbase account is not ready: %w", errDepositAddressNotReady, err)
	case cdp.HasType(err, cdp.ErrorTypeIdempotency):
		// Made under the key by another enable of the same minute, from
		// another IP address, or being made, or refused it.
		found, listErr := s.findDepositAddress(ctx, coinbaseAccountID)
		if listErr != nil || found != nil {
			return found, listErr
		}
		return nil, fmt.Errorf("%w: another enable holds the key: %w", errDepositAddressNotReady, err)
	}
	return nil, fmt.Errorf("creating deposit address: %w", err)
}

// usableAddress returns, of addresses, which are newest first, the oldest
// active one, or else the oldest pending one, or nil when every one is
// inactive, or of a status this server does not know: such an address may
// never be ready, and is never recorded.
func usableAddress(addresses []payments.DepositAddress) *payments.DepositAddress {
	for _, status := range []payments.DepositAddressStatus{payments.DepositAddressStatusActive, payments.DepositAddressStatusPending} {
		for i := len(addresses) - 1; i >= 0; i-- {
			if addresses[i].Status == status {
				return &addresses[i]
			}
		}
	}
	return nil
}

// createPaymentMethod asks Coinbase for a payment method for the account the
// token reaches, with the user's agreement as recorded, and asks again, with
// the same key and token, after a failure that may pass, up to
// maxPaymentMethodTries in all.
func (s *Server) createPaymentMethod(ctx context.Context, a *enableAttempt, token *bankplaid.ProcessorToken) (*payments.PaymentMethod, error) {
	key := paymentMethodKey(a.accountID, token.ItemID, token.PlaidAccountID, a.ach.AgreedAt)
	input := &payments.PaymentMethodInput{
		CustomerID:     a.customerID,
		ProcessorToken: token.Token,
		AchAuthorization: payments.AchAuthorization{
			AgreementVersionID: a.ach.VersionID,
			AcceptedAt:         a.ach.AgreedAt,
			IPAddress:          a.ach.IPAddress,
			UserAgent:          a.ach.UserAgent,
		},
	}
	delay := paymentMethodRetryDelay
	for try := 1; ; try++ {
		method, err := s.payments.CreatePaymentMethod(ctx, key, input)
		if err == nil || try == maxPaymentMethodTries || !cdp.IsRetryable(err) || ctx.Err() != nil {
			return method, err
		}
		a.log.Info("Asking Coinbase for a payment method again", zap.Int("try", try), zap.Error(err))
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(delay):
		}
		delay *= 2
	}
}

// finishEnable records what the enable learned and lets go of its lease. An
// earlier try that landed although it failed is told by the account's lease:
// let go, with the attempt still the enable's.
func (s *Server) finishEnable(ctx context.Context, a *enableAttempt, outcome *EnableOutcome) error {
	return s.endLease(ctx, a, func(version uint64) error {
		_, err := s.store.FinishEnable(ctx, a.userID, a.accountID, version, outcome, s.now())
		return err
	})
}

// releaseEnable lets go of the enable's lease with nothing learned. A failure
// is logged and goes no further: the lease runs out by itself.
func (s *Server) releaseEnable(ctx context.Context, a *enableAttempt) {
	err := s.endLease(ctx, a, func(version uint64) error {
		_, err := s.store.ReleaseEnableLease(ctx, a.userID, a.accountID, version, s.now())
		return err
	})
	if err != nil {
		a.log.Warn("Failed to let go of an enabling lease; it runs out by itself", zap.Error(err))
	}
}

// endLease ends the enable's lease with end, at the account's version, as
// Store.FinishEnable says: when the account changed since (ErrStale), it is
// read again, and ended again at its version while the lease is still the
// enable's.
func (s *Server) endLease(ctx context.Context, a *enableAttempt, end func(version uint64) error) error {
	version := a.taken.Version
	var err error
	for range maxFinishTries {
		err = end(version)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, ErrBankAccountNotFound), errors.Is(err, ErrInvalidRecord):
			return err
		case !errors.Is(err, ErrStale):
			continue
		}
		current, readErr := s.store.GetBankAccount(ctx, a.userID, a.accountID)
		switch {
		case readErr != nil:
			err = fmt.Errorf("%w; reading bank account again: %w", err, readErr)
			continue
		case current.EnableAttempt != a.taken.EnableAttempt:
			return fmt.Errorf("enabling lease ran out, and was taken again by attempt %d", current.EnableAttempt)
		case current.EnablingUntil == nil:
			// An earlier try ended it.
			return nil
		}
		version = current.Version
	}
	return err
}

// depositAddressKey is the idempotency key the deposit address of the user's
// Coinbase account is created under at now: one for each minute of the Unix
// time.
func depositAddressKey(userID *commonpb.UserId, now time.Time) string {
	return idempotencyKey(depositAddressKeyDomain, userID.GetValue(), binary.BigEndian.AppendUint64(nil, uint64(now.Unix()/60)))
}

// paymentMethodKey is the idempotency key of the payment method of a bank
// account, made with the processor token Plaid gives for the account under
// plaidAccountID on the Plaid Item, and the user's agreement of agreedAt:
// what fixes the request, the customer aside, which is the user's alone (see
// "Idempotency keys" in the package comment). The Item ID and Plaid account
// ID, of no fixed length, are hashed.
func paymentMethodKey(accountID bankplaid.AccountID, itemID, plaidAccountID string, agreedAt time.Time) string {
	item := sha256.Sum256([]byte(itemID))
	plaidAccount := sha256.Sum256([]byte(plaidAccountID))
	return idempotencyKey(paymentMethodKeyDomain, accountID[:], item[:], plaidAccount[:], binary.BigEndian.AppendUint64(nil, uint64(agreedAt.UnixNano())))
}

// idempotencyKey is the first 16 bytes of SHA-256 of the domain, a zero byte
// and the parts, stamped as a version 4, RFC 4122 variant UUID (the form
// Coinbase takes), as its lowercase canonical string. Every part of a domain
// has a fixed length.
func idempotencyKey(domain string, parts ...[]byte) string {
	sum := domainHash(domain, parts...)
	var id uuid.UUID
	copy(id[:], sum[:16])
	id[6] = (id[6] & 0x0f) | 0x40 // version 4
	id[8] = (id[8] & 0x3f) | 0x80 // RFC 4122 variant
	return id.String()
}

// accountName is the name of the user's Coinbase account: "offramp-" and
// their user ID in lowercase hex, 40 characters, which is theirs alone. A user
// ID of another length than model.UserIDSize is refused, not shortened, since
// Coinbase takes at most 64 characters.
func accountName(userID *commonpb.UserId) (string, error) {
	if err := ValidateUserID(userID); err != nil {
		return "", err
	}
	return "offramp-" + hex.EncodeToString(userID.GetValue()), nil
}

func domainHash(domain string, parts ...[]byte) [sha256.Size]byte {
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write([]byte{0})
	for _, part := range parts {
		h.Write(part)
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}
