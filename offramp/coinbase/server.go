// Package coinbase pays a user's own money out to their bank account in the
// United States through Coinbase. It serves the flipcash.offramp.coinbase.v1
// Offramp service, whose comments say what a client is promised, and keeps
// what payouts need in a Store, whose comment says what is kept and how it
// changes.
//
// So far the server answers GetPayoutOptions, AuthorizeAch, GetPayoutStatus
// and ListPayouts, which read what is recorded and record a user's agreement
// to the ACH authorization. Nothing here calls Coinbase or Plaid yet:
// EnableBankAccount and StartPayout, which will, answer UNIMPLEMENTED (see
// "Not built").
//
// # Who may use it
//
// GetPayoutOptions and AuthorizeAch are behind a staff gate for now
// (staffOnly), and answer DENIED to a caller who is not staff. It is
// transitional while the feature is built, as bank linking's is, and is removed
// by deleting its checks. Nothing else answers DENIED: neither RPC reads the
// caller's verification or asks Coinbase anything, since GetPayoutOptions does
// not say whether the caller is verified (GetKycState does), and AuthorizeAch
// only records what the user agreed to. GetPayoutStatus and ListPayouts check
// nothing, and never answer DENIED: a user can always follow the payouts they
// started.
//
// # Payout options
//
// GetPayoutOptions reads, at the same time, what is recorded of the caller here
// (Store.GetUserAndBankAccounts) and their links as Flipcash holds them
// (bankplaid.Links.GetLinks), with no call to Plaid however old a link is. It
// lists every account of every link, in the order ListBankLinks lists them,
// with a status worked out from the account's record here, if there is one,
// and the link it is on (accountState):
//
//   - no record, or one not enabled: NOT_ENABLED;
//   - enabled, with a payment method made on the connection the link runs on
//     now (BankAccount.ItemID is the link's ItemID): ENABLED;
//   - enabled or needing repair, with a payment method made on another
//     connection: NOT_ENABLED. The user linked the bank again since, which
//     carried the link over to a new connection, and the payment method was
//     made with a processor token of the old one, which stops working once
//     that is removed at Plaid;
//   - needing repair, on the link's connection: NEEDS_REPAIR;
//   - refused: REFUSED, whatever the connection, since what was refused is
//     the account itself.
//
// A record of an account that no link holds any more is not listed: the
// account upkeep, not built yet, deletes it. The deposit address is the
// user's, unset until it is made. The ACH authorization and the limits are the
// server's Config.
//
// # The ACH authorization
//
// The server holds one version of the text (Config.AchAuthorization). Its
// VersionID is both what the app is shown and sends back in AuthorizeAch, and
// what enabling a bank account will send Coinbase as the version of the
// agreement. A new text comes with a new version ID, and the two are changed
// together, in the parent's configuration: no text is in this repository.
//
// AuthorizeAch answers OUTDATED, and records nothing, for a version that is
// not the server's, compared exactly. Otherwise it records the agreement
// (Store.RecordAchAgreement) as of the server's clock, with what Coinbase
// requires of the request the user agreed in, kept as Store says:
//
//   - its IP address, resolved by the IPResolver the parent passes and vetted
//     with kyccoinbase.ValidRequesterIP, as the Kyc service does (see
//     "Requester IP" in package kyc/coinbase). A resolver that fails, or an
//     address refused, is a deployment fault: the RPC fails with Internal,
//     logged without the address, and nothing is recorded. The address is
//     kept as Coinbase is to be sent it: an IPv4 address mapped into IPv6 as
//     the IPv4 address;
//   - its user agent: the request's user-agent metadata, which the app sets
//     on every request to Flipcash, kept exactly as it came, with what the
//     app's gRPC library adds to it. A request with none, with more than one,
//     or with one the store cannot keep (blank, over MaxUserAgentLength
//     bytes, or not UTF-8) is InvalidArgument, logged as a warning that says
//     which and not the value, and nothing is recorded: a user agent made up,
//     trimmed or cut short here would not be the request's.
//
// Neither is ever logged. An agreement is answered OK whether or not it
// replaced the one recorded: one at or before the latest, by the server's
// clock, changes nothing (see Store.RecordAchAgreement).
//
// While a new version is rolled out, servers may hold different ones for a
// moment, so an app may be told OUTDATED by one server for the version another
// showed it. It gets the options again, as after any OUTDATED.
//
// # Payouts
//
// GetPayoutStatus returns one of the caller's payouts by its ID, and answers
// NOT_FOUND for one that is not theirs, another user's as well as no one's.
// ListPayouts pages through the caller's payouts, the latest started first
// (Store.ListPayouts). A page holds up to page_size payouts, at most
// maxPageSize, and maxPageSize when page_size is 0 or less, as the other pages
// of Flipcash's APIs do. The store is asked for one more than the page, so
// has_more is exact. The paging token is a version byte and the ID of the last
// payout of the page (encodePagingToken), and one that is not such is
// InvalidArgument. A token names only a position among the caller's own
// payouts, so one made for another user shows nothing of theirs.
//
// A payout is shown with what the API names (payoutProto): the bank account
// and bank as they were when it was started, its status, and its amounts in US
// dollars, each only once known. Where the worker is with it (Payout.Step),
// Coinbase's IDs, the deposit address and the requester's IP address stay on
// the server.
//
// # Failures
//
// Every failure of an RPC is Internal and logged as a warning, with the
// caller's user ID and, where there is one, the payout's ID. A caller who
// stopped waiting gets their context's status instead.
//
// # Not built
//
//   - EnableBankAccount and StartPayout, which answer UNIMPLEMENTED, and so
//     the user's Coinbase account and deposit address, which the first enable
//     is to make.
//   - The worker that pays payouts and sends money back, Coinbase's webhooks,
//     the sweep of its transfers, and the account upkeep, which is to delete
//     the records of accounts no longer linked and check those that need
//     repair. Nor is the server a LinkObserver of its Links yet.
//   - Rate limiting of the RPCs.
//
// # Wiring
//
// The parent application creates the table (dynamodb.CreateTables), and
// registers the service with NewServer on the same bankplaid.Links the Bank
// service is built on, the IPResolver that fits its ingress, as for the Kyc
// service (client.ResolveIPAddr behind OCP's gRPC app), and a Config from its
// own configuration: the ACH authorization's version ID and text, and the
// limits. NewServer refuses a Config that is not valid (Config.Validate).
//
// The server logs no IP address or user agent, and what runs in front of it
// must not either: nothing may log a request's metadata for this service,
// which carries both (x-forwarded-for and user-agent).
package coinbase

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"
	"unicode/utf8"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/auth"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	kyccoinbase "github.com/code-payments/flipcash2-server/kyc/coinbase"
	"github.com/code-payments/flipcash2-server/model"
	ocp_client "github.com/code-payments/ocp-server/grpc/client"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

const (
	// MaxAchTextLength is the longest ACH authorization text, in characters,
	// as AchAuthorization.text allows.
	MaxAchTextLength = 16384

	// maxPageSize bounds a ListPayouts page, as ListPayoutsRequest says, and
	// is the size of one whose page_size is 0 or less.
	maxPageSize = 100
)

// Config is what the parent application configures the service with (see
// "Wiring" in the package comment).
type Config struct {
	// AchAuthorization is the version of the ACH authorization in force (see
	// "The ACH authorization" in the package comment).
	AchAuthorization AchAuthorization

	// MinPayoutCents and MaxPayoutCents are the smallest and the largest a
	// single payout can be, in whole US cents, nil for no such limit. A limit
	// set is at least 1 cent, and the smallest is at most the largest.
	MinPayoutCents *uint64
	MaxPayoutCents *uint64
}

// AchAuthorization is a version of the text in which a user authorizes
// payments to their bank accounts over ACH (see AchAuthorization in
// flipcash.offramp.coinbase.v1).
type AchAuthorization struct {
	// VersionID identifies the text, to the app and to Coinbase: 1 to
	// MaxAchVersionIDLength characters of UTF-8, not blank.
	VersionID string

	// Text is what the user is shown, whole and unchanged: 1 to
	// MaxAchTextLength characters of UTF-8, not blank.
	Text string
}

// Validate reports whether c can be served.
func (c Config) Validate() error {
	if err := validateConfigText("ach authorization version id", c.AchAuthorization.VersionID, MaxAchVersionIDLength); err != nil {
		return err
	}
	if err := validateConfigText("ach authorization text", c.AchAuthorization.Text, MaxAchTextLength); err != nil {
		return err
	}
	switch {
	case c.MinPayoutCents != nil && *c.MinPayoutCents == 0, c.MaxPayoutCents != nil && *c.MaxPayoutCents == 0:
		return errors.New("a payout limit is at least 1 cent: leave it unset for none")
	case c.MinPayoutCents != nil && c.MaxPayoutCents != nil && *c.MinPayoutCents > *c.MaxPayoutCents:
		return errors.New("the smallest payout is over the largest")
	}
	return nil
}

// clone returns a copy of c that shares nothing with it.
func (c Config) clone() Config {
	c.MinPayoutCents = cloneCents(c.MinPayoutCents)
	c.MaxPayoutCents = cloneCents(c.MaxPayoutCents)
	return c
}

func validateConfigText(name, text string, maxLength int) error {
	if strings.TrimSpace(text) == "" || !utf8.ValidString(text) || utf8.RuneCountInString(text) > maxLength {
		return fmt.Errorf("%s must be 1 to %d characters of utf-8, not blank", name, maxLength)
	}
	return nil
}

// ServerOption configures a Server at construction.
type ServerOption func(*Server)

// WithClock sets the clock that stamps ACH agreements. For tests.
func WithClock(now func() time.Time) ServerOption {
	return func(s *Server) { s.now = now }
}

// Server serves the Offramp service. See the package comment.
type Server struct {
	log *zap.Logger

	authz    auth.Authorizer
	accounts account.Store

	store       Store
	links       *bankplaid.Links
	requesterIP ocp_client.IPResolver

	config Config
	now    func() time.Time

	offrampcoinbasepb.UnimplementedOfframpServer
}

// NewServer returns an Offramp server, or an error for a config that is not
// valid. Every argument is required: accounts is what the staff gate reads,
// links are the Links the Bank service is built on, and requesterIP resolves
// the end user's address behind each request. See "Wiring" in the package
// comment.
func NewServer(
	log *zap.Logger,
	authz auth.Authorizer,
	accounts account.Store,
	store Store,
	links *bankplaid.Links,
	requesterIP ocp_client.IPResolver,
	config Config,
	opts ...ServerOption,
) (*Server, error) {
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid offramp config: %w", err)
	}
	s := &Server{
		log:         log,
		authz:       authz,
		accounts:    accounts,
		store:       store,
		links:       links,
		requesterIP: requesterIP,
		config:      config.clone(),
		now:         time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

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

	options, err := s.payoutOptions(ctx, userID)
	if err != nil {
		return nil, s.failed(ctx, log, "get payout options", err)
	}
	return &offrampcoinbasepb.GetPayoutOptionsResponse{PayoutOptions: options}, nil
}

// payoutOptions returns the user's options as Flipcash holds them now.
func (s *Server) payoutOptions(ctx context.Context, userID *commonpb.UserId) (*offrampcoinbasepb.PayoutOptions, error) {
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
			options.BankAccounts = append(options.BankAccounts, payoutAccountProto(link, account, accountState(byID[account.ID], link)))
		}
	}
	if user != nil && user.DepositAddress != "" {
		address, err := depositAddressProto(user.DepositAddress)
		if err != nil {
			return nil, err
		}
		options.DepositAddress = address
	}
	return options, nil
}

// accountState is where one of a user's linked accounts stands for payouts,
// from its record here, nil for none, and the link it is on as Flipcash holds
// it (see "Payout options" in the package comment). It is the one place that
// is decided, for whatever shows an account's status or checks it.
func accountState(record *BankAccount, link *bankplaid.BankLink) BankAccountState {
	if record == nil {
		return BankAccountNotEnabled
	}
	switch record.State {
	case BankAccountEnabled, BankAccountNeedsRepair:
		if record.ItemID != link.ItemID {
			return BankAccountNotEnabled
		}
	}
	return record.State
}

// AuthorizeAch records that the caller agreed to the ACH authorization (see
// "The ACH authorization" in the package comment).
func (s *Server) AuthorizeAch(ctx context.Context, req *offrampcoinbasepb.AuthorizeAchRequest) (*offrampcoinbasepb.AuthorizeAchResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	log := s.requestLog(userID)

	if allowed, err := s.staffOnly(ctx, userID); err != nil {
		return nil, s.failed(ctx, log, "record ach agreement", err)
	} else if !allowed {
		return &offrampcoinbasepb.AuthorizeAchResponse{Result: offrampcoinbasepb.AuthorizeAchResponse_DENIED}, nil
	}

	if req.VersionId != s.config.AchAuthorization.VersionID {
		return &offrampcoinbasepb.AuthorizeAchResponse{Result: offrampcoinbasepb.AuthorizeAchResponse_OUTDATED}, nil
	}

	userAgent, err := requestUserAgent(ctx)
	if err != nil {
		log.Warn("Request has no user agent to keep with an ach agreement", zap.Error(err))
		return nil, status.Error(codes.InvalidArgument, "request has no user agent that can be kept")
	}
	ip, err := s.resolveRequesterIP(ctx, log)
	if err != nil {
		return nil, err
	}

	_, err = s.store.RecordAchAgreement(ctx, userID, AchAgreement{
		VersionID: req.VersionId,
		AgreedAt:  s.now(),
		IPAddress: ip.Unmap().String(),
		UserAgent: userAgent,
	})
	if err != nil {
		return nil, s.failed(ctx, log, "record ach agreement", err)
	}
	return &offrampcoinbasepb.AuthorizeAchResponse{}, nil
}

// requestUserAgent returns the user agent of the request ctx is of, as it
// came: its one user-agent metadata value, if the store can keep it (see
// AchAgreement.UserAgent). The error says what is wrong, and never holds the
// value.
func requestUserAgent(ctx context.Context) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get(ocp_client.UserAgentHeaderName)
	switch {
	case len(values) == 0:
		return "", errors.New("no user agent")
	case len(values) > 1:
		return "", errors.New("more than one user agent")
	case !validUserAgent(values[0]):
		return "", fmt.Errorf("user agent is blank, over %d bytes or not utf-8", MaxUserAgentLength)
	}
	return values[0], nil
}

// resolveRequesterIP resolves the end user's address and checks it may be
// sent to Coinbase, as the Kyc service does. Either failing is a deployment
// fault, Internal, logged without the address.
func (s *Server) resolveRequesterIP(ctx context.Context, log *zap.Logger) (netip.Addr, error) {
	ip, err := s.requesterIP(ctx)
	if err != nil {
		log.Warn("Failed to resolve requester ip address; check the resolver against the ingress", zap.Error(err))
		return netip.Addr{}, status.Error(codes.Internal, "failed to resolve requester ip address")
	}
	if !kyccoinbase.ValidRequesterIP(ip) {
		log.Warn("Requester ip address is not one an end user connects from; check the resolver against the ingress")
		return netip.Addr{}, status.Error(codes.Internal, "failed to resolve requester ip address")
	}
	return ip, nil
}

// GetPayoutStatus returns one of the caller's payouts (see "Payouts" in the
// package comment).
func (s *Server) GetPayoutStatus(ctx context.Context, req *offrampcoinbasepb.GetPayoutStatusRequest) (*offrampcoinbasepb.GetPayoutStatusResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	id := PayoutID(req.Id.Value)
	log := s.requestLog(userID).With(zap.Stringer("payout_id", id))

	payout, err := s.store.GetPayout(ctx, userID, id)
	if errors.Is(err, ErrPayoutNotFound) {
		return &offrampcoinbasepb.GetPayoutStatusResponse{Result: offrampcoinbasepb.GetPayoutStatusResponse_NOT_FOUND}, nil
	} else if err != nil {
		return nil, s.failed(ctx, log, "get payout", err)
	}
	return &offrampcoinbasepb.GetPayoutStatusResponse{Payout: payoutProto(payout)}, nil
}

// ListPayouts returns a page of the caller's payouts, the latest started
// first (see "Payouts" in the package comment).
func (s *Server) ListPayouts(ctx context.Context, req *offrampcoinbasepb.ListPayoutsRequest) (*offrampcoinbasepb.ListPayoutsResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	log := s.requestLog(userID)

	limit := maxPageSize
	if pageSize := req.GetQueryOptions().GetPageSize(); pageSize > 0 && int(pageSize) < limit {
		limit = int(pageSize)
	}
	var cursor *PayoutID
	if token := req.GetQueryOptions().GetPagingToken(); token != nil {
		id, ok := decodePagingToken(token)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "invalid paging token")
		}
		cursor = &id
	}

	// One more than the page, for an exact has_more.
	payouts, err := s.store.ListPayouts(ctx, userID, cursor, limit+1)
	if err != nil {
		return nil, s.failed(ctx, log, "list payouts", err)
	}
	hasMore := len(payouts) > limit
	if hasMore {
		payouts = payouts[:limit]
	}

	resp := &offrampcoinbasepb.ListPayoutsResponse{
		Payouts: make([]*offrampcoinbasepb.Payout, 0, len(payouts)),
		HasMore: hasMore,
	}
	for _, payout := range payouts {
		resp.Payouts = append(resp.Payouts, payoutProto(payout))
	}
	if hasMore {
		resp.PagingToken = encodePagingToken(payouts[len(payouts)-1].ID)
	}
	return resp, nil
}

// requestLog is the logger for one request.
func (s *Server) requestLog(userID *commonpb.UserId) *zap.Logger {
	return s.log.With(zap.String("user_id", model.UserIDString(userID)))
}

// staffOnly is the transitional staff gate: false for a caller who is not
// staff, who is answered DENIED.
func (s *Server) staffOnly(ctx context.Context, userID *commonpb.UserId) (bool, error) {
	isStaff, err := s.accounts.IsStaff(ctx, userID)
	if err != nil {
		return false, fmt.Errorf("getting staff flag: %w", err)
	}
	return isStaff, nil
}

// failed logs an RPC that could not do what, and returns its gRPC error:
// Internal whatever went wrong, or ctx's status when it is the caller who
// stopped waiting. An error that is only the caller going away is not logged.
// Every error that reaches here is safe to log: none holds an IP address or a
// user agent.
func (s *Server) failed(ctx context.Context, log *zap.Logger, what string, err error) error {
	ended := ctx.Err()
	if !errors.Is(ended, context.Canceled) || !errors.Is(err, context.Canceled) {
		log.Warn("Failed to "+what, zap.Error(err))
	}
	if ended != nil {
		return status.FromContextError(ended).Err()
	}
	return status.Error(codes.Internal, "failed to "+what)
}
