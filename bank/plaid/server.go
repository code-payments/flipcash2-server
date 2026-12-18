// Package plaid keeps the US bank accounts users link through Plaid, so that
// a cash-out can pay out to them. It serves the flipcash.bank.plaid.v1 Bank
// service, and gives the same links to other services in the process through
// Links (see "Links for other services").
//
// Plaid does the linking: the user signs in to their bank in Plaid Link,
// inside the app, and the server is told with a public token. The server holds
// Flipcash's Plaid credentials, trades the public token for an access token,
// and reads everything it keeps about the bank and its accounts from Plaid,
// never from the app.
//
// Two records make up a linked bank:
//
//   - a BankLink is what the user sees: one bank, with the accounts there
//     they share with Flipcash. A user has at most one per bank, and at most
//     MaxBankLinks;
//   - a Connection is what a link runs on at Plaid, an Item in Plaid's terms:
//     the user's one sign-in at that bank, and the access token that reads
//     it. A link has exactly one, which changes when the user links the bank
//     again.
//
// An Attempt ties the two to the CompleteBankLink call that made them, so a
// retry of the call is answered as the first was, or resumes where it
// stopped.
//
// Nothing here is an account or routing number, and no public token or
// processor token is ever stored. An access token is stored only encrypted
// (TokenCipher), decrypted only to call Plaid, and never kept. No token is
// logged: logs carry the user ID, the idempotency key, the link, account and
// Item IDs, the type and code of a webhook, and Plaid's error type, code and
// request ID.
//
// # Who may link a bank
//
// Linking a new bank (StartBankLink, CompleteBankLink) takes a user verified
// with Coinbase for cashing out, read each time through coinbase.StatusReader:
// one Coinbase has blocked is answered DENIED, and any other who is not
// VERIFIED KYC_REQUIRED. A status that cannot be read fails the RPC; it is
// never taken for either.
//
// StartBankLink, CompleteBankLink and StartBankUpdate are also behind a staff
// gate for now (staffOnly), and answer DENIED to a caller who is not staff. It
// is transitional while the feature is built, and is removed by deleting its
// checks. The other four RPCs check nothing: a user can always see, bring in
// line and disconnect what they have linked. Nor does Links, whose caller
// checks what its own use takes, as a payout service does what a payout takes.
//
// # Linking a bank
//
// StartBankLink checks what would stop the link before the user goes through
// Link for nothing, in the order DENIED, KYC_REQUIRED, LIMIT_REACHED,
// RATE_LIMITED, and creates a link token. CompleteBankLink decides. It is a
// loop around Store.GetAttempt, since requests with the same key may run at
// once and each may find that another got further (complete.go):
//
//  1. An attempt already answered is answered the same again, with nothing
//     checked. An OK returns its link as it is now, or INVALID_PUBLIC_TOKEN
//     once the link is no more.
//  2. Otherwise the caller is checked, on every try and so on a resumed
//     attempt too, which gives up its connection when it is refused.
//  3. A user who has linked banks as often as allowed is RATE_LIMITED, before
//     the public token is exchanged, since that is when Plaid charges for a
//     connection (see "How often banks are linked"). A resumed attempt that has
//     claimed its connection skips this step and the next.
//  4. The public token is exchanged for a connection, and the connection
//     claimed for the attempt with its token encrypted. One another attempt
//     has claimed is INVALID_PUBLIC_TOKEN and is left alone: Plaid exchanges a
//     token sent twice, or the one of an update, for a connection a link may
//     run on.
//  5. The accounts are read, and the bank. Only checking and savings accounts
//     in US dollars at a US bank, verified by sign-in, are linked (shared.go);
//     none is NO_ELIGIBLE_ACCOUNTS, after which the link the user already has
//     at the bank is read again, since linking a bank again breaks the first
//     link at some. A connection with a problem is INVALID_PUBLIC_TOKEN: there
//     is no link to repair yet.
//  6. Store.CompleteLink links it and answers the attempt in one write, and
//     the connection a link ran on before is disconnected. An attempt that
//     comes too late, after the user has linked the bank again, is
//     INVALID_PUBLIC_TOKEN instead, and the link stays as it is. What was
//     linked last is judged by when the user did it, however late an attempt is
//     sent, retried or finished: by when Plaid made each connection, which is
//     asked for just before this write and kept with the connection
//     (Connection.Supersedes). That holds only where Plaid gives that time (see
//     Wiring). Where it does not, a connection counts from its claim, so an
//     attempt that had failed before its claim and is retried after the user
//     linked the bank again replaces what they linked last.
//
// A refusal goes through Store.RefuseAttempt, so it is remembered, and what is
// answered is what that attempt was answered, by whichever request was first.
// Any other failure is an error that leaves the attempt unanswered, for a retry
// to resume.
//
// From the exchange on, the work goes on when the client goes away, for up to
// detachedTimeout. Still, the exchange may succeed at Plaid with nothing
// recorded here: its answer is lost, or the server, KMS or the store fails
// before the claim. A retry that exchanges the public token again gets the same
// connection, and goes on with it. The access token is lost for good when there
// is no such retry, which is so when the client:
//
//   - never retries;
//   - retries after the public token's 30 minutes, and is answered
//     INVALID_PUBLIC_TOKEN;
//   - retries when the user may no longer link a bank, not verified with
//     Coinbase or not staff any more, or by then at the rate limit, and is
//     refused before the public token is used.
//
// The connection then stays at Plaid, perhaps charged for, with no one at
// Flipcash able to read or disconnect it: only the user can, at my.plaid.com.
// The user has no link from it, and no list shows it. What is left is the log
// of the failed call, with the Item ID if the exchange's answer arrived.
//
// # How often banks are linked
//
// A user may make MaxRecentLinks connections within RecentLinkWindow. Each
// counts from when it is claimed, in the same write, whatever comes of it: a
// link, a link carried over, or any refusal. StartBankLink checks this to spare
// the user Link, and CompleteBankLink before each exchange, which is what keeps
// a user who opened Link many times over from making Plaid charge Flipcash for
// every one.
//
// Two gaps are accepted. Requests with public tokens of their own that check at
// the same moment may each find room and go past it together: at most as many
// as the user can sign in to banks for within the 30 minutes a public token
// lives, and all of them count from then on. And a connection exchanged for but
// never claimed is not counted, since nothing is known of it here.
//
// # Reading a link
//
// What a link shows is what Plaid last said of it. ListBankLinks, and
// GetBankLink of one link, read a link again when that is at least freshFor
// old, or when its next action is TRY_LATER, however recent; the links are read
// at once, each given readTimeout for Plaid to answer. CompleteBankUpdate always
// reads, and so do Links.ReadLink, a webhook that says something changed, and
// CreateProcessorToken when Plaid will not make a token for an account (see
// "Making a processor token"). They all read through Links, the same way.
// findingOf is the one place that judges what a failed read means (read.go):
//
//   - the connection is gone at Plaid: the link is removed;
//   - it has no accounts: the link is left with none;
//   - the bank is down, or the connection has a problem: that is recorded, and
//     the accounts are kept;
//   - anything else says nothing about the link, so it is recorded as
//     Unreachable and everything else is kept: a rate limit, a timeout, a
//     mistake in Flipcash's setup, a token that cannot be decrypted, or a code
//     nobody knows. None of them may ever look like the user's to repair.
//
// Failing to get an answer never fails ListBankLinks, GetBankLink or
// Links.ReadLink, but does fail CompleteBankUpdate, which promises the accounts
// as they now are. Nothing is recorded when it was the caller who stopped
// waiting. A link found running
// on another connection than the one read was linked again meanwhile, and is
// read again on that one.
//
// The next action is worked out from what is recorded each time a link is
// returned (next_action.go). What is recorded comes from reads, and from a
// problem with the link or its bank that Plaid reports when Flipcash otherwise
// uses the link (see "Making a processor token").
//
// # Plaid's webhooks
//
// Plaid sends a webhook when something happens to a connection, so a link that
// breaks is known to have before anyone lists it. WebhookHandler receives them
// (webhook.go). Anyone can call it, and Plaid signs what it sends, so one that
// is not signed by Plaid, over this very body and within the last 5 minutes, is
// refused before anything is done about it (plaid.WebhookVerifier).
//
// A webhook is a prompt to read and never says itself how a link is: webhooks
// come late, twice, and in any order, and what is read is what is true now. So
// ERROR, LOGIN_REPAIRED, CONSENT_UPDATED, USER_PERMISSION_REVOKED and
// USER_ACCOUNT_REVOKED each have the link read, and everything under "Reading a
// link" holds of that read. After a USER_ACCOUNT_REVOKED, which says the user
// withdrew access to one account at their bank, the link holds whatever
// accounts Plaid still returns. Whether it leaves that account out is to be
// seen in Production: a warning is logged when it does not.
//
// PENDING_DISCONNECT is the exception, since no read tells that Plaid is going
// to disconnect a link. It is recorded on the link (BankLink.DisconnectsAt),
// for which the user is asked to renew it as for a consent that ends. What is
// recorded:
//
//   - belongs to the connection, and is not carried over to the next;
//   - is the last time Plaid gave. One worked out because Plaid gave none does
//     not replace a time still ahead, since it is later each time the same
//     webhook comes;
//   - is cleared by CompleteBankUpdate, or by a read started after its time
//     that finds the connection working.
//
// When the reason is that the user's consent ends, though, the link is read and
// nothing else is recorded. The connection itself says when consent ends, and
// goes on being right when the user moves it.
//
// One Plaid sends again after CompleteBankUpdate cleared it is recorded again,
// and the user asked to renew a link they have renewed, until they do or its
// time passes. It takes Plaid not getting the first answer, which is rare enough
// to accept: telling the two apart would mean storing what was dealt with.
//
// What is answered decides whether Plaid sends a webhook again, which it does
// for up to 24 hours:
//
//   - 200 to one that was handled, or that is about nothing here: an event
//     nothing is done about, or a connection no link runs on. The latter is
//     ordinary. One may come for a connection just replaced or removed, or
//     about one of another company's, who can have Plaid send webhooks here;
//   - 401, 405 or 413 to what is not Plaid's. It is not sent again;
//   - 503 when the store failed, Plaid gave no answer about the link, or it did
//     not give the key to verify it with. Plaid sends it again some 7 times;
//   - 429 when Plaid was not asked for that key, because strangers have had it
//     asked for too many that do not exist. Plaid is told to send it again in
//     webhookRetryAfter, so it has thousands of tries to get in among them.
//
// Plaid signs a webhook anew each time it sends it, so one that comes again hours
// later is not refused as old. Its docs do not say so; the Sandbox tests check.
//
// Plaid waits 10 seconds, so the body has webhookTimeout to arrive in, and all
// of the work has to end by then. A read of the link cut off by that records
// nothing, like one whose caller left.
//
// # Making a processor token
//
// A payout service, in the same process, lets a payment processor reach one of
// a user's linked accounts with a processor token, which
// Links.CreateProcessorToken has Plaid make on the connection the account's
// link runs on. The token is
// never stored or logged here. The caller makes sure that one account is not
// asked for twice at once: Plaid may give concurrent first calls a token each,
// which could give the processor two copies of the account.
//
// It is how Flipcash otherwise uses a link, and what Plaid's answer says of the
// link is learned as from a read, judged by findingOf:
//
//   - the connection is gone at Plaid: the link is removed, and the account is
//     not found;
//   - the bank is down, or the connection has a problem: that is recorded on
//     the link as a read that failed with it records it (newLinkRead), the
//     accounts kept, so that the link's next action fits, and the caller is told
//     the link needs action. A read started after the call that found the link
//     working wins, as any newer read does, and the token is asked for again;
//   - Plaid will not make a token for the account (INVALID_ACCOUNT_ID: it is no
//     longer on the connection, at least under that ID, or it cannot move
//     money), or the connection has no accounts: the link is read at once,
//     whatever its freshness, so that its accounts are the ones the user
//     shares. Everything under "Reading a link" holds of that read. The account
//     is then not found when the read leaves it out, and refused when it is
//     still there, unless the read found a problem, when the link needs action.
//     One Plaid gave another ID, which the read matches by its persistent ID,
//     is asked for again under that one. A read that gets no answer leaves the
//     account's fate unknown, and the call fails;
//   - anything else says nothing about the link or its bank, and changes
//     nothing: not even TRY_LATER, which a read that gets no answer records,
//     since the link may well work. The call fails, and may be tried again.
//
// A token that is made changes nothing either. A link the user linked again
// before the call reached Plaid is gone on with as it now stands, on which the
// account usually has another ID, and is not found. One linked again while the
// call is at Plaid, or after, runs on another connection than the token was
// made on (ProcessorToken.ItemID), which stops working once that connection
// is removed at Plaid: the caller compares the two, as it does whenever it is
// told the link changed.
//
// # Links for other services
//
// Links is how a payout service in the same process uses the banks a user has
// linked, and the Bank server is built on the same Links, so the two read and
// change links the same way (links.go):
//
//   - GetLinks and GetAccount return a user's links and accounts as Flipcash
//     holds them, oldest linked first as ListBankLinks lists them, with no call
//     to Plaid however old they are;
//   - ReadLink reads a link from Plaid at once, whatever its freshness, as
//     under "Reading a link": a link gone at Plaid is removed and not found,
//     and one Plaid gives no answer about is returned as TRY_LATER, with no
//     error;
//   - CreateProcessorToken makes a processor token (see "Making a processor
//     token");
//   - AccountProto, InstitutionProto and LinkIDProto build the messages of this
//     API that a payout service's carries, as the Bank service shows them.
//
// A payout service learns that a link has changed from a LinkObserver, which
// it attaches to Links (SetObserver). It is told of a link created or carried
// over to a new connection, of accounts added, removed or replaced, of a change
// to what the link's next action comes from, of a disconnect announced or
// cleared, and of the link removed, and of nothing else. The Store says which
// of its writes changed a link (BankLink.ChangedFrom), so only the write that
// made a change tells of it, never one that changed nothing, a stale read or a
// retried request. Links wraps the store it is given, so every write of a link
// goes through that one place (observedStore): the RPCs', the webhook
// handler's and Links' own alike. The Worker writes no link, and works on the
// store itself.
//
// The observer is called in the writer's goroutine once the write has
// succeeded, so it only queues work and returns at once: the RPC that made the
// change must not wait on it. It is told at most once of a change, and may miss
// one, as when the process stops right after the write, so a payout service
// also checks the accounts it pays to on a schedule of its own.
//
// # Updating and removing a link
//
// StartBankUpdate creates a link token for the link's connection, and answers
// UPDATE_UNAVAILABLE when Plaid refuses one over the connection itself. A
// refusal over anything else, the setup above all, fails the RPC.
//
// RemoveBankLink disconnects the connection at Plaid first and then removes the
// link, so a failure leaves the link in place to try again. Like
// CompleteBankLink it goes on when the client goes away, once it has found the
// link, but only with the connection the link ran on then: a link running on
// another later was linked again by the user since they left, and stays.
//
// # Disconnecting
//
// A connection an attempt gives up, or a link no longer runs on, is marked as
// being removed in the write that does so (ConnectionRemoving), then removed at
// Plaid, then deleted. Failing to remove it at Plaid fails nothing: it is
// logged, and the connection stays as it is, with its token, due for cleanup.
// The server disconnects a connection only when the store says it is one to
// remove, never because of what Plaid or a client sent.
//
// The Worker cleans up what is left behind (worker.go): those connections, and
// the ones whose CompleteBankLink stopped part-way and did not finish within
// PendingCleanupDelay, however often it was retried. The attempt of the latter
// is given up on, so a retry after that is INVALID_PUBLIC_TOKEN and the user
// links the bank again. Until they are cleaned up Flipcash can still reach
// accounts the user takes to be disconnected. Only a connection that was
// exchanged for and never recorded is out of its reach (see "Linking a bank").
//
// # Failures
//
// Every failure of an RPC is Internal and logged as a warning, whether or not it
// may pass. A caller who stopped waiting gets their context's status instead.
// Links returns its failures for its caller to log, and logs only what it
// learns about a link, and that Plaid gave no answer about one.
//
// # Not built
//
//   - Anything about an account or routing number that changed, which a webhook
//     tells (AUTH DEFAULT_UPDATE). It is logged as a warning, and nothing here
//     uses the numbers. Payouts will have to stop using the old ones.
//   - Rate limiting of the RPCs. IsRateLimited limits only how often banks are
//     linked. A client that keeps listing or getting a link Plaid does not
//     answer about has it read each time.
//   - Removing a user's links when their Flipcash account is deleted.
//   - Paying out to an account, which a payout service is to do with Links.
//
// # Wiring
//
// The parent application creates the two tables (dynamodb.CreateTables), builds
// a plaid.Client for the environment with its Link settings, and a KMS token
// cipher (kms.NewTokenCipher) over a key used for nothing else. It builds one
// Links over the store, the cipher and the client (NewLinks), and registers the
// service with NewServer on those Links and a coinbase.StatusReader over the
// store and client the Kyc server uses. Losing the KMS key, or pointing the
// cipher at another, makes every stored token unreadable: no link could then be
// read, or disconnected.
//
// A payout service is built on the same Links, after them, and attaches itself
// as their LinkObserver with SetObserver before anything is served. It is told
// only of what is changed through those Links, so a process builds no second
// Links over the store, and each server's observer is told of the changes that
// server makes, a webhook's included, and of no other's. The processor
// a payout service names must be enabled for Flipcash's Plaid team, under
// Integrations in Plaid's Dashboard: Plaid refuses it otherwise as a mistake in
// the setup, which fails the call and is never the user's to repair.
//
// It also runs a Worker over the same store, cipher and client, on one server or
// all of them, so that process needs the Plaid credentials and the right to
// decrypt with the KMS key. A minute is often enough for it to look.
//
// Every process that serves or cleans up one set of tables calls Plaid with the
// same client ID and environment, for as long as the tables live. Plaid does not
// document what it answers about a token of another client's, and should that be
// that the Item is gone, the server and the Worker would take the bank for
// disconnected and forget a connection that still works.
//
// It mounts WebhookHandler at a public https address, and sets that address
// as plaid.LinkConfig.Webhook before any bank is linked: a connection keeps the
// address it was linked with, none for one linked without, and nothing here
// changes it later. Its path has a long random part, kept out of this
// repository. The signature is what keeps strangers from having anything done,
// but only Plaid knows a path like that, which keeps them from using up what
// verifying a webhook takes. Nothing in front of the handler may change the
// body, whose hash is what Plaid signs, or log it. The HTTP server has timeouts
// of its own, as any public one, since the handler is not called before the
// headers are read.
//
// Plaid must give created_at on /item/get, by which connections are ordered. It
// does in the Sandbox, but its docs say it leaves it out for an API client not
// enabled for the consented_use_cases and consented_data_scopes fields. A
// warning is logged for every bank linked without it.
//
// It must run no interceptor over this service that logs requests or responses:
// a CompleteBankLinkRequest carries a public token, and the answers to
// StartBankLink and StartBankUpdate link tokens. OCP's validation interceptor,
// which the handlers rely on to have refused a request that breaks the proto's
// rules, logs the rule broken and never a value, and OCP's signature verifier
// logs nothing of a request it refuses (see package kyc/coinbase, which relies
// on the same).
package plaid

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	kyccoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/kyc/coinbase/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/auth"
	"github.com/code-payments/flipcash2-server/kyc/coinbase"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
)

const (
	// detachedTimeout bounds work that goes on when the client goes away.
	detachedTimeout = 60 * time.Second

	// maxTries bounds how many times a call starts over because what it works
	// on was changed under it, which takes the user doing two things at once.
	maxTries = 5
)

// Server serves the Bank service. See the package comment.
//
// It reads and writes links through Links, and keeps to itself only what is
// the RPCs' and its webhook handler's: who the caller is and may do, and what
// they are answered.
type Server struct {
	log *zap.Logger

	authz    auth.Authorizer
	accounts account.Store
	kyc      *coinbase.StatusReader

	links *Links
	// store, tokens, plaidAPI and now are links', the store observed, so that
	// every write of a link is told (see LinkObserver).
	store    Store
	tokens   TokenCipher
	plaidAPI plaid.API
	now      func() time.Time

	webhooks *plaid.WebhookVerifier

	bankplaidpb.UnimplementedBankServer
}

// NewServer returns a Bank server on links. See "Wiring" in the package
// comment.
func NewServer(
	log *zap.Logger,
	authz auth.Authorizer,
	accounts account.Store,
	kyc *coinbase.StatusReader,
	links *Links,
) *Server {
	return &Server{
		log:      log,
		authz:    authz,
		accounts: accounts,
		kyc:      kyc,
		links:    links,
		store:    links.store,
		tokens:   links.tokens,
		plaidAPI: links.plaidAPI,
		now:      links.now,
		webhooks: plaid.NewWebhookVerifier(log, links.plaidAPI, links.now),
	}
}

// StartBankLink returns a link token for linking a new bank.
func (s *Server) StartBankLink(ctx context.Context, req *bankplaidpb.StartBankLinkRequest) (*bankplaidpb.StartBankLinkResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	log := s.requestLog(userID)

	refusal, err := s.refusalToLink(ctx, userID)
	if err != nil {
		return nil, s.failed(ctx, log, "start linking bank", err)
	}
	switch refusal {
	case AnswerDenied:
		return &bankplaidpb.StartBankLinkResponse{Result: bankplaidpb.StartBankLinkResponse_DENIED}, nil
	case AnswerKYCRequired:
		return &bankplaidpb.StartBankLinkResponse{Result: bankplaidpb.StartBankLinkResponse_KYC_REQUIRED}, nil
	}

	usage, err := s.store.GetUsage(ctx, userID)
	if err != nil {
		return nil, s.failed(ctx, log, "start linking bank", fmt.Errorf("getting usage: %w", err))
	}
	switch {
	case usage.AtLimit():
		return &bankplaidpb.StartBankLinkResponse{Result: bankplaidpb.StartBankLinkResponse_LIMIT_REACHED}, nil
	case usage.IsRateLimited(s.now()):
		return &bankplaidpb.StartBankLinkResponse{Result: bankplaidpb.StartBankLinkResponse_RATE_LIMITED}, nil
	}

	token, err := s.plaidAPI.CreateLinkToken(ctx, model.UserIDString(userID), linkPlatform(req.Platform))
	if err != nil {
		return nil, s.failed(ctx, log, "start linking bank", fmt.Errorf("creating link token: %w", err))
	}
	return &bankplaidpb.StartBankLinkResponse{LinkToken: token.Token}, nil
}

// ListBankLinks lists the caller's links, reading from Plaid the ones it has
// not heard about lately (see needsRead).
func (s *Server) ListBankLinks(ctx context.Context, req *bankplaidpb.ListBankLinksRequest) (*bankplaidpb.ListBankLinksResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	log := s.requestLog(userID)

	links, err := s.store.GetLinks(ctx, userID)
	if err != nil {
		return nil, s.failed(ctx, log, "list bank links", err)
	}
	now := s.now()
	links, err = s.links.readLinks(ctx, log, links, func(l *BankLink) bool { return needsRead(l, now) })
	if err != nil {
		return nil, s.failed(ctx, log, "list bank links", err)
	}

	now = s.now()
	resp := &bankplaidpb.ListBankLinksResponse{}
	for _, link := range links {
		resp.BankLinks = append(resp.BankLinks, link.toProto(now))
	}
	return resp, nil
}

// GetBankLink gets one of the caller's links as ListBankLinks lists it,
// reading it from Plaid first when ListBankLinks would (see needsRead).
func (s *Server) GetBankLink(ctx context.Context, req *bankplaidpb.GetBankLinkRequest) (*bankplaidpb.GetBankLinkResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	linkID := LinkID(req.BankLinkId.Value)
	readLog := s.requestLog(userID) // the read names the link itself
	log := readLog.With(zap.Stringer("bank_link_id", linkID))

	link, err := s.links.getLink(ctx, readLog, userID, linkID, func(l *BankLink) bool { return needsRead(l, s.now()) })
	if errors.Is(err, ErrLinkNotFound) {
		// None, gone at Plaid, or removed by the user meanwhile.
		return &bankplaidpb.GetBankLinkResponse{Result: bankplaidpb.GetBankLinkResponse_NOT_FOUND}, nil
	} else if err != nil {
		return nil, s.failed(ctx, log, "get bank link", err)
	}
	return &bankplaidpb.GetBankLinkResponse{BankLink: link.toProto(s.now())}, nil
}

// StartBankUpdate returns a link token for updating one of the caller's links.
func (s *Server) StartBankUpdate(ctx context.Context, req *bankplaidpb.StartBankUpdateRequest) (*bankplaidpb.StartBankUpdateResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	linkID := LinkID(req.BankLinkId.Value)
	log := s.requestLog(userID).With(zap.Stringer("bank_link_id", linkID))

	if allowed, err := s.staffOnly(ctx, userID); err != nil {
		return nil, s.failed(ctx, log, "start updating bank link", err)
	} else if !allowed {
		return &bankplaidpb.StartBankUpdateResponse{Result: bankplaidpb.StartBankUpdateResponse_DENIED}, nil
	}

	var token *plaid.LinkToken
	link, err := s.store.GetLink(ctx, userID, linkID)
	if err == nil {
		token, err = onLink(ctx, s.links, link, func(link *BankLink) (*plaid.LinkToken, error) {
			connection, err := s.links.linkedConnection(ctx, link)
			if err != nil {
				return nil, err
			}
			accessToken, err := s.tokens.Decrypt(ctx, connection.Owner(), connection.AccessToken)
			if err != nil {
				return nil, err
			}
			token, err := s.plaidAPI.CreateUpdateLinkToken(ctx, model.UserIDString(userID), accessToken, linkPlatform(req.Platform))
			if findingOf(err) == findingGone {
				return nil, s.links.removeGoneLink(ctx, link)
			}
			return token, err
		})
	}
	switch {
	case err == nil:
		return &bankplaidpb.StartBankUpdateResponse{LinkToken: token.Token}, nil
	case errors.Is(err, ErrLinkNotFound):
		return &bankplaidpb.StartBankUpdateResponse{Result: bankplaidpb.StartBankUpdateResponse_NOT_FOUND}, nil
	}
	switch findingOf(err) {
	case findingProblem, findingNoAccounts:
		log.Info("Plaid will not open an update for a bank link", zap.Error(err))
		return &bankplaidpb.StartBankUpdateResponse{Result: bankplaidpb.StartBankUpdateResponse_UPDATE_UNAVAILABLE}, nil
	}
	return nil, s.failed(ctx, log, "start updating bank link", err)
}

// CompleteBankUpdate brings one of the caller's links in line with what the
// user shares at Plaid after an update.
//
// A disconnect Plaid announced for the link is taken to be dealt with by the
// update, since nothing Plaid says of the link afterwards tells. It is cleared
// before the read, and whatever comes of the read.
func (s *Server) CompleteBankUpdate(ctx context.Context, req *bankplaidpb.CompleteBankUpdateRequest) (*bankplaidpb.CompleteBankUpdateResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	linkID := LinkID(req.BankLinkId.Value)
	log := s.requestLog(userID).With(zap.Stringer("bank_link_id", linkID))

	var reading linkReading
	link, err := s.store.GetLink(ctx, userID, linkID)
	if err == nil && link.DisconnectsAt != nil {
		link, _, err = s.store.ClearDisconnect(ctx, userID, linkID, link.ItemID)
	}
	if err == nil {
		reading, err = s.links.readLink(ctx, link)
	}
	if err == nil {
		err = reading.noAnswer
	}
	if errors.Is(err, ErrLinkNotFound) {
		return &bankplaidpb.CompleteBankUpdateResponse{Result: bankplaidpb.CompleteBankUpdateResponse_NOT_FOUND}, nil
	} else if err != nil {
		return nil, s.failed(ctx, log, "read bank link after an update", err)
	}
	return &bankplaidpb.CompleteBankUpdateResponse{BankLink: reading.link.toProto(s.now())}, nil
}

// RemoveBankLink disconnects one of the caller's banks and removes its link.
func (s *Server) RemoveBankLink(ctx context.Context, req *bankplaidpb.RemoveBankLinkRequest) (*bankplaidpb.RemoveBankLinkResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	linkID := LinkID(req.BankLinkId.Value)
	log := s.requestLog(userID).With(zap.Stringer("bank_link_id", linkID))

	work, cancel := detached(ctx)
	defer cancel()

	link, err := s.store.GetLink(work, userID, linkID)
	if err == nil {
		// A caller gone by now may have linked the bank again already, and link
		// be what they want to keep. Nothing is done yet, so nothing is.
		err = ctx.Err()
	}
	if err == nil {
		asked := link.ItemID
		_, err = onLink(work, s.links, link, func(link *BankLink) (struct{}, error) {
			if link.ItemID != asked && ctx.Err() != nil {
				// They left, and the bank has been linked again since: that is
				// what they want now.
				return struct{}{}, ctx.Err()
			}
			connection, err := s.links.linkedConnection(work, link)
			if err != nil {
				return struct{}{}, err
			}
			if err := removeAtPlaid(work, s.tokens, s.plaidAPI, connection); err != nil {
				return struct{}{}, err
			}
			if _, err := s.store.RemoveLink(work, userID, linkID, link.ItemID); err != nil {
				return struct{}{}, fmt.Errorf("removing bank link: %w", err)
			}
			return struct{}{}, nil
		})
	}
	if err != nil && !errors.Is(err, ErrLinkNotFound) {
		return nil, s.failed(ctx, log, "remove bank link", err)
	}
	return &bankplaidpb.RemoveBankLinkResponse{}, nil
}

// requestLog is the logger for one request.
func (s *Server) requestLog(userID *commonpb.UserId) *zap.Logger {
	return s.log.With(zap.String("user_id", model.UserIDString(userID)))
}

// refusalToLink is the answer to a user who may not link a new bank, and
// AnswerNone to one who may (see "Who may link a bank" in the package
// comment).
func (s *Server) refusalToLink(ctx context.Context, userID *commonpb.UserId) (Answer, error) {
	if allowed, err := s.staffOnly(ctx, userID); err != nil {
		return AnswerNone, err
	} else if !allowed {
		return AnswerDenied, nil
	}

	kycStatus, err := s.kyc.GetStatus(ctx, userID, kyccoinbasepb.Product_PRODUCT_OFFRAMP)
	if err != nil {
		return AnswerNone, fmt.Errorf("getting kyc status: %w", err)
	}
	switch kycStatus {
	case kyccoinbasepb.KycState_VERIFIED:
		return AnswerNone, nil
	case kyccoinbasepb.KycState_BLOCKED:
		return AnswerDenied, nil
	}
	return AnswerKYCRequired, nil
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
// One that work detached from the caller met is, and so is every deadline that
// passed: the caller's and the work's own read the same, and the error may be
// the only trace of a connection (see claimConnection). Every error that
// reaches here is safe to log (see plaid.Error and coinbase.StatusReader).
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

// detached returns a context for work that goes on when ctx's caller goes
// away, for up to detachedTimeout.
func detached(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), detachedTimeout)
}

// linkPlatform is the platform as the Plaid client knows it. The request's
// validation leaves only the two.
func linkPlatform(platform commonpb.Platform) plaid.Platform {
	if platform == commonpb.Platform_APPLE {
		return plaid.PlatformIOS
	}
	return plaid.PlatformAndroid
}
