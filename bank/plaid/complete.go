package plaid

import (
	"context"
	"errors"
	"fmt"

	"go.uber.org/zap"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"

	"github.com/code-payments/flipcash2-server/plaid"
)

// errStartOver is an attempt that got further by another request than the one
// in hand knew, to be gone on with from how it stands now.
var errStartOver = errors.New("bank link attempt got further meanwhile")

// errRateLimited is a public token not exchanged, since the user has linked
// banks as often as allowed.
var errRateLimited = errors.New("linked banks too often")

// CompleteBankLink links the bank the caller picked in Link. See "Linking a
// bank" in the package comment.
func (s *Server) CompleteBankLink(ctx context.Context, req *bankplaidpb.CompleteBankLinkRequest) (*bankplaidpb.CompleteBankLinkResponse, error) {
	userID, err := s.authz.Authorize(ctx, req, &req.Auth)
	if err != nil {
		return nil, err
	}
	key := IdempotencyKey(req.IdempotencyKey.Value)
	log := s.requestLog(userID).With(zap.Stringer("idempotency_key", key))

	for range maxTries {
		attempt, err := s.store.GetAttempt(ctx, userID, key)
		if errors.Is(err, ErrAttemptNotFound) {
			attempt, err = &Attempt{UserID: userID, Key: key}, nil
		}
		if err != nil {
			return nil, s.failed(ctx, log, "link bank", fmt.Errorf("getting attempt: %w", err))
		}

		var resp *bankplaidpb.CompleteBankLinkResponse
		if attempt.Answer != AnswerNone {
			resp, err = s.answerAttempt(ctx, attempt)
		} else {
			resp, err = s.finishAttempt(ctx, log, attempt, req.PublicToken)
		}
		switch {
		case errors.Is(err, errStartOver):
			continue
		case err != nil:
			return nil, s.failed(ctx, log, "link bank", err)
		}
		return resp, nil
	}
	return nil, s.failed(ctx, log, "link bank", errStartOver)
}

// answerAttempt is the answer to an attempt that has been given one, whichever
// request it was given to. A link is returned as it is now, and is
// INVALID_PUBLIC_TOKEN once it is no more.
func (s *Server) answerAttempt(ctx context.Context, attempt *Attempt) (*bankplaidpb.CompleteBankLinkResponse, error) {
	if attempt.Answer == AnswerOK {
		link, err := s.store.GetLink(ctx, attempt.UserID, attempt.LinkID)
		if errors.Is(err, ErrLinkNotFound) {
			return &bankplaidpb.CompleteBankLinkResponse{Result: bankplaidpb.CompleteBankLinkResponse_INVALID_PUBLIC_TOKEN}, nil
		} else if err != nil {
			return nil, fmt.Errorf("getting bank link: %w", err)
		}
		return &bankplaidpb.CompleteBankLinkResponse{BankLink: link.toProto(s.now())}, nil
	}

	results := map[Answer]bankplaidpb.CompleteBankLinkResponse_Result{
		AnswerDenied:             bankplaidpb.CompleteBankLinkResponse_DENIED,
		AnswerKYCRequired:        bankplaidpb.CompleteBankLinkResponse_KYC_REQUIRED,
		AnswerLimitReached:       bankplaidpb.CompleteBankLinkResponse_LIMIT_REACHED,
		AnswerInvalidPublicToken: bankplaidpb.CompleteBankLinkResponse_INVALID_PUBLIC_TOKEN,
		AnswerNoEligibleAccounts: bankplaidpb.CompleteBankLinkResponse_NO_ELIGIBLE_ACCOUNTS,
		AnswerRateLimited:        bankplaidpb.CompleteBankLinkResponse_RATE_LIMITED,
	}
	result, ok := results[attempt.Answer]
	if !ok {
		return nil, fmt.Errorf("attempt has an answer with no result: %q", attempt.Answer)
	}
	return &bankplaidpb.CompleteBankLinkResponse{Result: result}, nil
}

// finishAttempt goes on with an attempt that has no answer yet, from where it
// stopped, until it has one. It is errStartOver when another request got it
// further meanwhile.
//
// After an error the attempt still has no answer, and a retry resumes it. One
// before ClaimConnection has recorded nothing, and leaves the connection as it
// is at Plaid: the retry exchanges the public token again, for the same
// connection, and nothing here can yet tell it from one a link runs on.
func (s *Server) finishAttempt(ctx context.Context, log *zap.Logger, attempt *Attempt, publicToken string) (*bankplaidpb.CompleteBankLinkResponse, error) {
	refusal, err := s.refusalToLink(ctx, attempt.UserID)
	if err != nil {
		return nil, err
	}

	// From here on the attempt is taken as far as it goes whether or not the
	// client waits for it: what it leaves half done only a retry finishes.
	ctx, cancel := detached(ctx)
	defer cancel()

	if refusal != AnswerNone {
		return s.refuseAttempt(ctx, log, attempt, refusal)
	}

	var connection *Connection
	if attempt.ItemID == "" {
		connection, err = s.claimConnection(ctx, log, attempt, publicToken)
	} else {
		connection, err = s.store.GetConnection(ctx, attempt.ItemID)
	}
	switch {
	case plaid.IsInvalidPublicToken(err), errors.Is(err, ErrConnectionClaimed), errors.Is(err, errRateLimited):
		// Whoever claimed the connection keeps it: a link may run on it. That
		// may be this attempt, by a request that got there while the public
		// token still worked, or whose claim is what used up the rate limit,
		// and refusing would give up what it claimed. One that claims only
		// after this look still loses it: both requests are then refused
		// alike, and the user links the bank again.
		answer := AnswerInvalidPublicToken
		if errors.Is(err, errRateLimited) {
			answer = AnswerRateLimited
		}
		latest, lookErr := s.store.GetAttempt(ctx, attempt.UserID, attempt.Key)
		switch {
		case lookErr == nil && latest.ItemID != "":
			return nil, errStartOver
		case lookErr != nil && !errors.Is(lookErr, ErrAttemptNotFound):
			return nil, fmt.Errorf("getting attempt again: %w", lookErr)
		}
		return s.refuseAttempt(ctx, log, attempt, answer)
	case errors.Is(err, ErrConnectionNotFound):
		return nil, errStartOver
	case err != nil:
		return nil, fmt.Errorf("getting bank connection: %w", err)
	case connection.State != ConnectionPending:
		return nil, errStartOver
	}

	// The token is decrypted even just after it was encrypted, so a bank is
	// never linked with one that cannot be read back.
	accessToken, err := s.tokens.Decrypt(ctx, connection.Owner(), connection.AccessToken)
	if err != nil {
		return nil, err
	}
	readAt := s.now()
	read, err := s.plaidAPI.GetAccounts(ctx, accessToken)
	if err != nil {
		return s.connectionNotRead(ctx, log, attempt, fmt.Errorf("reading accounts: %w", err))
	}

	item := &read.Item
	accounts := linkableAccounts(read.Accounts)
	if len(accounts) == 0 || item.InstitutionID == "" || !isVerifiedBySignIn(item) {
		return s.refuseNoEligibleAccounts(ctx, log, attempt, item.InstitutionID)
	}
	if item.AuthMethod == "" {
		log.Warn("Plaid gave no auth method for a new bank connection; taking its accounts as verified by sign-in", zap.String("item_id", item.ItemID))
	}
	institution, err := s.plaidAPI.GetInstitution(ctx, item.InstitutionID)
	if errors.Is(err, plaid.ErrNotUSInstitution) {
		return s.refuseNoEligibleAccounts(ctx, log, attempt, item.InstitutionID)
	} else if err != nil {
		return nil, fmt.Errorf("getting institution: %w", err)
	}
	// The read of the accounts does not say when the connection was made.
	made, err := s.plaidAPI.GetItem(ctx, accessToken)
	if err != nil {
		return s.connectionNotRead(ctx, log, attempt, fmt.Errorf("reading item: %w", err))
	}
	if made.CreatedAt == nil {
		log.Warn("Plaid did not say when a new bank connection was made; going by when it was claimed", zap.String("item_id", item.ItemID))
	}

	completed, err := s.store.CompleteLink(ctx, &LinkCompletion{
		UserID:           attempt.UserID,
		Attempt:          attempt.Key,
		InstitutionID:    item.InstitutionID,
		InstitutionName:  institutionName(institution, item),
		Accounts:         accounts,
		ConsentExpiresAt: item.ConsentExpirationTime,
		ItemCreatedAt:    made.CreatedAt,
		ReadAt:           readAt,
	}, s.now())
	switch {
	case errors.Is(err, ErrLimitReached):
		return s.refuseAttempt(ctx, log, attempt, AnswerLimitReached)
	case errors.Is(err, ErrSuperseded):
		return s.refuseAttempt(ctx, log, attempt, AnswerInvalidPublicToken)
	case errors.Is(err, ErrAttemptAnswered), errors.Is(err, ErrAttemptNotFound):
		return nil, errStartOver
	case err != nil:
		return nil, fmt.Errorf("completing bank link: %w", err)
	}
	s.disconnect(ctx, log, completed.Replaced)
	return &bankplaidpb.CompleteBankLinkResponse{BankLink: completed.Link.toProto(s.now())}, nil
}

// connectionNotRead goes on with an attempt whose connection could not be read
// at Plaid: it refuses the attempt when err says something of the connection,
// and otherwise returns err, for a retry to read it again.
func (s *Server) connectionNotRead(ctx context.Context, log *zap.Logger, attempt *Attempt, err error) (*bankplaidpb.CompleteBankLinkResponse, error) {
	switch findingOf(err) {
	case findingGone, findingProblem:
		// Only a link can be repaired, and there is none.
		return s.refuseAttempt(ctx, log, attempt, AnswerInvalidPublicToken)
	case findingNoAccounts:
		return s.refuseNoEligibleAccounts(ctx, log, attempt, "")
	}
	return nil, err
}

// claimConnection exchanges the public token for a connection and claims it
// for the attempt. It is errRateLimited, with nothing exchanged, when the user
// has linked banks as often as allowed, and errStartOver when the attempt has
// been answered, or has claimed another connection, in the meantime.
func (s *Server) claimConnection(ctx context.Context, log *zap.Logger, attempt *Attempt, publicToken string) (*Connection, error) {
	// Plaid charges for a connection once its public token is exchanged.
	usage, err := s.store.GetUsage(ctx, attempt.UserID)
	if err != nil {
		return nil, fmt.Errorf("getting usage: %w", err)
	}
	if usage.IsRateLimited(s.now()) {
		return nil, errRateLimited
	}

	exchange, err := s.plaidAPI.ExchangePublicToken(ctx, publicToken)
	if err != nil {
		return nil, fmt.Errorf("exchanging public token: %w", err)
	}
	// Until the claim, an error is the only trace of the connection.
	claim := &ConnectionClaim{UserID: attempt.UserID, Attempt: attempt.Key, ItemID: exchange.ItemID}
	claim.AccessToken, err = s.tokens.Encrypt(ctx, TokenOwner{UserID: claim.UserID, ItemID: claim.ItemID}, exchange.AccessToken)
	if err != nil {
		return nil, fmt.Errorf("item %s: %w", claim.ItemID, err)
	}
	connection, err := s.store.ClaimConnection(ctx, claim, s.now())
	if errors.Is(err, ErrAttemptConflict) {
		// The store has recorded it as one to remove.
		s.disconnect(ctx, log, &Connection{ItemID: claim.ItemID, UserID: claim.UserID, AccessToken: claim.AccessToken, State: ConnectionRemoving})
		return nil, errStartOver
	} else if err != nil {
		return nil, fmt.Errorf("item %s: %w", claim.ItemID, err)
	}
	return connection, nil
}

// refuseAttempt answers an attempt with a refusal, gives up the connection it
// had claimed, if any, and returns the answer the attempt has: another one
// when another request answered it first.
func (s *Server) refuseAttempt(ctx context.Context, log *zap.Logger, attempt *Attempt, answer Answer) (*bankplaidpb.CompleteBankLinkResponse, error) {
	refused, err := s.store.RefuseAttempt(ctx, attempt.UserID, attempt.Key, answer, s.now())
	if err != nil {
		return nil, fmt.Errorf("refusing attempt: %w", err)
	}
	s.disconnect(ctx, log, refused.Removing)
	return s.answerAttempt(ctx, refused.Attempt)
}

// refuseNoEligibleAccounts is refuseAttempt with AnswerNoEligibleAccounts.
// Linking a bank again breaks the link there at some banks, so the one the
// user has at this bank is then read again, for its next action to show that.
// Whether that works changes nothing about the answer. institutionID is empty
// when Plaid did not say which bank it is, and all of the user's links are
// read then.
func (s *Server) refuseNoEligibleAccounts(ctx context.Context, log *zap.Logger, attempt *Attempt, institutionID string) (*bankplaidpb.CompleteBankLinkResponse, error) {
	resp, err := s.refuseAttempt(ctx, log, attempt, AnswerNoEligibleAccounts)
	if err != nil || resp.Result != bankplaidpb.CompleteBankLinkResponse_NO_ELIGIBLE_ACCOUNTS {
		return resp, err
	}

	links, err := s.store.GetLinks(ctx, attempt.UserID)
	if err == nil {
		_, err = s.links.readLinks(ctx, log, links, func(l *BankLink) bool {
			return institutionID == "" || l.InstitutionID == institutionID
		})
	}
	if err != nil {
		log.Warn("Failed to read a bank link again after its bank was linked to no effect", zap.Error(err))
	}
	return resp, nil
}

// disconnect removes a connection nothing uses any more at Plaid, and then
// here. It takes only one the store has marked as being removed, which the
// store says by returning it as that or with ErrAttemptConflict, and does
// nothing for nil.
//
// It fails nothing: one it could not remove keeps that mark, and its access
// token, for the Worker.
func (s *Server) disconnect(ctx context.Context, log *zap.Logger, connection *Connection) {
	if connection == nil || connection.State != ConnectionRemoving {
		return
	}
	log = log.With(zap.String("item_id", connection.ItemID))
	if err := removeAtPlaid(ctx, s.tokens, s.plaidAPI, connection); err != nil {
		log.Warn("Failed to disconnect a bank connection at plaid; it is left to be cleaned up", zap.Error(err))
		return
	}
	if err := s.store.DeleteConnection(ctx, connection.ItemID); err != nil {
		log.Warn("Failed to delete a bank connection gone at plaid; it is left to be cleaned up", zap.Error(err))
	}
}

// removeAtPlaid removes a connection at Plaid. One already gone there is
// removed.
func removeAtPlaid(ctx context.Context, tokens TokenCipher, plaidAPI plaid.API, connection *Connection) error {
	accessToken, err := tokens.Decrypt(ctx, connection.Owner(), connection.AccessToken)
	if err != nil {
		return err
	}
	if err := plaidAPI.RemoveItem(ctx, accessToken); err != nil && !plaid.IsItemNotFound(err) {
		return fmt.Errorf("removing bank connection at plaid: %w", err)
	}
	return nil
}
