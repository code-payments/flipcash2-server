package coinbase

import (
	"context"
	"errors"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"
)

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
