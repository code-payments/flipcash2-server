package coinbase

import (
	"context"
	"errors"
	"fmt"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"

	ocp_client "github.com/code-payments/ocp-server/grpc/client"
)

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
