package twilio

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twilio/twilio-go"
	"github.com/twilio/twilio-go/client"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	phonepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/phone/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/account/memory"
	"github.com/code-payments/flipcash2-server/auth"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/phone"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestSendVerificationCodeGeoPermissions(t *testing.T) {
	ctx := t.Context()
	log := zap.NewNop()
	accounts := memory.NewInMemory()
	key := model.MustGenerateKeyPair()
	userID, err := accounts.Bind(ctx, model.MustGenerateUserID(), key.Proto())
	require.NoError(t, err)
	require.NoError(t, accounts.SetRegistrationFlag(ctx, userID, true))
	authz := account.NewAuthorizer(log, accounts, auth.NewKeyPairAuthenticator(log))

	const number = "+12025550123"
	for _, tc := range []struct {
		name                string
		httpStatus, apiCode int
		result              phonepb.SendVerificationCodeResponse_Result
		rpcCode             codes.Code
	}{
		{"geo permissions", 403, 60605, phonepb.SendVerificationCodeResponse_DENIED, codes.OK},
		{"unrelated forbidden", 403, 20003, 0, codes.Internal},
		{"max send attempts", 429, 60203, phonepb.SendVerificationCodeResponse_RATE_LIMITED, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls = append(calls, req.Method+" "+req.URL.Path)
				if req.Method == http.MethodGet {
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`{"carrier":{"type":"mobile"}}`))}, nil
				}
				body := fmt.Sprintf(`{"status":%d,"code":%d,"message":"test error"}`, tc.httpStatus, tc.apiCode)
				return &http.Response{StatusCode: tc.httpStatus, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			v := &verifier{
				serviceSid: "test",
				client: twilio.NewRestClientWithParams(twilio.ClientParams{Client: &client.Client{
					Credentials: client.NewCredentials("test", "test"),
					HTTPClient:  &http.Client{Transport: transport},
				}}),
			}
			server := phone.NewServer(log, authz, accounts, nil, nil, v, nil, nil)
			req := &phonepb.SendVerificationCodeRequest{PhoneNumber: &commonpb.PhoneNumber{Value: number}}
			require.NoError(t, key.Auth(req, &req.Auth))
			resp, err := server.SendVerificationCode(ctx, req)
			require.Equal(t, []string{"GET /v1/PhoneNumbers/" + number, "POST /v2/Services/test/Verifications"}, calls)
			if tc.rpcCode != codes.OK {
				require.Equal(t, tc.rpcCode, status.Code(err))
				require.Nil(t, resp)
				return
			}
			require.NoError(t, err, "expected %s", tc.result)
			require.NotNil(t, resp)
			require.Equal(t, tc.result, resp.Result)
		})
	}
}
