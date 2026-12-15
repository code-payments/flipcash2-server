package twilio

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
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

const (
	recipient        = "+12025550123"
	servicePath      = "/v2/Services/test/"
	verificationPath = servicePath + "Verifications/VE123"
)

var errTransport = errors.New("offline transport failure")

// A zero reply simulates a transport failure before any HTTP response.
type reply struct {
	status int
	body   string
}

func providerError(status, code int, message string) reply {
	return reply{status, fmt.Sprintf(`{"status":%d,"code":%d,"message":%q}`, status, code, message)}
}

type exchange struct {
	method, path string
	params       url.Values
	response     reply
}

func testVerifier(t *testing.T, calls ...exchange) *verifier {
	t.Helper()
	t.Cleanup(func() { require.Empty(t, calls, "missing Twilio requests") })
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.NotEmpty(t, calls, "unexpected %s %s", req.Method, req.URL.Path)
		want := calls[0]
		calls = calls[1:]
		require.Equal(t, want.method, req.Method)
		require.Equal(t, want.path, req.URL.Path)
		require.NoError(t, req.ParseForm())
		if req.Method == http.MethodPost {
			require.Empty(t, req.URL.RawQuery)
			require.Equal(t, want.params, req.PostForm)
		} else {
			require.Empty(t, req.PostForm)
			require.Equal(t, want.params, req.URL.Query())
		}
		if want.response.status == 0 {
			return nil, errTransport
		}
		return &http.Response{StatusCode: want.response.status, Body: io.NopCloser(strings.NewReader(want.response.body))}, nil
	})
	v := NewVerifier("account", "test", "token").(*verifier)
	v.client.Client.(*client.Client).HTTPClient = &http.Client{Transport: transport}
	return v
}

var (
	errProvider            = errors.New("expect original Twilio error")
	errMissingSID          = errors.New("sid not provided")
	errMissingCheckStatus  = errors.New("status not provided")
	errMissingActiveStatus = errors.New("status is not provided")
)

func requireResult(t *testing.T, response reply, err, expected error) {
	t.Helper()
	switch expected {
	case errMissingSID, errMissingCheckStatus, errMissingActiveStatus:
		require.EqualError(t, err, expected.Error())
	case errProvider:
		var got *client.TwilioRestError
		require.ErrorAs(t, err, &got)
		var want client.TwilioRestError
		require.NoError(t, json.Unmarshal([]byte(response.body), &want))
		require.Equal(t, want, *got)
	default:
		require.ErrorIs(t, err, expected)
	}
}

func TestCheck(t *testing.T) {
	for _, code := range []string{"123", "12345678901", "123a"} {
		t.Run("invalid "+code, func(t *testing.T) {
			require.ErrorIs(t, testVerifier(t).Check(t.Context(), recipient, code), phone.ErrInvalidVerificationCode)
		})
	}
	for _, tc := range []struct {
		name     string
		response reply
		want     error
	}{
		{"approved", reply{200, `{"status":"ApPrOvEd"}`}, nil},
		{"canceled", reply{200, `{"status":"CANCELED"}`}, phone.ErrNoVerification},
		{"pending", reply{200, `{"status":"pending"}`}, phone.ErrInvalidVerificationCode},
		{"unknown", reply{200, `{"status":"expired"}`}, phone.ErrInvalidVerificationCode},
		{"not found", providerError(404, 20404, "missing"), phone.ErrNoVerification},
		{"attempts exhausted", providerError(429, 60202, "too many checks"), phone.ErrNoVerification},
		{"send limit", providerError(429, 60203, "too many sends"), errProvider},
		{"wrong status", providerError(400, 60202, "bad request"), errProvider},
		{"transport", reply{}, errTransport},
		{"missing status", reply{200, `{}`}, errMissingCheckStatus},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := testVerifier(t, exchange{"POST", servicePath + "VerificationCheck", url.Values{"To": {recipient}, "Code": {"012345"}}, tc.response})
			err := v.Check(t.Context(), recipient, "012345")
			requireResult(t, tc.response, err, tc.want)
		})
	}
}

func TestCancel(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response reply
		want     error
	}{
		{"canceled", reply{200, `{"status":"canceled"}`}, nil},
		{"already gone", providerError(404, 20404, "missing"), nil},
		{"forbidden", providerError(403, 20003, "forbidden"), errProvider},
		{"transport", reply{}, errTransport},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := testVerifier(t, exchange{"POST", verificationPath, url.Values{"Status": {"canceled"}}, tc.response})
			err := v.Cancel(t.Context(), "VE123")
			requireResult(t, tc.response, err, tc.want)
		})
	}
}

func TestIsVerificationActive(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response reply
		active   bool
		want     error
	}{
		{"pending", reply{200, `{"status":"pending"}`}, true, nil},
		{"approved", reply{200, `{"status":"approved"}`}, false, nil},
		{"canceled", reply{200, `{"status":"canceled"}`}, false, nil},
		{"unknown", reply{200, `{"status":"expired"}`}, false, nil},
		{"missing status", reply{200, `{}`}, false, errMissingActiveStatus},
		{"not found", providerError(404, 20404, "missing"), false, nil},
		{"forbidden", providerError(403, 20003, "forbidden"), false, errProvider},
		{"transport", reply{}, false, errTransport},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := testVerifier(t, exchange{"GET", verificationPath, url.Values{}, tc.response})
			active, err := v.IsVerificationActive(t.Context(), "VE123")
			require.Equal(t, tc.active, active)
			requireResult(t, tc.response, err, tc.want)
		})
	}
}

func lookup(response reply) exchange {
	return exchange{"GET", "/v1/PhoneNumbers/" + recipient, url.Values{"Type": {"carrier"}}, response}
}

func sms(response reply) exchange {
	return exchange{"POST", servicePath + "Verifications", url.Values{"To": {recipient}, "Channel": {"sms"}}, response}
}

func TestPhoneNumberValidation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response reply
		sendErr  error
	}{
		{"mobile", reply{200, `{"carrier":{"type":"mobile"}}`}, nil},
		{"VoIP", reply{200, `{"carrier":{"type":"voip"}}`}, nil},
		{"unknown", reply{200, `{"carrier":{"type":"other"}}`}, nil},
		{"absent", reply{200, `{}`}, nil},
		{"malformed", reply{200, `{"carrier":"unknown"}`}, nil},
		{"landline", reply{200, `{"carrier":{"type":"landline"}}`}, phone.ErrUnsupportedPhoneType},
		{"not found", providerError(404, 20404, "missing"), phone.ErrInvalidNumber},
		{"provider", providerError(429, 60203, "lookup failed"), errProvider},
		{"transport", reply{}, errTransport},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := testVerifier(t, lookup(tc.response))
			valid, err := v.IsValidPhoneNumber(t.Context(), recipient)
			require.Equal(t, tc.sendErr == nil, valid)
			switch tc.sendErr {
			case phone.ErrUnsupportedPhoneType, phone.ErrInvalidNumber:
				require.NoError(t, err)
			default:
				requireResult(t, tc.response, err, tc.sendErr)
			}

			calls := []exchange{lookup(tc.response)}
			if valid {
				calls = append(calls, sms(reply{201, `{"sid":"VE123"}`}))
			}
			sid, metadata, err := testVerifier(t, calls...).SendCode(t.Context(), recipient, nil)
			requireResult(t, tc.response, err, tc.sendErr)
			if valid {
				require.Equal(t, "VE123", sid)
				require.Equal(t, &phone.Metadata{PhoneNumber: recipient}, metadata)
			} else {
				require.Empty(t, sid)
				require.Nil(t, metadata)
			}
		})
	}
}

func TestInvalidPhoneNumber(t *testing.T) {
	v := testVerifier(t)
	valid, err := v.IsValidPhoneNumber(t.Context(), "2025550123")
	require.False(t, valid)
	require.EqualError(t, err, "phone number is not in E.164 format")
	sid, metadata, err := v.SendCode(t.Context(), "2025550123", nil)
	require.EqualError(t, err, "phone number is not in E.164 format")
	require.Empty(t, sid)
	require.Nil(t, metadata)
}

func TestSendCodeMalformedLookup(t *testing.T) {
	v := testVerifier(t,
		lookup(reply{200, `{"carrier":{"type":"mobile"}}`}),
		sms(reply{201, `{"sid":"VE456","lookup":"unavailable"}`}),
	)
	sid, metadata, err := v.SendCode(t.Context(), recipient, nil)
	require.NoError(t, err)
	require.Equal(t, "VE456", sid)
	require.Equal(t, &phone.Metadata{PhoneNumber: recipient}, metadata)
}

func TestSendCodeMetadata(t *testing.T) {
	country, network := 310, 7
	for _, tc := range []struct {
		name, lookupJSON string
		want             phone.Metadata
	}{
		{"mobile", `{"carrier":{"type":"mobile","mobile_country_code":"310","mobile_network_code":"007"}}`, phone.Metadata{Type: phone.TypeMobile, MobileCountryCode: &country, MobileNetworkCode: &network}},
		{"VoIP", `{"carrier":{"type":"voip","mobile_country_code":"bad","mobile_network_code":"007"}}`, phone.Metadata{Type: phone.TypeVoip, MobileNetworkCode: &network}},
		{"landline", `{"carrier":{"type":"landline","mobile_country_code":"310","mobile_network_code":"bad"}}`, phone.Metadata{Type: phone.TypeLandline, MobileCountryCode: &country}},
		{"unknown", `{"carrier":{"type":"other"}}`, phone.Metadata{}},
		{"wrong types", `{"carrier":{"type":1,"mobile_country_code":310,"mobile_network_code":7}}`, phone.Metadata{}},
		{"absent carrier", `{}`, phone.Metadata{}},
		{"malformed carrier", `{"carrier":true}`, phone.Metadata{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			send := sms(reply{201, `{"sid":"VE456","lookup":` + tc.lookupJSON + `}`})
			send.params.Set("AppHash", "test+hash")
			v := testVerifier(t, lookup(reply{200, `{}`}), send)
			hash := "test+hash"
			sid, metadata, err := v.SendCode(t.Context(), recipient, &hash)
			require.NoError(t, err)
			require.Equal(t, "VE456", sid)
			tc.want.PhoneNumber = recipient
			require.Equal(t, &tc.want, metadata)
		})
	}
}

func TestSendCodeErrors(t *testing.T) {
	const invalidTo = "Request: INVALID parameter `To`"
	for _, tc := range []struct {
		name     string
		response reply
		want     error
	}{
		{"missing SID", reply{201, `{}`}, errMissingSID},
		{"invalid To", providerError(400, 60200, invalidTo), phone.ErrInvalidNumber},
		{"other parameter", providerError(400, 60200, "Invalid parameter `Channel`"), errProvider},
		{"other code", providerError(400, 60201, invalidTo), errProvider},
		{"other status", providerError(403, 60200, invalidTo), errProvider},
		{"send limit", providerError(429, 60203, "too many sends"), phone.ErrRateLimited},
		{"check limit", providerError(429, 60202, "too many checks"), errProvider},
		{"wrong limit status", providerError(400, 60203, "bad request"), errProvider},
		{"service missing", providerError(404, 20404, "missing"), errProvider},
		{"forbidden", providerError(403, 20003, "forbidden"), errProvider},
		{"transport", reply{}, errTransport},
		{"fraud", providerError(403, 60410, "blocked"), phone.ErrRateLimited},
		{"vetting", providerError(403, 60220, "blocked"), phone.ErrRateLimited},
		{"geo", providerError(403, 60605, "blocked"), phone.ErrGeoPermissionsDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := testVerifier(t, lookup(reply{200, `{"carrier":{"type":"mobile"}}`}), sms(tc.response))
			sid, metadata, err := v.SendCode(t.Context(), recipient, nil)
			require.Nil(t, metadata)
			require.Empty(t, sid)
			requireResult(t, tc.response, err, tc.want)
		})
	}
}
