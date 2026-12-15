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
	"github.com/twilio/twilio-go/client"

	"github.com/code-payments/flipcash2-server/email"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

const (
	recipient        = "user+tag@example.test"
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
			if want.path == servicePath+"Verifications" {
				config := req.PostForm["ChannelConfiguration"]
				require.Len(t, config, 1)
				require.JSONEq(t, `{"substitutions":{
                    "recipient_email":"user+tag@example.test",
                    "verification_url":"https://example.test/verify",
                    "url_safe_recipient_email":"user%2Btag%40example.test",
                    "client_data":"a%2Bb+%2F%3F%26%3D%25"
                }}`, config[0])
				req.PostForm.Del("ChannelConfiguration")
			}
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
	v := NewVerifier(verifyURL, "account", "test", "token").(*verifier)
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
			require.ErrorIs(t, testVerifier(t).Check(t.Context(), recipient, code), email.ErrInvalidVerificationCode)
		})
	}
	for _, tc := range []struct {
		name     string
		response reply
		want     error
	}{
		{"approved", reply{200, `{"status":"ApPrOvEd"}`}, nil},
		{"canceled", reply{200, `{"status":"CANCELED"}`}, email.ErrNoVerification},
		{"pending", reply{200, `{"status":"pending"}`}, email.ErrInvalidVerificationCode},
		{"unknown", reply{200, `{"status":"expired"}`}, email.ErrInvalidVerificationCode},
		{"not found", providerError(404, 20404, "missing"), email.ErrNoVerification},
		{"attempts exhausted", providerError(429, 60202, "too many checks"), email.ErrNoVerification},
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

const (
	verifyURL  = "https://example.test/verify"
	clientData = "a+b /?&=%"
)

func emailSend(response reply) exchange {
	return exchange{"POST", servicePath + "Verifications", url.Values{"Channel": {"email"}, "To": {recipient}}, response}
}

func TestSendCode(t *testing.T) {
	v := testVerifier(t, emailSend(reply{201, `{"sid":"VE456"}`}))
	sid, err := v.SendCode(t.Context(), recipient, clientData)
	require.NoError(t, err)
	require.Equal(t, "VE456", sid)
}

func TestSendCodeInvalidEmailMessage(t *testing.T) {
	sid, err := testVerifier(t).SendCode(t.Context(), "invalid", clientData)
	require.Empty(t, sid)
	require.Same(t, email.ErrInvalidEmail, err)
	require.EqualError(t, err, "email address is invalid")
}

func TestIsValidEmailAddress(t *testing.T) {
	v := testVerifier(t)
	valid, err := v.IsValidEmailAddress(t.Context(), recipient)
	require.NoError(t, err)
	require.True(t, valid)
	for _, address := range []string{"", "no-at.example.test", "bad address@example.test", "user@localhost"} {
		valid, err := v.IsValidEmailAddress(t.Context(), address)
		require.NoError(t, err)
		require.False(t, valid, address)
		sid, err := v.SendCode(t.Context(), address, clientData)
		require.ErrorIs(t, err, email.ErrInvalidEmail)
		require.Empty(t, sid)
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
		{"invalid To", providerError(400, 60200, invalidTo), email.ErrInvalidEmail},
		{"other parameter", providerError(400, 60200, "Invalid parameter `Channel`"), errProvider},
		{"other code", providerError(400, 60201, invalidTo), errProvider},
		{"other status", providerError(403, 60200, invalidTo), errProvider},
		{"send limit", providerError(429, 60203, "too many sends"), email.ErrRateLimited},
		{"check limit", providerError(429, 60202, "too many checks"), errProvider},
		{"wrong limit status", providerError(400, 60203, "bad request"), errProvider},
		{"service missing", providerError(404, 20404, "missing"), errProvider},
		{"forbidden", providerError(403, 20003, "forbidden"), errProvider},
		{"transport", reply{}, errTransport},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := testVerifier(t, emailSend(tc.response))
			sid, err := v.SendCode(t.Context(), recipient, clientData)
			require.Empty(t, sid)
			requireResult(t, tc.response, err, tc.want)
		})
	}
}
