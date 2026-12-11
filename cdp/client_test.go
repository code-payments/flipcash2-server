package cdp_test

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/flipcash2-server/cdp"
)

// What the shared client does for every API is covered through the typed
// clients (customers, payments). These are the parts no one of them shows.

func TestClient_QueryIsSentAndNotSigned(t *testing.T) {
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)

	var got *http.Request
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { got = r }))
	defer server.Close()
	client, err := cdp.NewClient("cdp widgets", server.Client(), server.URL+"/platform", "key-id", key)
	require.NoError(t, err)

	require.NoError(t, client.Do(context.Background(), cdp.Request{
		Method:     http.MethodGet,
		Path:       "/v2/widgets",
		Query:      url.Values{"pageToken": {"a+b/c==&x=1"}},
		WantStatus: http.StatusOK,
	}, nil))
	assert.Equal(t, "/platform/v2/widgets", got.URL.Path)
	assert.Equal(t, url.Values{"pageToken": {"a+b/c==&x=1"}}, got.URL.Query())

	payload, err := base64.RawURLEncoding.DecodeString(strings.Split(got.Header.Get("Authorization"), ".")[1])
	require.NoError(t, err)
	var claims struct {
		URI string `json:"uri"`
	}
	require.NoError(t, json.Unmarshal(payload, &claims))
	assert.Equal(t, "GET "+got.Host+"/platform/v2/widgets", claims.URI)
}

func TestClient_NamesItsAPIInEveryError(t *testing.T) {
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("not json"))
	}))
	defer server.Close()
	client, err := cdp.NewClient("cdp widgets", server.Client(), server.URL, "key-id", key)
	require.NoError(t, err)

	err = client.Do(context.Background(), cdp.Request{Method: http.MethodGet, Path: "/w", WantStatus: http.StatusOK, Want: "a widget"}, &struct{}{})
	require.ErrorIs(t, err, cdp.ErrMalformedResponse)
	assert.EqualError(t, err, "cdp widgets: malformed response: http 200 body is not a widget")

	err = client.Do(context.Background(), cdp.Request{Method: http.MethodGet, Path: "/w", WantStatus: http.StatusCreated}, nil)
	assert.EqualError(t, err, "cdp widgets: http 200")

	err = client.ValidateIdempotencyKey("nope")
	require.ErrorIs(t, err, cdp.ErrInvalidArgument)
	assert.EqualError(t, err, "cdp widgets: invalid argument: idempotency key must be a lowercase uuid v4")

	_, err = cdp.NewClient("cdp widgets", nil, server.URL, "key-id", key)
	require.ErrorIs(t, err, cdp.ErrInvalidArgument)
	assert.EqualError(t, err, "cdp widgets: invalid argument: nil http client")
}

func TestErrors_PredicatesSeeThroughWrapping(t *testing.T) {
	err := fmt.Errorf("creating a widget: %w", &cdp.Error{API: "cdp widgets", StatusCode: http.StatusServiceUnavailable, Type: cdp.ErrorTypeServiceUnavailable})
	assert.True(t, cdp.HasType(err, cdp.ErrorTypeServiceUnavailable))
	assert.True(t, cdp.IsRetryable(err))
	assert.False(t, cdp.IsClientError(err))

	assert.False(t, cdp.IsRetryable(nil))
	assert.True(t, cdp.IsRetryable(errors.New("connection reset")))
}
