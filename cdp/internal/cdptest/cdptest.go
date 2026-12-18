// Package cdptest is what the in-process fakes of CDP's APIs share
// (customerstest, paymentstest): the check of the JWT every request must
// carry, replay under an idempotency key, and Coinbase's error bodies. The
// state behind an API, and the injected failures in front of it, are each
// fake's own.
package cdptest

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// API is the part of a fake that is the same for every CDP API. It is not
// safe for concurrent use: the fake calls it under its own lock.
type API struct {
	keyID           string
	privateKey      ed25519.PrivateKey
	nextCorrelation int
	idempotency     map[string]recordedResponse
}

type recordedResponse struct {
	bodyHash [32]byte
	response Response
}

// NewAPI returns an API that accepts the CDP API key keyID, whose private key
// is derived from keySeed. A fixed seed keeps a fake deterministic; the key
// secures nothing.
func NewAPI(keyID, keySeed string) *API {
	seed := sha256.Sum256([]byte(keySeed))
	return &API{
		keyID:       keyID,
		privateKey:  ed25519.NewKeyFromSeed(seed[:]),
		idempotency: make(map[string]recordedResponse),
	}
}

// PrivateKey is the API key the fake accepts.
func (a *API) PrivateKey() ed25519.PrivateKey {
	return a.privateKey
}

// Response is a response held until it is written, so that one can be
// recorded for idempotent replay or dropped for an injected failure.
type Response struct {
	Status int
	Body   []byte
}

// Write sends r.
func (r Response) Write(w http.ResponseWriter) {
	if r.Body != nil {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(r.Status)
	if r.Body != nil {
		_, _ = w.Write(r.Body)
	}
}

// Error is a response with Coinbase's error body, under the next correlation
// ID.
func (a *API) Error(status int, errorType, message string) Response {
	a.nextCorrelation++
	body, _ := json.Marshal(map[string]string{
		"errorType":     errorType,
		"errorMessage":  message,
		"correlationId": fmt.Sprintf("fake%012x-IAD", a.nextCorrelation),
		"errorLink":     "https://docs.cdp.coinbase.com/api-reference/v2/errors#" + strings.ReplaceAll(errorType, "_", "-"),
	})
	return Response{Status: status, Body: body}
}

// Failure is the response of a proxy or an overloaded Coinbase answering
// statusCode: a Coinbase error body of the matching type for 500, 502, 503
// and 429, and no body for anything else.
func (a *API) Failure(statusCode int) Response {
	switch statusCode {
	case http.StatusInternalServerError:
		return a.Error(statusCode, "internal_server_error", "An internal server error occurred. Please try again later.")
	case http.StatusBadGateway:
		return a.Error(statusCode, "bad_gateway", "Bad gateway.")
	case http.StatusServiceUnavailable:
		return a.Error(statusCode, "service_unavailable", "Service unavailable. Please try again later.")
	case http.StatusTooManyRequests:
		return a.Error(statusCode, "rate_limit_exceeded", "Rate limit exceeded.")
	default:
		return Response{Status: statusCode}
	}
}

// Idempotent replays the response recorded for a request sent again under
// the same X-Idempotency-Key with the same body, and refuses the key reused
// with a different body (422 idempotency_error), as Coinbase documents ("the
// exact same response as the first request") and as the Sandbox does. Every
// response handle produces is recorded, refusals included, so a request
// refused for its content and then corrected must be sent under a new key.
// Keys are scoped to the method and path. A request with no key is handled.
//
// A fake's injected failures are not recorded: one before the request is
// applied never reaches here and leaves the key unused, and one after it
// stands in front of the response handle produced, which is recorded and
// which a retry gets.
func (a *API) Idempotent(r *http.Request, body []byte, handle func() Response) Response {
	return a.idempotent(r, body, handle, true)
}

// IdempotentSuccess is Idempotent for a request whose refusals Coinbase does
// not remember: only a 2xx is recorded, and a request refused is judged
// afresh when it is sent again.
func (a *API) IdempotentSuccess(r *http.Request, body []byte, handle func() Response) Response {
	return a.idempotent(r, body, handle, false)
}

func (a *API) idempotent(r *http.Request, body []byte, handle func() Response, recordRefusals bool) Response {
	key := r.Header.Get("X-Idempotency-Key")
	if key == "" {
		return handle()
	}
	var compact bytes.Buffer
	if len(body) > 0 && json.Compact(&compact, body) != nil {
		compact.Reset()
		compact.Write(body)
	}
	hash := sha256.Sum256(compact.Bytes())

	scope := r.Method + " " + r.URL.Path + " " + key
	if prior, ok := a.idempotency[scope]; ok {
		if prior.bodyHash != hash {
			return a.Error(http.StatusUnprocessableEntity, "idempotency_error",
				fmt.Sprintf("Idempotency key '%s' was already used with a different request payload. Please try again with a new idempotency key.", key))
		}
		return prior.response
	}
	resp := handle()
	if recordRefusals || resp.Status < 300 {
		a.idempotency[scope] = recordedResponse{bodyHash: hash, response: resp}
	}
	return resp
}

// Authorized verifies the request's bearer JWT the way CDP does: EdDSA
// signed by the fake's key, kid and sub naming it, issued by "cdp", inside
// its validity window (at most two minutes), and bound to this request by
// its uri claim, "METHOD host/path" with no query string. The window is
// judged against the real clock, since the client signs with it.
func (a *API) Authorized(r *http.Request) bool {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return false
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return false
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || !ed25519.Verify(a.privateKey.Public().(ed25519.PublicKey), []byte(parts[0]+"."+parts[1]), signature) {
		return false
	}
	var header struct {
		Typ, Alg, Kid, Nonce string
	}
	var claims struct {
		Iss, Sub, URI string
		Nbf, Exp      int64
	}
	if !decodeSegment(parts[0], &header) || !decodeSegment(parts[1], &claims) {
		return false
	}
	now := time.Now().Unix()
	return header.Typ == "JWT" && header.Alg == "EdDSA" && header.Kid == a.keyID && header.Nonce != "" &&
		claims.Iss == "cdp" && claims.Sub == a.keyID &&
		claims.Nbf <= now+5 && now < claims.Exp && claims.Exp-claims.Nbf <= 120 &&
		claims.URI == r.Method+" "+r.Host+r.URL.Path
}

func decodeSegment(segment string, out any) bool {
	data, err := base64.RawURLEncoding.DecodeString(segment)
	return err == nil && json.Unmarshal(data, out) == nil
}
