package s3

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBlob_S3_ParsePrivateKey(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	p256Key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	p384Key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	require.NoError(t, err)
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		pem     []byte
		wantRSA bool
		wantEC  bool
	}{
		{name: "RSA PKCS#1", pem: encodePEM(t, "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(rsaKey)), wantRSA: true},
		{name: "RSA PKCS#8", pem: encodePEM(t, "PRIVATE KEY", marshalPKCS8(t, rsaKey)), wantRSA: true},
		{name: "ECDSA P-256 PKCS#8", pem: encodePEM(t, "PRIVATE KEY", marshalPKCS8(t, p256Key)), wantEC: true},
		{name: "ECDSA P-256 SEC1", pem: encodePEM(t, "EC PRIVATE KEY", marshalSEC1(t, p256Key)), wantEC: true},
		{name: "ECDSA P-384 PKCS#8", pem: encodePEM(t, "PRIVATE KEY", marshalPKCS8(t, p384Key))},
		{name: "ECDSA P-384 SEC1", pem: encodePEM(t, "EC PRIVATE KEY", marshalSEC1(t, p384Key))},
		{name: "Ed25519 PKCS#8", pem: encodePEM(t, "PRIVATE KEY", marshalPKCS8(t, edKey))},
		{name: "not a key", pem: encodePEM(t, "PRIVATE KEY", []byte("not a key"))},
		{name: "no PEM block", pem: []byte("not a key")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := parsePrivateKey(tc.pem)
			switch {
			case tc.wantRSA:
				require.NoError(t, err)
				require.True(t, rsaKey.Equal(key))
			case tc.wantEC:
				require.NoError(t, err)
				require.True(t, p256Key.Equal(key))
			default:
				require.Error(t, err)
				require.Nil(t, key)
			}
		})
	}
}

// TestBlob_S3_SignDownloadURL checks a signed download URL against the canned
// policy CloudFront verifies it with, for each kind of key CloudFront accepts:
// the signature is over a SHA-256 digest of that policy, and the URL says so.
func TestBlob_S3_SignDownloadURL(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		key    crypto.Signer
		verify func(digest, sig []byte) bool
	}{
		{
			name: "ECDSA P-256",
			key:  ecKey,
			verify: func(digest, sig []byte) bool {
				return ecdsa.VerifyASN1(&ecKey.PublicKey, digest, sig)
			},
		},
		{
			name: "RSA",
			key:  rsaKey,
			verify: func(digest, sig []byte) bool {
				return rsa.VerifyPKCS1v15(&rsaKey.PublicKey, crypto.SHA256, digest, sig) == nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := NewStorage(nil, Config{
				DownloadTTL:     15 * time.Minute,
				CDNBaseURL:      "https://cdn.blobs.test/",
				CloudFrontKeyID: "KTESTKEYID",
				PrivateKey:      tc.key,
			})

			start := time.Now()
			got, err := storage.SignDownloadURL(context.Background(), "images/abc/original.jpg")
			require.NoError(t, err)
			require.WithinDuration(t, start.Add(15*time.Minute), got.ExpiresAt.AsTime(), time.Second)

			parsed, err := url.Parse(got.Url)
			require.NoError(t, err)
			resource := "https://cdn.blobs.test/images/abc/original.jpg"
			require.Equal(t, resource, parsed.Scheme+"://"+parsed.Host+parsed.Path)

			query := parsed.Query()
			require.Equal(t, "KTESTKEYID", query.Get("Key-Pair-Id"))
			require.Equal(t, "SHA256", query.Get("Hash-Algorithm"))
			expires, err := strconv.ParseInt(query.Get("Expires"), 10, 64)
			require.NoError(t, err)
			require.Equal(t, got.ExpiresAt.AsTime().Unix(), expires)

			// CloudFront's URL-safe base64 swaps +, = and / for -, _ and ~.
			sig, err := base64.StdEncoding.DecodeString(strings.NewReplacer("-", "+", "_", "=", "~", "/").Replace(query.Get("Signature")))
			require.NoError(t, err)

			policy := fmt.Sprintf(`{"Statement":[{"Resource":"%s","Condition":{"DateLessThan":{"AWS:EpochTime":%d}}}]}`, resource, expires)
			digest := sha256.Sum256([]byte(policy))
			require.True(t, tc.verify(digest[:], sig))
		})
	}
}

func encodePEM(t *testing.T, blockType string, der []byte) []byte {
	t.Helper()
	return pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
}

func marshalPKCS8(t *testing.T, key any) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return der
}

func marshalSEC1(t *testing.T, key *ecdsa.PrivateKey) []byte {
	t.Helper()
	der, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	return der
}
