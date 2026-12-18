package edge

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

// testCertificate returns a certificate for localhost and a pool that trusts
// it.
func testCertificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		DNSNames:              []string{"localhost"},
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	require.NoError(t, err)
	parsed, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	trusted := x509.NewCertPool()
	trusted.AddCert(parsed)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, trusted
}

func TestEdge_TLSOnBothSides(t *testing.T) {
	certificate, trusted := testCertificate(t)
	backend := startBackend(t, func(b *testBackend) {
		answerAll(nil)(b)
		b.blind = true
	}, grpc.Creds(credentials.NewServerTLSFromCert(&certificate)))
	_, port, err := net.SplitHostPort(backend.Addr().String())
	require.NoError(t, err)
	config := backendConfig(net.JoinHostPort("localhost", port))
	config.Endpoints[0].TLS = true

	edge := startEdge(t, config,
		WithTLS(&tls.Config{Certificates: []tls.Certificate{certificate}}),
		WithEndpointTLS(&tls.Config{RootCAs: trusted}))
	_, edgePort, err := net.SplitHostPort(edge.address)
	require.NoError(t, err)
	client := testgrpc.NewTestServiceClient(dialTestAs(t, net.JoinHostPort("localhost", edgePort), credentials.NewClientTLSFromCert(trusted, ""), testClientAddr))
	for kind, call := range callKinds {
		t.Run(kind, func(t *testing.T) {
			_, err := call(testContext(t), client)
			require.NoError(t, err)
		})
	}
	require.Equal(t, []string{"localhost:" + port}, backend.received()[0].Get(":authority"))

	t.Run("an endpoint with a certificate it can't trust", func(t *testing.T) {
		edge := startEdge(t, config)
		_, err := edge.client.UnaryCall(testContext(t), echoRequest(""))
		require.Equal(t, codes.Unavailable, status.Code(err), err)
	})
}
