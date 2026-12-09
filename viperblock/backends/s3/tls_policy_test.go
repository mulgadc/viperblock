package s3

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// newTLSServer starts a TLS server whose highest protocol version is maxVersion.
func newTLSServer(t *testing.T, maxVersion uint16) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	srv.TLS = &tls.Config{MaxVersion: maxVersion}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func getVia(tr *http.Transport, srv *httptest.Server) (*http.Response, error) {
	tr.TLSClientConfig.RootCAs = srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	return (&http.Client{Transport: tr}).Get(srv.URL)
}

func TestS3TransportRejectsTLS12Server(t *testing.T) {
	resp, err := getVia(newS3Transport(false), newTLSServer(t, tls.VersionTLS12))
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err, "a TLS 1.2-only server must fail the handshake")
}

func TestS3TransportNegotiatesTLS13WithPQHybrid(t *testing.T) {
	resp, err := getVia(newS3Transport(false), newTLSServer(t, tls.VersionTLS13))
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, uint16(tls.VersionTLS13), resp.TLS.Version)
	require.Equal(t, tls.X25519MLKEM768, resp.TLS.CurveID)
}
