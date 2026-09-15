package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parseCertFile reads a PEM certificate file into an x509.Certificate.
func parseCertFile(t *testing.T, path string) *x509.Certificate {
	t.Helper()

	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	block, _ := pem.Decode(raw)
	require.NotNil(t, block, "PEM block expected in %s", path)

	cert, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)

	return cert
}

func TestGenerateDevCertsWritesUsableFiles(t *testing.T) {
	dir := t.TempDir()

	paths, err := GenerateDevCerts(dir)
	require.NoError(t, err)

	for _, path := range []string{
		paths.CA,
		filepath.Join(dir, caKeyFile),
		paths.ServerCert,
		paths.ServerKey,
		paths.ClientCert,
		paths.ClientKey,
	} {
		assert.FileExists(t, path)
	}
}

func TestGeneratedDevCertsKeyPermsAndSerials(t *testing.T) {
	dir := t.TempDir()

	paths, err := GenerateDevCerts(dir)
	require.NoError(t, err)

	for _, keyPath := range []string{paths.ServerKey, paths.ClientKey, filepath.Join(dir, caKeyFile)} {
		info, statErr := os.Stat(keyPath)
		require.NoError(t, statErr, keyPath)
		assert.EqualValues(t, 0o600, info.Mode().Perm(), "private key must be owner-only")
	}

	for _, certPath := range []string{paths.ServerCert, paths.ClientCert, paths.CA} {
		info, statErr := os.Stat(certPath)
		require.NoError(t, statErr, certPath)
		assert.EqualValues(t, 0o644, info.Mode().Perm(), "cert file may be shared")
	}

	caCerts := parseCertFile(t, paths.CA)
	srvCerts := parseCertFile(t, paths.ServerCert)
	cliCerts := parseCertFile(t, paths.ClientCert)

	assert.NotEqual(t, caCerts.SerialNumber, srvCerts.SerialNumber)
	assert.NotEqual(t, caCerts.SerialNumber, cliCerts.SerialNumber)
	assert.NotEqual(t, srvCerts.SerialNumber, cliCerts.SerialNumber)
}

func TestGeneratedServerCertFields(t *testing.T) {
	dir := t.TempDir()

	paths, err := GenerateDevCerts(dir)
	require.NoError(t, err)

	cert := parseCertFile(t, paths.ServerCert)

	assert.Equal(t, "egress", cert.Subject.CommonName)
	assert.False(t, cert.IsCA, "server cert must not be a CA")
	assert.ElementsMatch(t, []string{"localhost", "egress"}, cert.DNSNames)

	wantIPs := []net.IP{net.ParseIP("127.0.0.1"), net.IPv6loopback}
	require.Len(t, cert.IPAddresses, len(wantIPs))

	for i, want := range wantIPs {
		assert.True(t, want.Equal(cert.IPAddresses[i]))
	}

	_, err = tls.LoadX509KeyPair(paths.ServerCert, paths.ServerKey)
	require.NoError(t, err, "cert and key must form a valid pair")
}

func TestGeneratedClientCertFields(t *testing.T) {
	dir := t.TempDir()

	paths, err := GenerateDevCerts(dir)
	require.NoError(t, err)

	cert := parseCertFile(t, paths.ClientCert)

	assert.Equal(t, "ingress", cert.Subject.CommonName)
	assert.Empty(t, cert.DNSNames, "client cert must not be a server cert")

	_, err = tls.LoadX509KeyPair(paths.ClientCert, paths.ClientKey)
	require.NoError(t, err)
}

func TestLoadMTLSConfigServerRequiresClientCert(t *testing.T) {
	dir := t.TempDir()

	paths, err := GenerateDevCerts(dir)
	require.NoError(t, err)

	cfg, err := LoadMTLSConfig("server", paths.ServerCert, paths.ServerKey, paths.CA, "")
	require.NoError(t, err)

	assert.Equal(t, uint16(tls.VersionTLS13), cfg.MinVersion)
	assert.Equal(t, tls.RequireAndVerifyClientCert, cfg.ClientAuth)
	assert.NotNil(t, cfg.ClientCAs)
}

func TestLoadMTLSConfigClientSetsSNI(t *testing.T) {
	dir := t.TempDir()

	paths, err := GenerateDevCerts(dir)
	require.NoError(t, err)

	cfg, err := LoadMTLSConfig("client", paths.ClientCert, paths.ClientKey, paths.CA, egressCommonName)
	require.NoError(t, err)

	assert.Equal(t, "egress", cfg.ServerName)
	assert.NotNil(t, cfg.RootCAs)
}

func TestLoadMTLSConfigUnknownMode(t *testing.T) {
	dir := t.TempDir()

	paths, err := GenerateDevCerts(dir)
	require.NoError(t, err)

	_, err = LoadMTLSConfig("peer", paths.ServerCert, paths.ServerKey, paths.CA, "")
	require.ErrorIs(t, err, ErrUnknownMode)
}

func TestLoadMTLSConfigInvalidCA(t *testing.T) {
	dir := t.TempDir()
	badCA := filepath.Join(dir, "bad-ca.crt")

	require.NoError(t, os.WriteFile(badCA, []byte("not a pem"), dirPerm))

	paths, err := GenerateDevCerts(dir)
	require.NoError(t, err)

	_, err = LoadMTLSConfig("server", paths.ServerCert, paths.ServerKey, badCA, "")
	assert.ErrorIs(t, err, ErrInvalidCACert)
}
