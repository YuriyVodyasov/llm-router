// Package mtls loads mTLS configurations and generates dev certificates.
package mtls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// Errors returned when an mTLS configuration cannot be built.
var (
	ErrInvalidCACert = errors.New("invalid CA certificate")
	ErrUnknownMode   = errors.New("unknown mode")
)

const (
	dirPerm = 0o755

	// keyFilePerm keeps private keys readable only by the owner; cert files
	// (certFilePerm) may be shared with peers.
	keyFilePerm  = 0o600
	certFilePerm = 0o644

	certValidity = 365 * 24 * time.Hour

	// serialSize is the byte length of a certificate serial.
	serialSize = 16

	caCertFile     = "ca.crt"
	caKeyFile      = "ca.key"
	serverCertFile = "server.crt"
	serverKeyFile  = "server.key"
	clientCertFile = "client.crt"
	clientKeyFile  = "client.key"

	certPEMType = "CERTIFICATE"
	keyPEMType  = "EC PRIVATE KEY"

	egressCommonName  = "egress"
	ingressCommonName = "ingress"
)

// LoadMTLSConfig loads server or client TLS config for mTLS.
// mode: "server" or "client".
func LoadMTLSConfig(mode, certFile, keyFile, caFile, serverName string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load key pair: %w", err)
	}

	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read CA: %w", err)
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("parse CA: %w", ErrInvalidCACert)
	}

	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{"llm-router"},
	}

	switch mode {
	case "server":
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	case "client":
		cfg.RootCAs = pool
		cfg.ServerName = serverName
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnknownMode, mode)
	}

	return cfg, nil
}

// DevCertPaths holds file paths produced by GenerateDevCerts.
type DevCertPaths struct {
	CA         string
	ServerCert string
	ServerKey  string
	ClientCert string
	ClientKey  string
}

// GenerateDevCerts creates a CA + server + client certs for local testing.
// Writes files into dir and returns their paths.
func GenerateDevCerts(dir string) (*DevCertPaths, error) {
	err := os.MkdirAll(dir, dirPerm)
	if err != nil {
		return nil, fmt.Errorf("create certs dir: %w", err)
	}

	material, err := generateDevCertMaterial()
	if err != nil {
		return nil, err
	}

	err = material.writeTo(dir)
	if err != nil {
		return nil, err
	}

	return &DevCertPaths{
		CA:         joinPath(dir, caCertFile),
		ServerCert: joinPath(dir, serverCertFile),
		ServerKey:  joinPath(dir, serverKeyFile),
		ClientCert: joinPath(dir, clientCertFile),
		ClientKey:  joinPath(dir, clientKeyFile),
	}, nil
}

func joinPath(dir, name string) string {
	return filepath.Join(dir, name)
}

type devCertMaterial struct {
	caCertPEM     *pem.Block
	caKeyPEM      *pem.Block
	serverCertPEM *pem.Block
	serverKeyPEM  *pem.Block
	clientCertPEM *pem.Block
	clientKeyPEM  *pem.Block
}

func generateDevCertMaterial() (*devCertMaterial, error) {
	caKey, caDER, err := newCertificate(caCertTemplate(), nil, nil)
	if err != nil {
		return nil, fmt.Errorf("create CA: %w", err)
	}

	srvKey, srvDER, err := newCertificate(serverCertTemplate(), caCertTemplate(), caKey)
	if err != nil {
		return nil, fmt.Errorf("create server cert: %w", err)
	}

	cliKey, cliDER, err := newCertificate(clientCertTemplate(), caCertTemplate(), caKey)
	if err != nil {
		return nil, fmt.Errorf("create client cert: %w", err)
	}

	caKeyPEM, err := ecKeyPEMBlock(caKey)
	if err != nil {
		return nil, fmt.Errorf("marshal CA key: %w", err)
	}

	srvKeyPEM, err := ecKeyPEMBlock(srvKey)
	if err != nil {
		return nil, fmt.Errorf("marshal server key: %w", err)
	}

	cliKeyPEM, err := ecKeyPEMBlock(cliKey)
	if err != nil {
		return nil, fmt.Errorf("marshal client key: %w", err)
	}

	return &devCertMaterial{
		caCertPEM:     certPEMBlock(caDER),
		caKeyPEM:      caKeyPEM,
		serverCertPEM: certPEMBlock(srvDER),
		serverKeyPEM:  srvKeyPEM,
		clientCertPEM: certPEMBlock(cliDER),
		clientKeyPEM:  cliKeyPEM,
	}, nil
}

func (m *devCertMaterial) writeTo(dir string) error {
	files := []struct {
		path  string
		block *pem.Block
		perm  os.FileMode
	}{
		{caCertFile, m.caCertPEM, certFilePerm},
		{caKeyFile, m.caKeyPEM, keyFilePerm},
		{serverCertFile, m.serverCertPEM, certFilePerm},
		{serverKeyFile, m.serverKeyPEM, keyFilePerm},
		{clientCertFile, m.clientCertPEM, certFilePerm},
		{clientKeyFile, m.clientKeyPEM, keyFilePerm},
	}

	for _, f := range files {
		err := writePEM(joinPath(dir, f.path), f.block, f.perm)
		if err != nil {
			return err
		}
	}

	return nil
}

// newCertificate self-signs when no parent is given.
func newCertificate(
	tmpl, parentTmpl *x509.Certificate,
	parentKey *ecdsa.PrivateKey,
) (*ecdsa.PrivateKey, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generate private key: %w", err)
	}

	if parentTmpl == nil || parentKey == nil {
		parentTmpl, parentKey = tmpl, key
	}

	// A random serial keeps regenerated dev certs from colliding across
	// machines that share the same template.
	tmpl.SerialNumber = randomSerial()

	der, err := x509.CreateCertificate(rand.Reader, tmpl, parentTmpl, &key.PublicKey, parentKey)
	if err != nil {
		return nil, nil, fmt.Errorf("create certificate: %w", err)
	}

	return key, der, nil
}

// randomSerial returns a 16-byte positive serial for a certificate.
func randomSerial() *big.Int {
	var serial [serialSize]byte

	_, err := rand.Read(serial[:])
	if err != nil {
		return big.NewInt(0)
	}

	serial[0] &^= 0x80 // keep the top bit clear so the integer is positive

	return new(big.Int).SetBytes(serial[:])
}

func certPEMBlock(der []byte) *pem.Block {
	return &pem.Block{Type: certPEMType, Bytes: der}
}

func ecKeyPEMBlock(key *ecdsa.PrivateKey) (*pem.Block, error) {
	keyBytes, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("marshal EC private key: %w", err)
	}

	return &pem.Block{Type: keyPEMType, Bytes: keyBytes}, nil
}

func writePEM(path string, block *pem.Block, perm os.FileMode) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}

	defer file.Close()

	err = pem.Encode(file, block)
	if err != nil {
		return fmt.Errorf("encode PEM %s: %w", path, err)
	}

	return nil
}

func caCertTemplate() *x509.Certificate {
	return &x509.Certificate{
		Subject:               pkix.Name{CommonName: "Ollama-QUIC-CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(certValidity),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
	}
}

func serverCertTemplate() *x509.Certificate {
	return &x509.Certificate{
		Subject:     pkix.Name{CommonName: egressCommonName},
		NotBefore:   time.Now().Add(-time.Hour),
		NotAfter:    time.Now().Add(certValidity),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.IPv6loopback},
		DNSNames:    []string{"localhost", egressCommonName},
	}
}

func clientCertTemplate() *x509.Certificate {
	return &x509.Certificate{
		Subject:     pkix.Name{CommonName: ingressCommonName},
		NotBefore:   time.Now().Add(-time.Hour),
		NotAfter:    time.Now().Add(certValidity),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
}
