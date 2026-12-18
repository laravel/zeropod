package node

import (
	"crypto"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"time"

	"github.com/laravel/zeropod/manager/nodekey"
)

// KeyParameters returns the ML-DSA parameter set used for all keys.
func KeyParameters() mldsa.Parameters {
	return mldsa.MLDSA87()
}

// GenCert generates an ML-DSA certificate signed by caKey, or a self-signed
// CA if caCert is nil. caKey may be of any type supported by x509, so
// certificates can still be issued by CAs created with a classical key.
func GenCert(caCert *x509.Certificate, caKey crypto.Signer, ipAddresses ...net.IP) (tls.Certificate, error) {
	serialNumberLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serialNumber, err := rand.Int(rand.Reader, serialNumberLimit)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("generating serial number: %w", err)
	}

	template := x509.Certificate{
		SerialNumber: serialNumber,
		Subject: pkix.Name{
			Organization: []string{"ctrox.dev"},
			Country:      []string{"CH"},
		},
		NotBefore: time.Now(),
		NotAfter:  time.Now().Add(time.Hour * 87600),
		KeyUsage:  x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{
			x509.ExtKeyUsageClientAuth,
			x509.ExtKeyUsageServerAuth,
		},
	}
	if len(ipAddresses) > 0 {
		template.IPAddresses = ipAddresses
	}

	priv, err := mldsa.GenerateKey(KeyParameters())
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("generating key: %w", err)
	}

	if caCert == nil {
		template.IsCA = true
		template.KeyUsage |= x509.KeyUsageCertSign
		template.BasicConstraintsValid = true
		caCert = &template
	}
	if caKey == nil {
		caKey = priv
	}

	derBytes, err := x509.CreateCertificate(rand.Reader, &template, caCert, priv.PublicKey(), caKey)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("creating certificate: %w", err)
	}

	return tls.Certificate{Certificate: [][]byte{derBytes}, PrivateKey: priv}, nil
}

// initTLS generates our certificate and returns the TLS config along with the
// pin of the certificate key.
func initTLS(host string) (*tls.Config, string, error) {
	caCert, err := tls.LoadX509KeyPair(caCertFile, caKeyFile)
	if err != nil {
		return nil, "", err
	}
	ca, err := x509.ParseCertificate(caCert.Certificate[0])
	if err != nil {
		return nil, "", err
	}

	caKey, ok := caCert.PrivateKey.(crypto.Signer)
	if !ok {
		return nil, "", fmt.Errorf("unsupported CA key type %T", caCert.PrivateKey)
	}
	cert, err := GenCert(ca, caKey, net.ParseIP(host))
	if err != nil {
		return nil, "", err
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, "", err
	}

	caCertPool := x509.NewCertPool()
	caCertPool.AddCert(ca)
	bundle, err := os.ReadFile(caBundleFile)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, "", err
	}
	if len(bundle) > 0 && !caCertPool.AppendCertsFromPEM(bundle) {
		return nil, "", fmt.Errorf("no certificates found in %s", caBundleFile)
	}
	return ServerTLSConfig(caCertPool, cert), nodekey.Pin(leaf), nil
}

// ServerTLSConfig returns the mTLS config used by the node services, both as
// server and as client.
func ServerTLSConfig(ca *x509.CertPool, cert tls.Certificate) *tls.Config {
	return &tls.Config{
		ClientAuth:       tls.RequireAndVerifyClientCert,
		ClientCAs:        ca,
		Certificates:     []tls.Certificate{cert},
		RootCAs:          ca,
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.X25519MLKEM768},
	}
}
