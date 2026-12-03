/*
Copyright The kslip Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package app

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/gomega"
)

func writeTestCertPair(t *testing.T, dir string, pub crypto.PublicKey, signer crypto.Signer) {
	t.Helper()
	g := NewWithT(t)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, signer)
	g.Expect(err).NotTo(HaveOccurred())
	keyDER, err := x509.MarshalPKCS8PrivateKey(signer)
	g.Expect(err).NotTo(HaveOccurred())

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	g.Expect(os.WriteFile(filepath.Join(dir, "tls.crt"), certPEM, 0o600)).To(Succeed())
	g.Expect(os.WriteFile(filepath.Join(dir, "tls.key"), keyPEM, 0o600)).To(Succeed())
}

func TestValidateCertificateKeyMinimumLengths(t *testing.T) {
	g := NewWithT(t)

	// 1024-bit RSA key must be rejected.
	rsa1024, err := rsa.GenerateKey(rand.Reader, 1024)
	g.Expect(err).NotTo(HaveOccurred())
	weakDir := t.TempDir()
	writeTestCertPair(t, weakDir, &rsa1024.PublicKey, rsa1024)
	_, err = prepareMetricsCertWatcher(weakDir)
	g.Expect(err).To(MatchError(ContainSubstring("minimum is 2048 bits")))

	// NewManager rejects --metrics-cert-dir with a 1024-bit RSA key at startup.
	opts := testOptions()
	opts.MetricsBindAddress = "127.0.0.1:0"
	opts.MetricsSecure = true
	opts.MetricsCertDir = weakDir
	_, err = NewManager(cfg, opts)
	g.Expect(err).To(MatchError(ContainSubstring("minimum is 2048 bits")))

	// 2048-bit RSA key is accepted.
	rsa2048, err := rsa.GenerateKey(rand.Reader, 2048)
	g.Expect(err).NotTo(HaveOccurred())
	rsaDir := t.TempDir()
	writeTestCertPair(t, rsaDir, &rsa2048.PublicKey, rsa2048)
	cw, err := prepareMetricsCertWatcher(rsaDir)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(cw).NotTo(BeNil())

	// P-256 ECDSA (256 >= 224) is accepted.
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	g.Expect(err).NotTo(HaveOccurred())
	ecDir := t.TempDir()
	writeTestCertPair(t, ecDir, &ecKey.PublicKey, ecKey)
	cw, err = prepareMetricsCertWatcher(ecDir)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(cw).NotTo(BeNil())

	// Ed25519 is accepted.
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	g.Expect(err).NotTo(HaveOccurred())
	edDir := t.TempDir()
	writeTestCertPair(t, edDir, edPub, edPriv)
	cw, err = prepareMetricsCertWatcher(edDir)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(cw).NotTo(BeNil())

	// Empty cert dir falls back to controller-runtime's 2048-bit self-signed cert.
	cw, err = prepareMetricsCertWatcher(t.TempDir())
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(cw).To(BeNil())

	// Empty cert and unknown public key types are rejected.
	g.Expect(validateCertificateKey(nil)).To(HaveOccurred())
	g.Expect(validateCertificateKey(&tls.Certificate{
		Certificate: [][]byte{{1}},
		Leaf:        &x509.Certificate{PublicKey: struct{}{}},
	})).To(MatchError(ContainSubstring("unsupported metrics TLS public key type")))
}

func TestMetricsEndpointEnforcesTLS12AndServesValidatedCertDir(t *testing.T) {
	g := NewWithT(t)
	rsa2048, err := rsa.GenerateKey(rand.Reader, 2048)
	g.Expect(err).NotTo(HaveOccurred())
	certDir := t.TempDir()
	writeTestCertPair(t, certDir, &rsa2048.PublicKey, rsa2048)

	metricsPort := freeAddress(t)
	opts := testOptions()
	opts.MetricsBindAddress = metricsPort
	opts.MetricsSecure = true
	opts.MetricsCertDir = certDir

	start(t, opts)

	// TLS 1.2+ handshake succeeds with the 2048-bit certificate.
	g.Eventually(func(g Gomega) {
		conn, dialErr := tls.Dial("tcp", metricsPort, &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: true, //nolint:gosec
		})
		g.Expect(dialErr).NotTo(HaveOccurred())
		defer func() { _ = conn.Close() }()
		state := conn.ConnectionState()
		g.Expect(state.Version).To(BeNumerically(">=", tls.VersionTLS12))
		g.Expect(state.PeerCertificates).NotTo(BeEmpty())
		pub, ok := state.PeerCertificates[0].PublicKey.(*rsa.PublicKey)
		g.Expect(ok).To(BeTrue())
		g.Expect(pub.N.BitLen()).To(Equal(2048))
	}).Should(Succeed())

	// TLS 1.1 handshake must be rejected.
	_, err = tls.Dial("tcp", metricsPort, &tls.Config{
		MinVersion:         tls.VersionTLS10,
		MaxVersion:         tls.VersionTLS11,
		InsecureSkipVerify: true, //nolint:gosec
	})
	g.Expect(err).To(HaveOccurred())
}
