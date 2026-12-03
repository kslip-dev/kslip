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
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const (
	// Minimum public key sizes aligned with OpenSSF Best Practices (crypto_keylength).
	minRSAKeyBits   = 2048
	minECDSAKeyBits = 224
)

func buildMetricsOptions(opts Options) (metricsserver.Options, *certwatcher.CertWatcher, error) {
	tlsOpts := []func(*tls.Config){
		func(c *tls.Config) {
			c.MinVersion = tls.VersionTLS12
		},
	}
	if !opts.EnableHTTP2 {
		// HTTP/1.1 only, which keeps the endpoint clear of the HTTP/2 Stream
		// Cancellation and Rapid Reset vulnerabilities (GHSA-qppj-fm5r-hxr3,
		// GHSA-4374-p667-p6c8).
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			c.NextProtos = []string{"http/1.1"}
		})
	}

	var cw *certwatcher.CertWatcher
	if opts.MetricsBindAddress != "0" && opts.MetricsSecure && opts.MetricsCertDir != "" {
		var err error
		cw, err = prepareMetricsCertWatcher(opts.MetricsCertDir)
		if err != nil {
			return metricsserver.Options{}, nil, err
		}
		if cw != nil {
			tlsOpts = append(tlsOpts, func(c *tls.Config) {
				c.GetCertificate = validatedGetCertificate(cw)
			})
		}
	}

	metricsOpts := metricsserver.Options{
		BindAddress:   opts.MetricsBindAddress,
		SecureServing: opts.MetricsSecure,
		CertDir:       opts.MetricsCertDir,
		TLSOpts:       tlsOpts,
	}
	if opts.MetricsSecure {
		metricsOpts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	return metricsOpts, cw, nil
}

func prepareMetricsCertWatcher(certDir string) (*certwatcher.CertWatcher, error) {
	if certDir == "" {
		return nil, nil
	}
	certPath := filepath.Join(certDir, "tls.crt")
	keyPath := filepath.Join(certDir, "tls.key")
	_, certErr := os.Stat(certPath)
	_, keyErr := os.Stat(keyPath)
	if os.IsNotExist(certErr) && os.IsNotExist(keyErr) {
		return nil, nil
	}
	if certErr != nil {
		return nil, fmt.Errorf("stat metrics TLS certificate %s: %w", certPath, certErr)
	}
	if keyErr != nil {
		return nil, fmt.Errorf("stat metrics TLS key %s: %w", keyPath, keyErr)
	}
	cw, err := certwatcher.New(certPath, keyPath)
	if err != nil {
		return nil, fmt.Errorf("load metrics TLS certificate: %w", err)
	}
	cert, err := cw.GetCertificate(nil)
	if err != nil {
		return nil, fmt.Errorf("read metrics TLS certificate: %w", err)
	}
	if err := validateCertificateKey(cert); err != nil {
		return nil, err
	}
	return cw, nil
}

func validatedGetCertificate(cw *certwatcher.CertWatcher) func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return func(chi *tls.ClientHelloInfo) (*tls.Certificate, error) {
		cert, err := cw.GetCertificate(chi)
		if err != nil {
			return nil, err
		}
		if err := validateCertificateKey(cert); err != nil {
			return nil, err
		}
		return cert, nil
	}
}

func validateCertificateKey(cert *tls.Certificate) error {
	if cert == nil || len(cert.Certificate) == 0 {
		return errors.New("metrics TLS certificate is empty")
	}
	leaf := cert.Leaf
	if leaf == nil {
		parsed, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			return fmt.Errorf("parse metrics TLS certificate: %w", err)
		}
		leaf = parsed
	}
	switch pub := leaf.PublicKey.(type) {
	case *rsa.PublicKey:
		if bits := pub.N.BitLen(); bits < minRSAKeyBits {
			return fmt.Errorf("metrics TLS RSA key is %d bits, minimum is %d bits", bits, minRSAKeyBits)
		}
		return nil
	case *ecdsa.PublicKey:
		if bits := pub.Curve.Params().BitSize; bits < minECDSAKeyBits {
			return fmt.Errorf("metrics TLS ECDSA key is %d bits, minimum is %d bits", bits, minECDSAKeyBits)
		}
		return nil
	case ed25519.PublicKey:
		return nil
	default:
		return fmt.Errorf("unsupported metrics TLS public key type %T", leaf.PublicKey)
	}
}
