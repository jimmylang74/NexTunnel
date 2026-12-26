package certs

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
)

// NewServerTLSConfig creates a TLS config for the Gateway server.
// It uses the embedded node certificate and key, and verifies client certs against the embedded CA.
func NewServerTLSConfig() (*tls.Config, error) {
	caCert, err := EmbeddedCACert()
	if err != nil {
		return nil, fmt.Errorf("read embedded CA cert: %w", err)
	}
	nodeCert, err := EmbeddedNodeCert()
	if err != nil {
		return nil, fmt.Errorf("read embedded node cert: %w", err)
	}
	nodeKey, err := EmbeddedNodeKey()
	if err != nil {
		return nil, fmt.Errorf("read embedded node key: %w", err)
	}

	// Load node certificate pair
	cert, err := tls.X509KeyPair(nodeCert, nodeKey)
	if err != nil {
		return nil, fmt.Errorf("load node key pair: %w", err)
	}

	// Create CA pool for client verification
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caCert) {
		return nil, fmt.Errorf("failed to parse CA certificate")
	}

	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    caPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
		MaxVersion:   tls.VersionTLS13,
	}, nil
}

// NewClientTLSConfig creates a TLS config for connecting to the Gateway.
// It uses the embedded node certificate and key (for mTLS client auth) and
// verifies the server's certificate CHAIN against the embedded root CA
// (CA pinning).
//
// Hostname/IP verification is intentionally NOT performed: the agent connects
// to the Gateway by IP address, and embedding that IP as a certificate SAN
// would bake the real server address into every distributed binary. Instead we
// pin the CA — only certificates signed by our root CA are accepted — which,
// combined with mTLS, still provides strong MITM protection without leaking
// the server address.
func NewClientTLSConfig(serverName string) (*tls.Config, error) {
	caCert, err := EmbeddedCACert()
	if err != nil {
		return nil, fmt.Errorf("read embedded CA cert: %w", err)
	}
	nodeCert, err := EmbeddedNodeCert()
	if err != nil {
		return nil, fmt.Errorf("read embedded node cert: %w", err)
	}
	nodeKey, err := EmbeddedNodeKey()
	if err != nil {
		return nil, fmt.Errorf("read embedded node key: %w", err)
	}

	// Load node certificate pair
	cert, err := tls.X509KeyPair(nodeCert, nodeKey)
	if err != nil {
		return nil, fmt.Errorf("load node key pair: %w", err)
	}

	// Create CA pool for server verification
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caCert) {
		return nil, fmt.Errorf("failed to parse CA certificate")
	}

	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      caPool,
		ServerName:   serverName, // sent as SNI; NOT used for verification
		// Disable the built-in verification (which would match the host name
		// against ServerName and fail for IP-based connections) and instead
		// verify ONLY the certificate chain against the pinned CA below.
		InsecureSkipVerify: true,
		MinVersion:         tls.VersionTLS13,
		MaxVersion:         tls.VersionTLS13,
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 {
				return fmt.Errorf("gateway presented no certificate")
			}
			leaf, err := x509.ParseCertificate(rawCerts[0])
			if err != nil {
				return fmt.Errorf("parse gateway certificate: %w", err)
			}
			opts := x509.VerifyOptions{
				Roots:         caPool,
				Intermediates: x509.NewCertPool(),
				KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}
			for _, raw := range rawCerts[1:] {
				ic, err := x509.ParseCertificate(raw)
				if err != nil {
					return fmt.Errorf("parse intermediate certificate: %w", err)
				}
				opts.Intermediates.AddCert(ic)
			}
			// Verify chain against the pinned CA. DNSName is intentionally
			// left empty so NO host-name/IP check is performed.
			if _, err := leaf.Verify(opts); err != nil {
				return fmt.Errorf("gateway certificate not signed by trusted CA: %w", err)
			}
			return nil
		},
	}, nil
}
