package certs

import "embed"

// embeddedFS contains the TLS certificates embedded at build time.
// The build script populates this directory with:
//   - ca.crt: Root CA certificate
//   - node.crt: This node's certificate (gateway.crt or tunnel-agent.crt)
//   - node.key: This node's private key
//
// For gateway builds: node.crt = gateway.crt, node.key = gateway.key
// For agent builds:   node.crt = tunnel-agent.crt, node.key = tunnel-agent.key
//
//go:embed embedded
var embeddedFS embed.FS

// EmbeddedCACert returns the embedded CA certificate PEM bytes.
func EmbeddedCACert() ([]byte, error) {
	return embeddedFS.ReadFile("embedded/ca.crt")
}

// EmbeddedNodeCert returns the embedded node certificate PEM bytes.
func EmbeddedNodeCert() ([]byte, error) {
	return embeddedFS.ReadFile("embedded/node.crt")
}

// EmbeddedNodeKey returns the embedded node private key PEM bytes.
func EmbeddedNodeKey() ([]byte, error) {
	return embeddedFS.ReadFile("embedded/node.key")
}
