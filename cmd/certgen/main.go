package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

const (
	caValidityYears   = 20
	certValidityYears = 10
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "init":
		cmdInit(os.Args[2:])
	case "issue":
		cmdIssue(os.Args[2:])
	case "help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "Unknown command: %s\n", os.Args[1])
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`NexTunnel Certificate Generator

Usage:
  certgen init    [--ca-dir DIR]           Generate root CA certificate and key
  certgen issue   [--ca-dir DIR] [--out-dir DIR] [--type TYPE] [--name NAME]
                                          Issue a node certificate signed by CA

Commands:
  init            Generate a new root CA (ca.crt + ca.key)
  issue           Issue a new certificate signed by an existing CA

Flags for 'init':
  --ca-dir        Output directory for CA files (default: current dir)

Flags for 'issue':
  --ca-dir        Directory containing ca.crt and ca.key (required)
  --out-dir       Output directory for generated cert/key (default: current dir)
  --type          Certificate type: agent, gateway (required)
  --name          Node name for CN field (required)
  --ips           Comma-separated IP SANs (optional)
  --dns           Comma-separated DNS SANs (optional)`)
}

func cmdInit(args []string) {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	caDir := fs.String("ca-dir", ".", "Output directory for CA files")
	fs.Parse(args)

	if err := os.MkdirAll(*caDir, 0755); err != nil {
		fatal("mkdir: %v", err)
	}

	caCertPath := filepath.Join(*caDir, "ca.crt")
	caKeyPath := filepath.Join(*caDir, "ca.key")

	// Check if CA already exists
	if _, err := os.Stat(caCertPath); err == nil {
		fatal("CA already exists at %s. Remove it first or use a different --ca-dir.", caCertPath)
	}

	// Generate CA key
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		fatal("generate key: %v", err)
	}

	// Create CA certificate template
	serialNumber, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		fatal("generate serial: %v", err)
	}

	template := &x509.Certificate{
		SerialNumber: serialNumber,
		Subject: pkix.Name{
			Organization: []string{"NexTunnel"},
			CommonName:   "NexTunnel Root CA",
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().AddDate(caValidityYears, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        false,
	}

	// Self-sign
	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		fatal("create certificate: %v", err)
	}

	// Write ca.crt
	certFile, err := os.Create(caCertPath)
	if err != nil {
		fatal("create ca.crt: %v", err)
	}
	defer certFile.Close()
	pem.Encode(certFile, &pem.Block{Type: "CERTIFICATE", Bytes: certDER})

	// Write ca.key
	keyFile, err := os.Create(caKeyPath)
	if err != nil {
		fatal("create ca.key: %v", err)
	}
	defer keyFile.Close()
	keyBytes, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		fatal("marshal key: %v", err)
	}
	pem.Encode(keyFile, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes})

	fmt.Printf("CA generated successfully:\n  %s\n  %s\n", caCertPath, caKeyPath)
}

func cmdIssue(args []string) {
	fs := flag.NewFlagSet("issue", flag.ExitOnError)
	caDir := fs.String("ca-dir", "", "CA directory (required)")
	outDir := fs.String("out-dir", ".", "Output directory")
	certType := fs.String("type", "", "Certificate type: agent or gateway (required)")
	name := fs.String("name", "", "Node name (required)")
	ips := fs.String("ips", "", "Comma-separated IP SANs")
	dns := fs.String("dns", "", "Comma-separated DNS SANs")
	fs.Parse(args)

	if *caDir == "" || *certType == "" || *name == "" {
		fatal("--ca-dir, --type, and --name are required")
	}

	if err := os.MkdirAll(*outDir, 0755); err != nil {
		fatal("mkdir: %v", err)
	}

	// Load CA certificate and key
	caCertPath := filepath.Join(*caDir, "ca.crt")
	caKeyPath := filepath.Join(*caDir, "ca.key")

	caCertPEM, err := os.ReadFile(caCertPath)
	if err != nil {
		fatal("read ca.crt: %v", err)
	}
	caKeyPEM, err := os.ReadFile(caKeyPath)
	if err != nil {
		fatal("read ca.key: %v", err)
	}

	block, _ := pem.Decode(caCertPEM)
	if block == nil {
		fatal("invalid ca.crt PEM")
	}
	caCert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		fatal("parse ca.crt: %v", err)
	}

	block, _ = pem.Decode(caKeyPEM)
	if block == nil {
		fatal("invalid ca.key PEM")
	}
	caKey, err := x509.ParseECPrivateKey(block.Bytes)
	if err != nil {
		fatal("parse ca.key: %v", err)
	}

	// Generate node key
	nodeKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		fatal("generate node key: %v", err)
	}

	// Create node certificate template
	serialNumber, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		fatal("generate serial: %v", err)
	}

	template := &x509.Certificate{
		SerialNumber: serialNumber,
		Subject: pkix.Name{
			Organization: []string{"NexTunnel"},
			CommonName:   *name,
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().AddDate(certValidityYears, 0, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		BasicConstraintsValid: true,
		IsCA:                  false,
	}

	// Set extended key usage based on type
	switch *certType {
	case "gateway":
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	case "agent":
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}
	default:
		fatal("invalid type: %s (must be 'agent' or 'gateway')", *certType)
	}

	// Add IP SANs
	if *ips != "" {
		for _, ipStr := range splitAndTrim(*ips) {
			ip := net.ParseIP(ipStr)
			if ip == nil {
				fatal("invalid IP: %s", ipStr)
			}
			template.IPAddresses = append(template.IPAddresses, ip)
		}
	}

	// Add DNS SANs
	if *dns != "" {
		for _, d := range splitAndTrim(*dns) {
			template.DNSNames = append(template.DNSNames, d)
		}
	}

	// Add the node name as DNS SAN
	template.DNSNames = append(template.DNSNames, *name)

	// Sign certificate
	certDER, err := x509.CreateCertificate(rand.Reader, template, caCert, &nodeKey.PublicKey, caKey)
	if err != nil {
		fatal("create certificate: %v", err)
	}

	// Determine output file names
	var certName, keyName string
	switch *certType {
	case "gateway":
		certName = "gateway.crt"
		keyName = "gateway.key"
	case "agent":
		certName = "tunnel-agent.crt"
		keyName = "tunnel-agent.key"
	}

	certPath := filepath.Join(*outDir, certName)
	keyPath := filepath.Join(*outDir, keyName)

	// Write certificate
	certFile, err := os.Create(certPath)
	if err != nil {
		fatal("create %s: %v", certPath, err)
	}
	defer certFile.Close()
	pem.Encode(certFile, &pem.Block{Type: "CERTIFICATE", Bytes: certDER})

	// Write key
	keyFile, err := os.Create(keyPath)
	if err != nil {
		fatal("create %s: %v", keyPath, err)
	}
	defer keyFile.Close()
	keyBytes, err := x509.MarshalECPrivateKey(nodeKey)
	if err != nil {
		fatal("marshal key: %v", err)
	}
	pem.Encode(keyFile, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes})

	fmt.Printf("Certificate issued successfully:\n  %s\n  %s\n", certPath, keyPath)
}

func splitAndTrim(s string) []string {
	var result []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			part := trimSpace(s[start:i])
			if part != "" {
				result = append(result, part)
			}
			start = i + 1
		}
	}
	part := trimSpace(s[start:])
	if part != "" {
		result = append(result, part)
	}
	return result
}

func trimSpace(s string) string {
	start, end := 0, len(s)
	for start < end && (s[start] == ' ' || s[start] == '\t') {
		start++
	}
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t') {
		end--
	}
	return s[start:end]
}

func fatal(format string, v ...interface{}) {
	fmt.Fprintf(os.Stderr, "Error: "+format+"\n", v...)
	os.Exit(1)
}
