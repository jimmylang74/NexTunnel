package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// Backend represents a local backend service to be tunneled.
type Backend struct {
	Name    string `yaml:"name"`
	Address string `yaml:"address"` // IP:Port
}

// ProxyMapping maps a backend to a local listen address (client side).
type ProxyMapping struct {
	NodeName    string `yaml:"node_name"`
	BackendName string `yaml:"backend_name"`
	LocalAddr   string `yaml:"local_addr"` // e.g. 0.0.0.0:8080
}

// GatewayConfig is the configuration for the Gateway Server.
type GatewayConfig struct {
	NodePort   int    `yaml:"node_port"`   // Port for Home Agents to connect
	ClientPort int    `yaml:"client_port"` // Port for Client Agents to connect
	LogFile    string `yaml:"log_file"`
	Daemon     bool   `yaml:"daemon"`
}

// HomeConfig is the configuration for the Home Agent role.
type HomeConfig struct {
	Role       string    `yaml:"role"` // "home"
	NodeName   string    `yaml:"node_name"`
	VPSAddress string    `yaml:"vps_address"`
	Backends   []Backend `yaml:"backends"`
	LogFile    string    `yaml:"log_file"`
	Daemon     bool      `yaml:"daemon"`
}

// ClientConfig is the configuration for the Client Agent role.
type ClientConfig struct {
	Role       string         `yaml:"role"` // "client"
	ClientName string         `yaml:"client_name"`
	VPSAddress string         `yaml:"vps_address"`
	Proxies    []ProxyMapping `yaml:"proxies"`
	LogFile    string         `yaml:"log_file"`
	Daemon     bool           `yaml:"daemon"`
}

// AgentConfig is a unified config that can represent either Home or Client role.
type AgentConfig struct {
	Role       string         `yaml:"role"`
	NodeName   string         `yaml:"node_name"`
	ClientName string         `yaml:"client_name"`
	VPSAddress string         `yaml:"vps_address"`
	Backends   []Backend      `yaml:"backends"`
	Proxies    []ProxyMapping `yaml:"proxies"`
	LogFile    string         `yaml:"log_file"`
	Daemon     bool           `yaml:"daemon"`
}

// LoadAgentConfig loads the agent configuration from a YAML file.
func LoadAgentConfig(path string) (*AgentConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var cfg AgentConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	return &cfg, nil
}

// SaveAgentConfig saves the agent configuration to a YAML file.
func SaveAgentConfig(path string, cfg *AgentConfig) error {
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	if err := os.WriteFile(path, data, 0644); err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	return nil
}

// LoadGatewayConfig loads the gateway configuration from a YAML file.
func LoadGatewayConfig(path string) (*GatewayConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var cfg GatewayConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	return &cfg, nil
}

// DefaultConfigPath returns the default config file path.
func DefaultConfigPath(appName string) string {
	return appName + ".yaml"
}

// ConfigExists checks if a config file exists at the given path.
func ConfigExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
