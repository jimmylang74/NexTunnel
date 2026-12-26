package config

import (
	"fmt"
	"os"
	"time"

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
	// TunnelGracePeriodSec is how long the Gateway keeps a tunnel's route alive
	// after one endpoint (client or node) briefly disconnects, waiting for it to
	// reconnect. If the endpoint reconnects within this window, the tunnel resumes
	// seamlessly (routes re-attach, buffered data is flushed). If the window
	// expires, the tunnel is torn down. 0 or unset defaults to 30s.
	TunnelGracePeriodSec int `yaml:"tunnel_grace_period_sec"`
	// TunnelBufferMaxKB is the per-tunnel cap (in KB) for data buffered while an
	// endpoint is suspended. Prevents unbounded memory growth during long gaps.
	// 0 or unset defaults to 4096 (4 MiB).
	TunnelBufferMaxKB int `yaml:"tunnel_buffer_max_kb"`
}

// DefaultTunnelGracePeriodSec is the default grace period (seconds) used when
// the config does not specify one.
const DefaultTunnelGracePeriodSec = 30

// DefaultTunnelBufferMaxKB is the default per-tunnel buffer cap (KB) used when
// the config does not specify one.
const DefaultTunnelBufferMaxKB = 4096

// GracePeriod returns the configured tunnel grace period as a time.Duration,
// falling back to DefaultTunnelGracePeriodSec when unset or non-positive.
func (c *GatewayConfig) GracePeriod() time.Duration {
	if c.TunnelGracePeriodSec > 0 {
		return time.Duration(c.TunnelGracePeriodSec) * time.Second
	}
	return DefaultTunnelGracePeriodSec * time.Second
}

// BufferMaxBytes returns the configured per-tunnel buffer cap in bytes,
// falling back to DefaultTunnelBufferMaxKB when unset or non-positive.
func (c *GatewayConfig) BufferMaxBytes() int {
	if c.TunnelBufferMaxKB > 0 {
		return c.TunnelBufferMaxKB * 1024
	}
	return DefaultTunnelBufferMaxKB * 1024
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
	// TunnelBufferMaxKB is the per-tunnel cap (in KB) for data buffered
	// locally while the gateway link is down (upstream data from local
	// connections on the client side, downstream data from backends on the
	// home side). When the cap is exceeded the tunnel is closed instead of
	// growing memory without bound. 0 or unset defaults to 4096 (4 MiB).
	// Keep this in mind relative to the Gateway's tunnel_grace_period_sec:
	// the agent buffers for as long as the link is down, bounded by this cap.
	TunnelBufferMaxKB int `yaml:"tunnel_buffer_max_kb"`
}

// DefaultAgentTunnelBufferMaxKB is the default per-tunnel suspend buffer cap
// (KB) used when the agent config does not specify one.
const DefaultAgentTunnelBufferMaxKB = 4096

// AgentBufferMaxBytes returns the configured per-tunnel suspend buffer cap
// in bytes, falling back to DefaultAgentTunnelBufferMaxKB when unset or
// non-positive.
func (c *AgentConfig) AgentBufferMaxBytes() int {
	if c.TunnelBufferMaxKB > 0 {
		return c.TunnelBufferMaxKB * 1024
	}
	return DefaultAgentTunnelBufferMaxKB * 1024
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
