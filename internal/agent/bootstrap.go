package agent

import (
	"context"
	"fmt"
	"time"

	"github.com/nexTunnel/nexTunnel/internal/config"
	"github.com/nexTunnel/nexTunnel/internal/log"
	"github.com/nexTunnel/nexTunnel/internal/pb"
)

// BuildClientName is set at build time via ldflags.
// Each tunnel-agent binary gets a unique human-readable client name.
var BuildClientName = "nexTunnel-client"

// Bootstrap performs first-run initialization:
// 1. Connects to Gateway
// 2. Fetches available nodes and their backends
// 3. Generates a config file with proxy mappings
func Bootstrap(vpsAddress string, configPath string) error {
	log.Infof("First run detected, bootstrapping...")
	log.Infof("VPS Address: %s", vpsAddress)

	// Create a temporary config for the bootstrap connection
	bootCfg := &config.AgentConfig{
		Role:       "client",
		ClientName: BuildClientName,
		VPSAddress: vpsAddress,
	}

	base := NewBaseAgent(bootCfg)

	// Connect to Gateway
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := base.ConnectToGateway(ctx); err != nil {
		return fmt.Errorf("connect to gateway for bootstrap: %w", err)
	}
	defer base.Close()

	// Open client stream
	stream, err := base.ClientCl.Stream(ctx)
	if err != nil {
		return fmt.Errorf("open stream for bootstrap: %w", err)
	}

	// Register
	regMsg := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Register{
			Register: &pb.ClientRegister{ClientName: bootCfg.ClientName},
		},
	}
	if err := stream.Send(regMsg); err != nil {
		return fmt.Errorf("send registration: %w", err)
	}

	// Request node list
	listMsg := &pb.ClientMessage{
		Payload: &pb.ClientMessage_ListNodes{
			ListNodes: &pb.ListNodesRequest{},
		},
	}
	if err := stream.Send(listMsg); err != nil {
		return fmt.Errorf("send list nodes request: %w", err)
	}

	// Wait for node list response
	var nodes []*pb.NodeInfo
	deadline := time.Now().Add(10 * time.Second)
	for {
		if time.Now().After(deadline) {
			return fmt.Errorf("timeout waiting for node list")
		}

		msg, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("recv node list: %w", err)
		}

		switch p := msg.Payload.(type) {
		case *pb.ClientMessage_NodeList:
			nodes = p.NodeList.Nodes
		case *pb.ClientMessage_Heartbeat:
			// Skip heartbeats while waiting
			continue
		default:
			continue
		}
		break
	}

	if len(nodes) == 0 {
		return fmt.Errorf("no nodes available on the gateway")
	}

	log.Infof("Found %d node(s):", len(nodes))
	for _, n := range nodes {
		log.Infof("  Node: %s, Backends: %d", n.NodeName, len(n.Backends))
		for _, b := range n.Backends {
			log.Infof("    - %s → %s", b.Name, b.Address)
		}
	}

	// Generate proxy mappings
	proxies := make([]config.ProxyMapping, 0)
	for _, node := range nodes {
		for _, backend := range node.Backends {
			// Extract port from backend address for local mapping
			localPort := extractPort(backend.Address)
			proxies = append(proxies, config.ProxyMapping{
				NodeName:    node.NodeName,
				BackendName: backend.Name,
				LocalAddr:   fmt.Sprintf("0.0.0.0:%s", localPort),
			})
		}
	}

	// Create and save config
	agentCfg := &config.AgentConfig{
		Role:       "client",
		ClientName: bootCfg.ClientName,
		VPSAddress: vpsAddress,
		Proxies:    proxies,
		LogFile:    "nextunnel-client.log",
		Daemon:     false,
	}

	if err := config.SaveAgentConfig(configPath, agentCfg); err != nil {
		return fmt.Errorf("save config: %w", err)
	}

	log.Infof("Config saved to %s", configPath)
	log.Infof("Bootstrap complete. Restart the agent to start proxying.")
	return nil
}

// extractPort extracts the port from an address string (IP:port).
func extractPort(address string) string {
	for i := len(address) - 1; i >= 0; i-- {
		if address[i] == ':' {
			return address[i+1:]
		}
	}
	return "0"
}
