package agent

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	"github.com/nexTunnel/nexTunnel/internal/certs"
	"github.com/nexTunnel/nexTunnel/internal/config"
	"github.com/nexTunnel/nexTunnel/internal/log"
	"github.com/nexTunnel/nexTunnel/internal/pb"
)

const (
	reconnectDelay    = 3 * time.Second
	maxReconnectDelay = 30 * time.Second
	// heartbeatInterval is the application-level heartbeat interval
	// (Heartbeat DATA frames sent by agents to the Gateway and by the
	// Gateway to nodes). Unified to 5 minutes to minimize idle traffic.
	heartbeatInterval = 5 * time.Minute
	// grpcKeepaliveInterval is the HTTP/2 keepalive PING interval.
	// Set to 60s so the agent emits outbound traffic often enough to keep
	// NAT/route mappings alive. The 5min application heartbeat alone is too
	// sparse: home NAT idle timeouts (commonly 30s-5min) can expire the
	// mapping between heartbeats, silently killing the connection (symptom:
	// "keepalive ping failed to receive ACK within timeout").
	// The Gateway relaxes its keepalive enforcement MinTime to 25s (see
	// internal/gateway/server.go) so these 60s PINGs are accepted, and BDP
	// auto-tuning is disabled on the agent (initialConnWindowSize below) so
	// no extra BDP PINGs are emitted while data is flowing. Without both,
	// the Gateway would terminate connections with ENHANCE_YOUR_CALM /
	// too_many_pings (grpc-go server default: MinTime=5min, 3 strikes -> GOAWAY).
	grpcKeepaliveInterval = 60 * time.Second
	// initialConnWindowSize disables grpc-go's BDP auto-tuning and pins the
	// connection flow-control window to a fixed 1 MiB. BDP emits a PING per
	// received DATA frame (~1/RTT during transfers) which would trip the
	// Gateway's ping-strike enforcement. Any value >= grpc-go's defaultWindowSize
	// (65535) turns the dynamic window (and thus BDP) off.
	initialConnWindowSize = 1 << 20
	dialTimeout           = 10 * time.Second
)

// BaseAgent contains common agent functionality.
type BaseAgent struct {
	Config     *config.AgentConfig
	GRPCConn   *grpc.ClientConn
	NodeClient pb.NodeServiceClient
	ClientCl   pb.ClientServiceClient
}

// NewBaseAgent creates a new base agent.
func NewBaseAgent(cfg *config.AgentConfig) *BaseAgent {
	return &BaseAgent{Config: cfg}
}

// ConnectToGateway establishes a gRPC connection to the Gateway with mTLS.
func (a *BaseAgent) ConnectToGateway(ctx context.Context) error {
	// Extract server name from VPS address for TLS verification
	serverName := extractHost(a.Config.VPSAddress)

	// Create TLS config from embedded certificates
	tlsConfig, err := certs.NewClientTLSConfig(serverName)
	if err != nil {
		return fmt.Errorf("create TLS config: %w", err)
	}

	creds := credentials.NewTLS(tlsConfig)

	// Keepalive parameters: 60s PING interval keeps NAT mappings alive; the
	// Gateway's enforcement MinTime (25s) accepts them. Timeout=20s: only
	// declare the connection dead after 20s without a PING ACK, so transient
	// public-internet jitter (a couple of lost PINGs) does not trigger a
	// reconnect. The Gateway's tunnel grace period (default 30s, see
	// config.GatewayConfig) covers the short reconnect window, so tunnels
	// survive the blip.
	kp := keepalive.ClientParameters{
		Time:                grpcKeepaliveInterval,
		Timeout:             20 * time.Second,
		PermitWithoutStream: true,
	}

	// Use a dedicated dial timeout so a failing handshake (e.g. TLS cert
	// mismatch) fails fast with a concrete error instead of blocking forever.
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()

	conn, err := grpc.DialContext(dialCtx, a.Config.VPSAddress,
		grpc.WithTransportCredentials(creds),
		grpc.WithKeepaliveParams(kp),
		// Disable BDP auto-tuning (no BDP PINGs) + fixed 1MiB conn window.
		grpc.WithInitialConnWindowSize(initialConnWindowSize),
		grpc.WithBlock(),
		grpc.WithReturnConnectionError(),
	)
	if err != nil {
		return fmt.Errorf("dial gateway: %w", err)
	}

	a.GRPCConn = conn
	a.NodeClient = pb.NewNodeServiceClient(conn)
	a.ClientCl = pb.NewClientServiceClient(conn)

	log.Infof("Connected to Gateway at %s", a.Config.VPSAddress)
	return nil
}

// Close closes the gRPC connection.
func (a *BaseAgent) Close() {
	if a.GRPCConn != nil {
		a.GRPCConn.Close()
	}
}

// StartHeartbeat starts a heartbeat goroutine that sends periodic heartbeats.
// Returns a channel that is closed when the heartbeat should stop.
func (a *BaseAgent) StartHeartbeat(ctx context.Context, isNode bool, sendFn func(interface{}) error) chan struct{} {
	done := make(chan struct{})
	ticker := time.NewTicker(heartbeatInterval)

	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-ticker.C:
				ts := time.Now().Unix()
				var err error
				if isNode {
					err = sendFn(&pb.NodeMessage{
						Payload: &pb.NodeMessage_Heartbeat{
							Heartbeat: &pb.Heartbeat{Timestamp: ts},
						},
					})
				} else {
					err = sendFn(&pb.ClientMessage{
						Payload: &pb.ClientMessage_Heartbeat{
							Heartbeat: &pb.Heartbeat{Timestamp: ts},
						},
					})
				}
				if err != nil {
					log.Warnf("Heartbeat send failed: %v", err)
					return
				}
			}
		}
	}()

	return done
}

// RunWithReconnect runs the given function with automatic reconnection.
// The function should return an error if the connection is lost.
func (a *BaseAgent) RunWithReconnect(ctx context.Context, runFn func(ctx context.Context) error) {
	delay := reconnectDelay

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		log.Infof("Connecting to Gateway...")

		// Connect
		if err := a.ConnectToGateway(ctx); err != nil {
			log.Errorf("Failed to connect: %v, retrying in %v", err, delay)
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			delay = minDuration(delay*2, maxReconnectDelay)
			continue
		}

		// Reset delay on successful connection
		delay = reconnectDelay

		// Run the main logic
		err := runFn(ctx)
		if err != nil && ctx.Err() == nil {
			log.Warnf("Connection lost: %v, reconnecting in %v", err, delay)
		}

		a.Close()

		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = minDuration(delay*2, maxReconnectDelay)
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

// extractHost extracts the hostname/IP from an address string (host:port).
func extractHost(address string) string {
	for i := len(address) - 1; i >= 0; i-- {
		if address[i] == ':' {
			return address[:i]
		}
	}
	return address
}
