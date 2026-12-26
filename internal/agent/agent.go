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
	heartbeatInterval = 15 * time.Second
	dialTimeout       = 10 * time.Second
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

	// Keepalive parameters
	kp := keepalive.ClientParameters{
		Time:                heartbeatInterval,
		Timeout:             5 * time.Second,
		PermitWithoutStream: true,
	}

	// Use a dedicated dial timeout so a failing handshake (e.g. TLS cert
	// mismatch) fails fast with a concrete error instead of blocking forever.
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()

	conn, err := grpc.DialContext(dialCtx, a.Config.VPSAddress,
		grpc.WithTransportCredentials(creds),
		grpc.WithKeepaliveParams(kp),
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
