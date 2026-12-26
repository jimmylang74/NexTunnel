package gateway

import (
	"context"
	"fmt"
	"net"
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
	sendChanSize      = 256
	heartbeatInterval = 5 * time.Minute
)

// Server is the Gateway gRPC server.
type Server struct {
	cfg       *config.GatewayConfig
	hub       *Hub
	nodeSrv   *grpc.Server
	clientSrv *grpc.Server
}

// NewServer creates a new Gateway server.
func NewServer(cfg *config.GatewayConfig) (*Server, error) {
	return &Server{
		cfg: cfg,
		hub: NewHub(cfg.GracePeriod(), cfg.BufferMaxBytes()),
	}, nil
}

// Start starts the Gateway server on configured ports.
func (s *Server) Start(ctx context.Context) error {
	// Create TLS config from embedded certificates
	tlsConfig, err := certs.NewServerTLSConfig()
	if err != nil {
		return fmt.Errorf("create TLS config: %w", err)
	}
	creds := credentials.NewTLS(tlsConfig)

	// Create node service (for Home Agents)
	nodeAddr := fmt.Sprintf(":%d", s.cfg.NodePort)
	nodeListener, err := net.Listen("tcp", nodeAddr)
	if err != nil {
		return fmt.Errorf("listen node port %d: %w", s.cfg.NodePort, err)
	}

	// Create client service (for Client Agents)
	clientAddr := fmt.Sprintf(":%d", s.cfg.ClientPort)
	clientListener, err := net.Listen("tcp", clientAddr)
	if err != nil {
		return fmt.Errorf("listen client port %d: %w", s.cfg.ClientPort, err)
	}

	// Relax keepalive enforcement. grpc-go's server default (MinTime=5min,
	// 3 strikes -> GOAWAY too_many_pings) would reject the agents' 60s
	// keepalive PINGs (sent to keep NAT mappings alive). The Gateway enforces
	// mTLS (only CA-signed agents connect), so a lenient policy is safe: it
	// guards only against our own misconfiguration, not malicious clients.
	kep := keepalive.EnforcementPolicy{
		MinTime:             25 * time.Second,
		PermitWithoutStream: true,
	}

	// Start node gRPC server with mTLS
	nodeSrv := grpc.NewServer(grpc.Creds(creds), grpc.KeepaliveEnforcementPolicy(kep))
	pb.RegisterNodeServiceServer(nodeSrv, &nodeServiceImpl{hub: s.hub})
	s.nodeSrv = nodeSrv

	// Start client gRPC server with mTLS
	clientSrv := grpc.NewServer(grpc.Creds(creds), grpc.KeepaliveEnforcementPolicy(kep))
	pb.RegisterClientServiceServer(clientSrv, &clientServiceImpl{hub: s.hub})
	s.clientSrv = clientSrv

	// Serve in goroutines
	go func() {
		log.Infof("Gateway node service listening on %s", nodeAddr)
		if err := nodeSrv.Serve(nodeListener); err != nil {
			log.Errorf("Node server error: %v", err)
		}
	}()

	go func() {
		log.Infof("Gateway client service listening on %s", clientAddr)
		if err := clientSrv.Serve(clientListener); err != nil {
			log.Errorf("Client server error: %v", err)
		}
	}()

	// Wait for context cancellation
	<-ctx.Done()
	log.Infof("Gateway shutting down...")
	s.nodeSrv.GracefulStop()
	s.clientSrv.GracefulStop()
	s.hub.Shutdown()
	return nil
}

// Hub returns the server's hub.
func (s *Server) Hub() *Hub {
	return s.hub
}

// ==================== Node Service Implementation ====================

type nodeServiceImpl struct {
	pb.UnimplementedNodeServiceServer
	hub *Hub
}

func (s *nodeServiceImpl) Stream(stream pb.NodeService_StreamServer) error {
	ctx := stream.Context()
	sendCh := make(chan *pb.NodeMessage, sendChanSize)
	done := make(chan struct{})
	// stopCh terminates the send loop and the heartbeat monitor for THIS
	// stream. sendCh is intentionally NEVER closed: closing a channel that
	// other goroutines (monitorNode, hub senders) may still write to causes
	// "panic: send on closed channel" (observed in production). Instead,
	// every sender selects on stopCh, and teardown just closes stopCh.
	stopCh := make(chan struct{})

	var nodeName string

	// Start send loop
	go func() {
		defer close(done)
		for {
			select {
			case msg := <-sendCh:
				if err := stream.Send(msg); err != nil {
					log.Errorf("Node send error: %v", err)
					return
				}
			case <-stopCh:
				return
			}
		}
	}()

	// Receive loop
	for {
		msg, err := stream.Recv()
		if err != nil {
			// Remove the node from the hub if this stream still owns the
			// current registration (identity-checked; a stale stream is a
			// no-op). The hub never closes stopCh — the stream owns it.
			if nodeName != "" {
				s.hub.UnregisterNode(nodeName, stopCh)
			}
			// Terminate this stream's send loop (single close, stream-owned),
			// then wait for it to exit before returning.
			close(stopCh)
			<-done
			return err
		}

		switch p := msg.Payload.(type) {
		case *pb.NodeMessage_Register:
			nodeName = p.Register.NodeName
			s.hub.RegisterNode(nodeName, p.Register.Backends, stream, sendCh, done, stopCh)

			// Start heartbeat monitor for this node
			go s.monitorNode(ctx, nodeName, stopCh, sendCh)

		default:
			if nodeName != "" {
				s.hub.HandleNodeMessage(nodeName, msg)
			}
		}
	}
}

func (s *nodeServiceImpl) monitorNode(ctx context.Context, nodeName string, stopCh <-chan struct{}, sendCh chan *pb.NodeMessage) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-stopCh:
			return
		case <-ticker.C:
			// Send heartbeat to node
			msg := &pb.NodeMessage{
				Payload: &pb.NodeMessage_Heartbeat{
					Heartbeat: &pb.Heartbeat{Timestamp: time.Now().Unix()},
				},
			}
			select {
			case sendCh <- msg:
			case <-stopCh:
				return
			default:
				log.Warnf("Node %s send channel full, may be disconnected", nodeName)
				return
			}
		}
	}
}

// ==================== Client Service Implementation ====================

type clientServiceImpl struct {
	pb.UnimplementedClientServiceServer
	hub *Hub
}

func (s *clientServiceImpl) Stream(stream pb.ClientService_StreamServer) error {
	sendCh := make(chan *pb.ClientMessage, sendChanSize)
	done := make(chan struct{})
	// stopCh terminates this stream's send loop; sendCh is never closed
	// (see the node Stream for the rationale — avoids send-on-closed panic).
	stopCh := make(chan struct{})

	var clientName string

	// Start send loop
	go func() {
		defer close(done)
		for {
			select {
			case msg := <-sendCh:
				if err := stream.Send(msg); err != nil {
					log.Errorf("Client send error: %v", err)
					return
				}
			case <-stopCh:
				return
			}
		}
	}()

	// Receive loop
	for {
		msg, err := stream.Recv()
		if err != nil {
			// Remove the client from the hub if this stream still owns the
			// current registration (identity-checked; a stale stream is a
			// no-op). The hub never closes stopCh — the stream owns it.
			if clientName != "" {
				s.hub.UnregisterClient(clientName, stopCh)
			}
			// Terminate this stream's send loop (single close, stream-owned),
			// then wait for it to exit before returning.
			close(stopCh)
			<-done
			return err
		}

		switch p := msg.Payload.(type) {
		case *pb.ClientMessage_Register:
			clientName = p.Register.ClientName
			s.hub.RegisterClient(clientName, stream, sendCh, done, stopCh)

		default:
			if clientName != "" {
				// Handle list_nodes request specially
				if _, ok := p.(*pb.ClientMessage_ListNodes); ok {
					s.hub.SendNodeList(clientName)
				} else {
					s.hub.HandleClientMessage(clientName, msg)
				}
			}
		}
	}
}
