package gateway

import (
	"context"
	"fmt"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/nexTunnel/nexTunnel/internal/certs"
	"github.com/nexTunnel/nexTunnel/internal/config"
	"github.com/nexTunnel/nexTunnel/internal/log"
	"github.com/nexTunnel/nexTunnel/internal/pb"
)

const (
	sendChanSize    = 256
	heartbeatInterval = 15 * time.Second
	recvTimeout       = 90 * time.Second // 6x heartbeat interval
)

// Server is the Gateway gRPC server.
type Server struct {
	cfg    *config.GatewayConfig
	hub    *Hub
	nodeSrv *grpc.Server
	clientSrv *grpc.Server
}

// NewServer creates a new Gateway server.
func NewServer(cfg *config.GatewayConfig) (*Server, error) {
	return &Server{
		cfg: cfg,
		hub: NewHub(),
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

	// Start node gRPC server with mTLS
	nodeSrv := grpc.NewServer(grpc.Creds(creds))
	pb.RegisterNodeServiceServer(nodeSrv, &nodeServiceImpl{hub: s.hub})
	s.nodeSrv = nodeSrv

	// Start client gRPC server with mTLS
	clientSrv := grpc.NewServer(grpc.Creds(creds))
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

	var nodeName string

	// Start send loop
	go func() {
		defer close(done)
		for msg := range sendCh {
			if err := stream.Send(msg); err != nil {
				log.Errorf("Node send error: %v", err)
				return
			}
		}
	}()

	// Receive loop
	for {
		msg, err := stream.Recv()
		if err != nil {
			// UnregisterNode will close sendCh and wait for done
			if nodeName != "" {
				s.hub.UnregisterNode(nodeName)
			} else {
				// If not registered yet, just clean up
				close(sendCh)
				<-done
			}
			return err
		}

		switch p := msg.Payload.(type) {
		case *pb.NodeMessage_Register:
			nodeName = p.Register.NodeName
			s.hub.RegisterNode(nodeName, p.Register.Backends, stream, sendCh, done)

			// Start heartbeat monitor for this node
			go s.monitorNode(ctx, nodeName, stream, sendCh)

		default:
			if nodeName != "" {
				s.hub.HandleNodeMessage(nodeName, msg)
			}
		}
	}
}

func (s *nodeServiceImpl) monitorNode(ctx context.Context, nodeName string, stream pb.NodeService_StreamServer, sendCh chan *pb.NodeMessage) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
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

	var clientName string

	// Start send loop
	go func() {
		defer close(done)
		for msg := range sendCh {
			if err := stream.Send(msg); err != nil {
				log.Errorf("Client send error: %v", err)
				return
			}
		}
	}()

	// Receive loop
	for {
		msg, err := stream.Recv()
		if err != nil {
			// UnregisterClient will close sendCh and wait for done
			if clientName != "" {
				s.hub.UnregisterClient(clientName)
			} else {
				// If not registered yet, just clean up
				close(sendCh)
				<-done
			}
			return err
		}

		switch p := msg.Payload.(type) {
		case *pb.ClientMessage_Register:
			clientName = p.Register.ClientName
			s.hub.RegisterClient(clientName, stream, sendCh, done)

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
