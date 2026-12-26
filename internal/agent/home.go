package agent

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/nexTunnel/nexTunnel/internal/config"
	"github.com/nexTunnel/nexTunnel/internal/log"
	"github.com/nexTunnel/nexTunnel/internal/pb"
)

const (
	backendReadBufferSize = 32 * 1024
	tunnelSendBufferSize  = 64
)

// HomeAgent implements the Home Agent role.
type HomeAgent struct {
	*BaseAgent
	tunnels map[string]*homeTunnel
	mu      sync.Mutex
}

type homeTunnel struct {
	ID          string
	BackendName string
	Conn        net.Conn
	Closed      chan struct{}
}

// NewHomeAgent creates a new HomeAgent.
func NewHomeAgent(cfg *config.AgentConfig) *HomeAgent {
	return &HomeAgent{
		BaseAgent: NewBaseAgent(cfg),
		tunnels:   make(map[string]*homeTunnel),
	}
}

// Run starts the Home Agent.
func (h *HomeAgent) Run(ctx context.Context) {
	h.RunWithReconnect(ctx, h.runStream)
}

func (h *HomeAgent) runStream(ctx context.Context) error {
	// Open bidirectional stream to Gateway
	stream, err := h.NodeClient.Stream(ctx)
	if err != nil {
		return fmt.Errorf("open node stream: %w", err)
	}

	log.Infof("Node stream opened, registering as %s", h.Config.NodeName)

	// Send registration
	backends := make([]*pb.Backend, 0, len(h.Config.Backends))
	for _, b := range h.Config.Backends {
		backends = append(backends, &pb.Backend{
			Name:    b.Name,
			Address: b.Address,
		})
	}

	regMsg := &pb.NodeMessage{
		Payload: &pb.NodeMessage_Register{
			Register: &pb.NodeRegister{
				NodeName: h.Config.NodeName,
				Backends: backends,
			},
		},
	}
	if err := stream.Send(regMsg); err != nil {
		return fmt.Errorf("send registration: %w", err)
	}
	log.Infof("Registered with Gateway as node %s", h.Config.NodeName)

	// Start heartbeat
	hbDone := h.StartHeartbeat(ctx, true, func(msg interface{}) error {
		if nm, ok := msg.(*pb.NodeMessage); ok {
			return stream.Send(nm)
		}
		return nil
	})
	defer close(hbDone)

	// Send channel for outgoing messages
	sendCh := make(chan *pb.NodeMessage, tunnelSendBufferSize)
	sendDone := make(chan struct{})

	// Send loop
	go func() {
		defer close(sendDone)
		for msg := range sendCh {
			if err := stream.Send(msg); err != nil {
				log.Errorf("Send error: %v", err)
				return
			}
		}
	}()

	// Receive loop
	for {
		msg, err := stream.Recv()
		if err != nil {
			close(sendCh)
			<-sendDone
			h.closeAllTunnels()
			return fmt.Errorf("recv error: %w", err)
		}

		switch p := msg.Payload.(type) {
		case *pb.NodeMessage_TunnelOpen:
			go h.handleTunnelOpen(sendCh, p.TunnelOpen)
		case *pb.NodeMessage_TunnelData:
			h.handleTunnelData(p.TunnelData)
		case *pb.NodeMessage_TunnelClose:
			h.handleTunnelClose(p.TunnelClose.TunnelId)
		case *pb.NodeMessage_Heartbeat:
			// Heartbeat from gateway, connection is alive
		default:
			log.Warnf("Unknown message type from gateway")
		}
	}
}

func (h *HomeAgent) handleTunnelOpen(sendCh chan *pb.NodeMessage, req *pb.TunnelOpen) {
	// Find backend address
	var backendAddr string
	for _, b := range h.Config.Backends {
		if b.Name == req.BackendName {
			backendAddr = b.Address
			break
		}
	}
	if backendAddr == "" {
		log.Errorf("Tunnel %s: backend %s not found", req.TunnelId, req.BackendName)
		sendCh <- &pb.NodeMessage{
			Payload: &pb.NodeMessage_TunnelError{
				TunnelError: &pb.TunnelError{
					TunnelId: req.TunnelId,
					Message:  fmt.Sprintf("backend %s not found", req.BackendName),
				},
			},
		}
		return
	}

	// Connect to backend
	conn, err := net.DialTimeout("tcp", backendAddr, 5*time.Second)
	if err != nil {
		log.Errorf("Tunnel %s: failed to connect to backend %s: %v", req.TunnelId, backendAddr, err)
		sendCh <- &pb.NodeMessage{
			Payload: &pb.NodeMessage_TunnelError{
				TunnelError: &pb.TunnelError{
					TunnelId: req.TunnelId,
					Message:  fmt.Sprintf("backend connection failed: %v", err),
				},
			},
		}
		return
	}

	// Create tunnel
	tunnel := &homeTunnel{
		ID:          req.TunnelId,
		BackendName: req.BackendName,
		Conn:        conn,
		Closed:      make(chan struct{}),
	}

	h.mu.Lock()
	h.tunnels[req.TunnelId] = tunnel
	h.mu.Unlock()

	log.Infof("Tunnel %s: connected to backend %s (%s), client=%s", req.TunnelId, req.BackendName, backendAddr, req.ClientName)

	// Send ack
	sendCh <- &pb.NodeMessage{
		Payload: &pb.NodeMessage_TunnelOpenAck{
			TunnelOpenAck: &pb.TunnelOpenAck{TunnelId: req.TunnelId},
		},
	}

	// Start forwarding from backend to tunnel
	go h.forwardBackendToTunnel(sendCh, tunnel)
}

func (h *HomeAgent) forwardBackendToTunnel(sendCh chan *pb.NodeMessage, tunnel *homeTunnel) {
	buf := make([]byte, backendReadBufferSize)
	for {
		select {
		case <-tunnel.Closed:
			return
		default:
		}

		n, err := tunnel.Conn.Read(buf)
		if n > 0 {
			// Copy data to avoid race condition
			data := make([]byte, n)
			copy(data, buf[:n])

			select {
			case sendCh <- &pb.NodeMessage{
				Payload: &pb.NodeMessage_TunnelData{
					TunnelData: &pb.TunnelData{TunnelId: tunnel.ID, Data: data},
				},
			}:
			case <-tunnel.Closed:
				return
			}
		}
		if err != nil {
			if err != io.EOF {
				log.Debugf("Tunnel %s: backend read error: %v", tunnel.ID, err)
			}
			// Backend disconnected, close tunnel
			h.handleTunnelClose(tunnel.ID)
			sendCh <- &pb.NodeMessage{
				Payload: &pb.NodeMessage_TunnelClose{
					TunnelClose: &pb.TunnelClose{TunnelId: tunnel.ID},
				},
			}
			return
		}
	}
}

func (h *HomeAgent) handleTunnelData(data *pb.TunnelData) {
	h.mu.Lock()
	tunnel, ok := h.tunnels[data.TunnelId]
	h.mu.Unlock()

	if !ok {
		return
	}

	_, err := tunnel.Conn.Write(data.Data)
	if err != nil {
		log.Debugf("Tunnel %s: backend write error: %v", data.TunnelId, err)
		h.handleTunnelClose(data.TunnelId)
	}
}

func (h *HomeAgent) handleTunnelClose(tunnelID string) {
	h.mu.Lock()
	tunnel, ok := h.tunnels[tunnelID]
	if ok {
		delete(h.tunnels, tunnelID)
	}
	h.mu.Unlock()

	if ok {
		close(tunnel.Closed)
		tunnel.Conn.Close()
		log.Infof("Tunnel %s closed", tunnelID)
	}
}

func (h *HomeAgent) closeAllTunnels() {
	h.mu.Lock()
	tunnels := make([]*homeTunnel, 0, len(h.tunnels))
	for _, t := range h.tunnels {
		tunnels = append(tunnels, t)
	}
	h.tunnels = make(map[string]*homeTunnel)
	h.mu.Unlock()

	for _, t := range tunnels {
		close(t.Closed)
		t.Conn.Close()
	}
}
