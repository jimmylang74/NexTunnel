package agent

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nexTunnel/nexTunnel/internal/config"
	"github.com/nexTunnel/nexTunnel/internal/log"
	"github.com/nexTunnel/nexTunnel/internal/pb"
)

const (
	clientTunnelTimeout = 10 * time.Second
	clientReadBuffer    = 32 * 1024
)

// ClientAgent implements the Client Agent role.
type ClientAgent struct {
	*BaseAgent
	stream      pb.ClientService_StreamClient
	sendCh      chan *pb.ClientMessage
	tunnels     map[string]*clientTunnel
	mu          sync.Mutex
	tunnelIDSeq uint64
}

type clientTunnel struct {
	ID          string
	NodeName    string
	BackendName string
	LocalConn   net.Conn
	Acked       chan struct{}
	Closed      chan struct{}
}

// NewClientAgent creates a new ClientAgent.
func NewClientAgent(cfg *config.AgentConfig) *ClientAgent {
	return &ClientAgent{
		BaseAgent: NewBaseAgent(cfg),
		tunnels:   make(map[string]*clientTunnel),
	}
}

// Run starts the Client Agent.
func (c *ClientAgent) Run(ctx context.Context) {
	// Start local proxies first (they will queue tunnels until connected)
	proxyCtx, proxyCancel := context.WithCancel(ctx)
	defer proxyCancel()

	var wg sync.WaitGroup
	for _, proxy := range c.Config.Proxies {
		wg.Add(1)
		go func(p config.ProxyMapping) {
			defer wg.Done()
			c.startLocalProxy(proxyCtx, p)
		}(proxy)
	}

	// Run the main stream connection with reconnect
	c.RunWithReconnect(ctx, c.runStream)
	wg.Wait()
}

func (c *ClientAgent) runStream(ctx context.Context) error {
	// Open bidirectional stream to Gateway
	stream, err := c.ClientCl.Stream(ctx)
	if err != nil {
		return fmt.Errorf("open client stream: %w", err)
	}
	c.stream = stream

	log.Infof("Client stream opened, registering as %s", c.Config.ClientName)

	// Send registration
	regMsg := &pb.ClientMessage{
		Payload: &pb.ClientMessage_Register{
			Register: &pb.ClientRegister{ClientName: c.Config.ClientName},
		},
	}
	if err := stream.Send(regMsg); err != nil {
		return fmt.Errorf("send registration: %w", err)
	}
	log.Infof("Registered with Gateway as client %s", c.Config.ClientName)

	// Set up send channel
	sendCh := make(chan *pb.ClientMessage, tunnelSendBufferSize)
	c.sendCh = sendCh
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

	// Start heartbeat
	hbDone := c.StartHeartbeat(ctx, false, func(msg interface{}) error {
		if cm, ok := msg.(*pb.ClientMessage); ok {
			return stream.Send(cm)
		}
		return nil
	})
	defer close(hbDone)

	// Receive loop
	for {
		msg, err := stream.Recv()
		if err != nil {
			close(sendCh)
			<-sendDone
			c.closeAllTunnels()
			c.sendCh = nil
			return fmt.Errorf("recv error: %w", err)
		}

		switch p := msg.Payload.(type) {
		case *pb.ClientMessage_TunnelOpenAck:
			c.handleTunnelOpenAck(p.TunnelOpenAck.TunnelId)
		case *pb.ClientMessage_TunnelData:
			c.handleTunnelData(p.TunnelData)
		case *pb.ClientMessage_TunnelClose:
			c.handleTunnelClose(p.TunnelClose.TunnelId)
		case *pb.ClientMessage_TunnelError:
			c.handleTunnelError(p.TunnelError.TunnelId, p.TunnelError.Message)
		case *pb.ClientMessage_NodeList:
			// Node list received (used during bootstrap)
			log.Infof("Received node list: %d nodes", len(p.NodeList.Nodes))
		case *pb.ClientMessage_Heartbeat:
			// Heartbeat from gateway
		case *pb.ClientMessage_NodeStatus:
			c.handleNodeStatus(p.NodeStatus)
		default:
			log.Warnf("Unknown message type from gateway")
		}
	}
}

func (c *ClientAgent) nextTunnelID() string {
	id := atomic.AddUint64(&c.tunnelIDSeq, 1)
	return fmt.Sprintf("t-%s-%d", c.Config.ClientName, id)
}

func (c *ClientAgent) startLocalProxy(ctx context.Context, proxy config.ProxyMapping) {
	listener, err := net.Listen("tcp", proxy.LocalAddr)
	if err != nil {
		log.Errorf("Failed to listen on %s: %v", proxy.LocalAddr, err)
		return
	}
	defer listener.Close()

	log.Infof("Local proxy listening on %s → %s/%s", proxy.LocalAddr, proxy.NodeName, proxy.BackendName)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Set accept deadline so we can check context
		listener.(*net.TCPListener).SetDeadline(time.Now().Add(1 * time.Second))

		conn, err := listener.Accept()
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			if ctx.Err() != nil {
				return
			}
			log.Errorf("Accept error on %s: %v", proxy.LocalAddr, err)
			continue
		}

		go c.handleLocalConnection(ctx, conn, proxy)
	}
}

func (c *ClientAgent) handleLocalConnection(ctx context.Context, localConn net.Conn, proxy config.ProxyMapping) {
	tunnelID := c.nextTunnelID()

	// Create tunnel
	tunnel := &clientTunnel{
		ID:          tunnelID,
		NodeName:    proxy.NodeName,
		BackendName: proxy.BackendName,
		LocalConn:   localConn,
		Acked:       make(chan struct{}),
		Closed:      make(chan struct{}),
	}

	c.mu.Lock()
	c.tunnels[tunnelID] = tunnel
	c.mu.Unlock()

	// Send tunnel request
	if c.sendCh == nil {
		log.Warnf("Tunnel %s: not connected to gateway, closing", tunnelID)
		localConn.Close()
		c.removeTunnel(tunnelID)
		return
	}

	req := &pb.ClientMessage{
		Payload: &pb.ClientMessage_TunnelRequest{
			TunnelRequest: &pb.TunnelRequest{
				TunnelId:    tunnelID,
				NodeName:    proxy.NodeName,
				BackendName: proxy.BackendName,
			},
		},
	}

	select {
	case c.sendCh <- req:
	case <-time.After(clientTunnelTimeout):
		log.Errorf("Tunnel %s: failed to send request (channel full)", tunnelID)
		localConn.Close()
		c.removeTunnel(tunnelID)
		return
	}

	// Wait for ack or timeout
	select {
	case <-tunnel.Acked:
		log.Infof("Tunnel %s: established (%s/%s)", tunnelID, proxy.NodeName, proxy.BackendName)
		// Start forwarding local → tunnel
		go c.forwardLocalToTunnel(tunnel)
	case <-time.After(clientTunnelTimeout):
		log.Errorf("Tunnel %s: timeout waiting for ack", tunnelID)
		localConn.Close()
		c.removeTunnel(tunnelID)
	case <-tunnel.Closed:
		// Tunnel was closed (error or disconnect)
		return
	case <-ctx.Done():
		localConn.Close()
		c.removeTunnel(tunnelID)
		return
	}
}

func (c *ClientAgent) forwardLocalToTunnel(tunnel *clientTunnel) {
	buf := make([]byte, clientReadBuffer)
	for {
		select {
		case <-tunnel.Closed:
			return
		default:
		}

		tunnel.LocalConn.SetReadDeadline(time.Now().Add(1 * time.Second))
		n, err := tunnel.LocalConn.Read(buf)
		if n > 0 {
			data := make([]byte, n)
			copy(data, buf[:n])

			if c.sendCh != nil {
				select {
				case c.sendCh <- &pb.ClientMessage{
					Payload: &pb.ClientMessage_TunnelData{
						TunnelData: &pb.TunnelData{TunnelId: tunnel.ID, Data: data},
					},
				}:
				case <-tunnel.Closed:
					return
				}
			}
		}
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			if err != io.EOF {
				log.Debugf("Tunnel %s: local read error: %v", tunnel.ID, err)
			}
			// Local connection closed, close tunnel
			c.sendTunnelClose(tunnel.ID)
			c.handleTunnelClose(tunnel.ID)
			return
		}
	}
}

func (c *ClientAgent) handleTunnelOpenAck(tunnelID string) {
	c.mu.Lock()
	tunnel, ok := c.tunnels[tunnelID]
	c.mu.Unlock()

	if ok {
		select {
		case <-tunnel.Acked:
			// Already acked
		default:
			close(tunnel.Acked)
		}
	}
}

func (c *ClientAgent) handleTunnelData(data *pb.TunnelData) {
	c.mu.Lock()
	tunnel, ok := c.tunnels[data.TunnelId]
	c.mu.Unlock()

	if !ok {
		return
	}

	select {
	case <-tunnel.Closed:
		return
	default:
	}

	_, err := tunnel.LocalConn.Write(data.Data)
	if err != nil {
		log.Debugf("Tunnel %s: local write error: %v", data.TunnelId, err)
		c.sendTunnelClose(data.TunnelId)
		c.handleTunnelClose(data.TunnelId)
	}
}

func (c *ClientAgent) handleTunnelClose(tunnelID string) {
	c.removeTunnel(tunnelID)
}

func (c *ClientAgent) handleTunnelError(tunnelID string, message string) {
	log.Errorf("Tunnel %s: error from gateway: %s", tunnelID, message)
	c.removeTunnel(tunnelID)
}

// handleNodeStatus processes event-driven node online/offline notifications
// from the Gateway. Only nodes referenced by this client's proxy configuration
// are reported; new local connections to a returned node will automatically
// establish fresh tunnels on demand.
func (c *ClientAgent) handleNodeStatus(ns *pb.NodeStatus) {
	relevant := false
	for _, p := range c.Config.Proxies {
		if p.NodeName == ns.NodeName {
			relevant = true
			break
		}
	}
	if !relevant {
		return
	}
	if ns.Online {
		log.Infof("Node %s is back online", ns.NodeName)
	} else {
		log.Warnf("Node %s went offline", ns.NodeName)
	}
}

func (c *ClientAgent) removeTunnel(tunnelID string) {
	c.mu.Lock()
	tunnel, ok := c.tunnels[tunnelID]
	if ok {
		delete(c.tunnels, tunnelID)
	}
	c.mu.Unlock()

	if ok {
		select {
		case <-tunnel.Closed:
			// Already closed
		default:
			close(tunnel.Closed)
		}
		tunnel.LocalConn.Close()
		log.Infof("Tunnel %s closed", tunnelID)
	}
}

func (c *ClientAgent) sendTunnelClose(tunnelID string) {
	if c.sendCh != nil {
		select {
		case c.sendCh <- &pb.ClientMessage{
			Payload: &pb.ClientMessage_TunnelClose{
				TunnelClose: &pb.TunnelClose{TunnelId: tunnelID},
			},
		}:
		default:
		}
	}
}

func (c *ClientAgent) closeAllTunnels() {
	c.mu.Lock()
	tunnels := make([]*clientTunnel, 0, len(c.tunnels))
	for _, t := range c.tunnels {
		tunnels = append(tunnels, t)
	}
	c.tunnels = make(map[string]*clientTunnel)
	c.mu.Unlock()

	for _, t := range tunnels {
		select {
		case <-t.Closed:
		default:
			close(t.Closed)
		}
		t.LocalConn.Close()
	}
}
