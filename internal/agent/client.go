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
	sendCh      chan *pb.ClientMessage // current stream's send channel; nil while disconnected (guarded by mu)
	linkCh      chan struct{}          // closed when the current link dies (guarded by mu); nil while disconnected
	mu          sync.Mutex
	tunnels     map[string]*clientTunnel
	tunnelIDSeq uint64
}

type clientTunnel struct {
	ID          string
	NodeName    string
	BackendName string
	LocalConn   net.Conn
	Acked       chan struct{}
	Closed      chan struct{}

	// buf holds upstream data read from LocalConn while the gateway link is
	// down. It is flushed in order once the link is back. Only touched by the
	// tunnel's forwardLocalToTunnel goroutine, so no extra locking is needed.
	buf      [][]byte
	bufBytes int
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

// currentLink returns the current stream's send channel and link-death signal.
// sendCh is nil while the agent is disconnected (tunnels are suspended, not
// closed); linkCh is non-nil only together with sendCh.
func (c *ClientAgent) currentLink() (chan *pb.ClientMessage, chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sendCh, c.linkCh
}

// setLink installs a new stream's send channel and link signal.
func (c *ClientAgent) setLink(sendCh chan *pb.ClientMessage, linkCh chan struct{}) {
	c.mu.Lock()
	c.sendCh = sendCh
	c.linkCh = linkCh
	c.mu.Unlock()
}

// clearLink marks the agent as disconnected. Existing tunnels are kept alive
// (suspended): their forward goroutines buffer upstream data until a new link
// arrives or the suspend buffer cap is exceeded.
func (c *ClientAgent) clearLink() {
	c.mu.Lock()
	c.sendCh = nil
	c.linkCh = nil
	c.mu.Unlock()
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

	// Set up send channel. sendCh is NEVER closed: tunnel forward goroutines
	// may still hold a reference and would panic on send-to-closed. Instead
	// the send loop also selects on stopCh, and disconnection just clears the
	// agent's current link (tunnels switch to buffering).
	sendCh := make(chan *pb.ClientMessage, tunnelSendBufferSize)
	linkCh := make(chan struct{})
	sendDone := make(chan struct{})
	stopCh := make(chan struct{})

	go func() {
		defer close(sendDone)
		for {
			select {
			case msg := <-sendCh:
				if err := stream.Send(msg); err != nil {
					log.Errorf("Send error: %v", err)
					// The stream is dead: mark the link down immediately so
					// tunnel forwarders buffer instead of writing into this
					// send loop's channel (which is about to be orphaned).
					c.clearLink()
					return
				}
			case <-stopCh:
				return
			}
		}
	}()

	// Publish the link only after the send loop is running, so forward
	// goroutines never observe a channel with no consumer.
	c.setLink(sendCh, linkCh)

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
			// Suspend, do not tear down: clear the link first (forward
			// goroutines switch to buffering), then retire this stream's send
			// loop. Tunnels and local connections stay alive; RunWithReconnect
			// will dial again and the Gateway resumes suspended tunnels within
			// its grace period.
			c.clearLink()
			close(linkCh)
			close(stopCh)
			<-sendDone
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

	// Send tunnel request. New connections are rejected while the gateway link
	// is down (existing tunnels, by contrast, are suspended and resumed).
	ch, link := c.currentLink()
	if ch == nil {
		log.Warnf("Tunnel %s: gateway link down, rejecting new local connection", tunnelID)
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
	case ch <- req:
	case <-link:
		log.Warnf("Tunnel %s: gateway link lost while sending request", tunnelID)
		localConn.Close()
		c.removeTunnel(tunnelID)
		return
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
	// wasLinked tracks whether the gateway link was up when this goroutine
	// last looked. On a down→up transition the tunnel re-sends its
	// TunnelRequest (idempotent at the Gateway) so that tunnels whose route
	// was torn down during a long outage are re-established, then flushes any
	// data buffered during the outage.
	wasLinked := false

	for {
		select {
		case <-tunnel.Closed:
			return
		default:
		}

		ch, link := c.currentLink()
		if ch == nil {
			// Link down: mark the tunnel as unlinked on EVERY iteration —
			// including read timeouts — so that when the link comes back the
			// re-announce + flush step below is guaranteed to run. (Clearing
			// the flag only on successful reads would skip it for idle
			// connections whose reads just time out during the outage.)
			wasLinked = false
			// Keep reading the local connection and buffer the data so
			// nothing is lost while suspended.
			tunnel.LocalConn.SetReadDeadline(time.Now().Add(1 * time.Second))
			n, err := tunnel.LocalConn.Read(buf)
			if n > 0 {
				data := make([]byte, n)
				copy(data, buf[:n])
				if !c.bufferClientData(tunnel, data) {
					return
				}
			}
			if err != nil {
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					continue
				}
				if err != io.EOF {
					log.Debugf("Tunnel %s: local read error: %v", tunnel.ID, err)
				}
				// Local connection closed, close tunnel (notify gateway best-effort)
				c.sendTunnelClose(tunnel.ID)
				c.handleTunnelClose(tunnel.ID)
				return
			}
			continue
		}

		if !wasLinked {
			wasLinked = true
			// Re-announce the tunnel to the Gateway. If the route still
			// exists (suspended or active) this is a no-op; if it was torn
			// down during a long outage, the Gateway re-establishes it with
			// the node and the ack is a no-op here (tunnel already Acked).
			log.Debugf("Tunnel %s: link restored, re-announcing to gateway", tunnel.ID)
			req := &pb.ClientMessage{
				Payload: &pb.ClientMessage_TunnelRequest{
					TunnelRequest: &pb.TunnelRequest{
						TunnelId:    tunnel.ID,
						NodeName:    tunnel.NodeName,
						BackendName: tunnel.BackendName,
					},
				},
			}
			select {
			case ch <- req:
			case <-tunnel.Closed:
				return
			case <-link:
				// Link died again immediately; the request is not buffered
				// (the Gateway never saw it), but the next down→up transition
				// will re-send it.
			}
			// Flush data buffered during the outage, in order.
			if !c.flushClientBuffer(tunnel, ch, link) {
				return
			}
		}

		tunnel.LocalConn.SetReadDeadline(time.Now().Add(1 * time.Second))
		n, err := tunnel.LocalConn.Read(buf)
		if n > 0 {
			data := make([]byte, n)
			copy(data, buf[:n])

			// Re-check the link before sending. It may have died or been
			// replaced (the agent reconnected) while we were blocked in Read
			// above; the ch captured at the top of the loop may then belong to
			// a retired send loop, and writing to it would silently drop the
			// chunk. Buffer instead whenever the live link is not the one just
			// verified, and force re-announce + flush on the next link-up so
			// ordering is preserved.
			curCh, curLink := c.currentLink()
			if curCh == nil || curCh != ch {
				wasLinked = false
				if !c.bufferClientData(tunnel, data) {
					return
				}
			} else {
				msg := &pb.ClientMessage{
					Payload: &pb.ClientMessage_TunnelData{
						TunnelData: &pb.TunnelData{TunnelId: tunnel.ID, Data: data},
					},
				}
				select {
				case curCh <- msg:
				case <-tunnel.Closed:
					return
				case <-curLink:
					// Link died in the instant between the check and the send:
					// buffer it and re-announce + flush on the next link-up.
					wasLinked = false
					if !c.bufferClientData(tunnel, data) {
						return
					}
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
			// Local connection closed, close tunnel (notify gateway best-effort)
			c.sendTunnelClose(tunnel.ID)
			c.handleTunnelClose(tunnel.ID)
			return
		}
	}
}

// bufferClientData appends upstream data to the tunnel's suspend buffer.
// Returns false if the buffer cap was exceeded (the tunnel was closed).
func (c *ClientAgent) bufferClientData(tunnel *clientTunnel, data []byte) bool {
	if tunnel.bufBytes+len(data) > c.Config.AgentBufferMaxBytes() {
		log.Warnf("Tunnel %s: suspend buffer exceeded cap while gateway link is down; closing local connection", tunnel.ID)
		c.handleTunnelClose(tunnel.ID)
		return false
	}
	tunnel.buf = append(tunnel.buf, data)
	tunnel.bufBytes += len(data)
	return true
}

// flushClientBuffer sends all data buffered during the outage, in order.
// Returns false if the tunnel was closed mid-flush. On link death mid-flush
// it returns true with the unsent remainder kept in the buffer for the next
// link-up (ordering is preserved because the remainder stays at the front).
func (c *ClientAgent) flushClientBuffer(tunnel *clientTunnel, ch chan *pb.ClientMessage, link chan struct{}) bool {
	if len(tunnel.buf) == 0 {
		return true
	}
	log.Infof("Tunnel %s: flushing %d chunk(s) buffered during outage", tunnel.ID, len(tunnel.buf))
	for _, d := range tunnel.buf {
		msg := &pb.ClientMessage{
			Payload: &pb.ClientMessage_TunnelData{
				TunnelData: &pb.TunnelData{TunnelId: tunnel.ID, Data: d},
			},
		}
		select {
		case ch <- msg:
		case <-tunnel.Closed:
			return false
		case <-link:
			// Link died again: keep the remainder buffered.
			return true
		}
	}
	tunnel.buf = tunnel.buf[:0]
	tunnel.bufBytes = 0
	return true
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
	ch, link := c.currentLink()
	if ch == nil {
		return // link down; the Gateway's grace-period teardown covers it
	}
	select {
	case ch <- &pb.ClientMessage{
		Payload: &pb.ClientMessage_TunnelClose{
			TunnelClose: &pb.TunnelClose{TunnelId: tunnelID},
		},
	}:
	case <-link:
	default:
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
