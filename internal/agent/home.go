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
	sendCh  chan *pb.NodeMessage // current stream's send channel; nil while disconnected (guarded by mu)
	linkCh  chan struct{}        // closed when the current link dies (guarded by mu); nil while disconnected
}

type homeTunnel struct {
	ID          string
	BackendName string
	Conn        net.Conn
	Closed      chan struct{}

	// buf holds backend data read while the gateway link is down. It is
	// flushed in order once the link is back. Only touched by the tunnel's
	// forwardBackendToTunnel goroutine, so no extra locking is needed.
	buf      [][]byte
	bufBytes int
}

// NewHomeAgent creates a new HomeAgent.
func NewHomeAgent(cfg *config.AgentConfig) *HomeAgent {
	return &HomeAgent{
		BaseAgent: NewBaseAgent(cfg),
		tunnels:   make(map[string]*homeTunnel),
	}
}

// currentLink returns the current stream's send channel and link-death signal.
// sendCh is nil while the agent is disconnected (tunnels are suspended, not
// closed); linkCh is non-nil only together with sendCh.
func (h *HomeAgent) currentLink() (chan *pb.NodeMessage, chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sendCh, h.linkCh
}

// setLink installs a new stream's send channel and link signal.
func (h *HomeAgent) setLink(sendCh chan *pb.NodeMessage, linkCh chan struct{}) {
	h.mu.Lock()
	h.sendCh = sendCh
	h.linkCh = linkCh
	h.mu.Unlock()
}

// clearLink marks the agent as disconnected. Existing tunnels are kept alive
// (suspended): their forward goroutines buffer backend data until a new link
// arrives or the suspend buffer cap is exceeded.
func (h *HomeAgent) clearLink() {
	h.mu.Lock()
	h.sendCh = nil
	h.linkCh = nil
	h.mu.Unlock()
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

	// Send channel for outgoing messages. sendCh is NEVER closed: tunnel
	// forward goroutines may still hold a reference and would panic on
	// send-to-closed. Instead the send loop also selects on stopCh, and
	// disconnection just clears the agent's current link (tunnels switch to
	// buffering).
	sendCh := make(chan *pb.NodeMessage, tunnelSendBufferSize)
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
					h.clearLink()
					return
				}
			case <-stopCh:
				return
			}
		}
	}()

	// Publish the link only after the send loop is running, so forward
	// goroutines never observe a channel with no consumer.
	h.setLink(sendCh, linkCh)

	// Receive loop
	for {
		msg, err := stream.Recv()
		if err != nil {
			// Suspend, do not tear down: clear the link first (forward
			// goroutines switch to buffering), then retire this stream's send
			// loop. Tunnels and backend connections stay alive;
			// RunWithReconnect will dial again and the Gateway resumes
			// suspended tunnels within its grace period.
			h.clearLink()
			close(linkCh)
			close(stopCh)
			<-sendDone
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

	// Create tunnel. If a tunnel with the same ID already exists (e.g. the
	// client re-established after a long outage and the Gateway re-sent
	// TunnelOpen), replace it: close the stale backend connection first.
	h.mu.Lock()
	if old, ok := h.tunnels[req.TunnelId]; ok {
		delete(h.tunnels, req.TunnelId)
		close(old.Closed)
		old.Conn.Close()
		log.Infof("Tunnel %s: replacing stale tunnel (re-establish after outage)", req.TunnelId)
	}
	tunnel := &homeTunnel{
		ID:          req.TunnelId,
		BackendName: req.BackendName,
		Conn:        conn,
		Closed:      make(chan struct{}),
	}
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
	go h.forwardBackendToTunnel(tunnel)
}

func (h *HomeAgent) forwardBackendToTunnel(tunnel *homeTunnel) {
	buf := make([]byte, backendReadBufferSize)
	// wasLinked tracks whether the gateway link was up when this goroutine
	// last looked. On a down→up transition it flushes any data buffered
	// during the outage, in order.
	wasLinked := false

	for {
		select {
		case <-tunnel.Closed:
			return
		default:
		}

		ch, link := h.currentLink()
		if ch == nil {
			// Link down: keep reading the backend and buffer the data so
			// nothing is lost while suspended.
			n, err := tunnel.Conn.Read(buf)
			if n > 0 {
				data := make([]byte, n)
				copy(data, buf[:n])
				if !h.bufferHomeData(tunnel, data) {
					return
				}
			}
			if err != nil {
				if err != io.EOF {
					log.Debugf("Tunnel %s: backend read error: %v", tunnel.ID, err)
				}
				// Backend disconnected, close tunnel
				h.closeTunnelIfOwner(tunnel, true)
				return
			}
			wasLinked = false
			continue
		}

		if !wasLinked {
			wasLinked = true
			// Flush data buffered during the outage, in order.
			if !h.flushHomeBuffer(tunnel, ch, link) {
				return
			}
		}

		n, err := tunnel.Conn.Read(buf)
		if n > 0 {
			// Copy data to avoid race condition
			data := make([]byte, n)
			copy(data, buf[:n])

			// Re-check the link before sending. It may have died or been
			// replaced (the agent reconnected) while we were blocked in Read
			// above; the ch captured at the top of the loop may then belong to
			// a retired send loop, and writing to it would silently drop the
			// chunk. Buffer instead whenever the live link is not the one just
			// verified, and force a flush on the next link-up so ordering is
			// preserved.
			curCh, curLink := h.currentLink()
			if curCh == nil || curCh != ch {
				wasLinked = false
				if !h.bufferHomeData(tunnel, data) {
					return
				}
			} else {
				msg := &pb.NodeMessage{
					Payload: &pb.NodeMessage_TunnelData{
						TunnelData: &pb.TunnelData{TunnelId: tunnel.ID, Data: data},
					},
				}
				select {
				case curCh <- msg:
				case <-tunnel.Closed:
					return
				case <-curLink:
					// Link died in the instant between the check and the send:
					// buffer it and flush on the next link-up.
					wasLinked = false
					if !h.bufferHomeData(tunnel, data) {
						return
					}
				}
			}
		}
		if err != nil {
			if err != io.EOF {
				log.Debugf("Tunnel %s: backend read error: %v", tunnel.ID, err)
			}
			// Backend disconnected, close tunnel
			h.closeTunnelIfOwner(tunnel, true)
			return
		}
	}
}

// closeTunnelIfOwner shuts down the given tunnel ONLY if it is still the
// tunnel registered under its ID. This prevents a stale forwarder — e.g. one
// whose backend connection was just replaced by a re-established TunnelOpen
// after an outage — from tearing down the NEW tunnel and falsely notifying
// the gateway that the tunnel is dead. Ownership is decided atomically under
// the mutex, so a concurrent replacement either wins (and this becomes a
// no-op) or loses (and the replacement finds no stale entry).
func (h *HomeAgent) closeTunnelIfOwner(tunnel *homeTunnel, notify bool) {
	h.mu.Lock()
	owned := h.tunnels[tunnel.ID] == tunnel
	if owned {
		delete(h.tunnels, tunnel.ID)
	}
	h.mu.Unlock()

	if !owned {
		// A replacement owns this ID now (it has already shut this object
		// down). Do not close, do not notify.
		return
	}

	select {
	case <-tunnel.Closed:
	default:
		close(tunnel.Closed)
	}
	tunnel.Conn.Close()
	log.Infof("Tunnel %s closed", tunnel.ID)
	if notify {
		h.notifyTunnelClose(tunnel.ID)
	}
}

// bufferHomeData appends backend data to the tunnel's suspend buffer.
// Returns false if the buffer cap was exceeded (the tunnel was closed).
func (h *HomeAgent) bufferHomeData(tunnel *homeTunnel, data []byte) bool {
	if tunnel.bufBytes+len(data) > h.Config.AgentBufferMaxBytes() {
		log.Warnf("Tunnel %s: suspend buffer exceeded cap while gateway link is down; closing backend connection", tunnel.ID)
		h.handleTunnelClose(tunnel.ID)
		return false
	}
	tunnel.buf = append(tunnel.buf, data)
	tunnel.bufBytes += len(data)
	return true
}

// flushHomeBuffer sends all data buffered during the outage, in order.
// Returns false if the tunnel was closed mid-flush. On link death mid-flush
// it returns true with the unsent remainder kept in the buffer for the next
// link-up (ordering is preserved because the remainder stays at the front).
func (h *HomeAgent) flushHomeBuffer(tunnel *homeTunnel, ch chan *pb.NodeMessage, link chan struct{}) bool {
	if len(tunnel.buf) == 0 {
		return true
	}
	log.Infof("Tunnel %s: flushing %d chunk(s) buffered during outage", tunnel.ID, len(tunnel.buf))
	for _, d := range tunnel.buf {
		msg := &pb.NodeMessage{
			Payload: &pb.NodeMessage_TunnelData{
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

// notifyTunnelClose best-effort informs the Gateway that a tunnel is closed.
// If the link is down the message is skipped; the Gateway's grace-period
// teardown covers the route in that case.
func (h *HomeAgent) notifyTunnelClose(tunnelID string) {
	ch, link := h.currentLink()
	if ch == nil {
		return
	}
	select {
	case ch <- &pb.NodeMessage{
		Payload: &pb.NodeMessage_TunnelClose{
			TunnelClose: &pb.TunnelClose{TunnelId: tunnelID},
		},
	}:
	case <-link:
	default:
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
