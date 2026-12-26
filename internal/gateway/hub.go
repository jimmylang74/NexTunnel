package gateway

import (
	"fmt"
	"sync"
	"time"

	"github.com/nexTunnel/nexTunnel/internal/log"
	"github.com/nexTunnel/nexTunnel/internal/pb"
)

// Hub manages all connected nodes, clients, and active tunnels.
type Hub struct {
	mu      sync.RWMutex
	nodes   map[string]*NodeConn
	clients map[string]*ClientConn
	tunnels map[string]*TunnelRoute // tunnel_id → route
	stats   *Stats

	// gracePeriod is how long a tunnel's route is kept alive after one of its
	// endpoints briefly disconnects, waiting for that endpoint to reconnect.
	// See config.GatewayConfig.TunnelGracePeriodSec.
	gracePeriod time.Duration
	// bufferMaxBytes is the per-tunnel cap for data buffered while an endpoint
	// is suspended (see config.GatewayConfig.TunnelBufferMaxKB).
	bufferMaxBytes int

	// downNodes / downClients record endpoints that are currently disconnected
	// but within the grace period: name → time when their tunnels will be
	// torn down if they have not reconnected by then.
	downNodes   map[string]time.Time
	downClients map[string]time.Time

	// janitorStop terminates the background grace-period janitor goroutine.
	janitorStop chan struct{}
	janitorOnce sync.Once
}

// bufferedChunk is one payload buffered while a tunnel's destination endpoint
// is suspended. toNode selects the destination: true = node (home) side,
// false = client side.
type bufferedChunk struct {
	data   []byte
	toNode bool
}

// TunnelRoute records the routing info for an active tunnel.
type TunnelRoute struct {
	ID          string
	NodeName    string
	ClientName  string
	BackendName string
	CreatedAt   time.Time

	// buf holds TunnelData payloads that could not be delivered because the
	// destination endpoint was briefly disconnected (suspended). They are
	// flushed in order when the endpoint reconnects within the grace period.
	// Guarded by Hub.mu.
	buf      []bufferedChunk
	bufBytes int

	// pendingClose, when non-empty, names the endpoint that must receive a
	// TunnelClose as soon as it reconnects (the close was initiated by the
	// other side while this endpoint was suspended). Guarded by Hub.mu.
	pendingClose string
}

// NodeConn represents a connected Home Agent.
type NodeConn struct {
	Name      string
	Backends  []*pb.Backend
	Stream    pb.NodeService_StreamServer
	SendCh    chan *pb.NodeMessage
	Done      chan struct{}
	StopCh    chan struct{} // closed by the owning stream to terminate its goroutines
	Connected bool
}

// ClientConn represents a connected Client Agent.
type ClientConn struct {
	Name      string
	Stream    pb.ClientService_StreamServer
	SendCh    chan *pb.ClientMessage
	Done      chan struct{}
	StopCh    chan struct{} // closed by the owning stream to terminate its goroutines
	Connected bool
}

// NewHub creates a new Hub with the given grace period (how long tunnels are
// suspended while an endpoint reconnects) and per-tunnel suspend buffer cap.
// Starts a background janitor that tears down tunnels whose grace period
// expired.
func NewHub(gracePeriod time.Duration, bufferMaxBytes int) *Hub {
	h := &Hub{
		nodes:          make(map[string]*NodeConn),
		clients:        make(map[string]*ClientConn),
		tunnels:        make(map[string]*TunnelRoute),
		stats:          NewStats(),
		gracePeriod:    gracePeriod,
		bufferMaxBytes: bufferMaxBytes,
		downNodes:      make(map[string]time.Time),
		downClients:    make(map[string]time.Time),
		janitorStop:    make(chan struct{}),
	}
	go h.runJanitor()
	return h
}

// Stats returns the hub's statistics collector.
func (h *Hub) Stats() *Stats {
	return h.stats
}

// RegisterNode registers a Home Agent. The stopCh belongs to the owning
// stream; the hub never closes it (the stream closes it when its recv loop
// exits), so the hub must not treat re-registration as a channel close.
//
// If the node had disconnected within the grace period, its suspended tunnels
// are resumed here: buffered data destined for the node is flushed and any
// pending close (initiated by a client) is delivered.
func (h *Hub) RegisterNode(name string, backends []*pb.Backend, stream pb.NodeService_StreamServer, sendCh chan *pb.NodeMessage, done chan struct{}, stopCh chan struct{}) {
	h.mu.Lock()

	if existing, ok := h.nodes[name]; ok {
		// A newer connection for this name arrived while the old stream is
		// still being torn down. Replace the mapping; the old stream cleans
		// up its own goroutines when its recv loop exits (identity-checked
		// in UnregisterNode, so it will NOT remove this new connection).
		log.Warnf("Node %s re-registering, replacing stale connection", name)
		existing.Connected = false
		h.stats.NodeDisconnected(name)
	}

	nc := &NodeConn{
		Name:      name,
		Backends:  backends,
		Stream:    stream,
		SendCh:    sendCh,
		Done:      done,
		StopCh:    stopCh,
		Connected: true,
	}
	h.nodes[name] = nc
	wasDown := false
	if _, ok := h.downNodes[name]; ok {
		delete(h.downNodes, name)
		wasDown = true
	}

	// Resume suspended tunnels of this node: flush buffered data and deliver
	// pending closes. Sends go directly to the new connection's channel under
	// the write lock (non-blocking) so ordering with concurrent data handlers
	// is preserved.
	resumed, flushed := 0, 0
	for id, route := range h.tunnels {
		if route.NodeName != name {
			continue
		}
		if route.pendingClose == name {
			delete(h.tunnels, id)
			sendMsgNonBlock(nc.SendCh, nc.StopCh, &pb.NodeMessage{
				Payload: &pb.NodeMessage_TunnelClose{
					TunnelClose: &pb.TunnelClose{TunnelId: id},
				},
			})
			continue
		}
		if len(route.buf) == 0 {
			continue
		}
		resumed++
		kept := route.buf[:0]
		for _, ch := range route.buf {
			if !ch.toNode {
				kept = append(kept, ch) // client-bound: stays buffered for the client
				continue
			}
			sendMsgNonBlock(nc.SendCh, nc.StopCh, &pb.NodeMessage{
				Payload: &pb.NodeMessage_TunnelData{
					TunnelData: &pb.TunnelData{TunnelId: id, Data: ch.data},
				},
			})
			flushed++
		}
		route.buf = kept
		route.bufBytes = 0
		for _, ch := range kept {
			route.bufBytes += len(ch.data)
		}
	}

	h.stats.NodeConnected(name)
	h.mu.Unlock()

	if wasDown && resumed > 0 {
		log.Infof("Node %s reconnected within grace period: resumed %d tunnel(s), flushed %d buffered chunk(s)", name, resumed, flushed)
	}
	log.Infof("Node registered: %s (backends: %d)", name, len(backends))

	// Event-driven notification: tell all connected clients this node is online.
	go h.broadcastNodeStatus(name, true)
}

// UnregisterNode removes a Home Agent from the active set, but ONLY if the
// connection in the hub is still the one identified by stopCh. If a newer
// connection already replaced it, this is a no-op (prevents a stale stream
// from killing the current connection). stopCh is NOT closed here — the
// owning stream closes it.
//
// The node's tunnels are NOT torn down: they are suspended for the grace
// period. Data from the (possibly still connected) client side is buffered;
// if the node reconnects in time, everything resumes seamlessly. The offline
// notification is deferred to the janitor, which fires only when the grace
// period actually expires.
func (h *Hub) UnregisterNode(name string, stopCh chan struct{}) {
	h.mu.Lock()

	nc, ok := h.nodes[name]
	if !ok || nc.StopCh != stopCh {
		// Stale cleanup: a newer connection is current. Do nothing.
		h.mu.Unlock()
		return
	}

	nc.Connected = false
	delete(h.nodes, name)
	h.stats.NodeDisconnected(name)

	nSuspended := 0
	for _, route := range h.tunnels {
		if route.NodeName == name {
			nSuspended++
		}
	}
	h.downNodes[name] = time.Now().Add(h.gracePeriod)
	h.mu.Unlock()

	log.Infof("Node %s disconnected; suspending %d tunnel(s) for %v", name, nSuspended, h.gracePeriod)
}

// RegisterClient registers a Client Agent. See RegisterNode for the
// stopCh ownership rules (the hub never closes it).
//
// If the client had disconnected within the grace period, its suspended
// tunnels are resumed here: buffered data destined for the client is flushed
// and any pending close (initiated by the node) is delivered.
func (h *Hub) RegisterClient(name string, stream pb.ClientService_StreamServer, sendCh chan *pb.ClientMessage, done chan struct{}, stopCh chan struct{}) {
	h.mu.Lock()

	if existing, ok := h.clients[name]; ok {
		log.Warnf("Client %s re-registering, replacing stale connection", name)
		existing.Connected = false
		h.stats.ClientDisconnected(name)
	}

	cc := &ClientConn{
		Name:      name,
		Stream:    stream,
		SendCh:    sendCh,
		Done:      done,
		StopCh:    stopCh,
		Connected: true,
	}
	h.clients[name] = cc
	wasDown := false
	if _, ok := h.downClients[name]; ok {
		delete(h.downClients, name)
		wasDown = true
	}

	// Resume suspended tunnels of this client (see RegisterNode for the
	// flush mechanics).
	resumed, flushed := 0, 0
	for id, route := range h.tunnels {
		if route.ClientName != name {
			continue
		}
		if route.pendingClose == name {
			delete(h.tunnels, id)
			sendMsgNonBlock(cc.SendCh, cc.StopCh, &pb.ClientMessage{
				Payload: &pb.ClientMessage_TunnelClose{
					TunnelClose: &pb.TunnelClose{TunnelId: id},
				},
			})
			continue
		}
		if len(route.buf) == 0 {
			continue
		}
		resumed++
		kept := route.buf[:0]
		for _, ch := range route.buf {
			if ch.toNode {
				kept = append(kept, ch) // node-bound: stays buffered for the node
				continue
			}
			sendMsgNonBlock(cc.SendCh, cc.StopCh, &pb.ClientMessage{
				Payload: &pb.ClientMessage_TunnelData{
					TunnelData: &pb.TunnelData{TunnelId: id, Data: ch.data},
				},
			})
			flushed++
		}
		route.buf = kept
		route.bufBytes = 0
		for _, ch := range kept {
			route.bufBytes += len(ch.data)
		}
	}

	h.stats.ClientConnected(name)
	h.mu.Unlock()

	if wasDown && resumed > 0 {
		log.Infof("Client %s reconnected within grace period: resumed %d tunnel(s), flushed %d buffered chunk(s)", name, resumed, flushed)
	}
	log.Infof("Client registered: %s", name)
}

// UnregisterClient removes a Client Agent from the active set, but ONLY if
// the connection in the hub is still the one identified by stopCh (see
// UnregisterNode).
//
// The client's tunnels are NOT torn down: they are suspended for the grace
// period. Data from the (possibly still connected) node side is buffered;
// if the client reconnects in time, everything resumes seamlessly.
func (h *Hub) UnregisterClient(name string, stopCh chan struct{}) {
	h.mu.Lock()

	cc, ok := h.clients[name]
	if !ok || cc.StopCh != stopCh {
		// Stale cleanup: a newer connection is current. Do nothing.
		h.mu.Unlock()
		return
	}

	cc.Connected = false
	delete(h.clients, name)
	h.stats.ClientDisconnected(name)

	nSuspended := 0
	for _, route := range h.tunnels {
		if route.ClientName == name {
			nSuspended++
		}
	}
	h.downClients[name] = time.Now().Add(h.gracePeriod)
	h.mu.Unlock()

	log.Infof("Client %s disconnected; suspending %d tunnel(s) for %v", name, nSuspended, h.gracePeriod)
}

// GetNode returns a node by name.
func (h *Hub) GetNode(name string) (*NodeConn, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	nc, ok := h.nodes[name]
	return nc, ok
}

// GetClient returns a client by name.
func (h *Hub) GetClient(name string) (*ClientConn, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	cc, ok := h.clients[name]
	return cc, ok
}

// ListNodes returns info about all connected nodes.
func (h *Hub) ListNodes() []*pb.NodeInfo {
	h.mu.RLock()
	defer h.mu.RUnlock()

	var result []*pb.NodeInfo
	for _, nc := range h.nodes {
		if nc.Connected {
			result = append(result, &pb.NodeInfo{
				NodeName: nc.Name,
				Backends: nc.Backends,
			})
		}
	}
	return result
}

// HandleTunnelRequest processes a tunnel request from a client.
//
// Idempotent: if the client already has a route for this tunnel ID (e.g. it
// is resending requests after a reconnect — the tunnel was suspended, or was
// torn down and is being re-established), the request is accepted without
// disturbing the existing state. A brand-new ID creates the route and asks
// the node to open the backend connection.
func (h *Hub) HandleTunnelRequest(req *pb.TunnelRequest, clientName string) {
	h.mu.Lock()

	if existing, ok := h.tunnels[req.TunnelId]; ok && existing.ClientName == clientName {
		// Idempotent resume/re-establish signal from the client. The route
		// (and any buffered data) is kept as-is; if the node side still has
		// the tunnel, data will simply flow again once both ends are live.
		h.mu.Unlock()
		return
	}

	node, ok := h.nodes[req.NodeName]
	if !ok || !node.Connected {
		h.mu.Unlock()
		h.sendToClient(clientName, &pb.ClientMessage{
			Payload: &pb.ClientMessage_TunnelError{
				TunnelError: &pb.TunnelError{
					TunnelId: req.TunnelId,
					Message:  fmt.Sprintf("node %s not found or disconnected", req.NodeName),
				},
			},
		})
		return
	}

	// Record tunnel route
	h.tunnels[req.TunnelId] = &TunnelRoute{
		ID:          req.TunnelId,
		NodeName:    req.NodeName,
		ClientName:  clientName,
		BackendName: req.BackendName,
		CreatedAt:   time.Now(),
	}
	h.mu.Unlock()

	// Send tunnel open to node
	msg := &pb.NodeMessage{
		Payload: &pb.NodeMessage_TunnelOpen{
			TunnelOpen: &pb.TunnelOpen{
				TunnelId:    req.TunnelId,
				ClientName:  clientName,
				BackendName: req.BackendName,
			},
		},
	}

	select {
	case node.SendCh <- msg:
		log.Infof("Tunnel %s: client=%s → node=%s backend=%s", req.TunnelId, clientName, req.NodeName, req.BackendName)
	default:
		h.mu.Lock()
		delete(h.tunnels, req.TunnelId)
		h.mu.Unlock()
		h.sendToClient(clientName, &pb.ClientMessage{
			Payload: &pb.ClientMessage_TunnelError{
				TunnelError: &pb.TunnelError{
					TunnelId: req.TunnelId,
					Message:  "failed to send to node",
				},
			},
		})
	}
}

// HandleNodeData forwards data from a node to the appropriate client. If the
// client is suspended (disconnected within the grace period), the data is
// buffered for the client instead of being dropped.
func (h *Hub) HandleNodeData(tunnelID string, data []byte) {
	h.stats.RecordTraffic(int64(len(data)))

	h.mu.Lock()
	route, ok := h.tunnels[tunnelID]
	if !ok {
		h.mu.Unlock()
		return
	}

	if cc, ok := h.clients[route.ClientName]; ok && cc.Connected {
		msg := &pb.ClientMessage{
			Payload: &pb.ClientMessage_TunnelData{
				TunnelData: &pb.TunnelData{TunnelId: tunnelID, Data: data},
			},
		}
		sendMsgNonBlock(cc.SendCh, cc.StopCh, msg)
		h.mu.Unlock()
		return
	}

	// Client not reachable. Buffer only while it is within the grace period;
	// otherwise the janitor will tear the route down momentarily.
	if _, down := h.downClients[route.ClientName]; !down {
		h.mu.Unlock()
		return
	}

	if route.bufBytes+len(data) > h.bufferMaxBytes {
		// Buffer full: the outage is longer than the buffer can absorb. Tear
		// the tunnel down honestly instead of growing memory without bound.
		delete(h.tunnels, tunnelID)
		delete(h.downClients, route.ClientName)
		nodeName := route.NodeName
		h.mu.Unlock()
		log.Warnf("Tunnel %s: suspend buffer exceeded %d bytes while client %s is down; tearing down", tunnelID, h.bufferMaxBytes, route.ClientName)
		h.sendToNode(nodeName, &pb.NodeMessage{
			Payload: &pb.NodeMessage_TunnelError{
				TunnelError: &pb.TunnelError{
					TunnelId: tunnelID,
					Message:  "suspend buffer overflow",
				},
			},
		})
		return
	}

	cp := make([]byte, len(data))
	copy(cp, data)
	route.buf = append(route.buf, bufferedChunk{data: cp})
	route.bufBytes += len(data)
	h.mu.Unlock()
}

// HandleClientData forwards data from a client to the appropriate node. If
// the node is suspended (disconnected within the grace period), the data is
// buffered for the node instead of being dropped.
func (h *Hub) HandleClientData(tunnelID string, data []byte) {
	h.stats.RecordTraffic(int64(len(data)))

	h.mu.Lock()
	route, ok := h.tunnels[tunnelID]
	if !ok {
		h.mu.Unlock()
		return
	}

	if nc, ok := h.nodes[route.NodeName]; ok && nc.Connected {
		msg := &pb.NodeMessage{
			Payload: &pb.NodeMessage_TunnelData{
				TunnelData: &pb.TunnelData{TunnelId: tunnelID, Data: data},
			},
		}
		sendMsgNonBlock(nc.SendCh, nc.StopCh, msg)
		h.mu.Unlock()
		return
	}

	// Node not reachable. Buffer only while it is within the grace period.
	if _, down := h.downNodes[route.NodeName]; !down {
		h.mu.Unlock()
		return
	}

	if route.bufBytes+len(data) > h.bufferMaxBytes {
		delete(h.tunnels, tunnelID)
		delete(h.downNodes, route.NodeName)
		clientName := route.ClientName
		h.mu.Unlock()
		log.Warnf("Tunnel %s: suspend buffer exceeded %d bytes while node %s is down; tearing down", tunnelID, h.bufferMaxBytes, route.NodeName)
		h.sendToClient(clientName, &pb.ClientMessage{
			Payload: &pb.ClientMessage_TunnelError{
				TunnelError: &pb.TunnelError{
					TunnelId: tunnelID,
					Message:  "suspend buffer overflow",
				},
			},
		})
		return
	}

	cp := make([]byte, len(data))
	copy(cp, data)
	route.buf = append(route.buf, bufferedChunk{data: cp, toNode: true})
	route.bufBytes += len(data)
	h.mu.Unlock()
}

// HandleTunnelOpenAck forwards an ack from a node to the appropriate client.
func (h *Hub) HandleTunnelOpenAck(tunnelID string) {
	h.mu.RLock()
	route, ok := h.tunnels[tunnelID]
	h.mu.RUnlock()

	if !ok {
		return
	}

	h.sendToClient(route.ClientName, &pb.ClientMessage{
		Payload: &pb.ClientMessage_TunnelOpenAck{
			TunnelOpenAck: &pb.TunnelOpenAck{TunnelId: tunnelID},
		},
	})
}

// HandleTunnelClose closes a tunnel and notifies the other side. If the
// recipient is suspended (disconnected within the grace period), the close is
// recorded on the route as pendingClose and delivered when it reconnects.
func (h *Hub) HandleTunnelClose(tunnelID string, fromNode bool) {
	h.mu.Lock()
	route, ok := h.tunnels[tunnelID]
	if !ok {
		h.mu.Unlock()
		return
	}

	if fromNode {
		// Recipient is the client.
		if cc, ok := h.clients[route.ClientName]; ok && cc.Connected {
			delete(h.tunnels, tunnelID)
			h.mu.Unlock()
			log.Infof("Tunnel %s closed (from node)", tunnelID)
			h.sendToClient(route.ClientName, &pb.ClientMessage{
				Payload: &pb.ClientMessage_TunnelClose{
					TunnelClose: &pb.TunnelClose{TunnelId: tunnelID},
				},
			})
			return
		}
		if _, down := h.downClients[route.ClientName]; down {
			route.pendingClose = route.ClientName
			h.mu.Unlock()
			log.Infof("Tunnel %s closed by node while client %s is suspended; close pending", tunnelID, route.ClientName)
			return
		}
		delete(h.tunnels, tunnelID)
		h.mu.Unlock()
		return
	}

	// Recipient is the node.
	if nc, ok := h.nodes[route.NodeName]; ok && nc.Connected {
		delete(h.tunnels, tunnelID)
		h.mu.Unlock()
		log.Infof("Tunnel %s closed (from client)", tunnelID)
		h.sendToNode(route.NodeName, &pb.NodeMessage{
			Payload: &pb.NodeMessage_TunnelClose{
				TunnelClose: &pb.TunnelClose{TunnelId: tunnelID},
			},
		})
		return
	}
	if _, down := h.downNodes[route.NodeName]; down {
		route.pendingClose = route.NodeName
		h.mu.Unlock()
		log.Infof("Tunnel %s closed by client while node %s is suspended; close pending", tunnelID, route.NodeName)
		return
	}
	delete(h.tunnels, tunnelID)
	h.mu.Unlock()
}

// HandleNodeError forwards an error from a node to the appropriate client.
func (h *Hub) HandleNodeError(tunnelID string, message string) {
	h.mu.RLock()
	route, ok := h.tunnels[tunnelID]
	h.mu.RUnlock()

	if !ok {
		return
	}

	h.sendToClient(route.ClientName, &pb.ClientMessage{
		Payload: &pb.ClientMessage_TunnelError{
			TunnelError: &pb.TunnelError{TunnelId: tunnelID, Message: message},
		},
	})
}

func (h *Hub) sendToNode(nodeName string, msg *pb.NodeMessage) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	nc, ok := h.nodes[nodeName]
	if !ok || !nc.Connected {
		return
	}
	select {
	case nc.SendCh <- msg:
	case <-nc.StopCh:
	default:
		log.Warnf("Failed to send to node %s (channel full)", nodeName)
	}
}

func (h *Hub) sendToClient(clientName string, msg *pb.ClientMessage) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	cc, ok := h.clients[clientName]
	if !ok || !cc.Connected {
		return
	}
	select {
	case cc.SendCh <- msg:
	case <-cc.StopCh:
	default:
		log.Warnf("Failed to send to client %s (channel full)", clientName)
	}
}

// broadcastNodeStatus sends a node online/offline event to all connected
// clients. This is the "on-demand" (event-driven) part of the notification
// scheme: it only fires on actual node state transitions, adding no periodic
// traffic. Clients decide for themselves whether the node matters (via their
// own proxy configuration).
func (h *Hub) broadcastNodeStatus(nodeName string, online bool) {
	msg := &pb.ClientMessage{
		Payload: &pb.ClientMessage_NodeStatus{
			NodeStatus: &pb.NodeStatus{
				NodeName: nodeName,
				Online:   online,
			},
		},
	}

	h.mu.RLock()
	clients := make([]*ClientConn, 0, len(h.clients))
	for _, cc := range h.clients {
		if cc.Connected {
			clients = append(clients, cc)
		}
	}
	h.mu.RUnlock()

	for _, cc := range clients {
		select {
		case cc.SendCh <- msg:
		case <-cc.StopCh:
		default:
			log.Warnf("Failed to send node status to client %s (channel full)", cc.Name)
		}
	}
}

// HandleNodeMessage processes a message received from a node stream.
func (h *Hub) HandleNodeMessage(nodeName string, msg *pb.NodeMessage) {
	switch p := msg.Payload.(type) {
	case *pb.NodeMessage_TunnelOpenAck:
		h.HandleTunnelOpenAck(p.TunnelOpenAck.TunnelId)
	case *pb.NodeMessage_TunnelData:
		h.HandleNodeData(p.TunnelData.TunnelId, p.TunnelData.Data)
	case *pb.NodeMessage_TunnelClose:
		h.HandleTunnelClose(p.TunnelClose.TunnelId, true)
	case *pb.NodeMessage_TunnelError:
		h.HandleNodeError(p.TunnelError.TunnelId, p.TunnelError.Message)
	case *pb.NodeMessage_Heartbeat:
		// Heartbeat received, connection is alive
	default:
		log.Warnf("Unknown message type from node %s", nodeName)
	}
}

// HandleClientMessage processes a message received from a client stream.
// Returns the client name and handles the message.
func (h *Hub) HandleClientMessage(clientName string, msg *pb.ClientMessage) {
	switch p := msg.Payload.(type) {
	case *pb.ClientMessage_TunnelRequest:
		h.HandleTunnelRequest(p.TunnelRequest, clientName)
	case *pb.ClientMessage_TunnelData:
		h.HandleClientData(p.TunnelData.TunnelId, p.TunnelData.Data)
	case *pb.ClientMessage_TunnelClose:
		h.HandleTunnelClose(p.TunnelClose.TunnelId, false)
	case *pb.ClientMessage_Heartbeat:
		// Heartbeat received
	default:
		log.Warnf("Unknown message type from client %s", clientName)
	}
}

// SendNodeList sends the list of connected nodes to a client.
func (h *Hub) SendNodeList(clientName string) {
	nodes := h.ListNodes()
	h.sendToClient(clientName, &pb.ClientMessage{
		Payload: &pb.ClientMessage_NodeList{
			NodeList: &pb.NodeListResponse{Nodes: nodes},
		},
	})
}

// sendMsgNonBlock delivers msg to a stream's send channel without ever
// blocking or panicking. It is called while holding Hub.mu (the caller has
// already verified the connection state); stopCh guards against sending into
// a stream that is being torn down concurrently.
func sendMsgNonBlock[M any](sendCh chan<- M, stopCh <-chan struct{}, msg M) {
	select {
	case sendCh <- msg:
	case <-stopCh:
	default:
	}
}

// runJanitor periodically checks for endpoints whose grace period expired
// without a reconnect and tears down their tunnels for real.
func (h *Hub) runJanitor() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-h.janitorStop:
			return
		case <-ticker.C:
			h.expireGracePeriods()
		}
	}
}

// expireGracePeriods tears down tunnels of endpoints that stayed disconnected
// past the grace period, and emits the deferred offline notification for
// nodes.
func (h *Hub) expireGracePeriods() {
	h.mu.Lock()
	now := time.Now()
	var offlineNodes []string

	for name, deadline := range h.downNodes {
		if now.Before(deadline) {
			continue
		}
		delete(h.downNodes, name)
		for id, route := range h.tunnels {
			if route.NodeName != name {
				continue
			}
			delete(h.tunnels, id)
			// Notify the (possibly still connected) client that the tunnel is
			// really broken now.
			if cc, ok := h.clients[route.ClientName]; ok && cc.Connected {
				select {
				case cc.SendCh <- &pb.ClientMessage{
					Payload: &pb.ClientMessage_TunnelError{
						TunnelError: &pb.TunnelError{
							TunnelId: id,
							Message:  "node disconnected (grace period expired)",
						},
					},
				}:
				case <-cc.StopCh:
				default:
				}
			}
		}
		offlineNodes = append(offlineNodes, name)
		log.Infof("Node %s grace period expired; tunnels torn down", name)
	}

	for name, deadline := range h.downClients {
		if now.Before(deadline) {
			continue
		}
		delete(h.downClients, name)
		for id, route := range h.tunnels {
			if route.ClientName != name {
				continue
			}
			delete(h.tunnels, id)
			// Notify the (possibly still connected) node that the tunnel is
			// really broken now.
			if nc, ok := h.nodes[route.NodeName]; ok && nc.Connected {
				select {
				case nc.SendCh <- &pb.NodeMessage{
					Payload: &pb.NodeMessage_TunnelClose{
						TunnelClose: &pb.TunnelClose{TunnelId: id},
					},
				}:
				case <-nc.StopCh:
				default:
				}
			}
		}
		log.Infof("Client %s grace period expired; tunnels torn down", name)
	}
	h.mu.Unlock()

	// Event-driven offline notifications (outside the lock;
	// broadcastNodeStatus takes an RLock itself).
	for _, name := range offlineNodes {
		go h.broadcastNodeStatus(name, false)
	}
}

// Shutdown marks all connections as disconnected and stops the janitor.
// Streams own their stopCh and terminate their goroutines when their recv
// loops exit, so the hub does not close any channels here: closing SendCh
// (or StopCh) from the hub would race with stream-owned goroutines and risk
// send-on-closed panics.
func (h *Hub) Shutdown() {
	h.janitorOnce.Do(func() {
		close(h.janitorStop)
	})

	h.mu.Lock()
	defer h.mu.Unlock()

	for _, nc := range h.nodes {
		nc.Connected = false
	}
	for _, cc := range h.clients {
		cc.Connected = false
	}
}
