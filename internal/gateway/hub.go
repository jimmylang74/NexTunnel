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
}

// TunnelRoute records the routing info for an active tunnel.
type TunnelRoute struct {
	ID          string
	NodeName    string
	ClientName  string
	BackendName string
	CreatedAt   time.Time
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

// NewHub creates a new Hub.
func NewHub() *Hub {
	return &Hub{
		nodes:   make(map[string]*NodeConn),
		clients: make(map[string]*ClientConn),
		tunnels: make(map[string]*TunnelRoute),
		stats:   NewStats(),
	}
}

// Stats returns the hub's statistics collector.
func (h *Hub) Stats() *Stats {
	return h.stats
}

// RegisterNode registers a Home Agent. The stopCh belongs to the owning
// stream; the hub never closes it (the stream closes it when its recv loop
// exits), so the hub must not treat re-registration as a channel close.
func (h *Hub) RegisterNode(name string, backends []*pb.Backend, stream pb.NodeService_StreamServer, sendCh chan *pb.NodeMessage, done chan struct{}, stopCh chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if existing, ok := h.nodes[name]; ok {
		// A newer connection for this name arrived while the old stream is
		// still being torn down. Replace the mapping; the old stream cleans
		// up its own goroutines when its recv loop exits (identity-checked
		// in UnregisterNode, so it will NOT remove this new connection).
		log.Warnf("Node %s re-registering, replacing stale connection", name)
		existing.Connected = false
		h.stats.NodeDisconnected(name)
	}

	h.nodes[name] = &NodeConn{
		Name:      name,
		Backends:  backends,
		Stream:    stream,
		SendCh:    sendCh,
		Done:      done,
		StopCh:    stopCh,
		Connected: true,
	}
	h.stats.NodeConnected(name)
	log.Infof("Node registered: %s (backends: %d)", name, len(backends))

	// Event-driven notification: tell all connected clients this node is online.
	go h.broadcastNodeStatus(name, true)
}

// UnregisterNode removes a Home Agent, but ONLY if the connection in the hub
// is still the one identified by stopCh. If a newer connection already
// replaced it, this is a no-op (prevents a stale stream from killing the
// current connection). stopCh is NOT closed here — the owning stream closes it.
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
	log.Infof("Node unregistered: %s", name)

	// Close all tunnels associated with this node
	for id, route := range h.tunnels {
		if route.NodeName == name {
			// Notify client that tunnel is broken
			if cc, ok := h.clients[route.ClientName]; ok && cc.Connected {
				select {
				case cc.SendCh <- &pb.ClientMessage{
					Payload: &pb.ClientMessage_TunnelError{
						TunnelError: &pb.TunnelError{
							TunnelId: id,
							Message:  "node disconnected",
						},
					},
				}:
				case <-cc.StopCh:
				default:
				}
			}
			delete(h.tunnels, id)
		}
	}

	h.mu.Unlock()

	// Event-driven notification (outside the lock; broadcastNodeStatus
	// takes an RLock itself).
	go h.broadcastNodeStatus(name, false)
}

// RegisterClient registers a Client Agent. See RegisterNode for the
// stopCh ownership rules (the hub never closes it).
func (h *Hub) RegisterClient(name string, stream pb.ClientService_StreamServer, sendCh chan *pb.ClientMessage, done chan struct{}, stopCh chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if existing, ok := h.clients[name]; ok {
		log.Warnf("Client %s re-registering, replacing stale connection", name)
		existing.Connected = false
		h.stats.ClientDisconnected(name)
	}

	h.clients[name] = &ClientConn{
		Name:      name,
		Stream:    stream,
		SendCh:    sendCh,
		Done:      done,
		StopCh:    stopCh,
		Connected: true,
	}
	h.stats.ClientConnected(name)
	log.Infof("Client registered: %s", name)
}

// UnregisterClient removes a Client Agent, but ONLY if the connection in the
// hub is still the one identified by stopCh (see UnregisterNode).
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
	log.Infof("Client unregistered: %s", name)

	// Close all tunnels associated with this client
	for id, route := range h.tunnels {
		if route.ClientName == name {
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
			delete(h.tunnels, id)
		}
	}

	h.mu.Unlock()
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
func (h *Hub) HandleTunnelRequest(req *pb.TunnelRequest, clientName string) {
	h.mu.Lock()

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

// HandleNodeData forwards data from a node to the appropriate client.
func (h *Hub) HandleNodeData(tunnelID string, data []byte) {
	h.mu.RLock()
	route, ok := h.tunnels[tunnelID]
	h.mu.RUnlock()

	if !ok {
		return
	}

	h.stats.RecordTraffic(int64(len(data)))
	h.sendToClient(route.ClientName, &pb.ClientMessage{
		Payload: &pb.ClientMessage_TunnelData{
			TunnelData: &pb.TunnelData{TunnelId: tunnelID, Data: data},
		},
	})
}

// HandleClientData forwards data from a client to the appropriate node.
func (h *Hub) HandleClientData(tunnelID string, data []byte) {
	h.mu.RLock()
	route, ok := h.tunnels[tunnelID]
	h.mu.RUnlock()

	if !ok {
		return
	}

	h.stats.RecordTraffic(int64(len(data)))
	h.sendToNode(route.NodeName, &pb.NodeMessage{
		Payload: &pb.NodeMessage_TunnelData{
			TunnelData: &pb.TunnelData{TunnelId: tunnelID, Data: data},
		},
	})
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

// HandleTunnelClose closes a tunnel and notifies the other side.
func (h *Hub) HandleTunnelClose(tunnelID string, fromNode bool) {
	h.mu.Lock()
	route, ok := h.tunnels[tunnelID]
	if !ok {
		h.mu.Unlock()
		return
	}
	delete(h.tunnels, tunnelID)
	h.mu.Unlock()

	log.Infof("Tunnel %s closed (from %s)", tunnelID, map[bool]string{true: "node", false: "client"}[fromNode])

	if fromNode {
		h.sendToClient(route.ClientName, &pb.ClientMessage{
			Payload: &pb.ClientMessage_TunnelClose{
				TunnelClose: &pb.TunnelClose{TunnelId: tunnelID},
			},
		})
	} else {
		h.sendToNode(route.NodeName, &pb.NodeMessage{
			Payload: &pb.NodeMessage_TunnelClose{
				TunnelClose: &pb.TunnelClose{TunnelId: tunnelID},
			},
		})
	}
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

// Shutdown marks all connections as disconnected. Streams own their stopCh
// and terminate their goroutines when their recv loops exit, so the hub does
// not close any channels here: closing SendCh (or StopCh) from the hub would
// race with stream-owned goroutines and risk send-on-closed panics.
func (h *Hub) Shutdown() {
	h.mu.Lock()
	defer h.mu.Unlock()

	for _, nc := range h.nodes {
		nc.Connected = false
	}
	for _, cc := range h.clients {
		cc.Connected = false
	}
}
