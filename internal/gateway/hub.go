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
	Name         string
	Backends     []*pb.Backend
	Stream       pb.NodeService_StreamServer
	SendCh       chan *pb.NodeMessage
	Done         chan struct{}
	Connected    bool
	closeSendCh  sync.Once
}

// ClientConn represents a connected Client Agent.
type ClientConn struct {
	Name         string
	Stream       pb.ClientService_StreamServer
	SendCh       chan *pb.ClientMessage
	Done         chan struct{}
	Connected    bool
	closeSendCh  sync.Once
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

// RegisterNode registers a Home Agent.
func (h *Hub) RegisterNode(name string, backends []*pb.Backend, stream pb.NodeService_StreamServer, sendCh chan *pb.NodeMessage, done chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if existing, ok := h.nodes[name]; ok {
		log.Warnf("Node %s re-registering, closing old connection", name)
		close(existing.SendCh)
		<-existing.Done
	}

	h.nodes[name] = &NodeConn{
		Name:      name,
		Backends:  backends,
		Stream:    stream,
		SendCh:    sendCh,
		Done:      done,
		Connected: true,
	}
	h.stats.NodeConnected(name)
	log.Infof("Node registered: %s (backends: %d)", name, len(backends))
}

// UnregisterNode removes a Home Agent.
func (h *Hub) UnregisterNode(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if nc, ok := h.nodes[name]; ok {
		nc.Connected = false
		nc.closeSendCh.Do(func() {
			close(nc.SendCh)
		})
		<-nc.Done
		delete(h.nodes, name)
		h.stats.NodeDisconnected(name)
		log.Infof("Node unregistered: %s", name)
	}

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
				default:
				}
			}
			delete(h.tunnels, id)
		}
	}
}

// RegisterClient registers a Client Agent.
func (h *Hub) RegisterClient(name string, stream pb.ClientService_StreamServer, sendCh chan *pb.ClientMessage, done chan struct{}) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if existing, ok := h.clients[name]; ok {
		log.Warnf("Client %s re-registering, closing old connection", name)
		close(existing.SendCh)
		<-existing.Done
	}

	h.clients[name] = &ClientConn{
		Name:      name,
		Stream:    stream,
		SendCh:    sendCh,
		Done:      done,
		Connected: true,
	}
	h.stats.ClientConnected(name)
	log.Infof("Client registered: %s", name)
}

// UnregisterClient removes a Client Agent.
func (h *Hub) UnregisterClient(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if cc, ok := h.clients[name]; ok {
		cc.Connected = false
		cc.closeSendCh.Do(func() {
			close(cc.SendCh)
		})
		<-cc.Done
		delete(h.clients, name)
		h.stats.ClientDisconnected(name)
		log.Infof("Client unregistered: %s", name)
	}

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
				default:
				}
			}
			delete(h.tunnels, id)
		}
	}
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
	nc, ok := h.nodes[nodeName]
	h.mu.RUnlock()

	if ok && nc.Connected {
		select {
		case nc.SendCh <- msg:
		default:
			log.Warnf("Failed to send to node %s (channel full)", nodeName)
		}
	}
}

func (h *Hub) sendToClient(clientName string, msg *pb.ClientMessage) {
	h.mu.RLock()
	cc, ok := h.clients[clientName]
	h.mu.RUnlock()

	if ok && cc.Connected {
		select {
		case cc.SendCh <- msg:
		default:
			log.Warnf("Failed to send to client %s (channel full)", clientName)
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

// Shutdown closes all connections.
func (h *Hub) Shutdown() {
	h.mu.Lock()
	defer h.mu.Unlock()

	for _, nc := range h.nodes {
		if nc.Connected {
			close(nc.SendCh)
			<-nc.Done
		}
	}
	for _, cc := range h.clients {
		if cc.Connected {
			close(cc.SendCh)
			<-cc.Done
		}
	}
}
