package gateway

import (
	"testing"
	"time"

	"github.com/nexTunnel/nexTunnel/internal/pb"
)

// The hub never invokes methods on the stream server objects (it only uses
// the SendCh/StopCh channels handed in alongside them), so tests pass nil
// for the stream and drive everything through real channels.

type pbNodeMessage = pb.NodeMessage
type pbClientMessage = pb.ClientMessage

func tunnelReq(id, node, backend string) *pb.TunnelRequest {
	return &pb.TunnelRequest{
		TunnelId:    id,
		NodeName:    node,
		BackendName: backend,
	}
}

func recvMsg[T any](t *testing.T, ch chan T, d time.Duration) T {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(d):
		t.Fatal("timed out waiting for message")
		var zero T
		return zero
	}
}

func expectNoMsg[T any](t *testing.T, ch chan T, d time.Duration) {
	t.Helper()
	select {
	case m := <-ch:
		t.Fatalf("unexpected message: %v", m)
	case <-time.After(d):
	}
}

// drainPending empties any messages already buffered in ch.
func drainPending[T any](ch chan T) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

// setupNodeClient registers one node and one client with a tunnel between
// them, returning all the channels needed to drive the scenario.
func setupNodeClient(t *testing.T, hub *Hub, id string) (nodeCh chan *pbNodeMessage, nodeStop chan struct{}, clientCh chan *pbClientMessage, clientStop chan struct{}) {
	t.Helper()
	nodeCh = make(chan *pbNodeMessage, 64)
	nodeStop = make(chan struct{})
	hub.RegisterNode("n1", nil, nil, nodeCh, make(chan struct{}), nodeStop)

	clientCh = make(chan *pbClientMessage, 64)
	clientStop = make(chan struct{})
	hub.RegisterClient("c1", nil, clientCh, make(chan struct{}), clientStop)

	hub.HandleTunnelRequest(tunnelReq(id, "n1", "b1"), "c1")
	recvMsg(t, nodeCh, time.Second) // drain TunnelOpen

	// RegisterNode broadcasts node-online status asynchronously to all
	// clients; wait for it to land and drain so later assertions see only
	// the messages they care about.
	time.Sleep(50 * time.Millisecond)
	drainPending(clientCh)
	drainPending(nodeCh)
	return
}

// TestHubSuspendResume verifies the core resilience path: client drops,
// node-side data is buffered at the gateway, client reconnects within the
// grace period, buffered data is flushed in order.
func TestHubSuspendResume(t *testing.T) {
	hub := NewHub(30*time.Second, 4096*1024)
	defer hub.Shutdown()

	nodeCh, nodeStop, clientCh, clientStop := setupNodeClient(t, hub, "t1")

	// Node → client data flows normally.
	hub.HandleNodeData("t1", []byte("hello"))
	m := recvMsg(t, clientCh, time.Second)
	if got := m.GetTunnelData().GetData(); string(got) != "hello" {
		t.Fatalf("expected hello, got %q (full: %v)", got, m)
	}

	// Client disconnects within grace period.
	hub.UnregisterClient("c1", clientStop)

	// Node keeps sending; data must be buffered, not dropped.
	hub.HandleNodeData("t1", []byte("world"))
	hub.HandleNodeData("t1", []byte("!"))

	// Client reconnects (new channels) — buffered data must be flushed in order.
	clientCh2 := make(chan *pbClientMessage, 64)
	clientStop2 := make(chan struct{})
	hub.RegisterClient("c1", nil, clientCh2, make(chan struct{}), clientStop2)

	m = recvMsg(t, clientCh2, time.Second)
	if got := m.GetTunnelData().GetData(); string(got) != "world" {
		t.Fatalf("expected flushed world, got %q (full: %v)", got, m)
	}
	m = recvMsg(t, clientCh2, time.Second)
	if got := m.GetTunnelData().GetData(); string(got) != "!" {
		t.Fatalf("expected flushed !, got %q (full: %v)", got, m)
	}

	// Data flows normally again after resume.
	hub.HandleNodeData("t1", []byte("again"))
	m = recvMsg(t, clientCh2, time.Second)
	if got := m.GetTunnelData().GetData(); string(got) != "again" {
		t.Fatalf("expected again, got %q (full: %v)", got, m)
	}
	_ = nodeCh
	_ = nodeStop
}

// TestHubNodeSideBuffer verifies the reverse direction: client stays
// connected while the node drops; client→node data is buffered at the gateway
// and flushed to the node after it reconnects.
func TestHubNodeSideBuffer(t *testing.T) {
	hub := NewHub(30*time.Second, 4096*1024)
	defer hub.Shutdown()

	_, nodeStop, clientCh, _ := setupNodeClient(t, hub, "t1")

	// Node disconnects; client data must be buffered for the node.
	hub.UnregisterNode("n1", nodeStop)
	hub.HandleClientData("t1", []byte("up1"))
	hub.HandleClientData("t1", []byte("up2"))
	expectNoMsg(t, clientCh, 100*time.Millisecond) // client channel stays quiet

	// Node reconnects: buffered upstream data flushed in order.
	nodeCh2 := make(chan *pbNodeMessage, 64)
	nodeStop2 := make(chan struct{})
	hub.RegisterNode("n1", nil, nil, nodeCh2, make(chan struct{}), nodeStop2)

	m := recvMsg(t, nodeCh2, time.Second)
	if got := m.GetTunnelData().GetData(); string(got) != "up1" {
		t.Fatalf("expected flushed up1, got %q (full: %v)", got, m)
	}
	m = recvMsg(t, nodeCh2, time.Second)
	if got := m.GetTunnelData().GetData(); string(got) != "up2" {
		t.Fatalf("expected flushed up2, got %q (full: %v)", got, m)
	}
}

// TestHubGraceExpiry verifies that when the grace period expires the tunnel
// is really torn down and the connected side is notified.
func TestHubGraceExpiry(t *testing.T) {
	hub := NewHub(1500*time.Millisecond, 4096*1024)
	defer hub.Shutdown()

	_, nodeStop, clientCh, _ := setupNodeClient(t, hub, "t1")

	// Node drops; grace (1.5s) expires (janitor ticks every 1s).
	hub.UnregisterNode("n1", nodeStop)

	// Client must receive TunnelError once the grace period expires.
	m := recvMsg(t, clientCh, 5*time.Second)
	if errMsg := m.GetTunnelError(); errMsg.GetTunnelId() != "t1" {
		t.Fatalf("expected TunnelError t1, got %v (full: %v)", m, m)
	}
}

// TestHubPendingClose verifies that a close initiated by one side while the
// other is suspended is delivered on reconnect.
func TestHubPendingClose(t *testing.T) {
	hub := NewHub(30*time.Second, 4096*1024)
	defer hub.Shutdown()

	_, _, _, clientStop := setupNodeClient(t, hub, "t1")

	// Client drops; node closes the tunnel (backend died).
	hub.UnregisterClient("c1", clientStop)
	hub.HandleTunnelClose("t1", true) // from node

	// Client reconnects: it must learn the tunnel is closed.
	clientCh2 := make(chan *pbClientMessage, 64)
	hub.RegisterClient("c1", nil, clientCh2, make(chan struct{}), make(chan struct{}))
	m := recvMsg(t, clientCh2, time.Second)
	if m.GetTunnelClose().GetTunnelId() != "t1" {
		t.Fatalf("expected pending TunnelClose t1, got %v (full: %v)", m, m)
	}
}

// TestHubBufferOverflow verifies the memory guard: exceeding the per-tunnel
// suspend buffer tears the tunnel down and notifies the live side.
func TestHubBufferOverflow(t *testing.T) {
	hub := NewHub(30*time.Second, 10) // 10-byte cap
	defer hub.Shutdown()

	nodeCh, _, _, clientStop := setupNodeClient(t, hub, "t1")

	hub.UnregisterClient("c1", clientStop)
	hub.HandleNodeData("t1", []byte("0123456789")) // exactly at cap: buffered
	hub.HandleNodeData("t1", []byte("overflow"))   // exceeds: teardown

	m := recvMsg(t, nodeCh, time.Second)
	if m.GetTunnelError().GetTunnelId() != "t1" {
		t.Fatalf("expected TunnelError t1 (overflow), got %v (full: %v)", m, m)
	}
}

// TestHubIdempotentRequest verifies that a client re-sending TunnelRequest
// for an existing tunnel does not disturb the route or its buffer.
func TestHubIdempotentRequest(t *testing.T) {
	hub := NewHub(30*time.Second, 4096*1024)
	defer hub.Shutdown()

	nodeCh, _, clientCh, clientStop := setupNodeClient(t, hub, "t1")

	hub.UnregisterClient("c1", clientStop)
	hub.HandleNodeData("t1", []byte("buf"))

	// Client reconnects; buffered data flushed.
	clientCh2 := make(chan *pbClientMessage, 64)
	hub.RegisterClient("c1", nil, clientCh2, make(chan struct{}), make(chan struct{}))
	m := recvMsg(t, clientCh2, time.Second)
	if string(m.GetTunnelData().GetData()) != "buf" {
		t.Fatalf("expected buf, got %q (full: %v)", m.GetTunnelData().GetData(), m)
	}

	// Re-send request for the live tunnel: no second TunnelOpen to the node.
	hub.HandleTunnelRequest(tunnelReq("t1", "n1", "b1"), "c1")
	expectNoMsg(t, nodeCh, 100*time.Millisecond)

	// Traffic still flows on the original route.
	hub.HandleNodeData("t1", []byte("ok"))
	m = recvMsg(t, clientCh2, time.Second)
	if got := m.GetTunnelData().GetData(); string(got) != "ok" {
		t.Fatalf("expected ok, got %q (full message: %v)", got, m)
	}
	_ = clientCh
}
