package router

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrepareQuit(t *testing.T) {
	for _, cmd := range []string{"quit extra", "quit 1", "quit now please"} {
		t.Run(cmd, func(t *testing.T) {
			if err := prepareQuit(strings.Fields(cmd)); err == nil {
				t.Fatalf("expected error for %q", cmd)
			}
		})
	}
	if err := prepareQuit([]string{"quit"}); err != nil {
		t.Fatalf("unexpected error for valid quit: %v", err)
	}
}

func TestQuitRemovalState(t *testing.T) {
	r, peer := testRouterWithPeer()
	r.Links[2].AttachmentID = "token-two-way-1"
	r.advertiseLink(2)

	// Add second two-way neighbor
	r.Links[0] = &Link{
		ProcessIP: "127.0.0.1", ProcessPort: 50003, SimulatedIP: "192.168.1.3",
		Weight: 5, State: LinkStateTwoWay, AttachmentID: "token-two-way-2",
	}
	r.advertiseLink(0)

	// Add an attached (not yet started) neighbor
	r.Links[1] = &Link{
		ProcessIP: "127.0.0.1", ProcessPort: 50004, SimulatedIP: "192.168.1.4",
		Weight: 3, State: LinkStateAttached, AttachmentID: "token-attached-3",
	}

	r.StartRequested = true
	r.startLinks = r.Links

	seqBefore := r.LSDB[r.config.SimulatedIP].SeqNumber
	established, unestablished := r.removeAllLinks()

	if len(established) != 2 {
		t.Fatalf("expected 2 established links, got %d", len(established))
	}
	if len(unestablished) != 1 {
		t.Fatalf("expected 1 unestablished link, got %d", len(unestablished))
	}
	if unestablished[0].AttachmentID != "token-attached-3" {
		t.Fatalf("wrong unestablished attachment: %s", unestablished[0].AttachmentID)
	}

	for i := range r.Links {
		if r.Links[i] != nil {
			t.Fatalf("slot %d not cleared", i)
		}
		if r.PendingLinks[i] != nil {
			t.Fatalf("pending slot %d not cleared", i)
		}
		if r.startLinks[i] != nil {
			t.Fatalf("startLinks slot %d not cleared", i)
		}
	}

	own := r.LSDB[r.config.SimulatedIP]
	if own.SeqNumber != seqBefore+1 {
		t.Fatalf("expected sequence %d, got %d", seqBefore+1, own.SeqNumber)
	}
	if len(own.Links) != 1 || own.Links[0].PortNum != -1 || own.Links[0].LinkID != r.config.SimulatedIP {
		t.Fatalf("expected own LSA to contain only self entry, got %+v", own.Links)
	}

	// Unconditional increment also holds for repeated calls (each departure advances sequence)
	est2, unest2 := r.removeAllLinks()
	if len(est2) != 0 || len(unest2) != 0 {
		t.Fatalf("repeated call returned non-empty slices: %d, %d", len(est2), len(unest2))
	}
	if r.LSDB[r.config.SimulatedIP].SeqNumber != seqBefore+2 {
		t.Fatalf("unconditional increment failed on repeated call")
	}
	_ = peer
}

func TestFinalDepartureDeliveryOrdering(t *testing.T) {
	r, peer, _ := controlFixture()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	listener.SetDeadline(time.Now().Add(5 * time.Second))
	peerPort := listener.Addr().(*net.TCPAddr).Port
	peer.ProcessPort = peerPort
	r.Links[2].ProcessPort = peerPort
	neighbor := *r.Links[2]

	finalLSA, err := r.prepareFinalLSAUpdate()
	if err != nil {
		t.Fatal(err)
	}

	resultChan := make(chan PeerControlResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		resultChan <- sendFinalDeparture(ctx, r.config, neighbor, finalLSA, &r.stats)
	}()

	// 1. First connection must be LSAUPDATE
	lsaConn, err := listener.Accept()
	if err != nil {
		t.Fatalf("failed to accept LSAUPDATE connection: %v", err)
	}
	lsaConn.SetDeadline(time.Now().Add(time.Second))
	var update LSAUpdate
	if err := json.NewDecoder(lsaConn).Decode(&update); err != nil || update.Type != MessageTypeLSAUpdate {
		t.Fatalf("wrong LSAUPDATE payload: %v", err)
	}

	// Assert that before an explicit LSA acknowledgement, NO second connection (LINK_DOWN) arrives
	secondConnChan := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			secondConnChan <- conn
		}
	}()

	select {
	case <-secondConnChan:
		t.Fatal("LINK_DOWN connection arrived before LSAUPDATE acknowledgement")
	case <-time.After(150 * time.Millisecond):
		// Expected: sender is waiting for explicit owner acceptance
	}

	// Explicit owner acknowledgement unblocks the sender; closure alone is insufficient.
	if err := json.NewEncoder(lsaConn).Encode(PeerControlResponse{Type: MessageTypeControlResponse, Sender: peer, RequestType: MessageTypeLSAUpdate, Accepted: true}); err != nil {
		t.Fatal(err)
	}
	lsaConn.Close()

	// 2. Second connection (LINK_DOWN) must now arrive
	var downConn net.Conn
	select {
	case downConn = <-secondConnChan:
	case <-time.After(time.Second):
		t.Fatal("LINK_DOWN connection did not arrive after LSA socket was closed")
	}
	defer downConn.Close()
	downConn.SetDeadline(time.Now().Add(time.Second))
	var downReq PeerControl
	if err := json.NewDecoder(downConn).Decode(&downReq); err != nil || downReq.Type != MessageTypeLinkDown || downReq.AttachmentID != neighbor.AttachmentID {
		t.Fatalf("wrong LINK_DOWN payload: %+v %v", downReq, err)
	}
	resp := PeerControlResponse{
		Type: MessageTypeControlResponse, Sender: peer,
		RequestType: MessageTypeLinkDown, AttachmentID: neighbor.AttachmentID,
		Accepted: true,
	}
	if err := json.NewEncoder(downConn).Encode(resp); err != nil {
		t.Fatalf("failed to reply to LINK_DOWN: %v", err)
	}

	select {
	case res := <-resultChan:
		if !res.Accepted || res.Err != nil {
			t.Fatalf("sendFinalDeparture failed: accepted=%t err=%v", res.Accepted, res.Err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("sendFinalDeparture did not complete in time")
	}

	stats := r.stats.snapshot()
	if stats[MessageTypeLSAUpdate].Sent != 1 {
		t.Fatalf("expected 1 LSAUPDATE sent, got %d", stats[MessageTypeLSAUpdate].Sent)
	}
	if stats[MessageTypeLinkDown].Sent != 1 {
		t.Fatalf("expected 1 LINK_DOWN sent, got %d", stats[MessageTypeLinkDown].Sent)
	}
}

func TestFinalDepartureReportsUnconfirmedWhenLSAWriteFails(t *testing.T) {
	r, peer, _ := controlFixture()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	listener.SetDeadline(time.Now().Add(5 * time.Second))
	peerPort := listener.Addr().(*net.TCPAddr).Port
	peer.ProcessPort = peerPort
	r.Links[2].ProcessPort = peerPort
	neighbor := *r.Links[2]

	finalLSA, _ := r.prepareFinalLSAUpdate()

	go func() {
		// Peer accepts LSA connection and resets it immediately without reading/confirming
		for i := 0; i < 2; i++ {
			c, err := listener.Accept()
			if err != nil {
				return
			}
			tcpConn := c.(*net.TCPConn)
			_ = tcpConn.SetLinger(0)
			_ = tcpConn.Close()
		}
		// Then accept LINK_DOWN connection and reply accepted
		downConn, err := listener.Accept()
		if err != nil {
			return
		}
		defer downConn.Close()
		var req PeerControl
		_ = json.NewDecoder(downConn).Decode(&req)
		_ = json.NewEncoder(downConn).Encode(PeerControlResponse{
			Type: MessageTypeControlResponse, Sender: peer,
			RequestType: MessageTypeLinkDown, AttachmentID: req.AttachmentID,
			Accepted: true,
		})
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	res := sendFinalDeparture(ctx, r.config, neighbor, finalLSA, &r.stats)
	if res.Accepted {
		t.Fatal("departure reported confirmed despite failed LSA delivery")
	}
	if !strings.Contains(fmt.Sprint(res.Err), "final LSA delivery") {
		t.Fatalf("expected final LSA delivery error description, got: %v", res.Err)
	}
}

func TestConsoleQuitFlow(t *testing.T) {
	r, peer, _ := controlFixture()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	listener.SetDeadline(time.Now().Add(5 * time.Second))
	peerPort := listener.Addr().(*net.TCPAddr).Port
	r.Links[2].ProcessPort = peerPort
	peer.ProcessPort = peerPort

	input, writer := io.Pipe()
	defer input.Close()
	ownerDone := make(chan struct{})
	go func() {
		defer close(ownerDone)
		runConsole(r, input, nil, nil, nil, nil, nil, nil, nil)
	}()
	t.Cleanup(func() { writer.Close(); <-ownerDone })

	peerDone := make(chan struct{})
	go func() {
		defer close(peerDone)
		// 1. Accept LSAUPDATE
		lsaConn, err := listener.Accept()
		if err != nil {
			return
		}
		var update LSAUpdate
		_ = json.NewDecoder(lsaConn).Decode(&update)
		_ = json.NewEncoder(lsaConn).Encode(PeerControlResponse{Type: MessageTypeControlResponse, Sender: peer, RequestType: MessageTypeLSAUpdate, Accepted: true})
		lsaConn.Close()

		// 2. Accept LINK_DOWN
		downConn, err := listener.Accept()
		if err != nil {
			return
		}
		defer downConn.Close()
		var req PeerControl
		_ = json.NewDecoder(downConn).Decode(&req)
		resp := PeerControlResponse{
			Type: MessageTypeControlResponse, Sender: peer,
			RequestType: MessageTypeLinkDown, AttachmentID: req.AttachmentID,
			Accepted: true,
		}
		_ = json.NewEncoder(downConn).Encode(resp)
	}()

	fmt.Fprintln(writer, "quit")

	select {
	case <-ownerDone:
	case <-time.After(3 * time.Second):
		t.Fatal("owner did not terminate after quit command")
	}
	<-peerDone

	for i, l := range r.Links {
		if l != nil {
			t.Fatalf("slot %d not freed: %+v", i, l)
		}
	}
}

func TestQuitCleansUpAcceptedInFlightOutgoingAttach(t *testing.T) {
	r := newRouter(RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: 50050, SimulatedIP: "192.168.1.50"})
	attachResults := make(chan AttachResult, 1)

	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	peerPort := listener.Addr().(*net.TCPAddr).Port
	peer := RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: peerPort, SimulatedIP: "192.168.1.60"}
	targetLink := Link{
		ProcessIP: peer.ProcessIP, ProcessPort: peer.ProcessPort,
		SimulatedIP: peer.SimulatedIP, Weight: 4, AttachmentID: "inflight-token",
	}

	// Register in PendingLinks as if attach command was typed
	r.PendingLinks[0] = &targetLink

	input, writer := io.Pipe()
	defer input.Close()
	ownerDone := make(chan struct{})
	go func() {
		defer close(ownerDone)
		runConsole(r, input, nil, nil, attachResults, nil, nil, nil, nil)
	}()
	t.Cleanup(func() { writer.Close(); <-ownerDone })

	var linkDownReceived atomic.Bool
	go func() {
		downConn, err := listener.Accept()
		if err != nil {
			return
		}
		defer downConn.Close()
		var req PeerControl
		if err := json.NewDecoder(downConn).Decode(&req); err == nil && req.Type == MessageTypeLinkDown && req.AttachmentID == targetLink.AttachmentID {
			linkDownReceived.Store(true)
			_ = json.NewEncoder(downConn).Encode(PeerControlResponse{
				Type: MessageTypeControlResponse, Sender: peer,
				RequestType: MessageTypeLinkDown, AttachmentID: req.AttachmentID,
				Accepted: true,
			})
		}
	}()

	// User types quit while attach is in flight
	fmt.Fprintln(writer, "quit")
	time.Sleep(50 * time.Millisecond)

	// Now remote peer accepts the attach
	attachResults <- AttachResult{
		Neighbor: targetLink,
		Accepted: true,
	}

	select {
	case <-ownerDone:
	case <-time.After(3 * time.Second):
		t.Fatal("owner did not terminate after in-flight attach resolution")
	}

	if !linkDownReceived.Load() {
		t.Fatal("quitting router did not send LINK_DOWN to clean up the peer newly accepted slot")
	}
}

func TestQuitReleasesPendingAttach(t *testing.T) {
	r := newRouter(RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: 50010, SimulatedIP: "192.168.1.10"})
	attachReqs := make(chan PendingAttach, 1)

	input, writer := io.Pipe()
	defer input.Close()
	ownerDone := make(chan struct{})
	go func() {
		defer close(ownerDone)
		runConsole(r, input, attachReqs, nil, nil, nil, nil, nil, nil)
	}()
	t.Cleanup(func() { writer.Close(); <-ownerDone })

	answerChan := make(chan bool, 1)
	attachReqs <- PendingAttach{
		Request: AttachHelloRequest{
			Type: MessageTypeHello, Phase: HelloPhaseAttachRequest,
			Sender:       RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: 50020, SimulatedIP: "192.168.1.20"},
			AttachmentID: "test-attach-quit",
		},
		Deadline: time.Now().Add(time.Minute),
		Answer:   answerChan,
	}

	time.Sleep(50 * time.Millisecond)
	fmt.Fprintln(writer, "quit")

	select {
	case ans := <-answerChan:
		if ans {
			t.Fatal("pending attach was accepted during quit")
		}
	case <-time.After(time.Second):
		t.Fatal("pending attach decision was not released during quit")
	}

	select {
	case <-ownerDone:
	case <-time.After(time.Second):
		t.Fatal("owner did not terminate after quit")
	}
}

func TestQuitStandaloneRouter(t *testing.T) {
	r := newRouter(RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: 50030, SimulatedIP: "192.168.1.30"})
	input, writer := io.Pipe()
	defer input.Close()
	ownerDone := make(chan struct{})
	go func() {
		defer close(ownerDone)
		runConsole(r, input, nil, nil, nil, nil, nil, nil, nil)
	}()
	t.Cleanup(func() { writer.Close(); <-ownerDone })

	seqBefore := r.LSDB[r.config.SimulatedIP].SeqNumber
	fmt.Fprintln(writer, "quit")

	select {
	case <-ownerDone:
	case <-time.After(time.Second):
		t.Fatal("standalone router did not quit immediately")
	}

	if r.LSDB[r.config.SimulatedIP].SeqNumber != seqBefore+1 {
		t.Fatalf("standalone quit did not unconditionally advance sequence: %d vs %d", r.LSDB[r.config.SimulatedIP].SeqNumber, seqBefore+1)
	}
}
