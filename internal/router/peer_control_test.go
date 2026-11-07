package router

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

func controlFixture() (*Router, RouterConfig, PeerControlEvent) {
	r, peer := testRouterWithPeer()
	r.Links[2].AttachmentID = "current-attachment"
	r.advertiseLink(2)
	weight := 4
	return r, peer, PeerControlEvent{
		Message:  PeerControl{Type: MessageTypeWeightUpdate, Sender: peer, TargetSimulatedIP: r.config.SimulatedIP, AttachmentID: "current-attachment", Weight: &weight},
		Deadline: time.Now().Add(time.Second), Done: make(chan PeerControlResponse, 1),
	}
}

func TestPeerControlRejectsInvalidRequestsAtomically(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*Router, *PeerControlEvent)
	}{
		{"type", func(_ *Router, e *PeerControlEvent) { e.Message.Type = "unknown" }},
		{"target", func(_ *Router, e *PeerControlEvent) { e.Message.TargetSimulatedIP = "10.0.0.99" }},
		{"sender IP", func(_ *Router, e *PeerControlEvent) { e.Message.Sender.ProcessIP = "127.0.0.2" }},
		{"sender port", func(_ *Router, e *PeerControlEvent) { e.Message.Sender.ProcessPort++ }},
		{"sender identity", func(_ *Router, e *PeerControlEvent) { e.Message.Sender.SimulatedIP = "10.0.0.99" }},
		{"old attachment", func(_ *Router, e *PeerControlEvent) { e.Message.AttachmentID = "old" }},
		{"missing attachment", func(_ *Router, e *PeerControlEvent) { e.Message.AttachmentID = "" }},
		{"missing weight", func(_ *Router, e *PeerControlEvent) { e.Message.Weight = nil }},
		{"negative weight", func(_ *Router, e *PeerControlEvent) { weight := -1; e.Message.Weight = &weight }},
		{"down with weight", func(_ *Router, e *PeerControlEvent) { e.Message.Type = MessageTypeLinkDown }},
		{"expired", func(_ *Router, e *PeerControlEvent) { e.Deadline = time.Now().Add(-time.Second) }},
		{"unestablished", func(r *Router, _ *PeerControlEvent) { r.Links[2].State = LinkStateAttached }},
		{"busy", func(r *Router, _ *PeerControlEvent) { r.Links[2].HandshakeInProgress = true }},
	} {
		t.Run(test.name, func(t *testing.T) {
			r, _, event := controlFixture()
			test.change(r, &event)
			before := *r.Links[2]
			own := r.LSDB[r.config.SimulatedIP]
			if response := r.handlePeerControl(event); response.Accepted || response.Error == "" {
				t.Fatalf("invalid request accepted: %+v", response)
			}
			if *r.Links[2] != before || !reflect.DeepEqual(own, r.LSDB[r.config.SimulatedIP]) {
				t.Fatal("rejected request changed state")
			}
		})
	}
}

func TestPeerControlRoundTripThroughOwner(t *testing.T) {
	r, sender, event := controlFixture()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	r.config.ProcessPort = listener.Addr().(*net.TCPAddr).Port
	neighbor := Link{ProcessIP: r.config.ProcessIP, ProcessPort: r.config.ProcessPort, SimulatedIP: r.config.SimulatedIP, AttachmentID: event.Message.AttachmentID}
	controls := make(chan PeerControlEvent)
	input, writer := io.Pipe()
	defer input.Close()
	ownerDone := make(chan struct{})
	go func() {
		runConsole(r, input, nil, nil, nil, nil, nil, nil, controls)
		close(ownerDone)
	}()
	t.Cleanup(func() { writer.Close(); <-ownerDone })
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		for i := 0; i < 4; i++ {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			handleConnection(conn, nil, nil, r.config, nil, nil, nil, nil, controls, &r.stats)
		}
	}()
	var sent messageStats
	for _, kind := range []string{MessageTypeWeightUpdate, MessageTypeWeightUpdate, MessageTypeLinkDown, MessageTypeLinkDown} {
		result := sendPeerControl(context.Background(), sender, neighbor, kind, 4, &sent)
		if kind == MessageTypeLinkDown && result.Err != nil {
			// Repeating a removed attachment is rejected without another mutation.
			if result.Accepted || !strings.Contains(result.Err.Error(), "peer rejected") {
				t.Fatalf("unexpected repeated-down result: %+v", result)
			}
		} else if result.Err != nil || !result.Accepted || result.Neighbor != neighbor || result.Request.Type != kind {
			t.Fatalf("control exchange failed: %+v", result)
		}
	}
	<-serverDone
	writer.Close()
	<-ownerDone
	own := r.LSDB[r.config.SimulatedIP]
	if r.Links[2] != nil || own.SeqNumber != 3 || len(own.Links) != 1 || !validLSA(own) {
		t.Fatalf("control processing left incorrect state: %+v", own)
	}
	if sent.snapshot()[MessageTypeControlResponse].Received != 4 || r.stats.snapshot()[MessageTypeControlResponse].Sent != 4 {
		t.Fatal("control response statistics were not counted")
	}
}

func TestPeerControlReplyRequiresOwnerDecision(t *testing.T) {
	r, _, event := controlFixture()
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	client.SetDeadline(time.Now().Add(time.Second))
	events := make(chan PeerControlEvent)
	done := make(chan struct{})
	go func() {
		handleConnection(server, nil, nil, r.config, nil, nil, nil, nil, events, &r.stats)
		close(done)
	}()
	if err := json.NewEncoder(client).Encode(event.Message); err != nil {
		t.Fatal(err)
	}
	received := <-events
	if r.Links[2].Weight != 7 {
		t.Fatal("socket worker mutated router before owner decision")
	}
	response := r.handlePeerControl(received)
	if !response.Accepted || r.Links[2].Weight != 4 || r.LSDB[r.config.SimulatedIP].SeqNumber != 2 {
		t.Fatal("owner did not finish mutation before acknowledging it")
	}
	received.Done <- response
	var got PeerControlResponse
	if err := json.NewDecoder(client).Decode(&got); err != nil || got != response {
		t.Fatalf("wrong owner acknowledgement: %+v, %v", got, err)
	}
	<-done
}

func TestPeerControlWaitsAreBounded(t *testing.T) {
	for _, waitingForOwner := range []bool{false, true} {
		t.Run(map[bool]string{false: "delivery", true: "reply"}[waitingForOwner], func(t *testing.T) {
			t.Parallel()
			server, client := net.Pipe()
			defer server.Close()
			defer client.Close()
			var events chan PeerControlEvent
			if waitingForOwner {
				events = make(chan PeerControlEvent)
			}
			done := make(chan struct{})
			go func() {
				receivePeerControl(server, []byte(`{"type":"LINK_DOWN"}`), events, &messageStats{})
				close(done)
			}()
			var event PeerControlEvent
			if waitingForOwner {
				event = <-events
			}
			select {
			case <-done:
			case <-time.After(NetworkTimeout + time.Second):
				t.Fatal("control worker remained blocked on owner")
			}
			if waitingForOwner {
				// A late owner reply must not block after the socket worker exits.
				event.Done <- PeerControlResponse{}
			}
		})
	}
}

func TestPeerControlCancellationInterruptsRead(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	neighbor := Link{ProcessIP: "127.0.0.1", ProcessPort: listener.Addr().(*net.TCPAddr).Port, SimulatedIP: "10.0.0.2", AttachmentID: "attachment"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan PeerControlResult, 1)
	go func() {
		result <- sendPeerControl(ctx, RouterConfig{}, neighbor, MessageTypeLinkDown, 0, &messageStats{})
	}()
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(time.Second))
	var request PeerControl
	if err := json.NewDecoder(conn).Decode(&request); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case got := <-result:
		if got.Err == nil || got.Accepted || !strings.Contains(got.Err.Error(), "unconfirmed") {
			t.Fatalf("lost acknowledgement did not report uncertain outcome: %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not unblock the network read")
	}
}

func TestOldAttachmentCannotAffectReplacement(t *testing.T) {
	r, peer, event := controlFixture()
	old := *r.Links[2]
	replacement := old
	replacement.AttachmentID = "replacement"
	r.Links[2] = &replacement
	if r.handlePeerControl(event).Accepted {
		t.Fatal("old weight message affected replacement")
	}
	event.Message.Type, event.Message.Weight = MessageTypeLinkDown, nil
	if r.handlePeerControl(event).Accepted {
		t.Fatal("old loss message removed replacement")
	}
	old.State = LinkStateAttached
	handleHandshakeResult(r, HandshakeResult{Neighbor: old, Err: io.EOF})
	if replacement.State != LinkStateTwoWay {
		t.Fatal("old failed handshake rolled back the replacement link")
	}
	done := make(chan HelloDecision, 1)
	handleHelloEvent(r, HelloEvent{Message: AttachHelloRequest{Phase: HelloPhaseStartInitial, Sender: peer, AttachmentID: old.AttachmentID}, Done: done})
	if (<-done).Accepted || replacement.HandshakeInProgress || replacement.State != LinkStateTwoWay {
		t.Fatal("old HELLO event affected replacement")
	}
	r.PendingLinks[0] = &replacement
	if port := handleAttachResult(r, AttachResult{Neighbor: old, Accepted: true}); port != -1 || r.PendingLinks[0] != &replacement {
		t.Fatal("old attach result released replacement reservation")
	}
	if r.LSDB[r.config.SimulatedIP].SeqNumber != 1 {
		t.Fatal("stale messages changed advertisement sequence")
	}
}

func TestIncomingAttachRejectsPendingPeer(t *testing.T) {
	r, peer, _ := controlFixture()
	r.Links[2] = nil
	neighbor := Link{ProcessIP: peer.ProcessIP, ProcessPort: peer.ProcessPort, SimulatedIP: peer.SimulatedIP, AttachmentID: "outgoing"}
	r.PendingLinks[0] = &neighbor
	if acceptIncomingAttach(r, AttachHelloRequest{Sender: peer, AttachmentID: "incoming"}) {
		t.Fatal("reciprocal attach created conflicting attachment identities")
	}
	if r.Links != [4]*Link{} || r.PendingLinks[0] != &neighbor {
		t.Fatal("rejected reciprocal attach changed existing reservation")
	}
}

func TestPeerControlRejectsUnmatchedReplies(t *testing.T) {
	for _, field := range []string{"type", "sender", "attachment", "request", "rejected", "missing accepted", "null accepted", "invalid accepted"} {
		t.Run(field, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			peer := RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: listener.Addr().(*net.TCPAddr).Port, SimulatedIP: "10.0.0.2"}
			neighbor := Link{ProcessIP: peer.ProcessIP, ProcessPort: peer.ProcessPort, SimulatedIP: peer.SimulatedIP, AttachmentID: "current"}
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(time.Second))
				var request PeerControl
				if json.NewDecoder(conn).Decode(&request) != nil {
					return
				}
				response := PeerControlResponse{Type: MessageTypeControlResponse, Sender: peer, AttachmentID: request.AttachmentID, RequestType: request.Type, Accepted: true}
				switch field {
				case "type":
					response.Type = "unknown"
				case "sender":
					response.Sender.ProcessPort++
				case "attachment":
					response.AttachmentID = "old"
				case "request":
					response.RequestType = MessageTypeWeightUpdate
				case "rejected":
					response.Accepted = false
				}
				data, _ := json.Marshal(response)
				var packet map[string]any
				json.Unmarshal(data, &packet)
				switch field {
				case "missing accepted":
					delete(packet, "accepted")
				case "null accepted":
					packet["accepted"] = nil
				case "invalid accepted":
					packet["accepted"] = "true"
				}
				json.NewEncoder(conn).Encode(packet)
			}()
			result := sendPeerControl(context.Background(), RouterConfig{}, neighbor, MessageTypeLinkDown, 0, &messageStats{})
			<-finished
			if result.Accepted || result.Err == nil {
				t.Fatalf("unmatched or rejected response treated as success: %+v", result)
			}
			if field != "rejected" && !strings.Contains(result.Err.Error(), "unconfirmed") {
				t.Fatalf("malformed response was reported as an explicit rejection: %v", result.Err)
			}
			if field == "rejected" && !strings.Contains(result.Err.Error(), "peer rejected") {
				t.Fatalf("explicit false status was not preserved: %v", result.Err)
			}
		})
	}
}

func TestPeerControlLossDuringHandshake(t *testing.T) {
	for _, test := range []struct {
		name       string
		state      LinkState
		advertised bool
	}{
		{"established", LinkStateTwoWay, true},
		{"reply before advertisement", LinkStateTwoWay, false},
		{"initial HELLO", LinkStateInit, false},
		{"waiting for HELLO", LinkStateAttached, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			r, _, event := controlFixture()
			link := r.Links[2]
			link.State, link.HandshakeInProgress = test.state, true
			if !test.advertised {
				r.LSDB[r.config.SimulatedIP] = newRouter(r.config).LSDB[r.config.SimulatedIP]
			}
			before := r.LSDB[r.config.SimulatedIP].SeqNumber
			event.Message.Type, event.Message.Weight = MessageTypeLinkDown, nil
			if !r.handlePeerControl(event).Accepted || r.Links[2] != nil {
				t.Fatal("current attachment loss was not processed during handshake")
			}
			want := before
			if test.advertised {
				want++
			}
			// Late success and duplicate loss must not restore the link or revise again.
			handleHandshakeResult(r, HandshakeResult{Neighbor: *link})
			if r.handlePeerControl(event).Accepted || r.Links[2] != nil {
				t.Fatal("late result or duplicate loss changed removed attachment")
			}
			own := r.LSDB[r.config.SimulatedIP]
			if own.SeqNumber != want || len(own.Links) != 1 || !validLSA(own) {
				t.Fatalf("incorrect loss advertisement: %+v", own)
			}
		})
	}
}
