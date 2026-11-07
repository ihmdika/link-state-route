package router

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPrepareUpdate(t *testing.T) {
	for _, test := range []struct {
		command string
		change  func(*Router)
	}{
		{"update", nil}, {"update 2", nil}, {"update 2 3 extra", nil},
		{"update text 3", nil}, {"update -1 3", nil}, {"update 4 3", nil},
		{"update 0 3", nil}, {"update 2 -1", nil}, {"update 2 text", nil},
		{"update 2 99999999999999999999999999", nil},
		{"update 2 3", func(r *Router) { r.Links[2].State = LinkStateAttached }},
		{"update 2 3", func(r *Router) { r.Links[2].HandshakeInProgress = true }},
		{"update 2 3", func(r *Router) { r.Links[2].UpdateInProgress = true }},
		{"update 2 3", func(r *Router) { r.Links[2].AttachmentID = "" }},
	} {
		t.Run(test.command, func(t *testing.T) {
			r, _, _ := controlFixture()
			if test.change != nil {
				test.change(r)
			}
			before := *r.Links[2]
			own := r.LSDB[r.config.SimulatedIP]
			if _, _, err := prepareUpdate(r, strings.Fields(test.command)); err == nil {
				t.Fatal("invalid update accepted")
			}
			if *r.Links[2] != before || !reflect.DeepEqual(own, r.LSDB[r.config.SimulatedIP]) {
				t.Fatal("validation mutated state")
			}
		})
	}
	r, _, _ := controlFixture()
	for _, weight := range []int{0, 7, 12} {
		port, got, err := prepareUpdate(r, strings.Fields(fmt.Sprintf("update 2 %d", weight)))
		if err != nil || port != 2 || got != weight {
			t.Fatalf("valid update rejected: %d %d %v", port, got, err)
		}
	}
}

func TestWeightUpdateResult(t *testing.T) {
	for _, outcome := range []string{"accepted", "same weight", "rejected", "unconfirmed", "removed", "replacement"} {
		t.Run(outcome, func(t *testing.T) {
			r, _, event := controlFixture()
			r.Links[2].UpdateInProgress = true
			weight := 0
			result := PeerControlResult{Neighbor: *r.Links[2], Request: event.Message, Accepted: true}
			result.Request.Weight = &weight
			switch outcome {
			case "same weight":
				weight = 7
			case "rejected":
				result.Accepted, result.Err = false, errors.New("rejected")
			case "unconfirmed":
				result.Accepted, result.Err = false, io.EOF
			case "removed":
				event.Message.Type, event.Message.Weight = MessageTypeLinkDown, nil
				if !r.handlePeerControl(event).Accepted {
					t.Fatal("pending weight update blocked loss notification")
				}
			case "replacement":
				r.Links[2].AttachmentID = "new"
			}
			before := r.LSDB[r.config.SimulatedIP]
			r.handleWeightUpdateResult(result)
			own := r.LSDB[r.config.SimulatedIP]
			if outcome == "accepted" {
				if r.Links[2].Weight != 0 || own.SeqNumber != before.SeqNumber+1 || own.Links[1].Weight != 0 {
					t.Fatalf("acknowledged update was not applied: %+v", own)
				}
			} else if !reflect.DeepEqual(before, own) || (r.Links[2] != nil && r.Links[2].Weight != 7) {
				t.Fatal("failed, stale, or equal update changed weight or LSA")
			}
			if r.Links[2] != nil && r.Links[2].UpdateInProgress != (outcome == "replacement") {
				t.Fatal("result released the wrong operation")
			}
		})
	}
}

func TestUpdateBlocksHelloWhilePending(t *testing.T) {
	r, peer, event := controlFixture()
	r.Links[2].UpdateInProgress = true
	done := make(chan HelloDecision, 1)
	handleHelloEvent(r, HelloEvent{Message: AttachHelloRequest{Phase: HelloPhaseStartInitial, Sender: peer, AttachmentID: event.Message.AttachmentID}, Done: done})
	if (<-done).Accepted || r.Links[2].HandshakeInProgress || r.Links[2].State != LinkStateTwoWay {
		t.Fatal("incoming HELLO interfered with pending update")
	}
}

func TestOppositeWeightUpdatesRejectWhilePending(t *testing.T) {
	a, bConfig, toA := controlFixture()
	b := newRouter(bConfig)
	b.Links[0] = &Link{ProcessIP: a.config.ProcessIP, ProcessPort: a.config.ProcessPort, SimulatedIP: a.config.SimulatedIP,
		AttachmentID: toA.Message.AttachmentID, Weight: 7, State: LinkStateTwoWay, UpdateInProgress: true}
	b.advertiseLink(0)
	a.Links[2].UpdateInProgress = true
	toB := toA
	toB.Message.Sender, toB.Message.TargetSimulatedIP = a.config, b.config.SimulatedIP
	for _, test := range []struct {
		router *Router
		event  PeerControlEvent
		port   int
	}{{a, toA, 2}, {b, toB, 0}} {
		if test.router.handlePeerControl(test.event).Accepted || test.router.Links[test.port].Weight != 7 || test.router.LSDB[test.router.config.SimulatedIP].SeqNumber != 1 {
			t.Fatal("concurrent request changed a pending link")
		}
		result := PeerControlResult{Neighbor: *test.router.Links[test.port], Request: test.event.Message, Err: errors.New("busy")}
		test.router.handleWeightUpdateResult(result)
		if test.router.Links[test.port].UpdateInProgress {
			t.Fatal("rejection did not release the link for retry")
		}
	}
	// A retry after both rejections must settle at the same weight on both ends.
	a.Links[2].UpdateInProgress = true
	response := b.handlePeerControl(toB)
	a.handleWeightUpdateResult(PeerControlResult{Neighbor: *a.Links[2], Request: toB.Message, Accepted: response.Accepted})
	if a.Links[2].Weight != 4 || b.Links[0].Weight != 4 || a.LSDB[a.config.SimulatedIP].SeqNumber != 2 || b.LSDB[b.config.SimulatedIP].SeqNumber != 2 {
		t.Fatal("retry did not converge at both endpoints")
	}
}

func TestUpdateConsoleWaitsForPeerWithoutBlockingOwner(t *testing.T) {
	r, peer, event := controlFixture()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	listener.SetDeadline(time.Now().Add(3 * time.Second))
	peer.ProcessPort = listener.Addr().(*net.TCPAddr).Port
	r.Links[2].ProcessPort = peer.ProcessPort
	event.Message.Sender = peer
	input, writer := io.Pipe()
	defer input.Close()
	controls := make(chan PeerControlEvent)
	ownerDone := make(chan struct{})
	go func() {
		defer close(ownerDone)
		runConsole(r, input, nil, nil, nil, nil, nil, nil, controls)
	}()
	t.Cleanup(func() { writer.Close(); <-ownerDone })
	fmt.Fprintln(writer, "update 2 0")
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	var request PeerControl
	if err := json.NewDecoder(conn).Decode(&request); err != nil || request.Weight == nil || *request.Weight != 0 {
		t.Fatalf("command did not send weight request: %+v %v", request, err)
	}
	// The socket is waiting for its reply, but the owner can still reject a conflict.
	select {
	case controls <- event:
	case <-time.After(time.Second):
		t.Fatal("owner blocked behind outgoing socket read")
	}
	select {
	case response := <-event.Done:
		if response.Accepted {
			t.Fatal("pending update accepted a conflicting weight")
		}
	case <-time.After(time.Second):
		t.Fatal("owner did not respond while worker waited")
	}
	response := PeerControlResponse{Type: MessageTypeControlResponse, Sender: peer, RequestType: request.Type, AttachmentID: request.AttachmentID, Accepted: true}
	if err := json.NewEncoder(conn).Encode(response); err != nil {
		t.Fatal(err)
	}
	flood, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer flood.Close()
	flood.SetDeadline(time.Now().Add(time.Second))
	var packet LSAUpdate
	if err := json.NewDecoder(flood).Decode(&packet); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	<-ownerDone
	if r.Links[2].Weight != 0 || r.Links[2].UpdateInProgress || r.LSDB[r.config.SimulatedIP].SeqNumber != 2 {
		t.Fatal("acknowledged console update did not complete")
	}
	if len(packet.LSAs) != 1 || packet.LSAs[0].SeqNumber != 2 || packet.LSAs[0].Links[1].Weight != 0 {
		t.Fatalf("sender did not advertise the new weight back to its peer: %+v", packet)
	}
}
