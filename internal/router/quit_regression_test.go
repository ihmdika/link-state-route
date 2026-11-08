package router

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestQuitWaitsForOutstandingDisconnect(t *testing.T) {
	r, peer, _ := controlFixture()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	listener.SetDeadline(time.Now().Add(2 * time.Second))
	peer.ProcessPort = listener.Addr().(*net.TCPAddr).Port
	r.Links[2].ProcessPort = peer.ProcessPort
	input, writer := io.Pipe()
	defer input.Close()
	ownerDone := make(chan struct{})
	go func() { defer close(ownerDone); runConsole(r, input, nil, nil, nil, nil, nil, nil, nil) }()
	t.Cleanup(func() { writer.Close(); <-ownerDone })
	fmt.Fprintln(writer, "disconnect 2")
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	var request PeerControl
	if err := json.NewDecoder(conn).Decode(&request); err != nil || request.Type != MessageTypeLinkDown {
		t.Fatalf("missing disconnect request: %v", err)
	}
	// Queue quit, then EOF, while the peer has not yet acknowledged disconnect.
	fmt.Fprintln(writer, "quit")
	writer.Close()
	select {
	case <-ownerDone:
		t.Fatal("quit abandoned the outstanding disconnect")
	case <-time.After(100 * time.Millisecond):
	}
	if err := json.NewEncoder(conn).Encode(PeerControlResponse{Type: MessageTypeControlResponse, Sender: peer, RequestType: MessageTypeLinkDown, AttachmentID: request.AttachmentID, Accepted: true}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ownerDone:
	case <-time.After(time.Second):
		t.Fatal("quit did not finish after disconnect acknowledgement")
	}
	if r.Links[2] != nil {
		t.Fatal("disconnected slot was restored")
	}
}

func TestFinalLSAOwnerAcceptance(t *testing.T) {
	for _, established := range []bool{false, true} {
		t.Run(map[bool]string{false: "rejected", true: "accepted"}[established], func(t *testing.T) {
			source, peer, _ := controlFixture()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			peer.ProcessPort = listener.Addr().(*net.TCPAddr).Port
			target := newRouter(peer)
			if established {
				target.Links[0] = &Link{ProcessIP: source.config.ProcessIP, ProcessPort: source.config.ProcessPort, SimulatedIP: source.config.SimulatedIP, State: LinkStateTwoWay}
			}
			neighbor := *source.Links[2]
			neighbor.ProcessPort = peer.ProcessPort
			source.removeAllLinks()
			data, _ := source.prepareFinalLSAUpdate()
			input, writer := io.Pipe()
			defer input.Close()
			lsas := make(chan LSAUpdate)
			ownerDone := make(chan struct{})
			go func() { defer close(ownerDone); runConsole(target, input, nil, nil, nil, nil, lsas, nil, nil) }()
			t.Cleanup(func() { writer.Close(); <-ownerDone })
			serverDone := make(chan struct{})
			go func() {
				defer close(serverDone)
				conn, e := listener.Accept()
				if e == nil {
					handleConnection(conn, nil, nil, peer, nil, nil, lsas, nil, nil, &target.stats)
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err = sendFinalLSA(ctx, neighbor, data, &source.stats)
			<-serverDone
			writer.Close()
			<-ownerDone
			if (err == nil) != established {
				t.Fatalf("wrong final-LSA outcome for established=%t: %v", established, err)
			}
			_, stored := target.LSDB[source.config.SimulatedIP]
			if stored != established {
				t.Fatal("acknowledgement disagreed with owner state")
			}
		})
	}
}

func TestFinalLSARejectsUnconfirmedReplies(t *testing.T) {
	for _, reply := range []string{"", `{"type":"CONTROL_RESPONSE","request_type":"LSAUPDATE","accepted":true}`, `{"type":"CONTROL_RESPONSE","request_type":"LSAUPDATE","accepted":null}`} {
		t.Run(reply, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			neighbor := Link{ProcessIP: "127.0.0.1", ProcessPort: listener.Addr().(*net.TCPAddr).Port, SimulatedIP: "10.0.0.2"}
			serverDone := make(chan struct{})
			go func() {
				defer close(serverDone)
				conn, e := listener.Accept()
				if e != nil {
					return
				}
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(time.Second))
				var packet LSAUpdate
				json.NewDecoder(conn).Decode(&packet)
				io.WriteString(conn, reply+"\n")
			}()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := sendFinalLSA(ctx, neighbor, []byte("{}\n"), &messageStats{}); err == nil {
				t.Fatal("EOF or malformed/uncorrelated reply confirmed departure")
			}
			<-serverDone
		})
	}
}

func TestCancelPendingAttachBeforeOrAfterArrival(t *testing.T) {
	for _, before := range []bool{false, true} {
		t.Run(map[bool]string{false: "active and queued", true: "cancel arrives first"}[before], func(t *testing.T) {
			r, peer, event := controlFixture()
			r.Links[2] = nil
			event.Message.Type, event.Message.Weight = MessageTypeLinkDown, nil
			event.Deadline = time.Now().Add(time.Second)
			requests := make(chan PendingAttach)
			controls := make(chan PeerControlEvent)
			input, writer := io.Pipe()
			defer input.Close()
			ownerDone := make(chan struct{})
			go func() { defer close(ownerDone); runConsole(r, input, requests, nil, nil, nil, nil, nil, controls) }()
			t.Cleanup(func() { writer.Close(); <-ownerDone })
			request := PendingAttach{Request: AttachHelloRequest{Sender: peer, AttachmentID: event.Message.AttachmentID}, Answer: make(chan bool, 1), Deadline: time.Now().Add(time.Minute)}
			queued := request
			queued.Answer = make(chan bool, 1)
			if !before {
				requests <- request
				requests <- queued
			}
			controls <- event
			select {
			case response := <-event.Done:
				if !response.Accepted {
					t.Fatal("cancellation rejected")
				}
			case <-time.After(time.Second):
				t.Fatal("cancellation blocked")
			}
			if before {
				requests <- request
				requests <- queued
			}
			for _, p := range []PendingAttach{request, queued} {
				select {
				case accepted := <-p.Answer:
					if accepted {
						t.Fatal("cancelled prompt accepted")
					}
				case <-time.After(time.Second):
					t.Fatal("cancelled prompt not released")
				}
			}
			writer.Close()
			<-ownerDone
			if acceptIncomingAttach(r, request.Request) {
				t.Fatal("cancelled token was accepted after owner reply")
			}
			fresh := request.Request
			fresh.AttachmentID = "new-attachment"
			if !acceptIncomingAttach(r, fresh) {
				t.Fatal("cancellation blocked a replacement attachment")
			}
			key := attachmentIdentity{peer, request.Request.AttachmentID}
			r.cancelledAttachments[key] = time.Now().Add(-time.Second)
			if r.attachmentCancelled(peer, request.Request.AttachmentID) {
				t.Fatal("cancellation did not expire")
			}
		})
	}
}

func TestQuitWithClosedStdinWaitsForReceipt(t *testing.T) {
	r, peer, _ := controlFixture()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	peer.ProcessPort = listener.Addr().(*net.TCPAddr).Port
	r.Links[2].ProcessPort = peer.ProcessPort
	ownerDone := make(chan struct{})
	go func() {
		defer close(ownerDone)
		runConsole(r, strings.NewReader("quit\n"), nil, nil, nil, nil, nil, nil, nil)
	}()
	// The owner must remain alive after EOF until the peer explicitly replies.
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	conn.SetDeadline(time.Now().Add(time.Second))
	var packet LSAUpdate
	if err := json.NewDecoder(conn).Decode(&packet); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ownerDone:
		t.Fatal("EOF abandoned quit")
	default:
	}
	json.NewEncoder(conn).Encode(PeerControlResponse{Type: MessageTypeControlResponse, Sender: peer, RequestType: MessageTypeLSAUpdate, Accepted: true})
	conn.Close()
	conn, err = listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(time.Second))
	var down PeerControl
	json.NewDecoder(conn).Decode(&down)
	json.NewEncoder(conn).Encode(PeerControlResponse{Type: MessageTypeControlResponse, Sender: peer, RequestType: MessageTypeLinkDown, AttachmentID: down.AttachmentID, Accepted: true})
	select {
	case <-ownerDone:
	case <-time.After(time.Second):
		t.Fatal("quit did not finish after EOF and acknowledgement")
	}
}
