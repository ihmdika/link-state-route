package router

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPrepareDisconnect(t *testing.T) {
	for _, command := range []string{"disconnect", "disconnect 2 extra", "disconnect text", "disconnect -1", "disconnect 4", "disconnect 0"} {
		t.Run(command, func(t *testing.T) {
			r, _, _ := controlFixture()
			before := *r.Links[2]
			own := r.LSDB[r.config.SimulatedIP]
			if _, err := prepareDisconnect(r, strings.Fields(command)); err == nil {
				t.Fatal("invalid command accepted")
			}
			if *r.Links[2] != before || !reflect.DeepEqual(own, r.LSDB[r.config.SimulatedIP]) {
				t.Fatal("validation changed router state")
			}
		})
	}
	r, _, _ := controlFixture()
	r.Links[2].State = LinkStateInit
	r.Links[2].HandshakeInProgress, r.Links[2].UpdateInProgress = true, true
	if port, err := prepareDisconnect(r, []string{"disconnect", "2"}); err != nil || port != 2 {
		t.Fatal("an occupied busy slot cannot be disconnected")
	}
	r.Links[2].AttachmentID = ""
	if _, err := prepareDisconnect(r, []string{"disconnect", "2"}); err == nil {
		t.Fatal("missing attachment identity accepted")
	}
}

func TestDisconnectRemovalAndSlotReuse(t *testing.T) {
	for _, advertised := range []bool{false, true} {
		t.Run(fmt.Sprintf("advertised=%t", advertised), func(t *testing.T) {
			r, peer, event := controlFixture()
			old := *r.Links[2]
			r.Links[2].HandshakeInProgress, r.Links[2].UpdateInProgress = true, true
			if !advertised {
				r.LSDB[r.config.SimulatedIP] = newRouter(r.config).LSDB[r.config.SimulatedIP]
			}
			r.StartRequested = true
			r.startLinks = r.Links
			before := r.LSDB[r.config.SimulatedIP].SeqNumber
			if !r.removeLink(2) || r.Links[2] != nil || !r.StartCompleted {
				t.Fatal("removal did not free slot and release START requirement")
			}
			if r.removeLink(2) {
				t.Fatal("duplicate removal reported another mutation")
			}
			want := before
			if advertised {
				want++
			}
			own := r.LSDB[r.config.SimulatedIP]
			if own.SeqNumber != want || len(own.Links) != 1 || !validLSA(own) {
				t.Fatalf("invalid withdrawal: %+v", own)
			}
			// Occupy the other slots, proving the disconnected slot itself is reusable.
			for _, port := range []int{0, 1, 3} {
				r.PendingLinks[port] = &Link{SimulatedIP: fmt.Sprintf("10.0.0.%d", port+10)}
			}
			candidate, port, err := prepareAttach(r, []string{"connect", peer.ProcessIP, fmt.Sprint(peer.ProcessPort), peer.SimulatedIP, "7"})
			if err != nil || port != 2 || candidate.AttachmentID == old.AttachmentID {
				t.Fatalf("slot was not reusable with a new attachment: %d %v", port, err)
			}
			candidate.State = LinkStateTwoWay
			candidate.UpdateInProgress = true
			r.Links[port] = &candidate
			handleHandshakeResult(r, HandshakeResult{Neighbor: old, Err: io.EOF})
			weight := 1
			r.handleWeightUpdateResult(PeerControlResult{Neighbor: old, Request: PeerControl{Weight: &weight}, Accepted: true})
			event.Message.Type, event.Message.Weight = MessageTypeLinkDown, nil
			if !r.handlePeerControl(event).Accepted || r.Links[port] != &candidate || candidate.State != LinkStateTwoWay || candidate.Weight != 7 || !candidate.UpdateInProgress {
				t.Fatal("old completions or duplicate loss affected replacement")
			}
			if !reflect.DeepEqual(own, r.LSDB[r.config.SimulatedIP]) {
				t.Fatal("old work revised the new attachment's LSA")
			}
		})
	}
}

func TestDisconnectRejectsInvalidOwnLSA(t *testing.T) {
	r, _, _ := controlFixture()
	own := r.LSDB[r.config.SimulatedIP]
	own.SeqNumber = -1
	r.LSDB[r.config.SimulatedIP] = own
	if r.removeLink(2) || r.Links[2] == nil || !reflect.DeepEqual(own, r.LSDB[r.config.SimulatedIP]) {
		t.Fatal("invalid own advertisement allowed partial removal")
	}
}

func TestDisconnectBothEndsAndMalformedLoss(t *testing.T) {
	a, peer, toA := controlFixture()
	b := newRouter(peer)
	b.Links[0] = &Link{ProcessIP: a.config.ProcessIP, ProcessPort: a.config.ProcessPort, SimulatedIP: a.config.SimulatedIP,
		AttachmentID: toA.Message.AttachmentID, State: LinkStateTwoWay, Weight: 7}
	b.advertiseLink(0)
	toA.Message.Type, toA.Message.Weight = MessageTypeLinkDown, nil
	toB := toA
	toB.Message.Sender, toB.Message.TargetSimulatedIP = a.config, b.config.SimulatedIP
	if !a.removeLink(2) || !b.removeLink(0) || !a.handlePeerControl(toA).Accepted || !b.handlePeerControl(toB).Accepted {
		t.Fatal("simultaneous disconnect notifications did not complete")
	}
	if a.LSDB[a.config.SimulatedIP].SeqNumber != 2 || b.LSDB[b.config.SimulatedIP].SeqNumber != 2 || a.Links[2] != nil || b.Links[0] != nil {
		t.Fatal("simultaneous disconnect duplicated revision or kept a slot")
	}
	for _, sender := range []RouterConfig{{}, {ProcessIP: "127.0.0.1", ProcessPort: 0, SimulatedIP: "192.168.1.2"}} {
		toA.Message.Sender = sender
		if a.handlePeerControl(toA).Accepted {
			t.Fatal("malformed loss acknowledged as an absent attachment")
		}
	}
}

func TestDisconnectConsoleFreesSlotBeforePeerReply(t *testing.T) {
	r, _, _ := controlFixture()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	listener.SetDeadline(time.Now().Add(3 * time.Second))
	r.Links[2].ProcessPort = listener.Addr().(*net.TCPAddr).Port
	input, writer := io.Pipe()
	defer input.Close()
	ownerDone := make(chan struct{})
	go func() {
		defer close(ownerDone)
		runConsole(r, input, nil, nil, nil, nil, nil, nil, nil)
	}()
	t.Cleanup(func() { writer.Close(); <-ownerDone })
	fmt.Fprintln(writer, "disconnect 2")
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(time.Second))
	var request PeerControl
	if err := json.NewDecoder(conn).Decode(&request); err != nil || request.Type != MessageTypeLinkDown || request.Weight != nil || request.AttachmentID != "current-attachment" {
		t.Fatalf("wrong disconnect notification: %+v %v", request, err)
	}
	// Exit must remain responsive even while the peer withholds its acknowledgement.
	fmt.Fprintln(writer, "exit")
	select {
	case <-ownerDone:
	case <-time.After(time.Second):
		t.Fatal("owner blocked waiting for disconnect notification")
	}
	if r.Links[2] != nil || r.LSDB[r.config.SimulatedIP].SeqNumber != 2 {
		t.Fatal("local cleanup waited for a peer reply")
	}
	var response PeerControlResponse
	if err := json.NewDecoder(conn).Decode(&response); err != io.EOF {
		t.Fatalf("exit did not close the outgoing socket: %v", err)
	}
}

func TestDisconnectRetriesSavedAttachmentAfterLostReply(t *testing.T) {
	for _, reply := range []bool{false, true} {
		t.Run(fmt.Sprintf("retry acknowledged=%t", reply), func(t *testing.T) {
			r, peer, event := controlFixture()
			listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			listener.SetDeadline(time.Now().Add(3 * time.Second))
			r.config.ProcessPort = listener.Addr().(*net.TCPAddr).Port
			neighbor := Link{ProcessIP: "127.0.0.1", ProcessPort: listener.Addr().(*net.TCPAddr).Port, SimulatedIP: r.config.SimulatedIP, AttachmentID: event.Message.AttachmentID}
			results := make(chan PeerControlResult)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sender := newRouter(peer)
			sender.launchPeerControl(ctx, neighbor, MessageTypeLinkDown, 0, results)
			for attempt := 0; attempt < 2; attempt++ {
				conn, err := listener.Accept()
				if err != nil {
					t.Fatal(err)
				}
				conn.SetDeadline(time.Now().Add(time.Second))
				var request PeerControl
				if err := json.NewDecoder(conn).Decode(&request); err != nil {
					conn.Close()
					t.Fatal(err)
				}
				if request.AttachmentID != neighbor.AttachmentID {
					conn.Close()
					t.Fatal("retry changed attachment identity")
				}
				response := r.handlePeerControl(PeerControlEvent{Message: request, Deadline: time.Now().Add(time.Second)})
				if !response.Accepted {
					conn.Close()
					t.Fatal("initial loss or idempotent retry rejected")
				}
				if attempt == 1 && reply {
					if err := json.NewEncoder(conn).Encode(response); err != nil {
						conn.Close()
						t.Fatal(err)
					}
				}
				conn.Close() // First request was applied; deliberately lose its acknowledgement.
			}
			select {
			case result := <-results:
				if result.Accepted != reply || (result.Err == nil) != reply {
					t.Fatalf("incorrect retry outcome: %+v", result)
				}
			case <-time.After(time.Second):
				t.Fatal("disconnect worker did not finish")
			}
			if r.Links[2] != nil || r.LSDB[r.config.SimulatedIP].SeqNumber != 2 {
				t.Fatal("retry duplicated removal or sequence revision")
			}
			if sender.stats.snapshot()[MessageTypeLinkDown].Sent != 2 {
				t.Fatal("disconnect notification was not bounded to two attempts")
			}
		})
	}
}
