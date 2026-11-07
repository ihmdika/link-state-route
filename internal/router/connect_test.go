package router

import (
	"errors"
	"strings"
	"testing"
)

func TestStartCompletionWaitsForResultsAndRetry(t *testing.T) {
	r := newRouter(RouterConfig{SimulatedIP: "10.0.0.1"})
	first := Link{SimulatedIP: "10.0.0.2", State: LinkStateAttached}
	second := Link{SimulatedIP: "10.0.0.3", State: LinkStateAttached}
	a, b := first, second
	a.State, b.State = LinkStateTwoWay, LinkStateTwoWay
	a.HandshakeInProgress, b.HandshakeInProgress = true, true
	r.Links = [4]*Link{&a, &b}
	r.StartRequested = true
	r.startLinks = r.Links
	if r.finishStartIfReady() {
		t.Fatal("START completed before results arrived")
	}
	handleHandshakeResult(r, HandshakeResult{Neighbor: first})
	if r.StartCompleted {
		t.Fatal("first result completed START while second was pending")
	}
	handleHandshakeResult(r, HandshakeResult{Neighbor: second, Err: errors.New("failed FINAL")})
	if r.StartCompleted || a.HandshakeInProgress || b.HandshakeInProgress || b.State != LinkStateAttached {
		t.Fatal("failed START was marked complete or left busy")
	}
	b.HandshakeInProgress = true
	b.State = LinkStateTwoWay
	handleHandshakeResult(r, HandshakeResult{Neighbor: second})
	if !r.StartCompleted || r.LSDB[r.config.SimulatedIP].SeqNumber != 2 {
		t.Fatal("successful retry did not complete START and advertise both links")
	}
	handleHandshakeResult(r, HandshakeResult{Neighbor: second})
	if r.LSDB[r.config.SimulatedIP].SeqNumber != 2 {
		t.Fatal("repeated completion changed the advertisement")
	}
}

func TestStartCompletionScope(t *testing.T) {
	r := newRouter(RouterConfig{})
	if r.finishStartIfReady() || r.StartCompleted {
		t.Fatal("router completed START without a local request")
	}
	r.StartRequested = true
	peer := &Link{State: LinkStateTwoWay}
	r.startLinks[0] = peer
	// This later attachment was not part of the START snapshot.
	r.Links[1] = &Link{State: LinkStateAttached}
	if !r.finishStartIfReady() || !r.StartCompleted {
		t.Fatal("unrelated attachment prevented required START links from completing")
	}
	if r.finishStartIfReady() || !r.StartCompleted {
		t.Fatal("completion was repeated or revoked")
	}
}

func TestConnectRejectedBeforeStartCompletes(t *testing.T) {
	for _, requested := range []bool{false, true} {
		r := newRouter(RouterConfig{})
		r.StartRequested = requested
		r.Links[0] = &Link{State: LinkStateAttached, HandshakeInProgress: requested}
		runConsole(r, strings.NewReader("connect 127.0.0.1 50002 10.0.0.2 3\n"), nil, nil, nil, nil, nil, nil, nil)
		if r.NextAvailablePort() != 1 || r.PendingLinks != [4]*Link{} {
			t.Fatal("connect reserved a slot before START completed")
		}
	}
}

func TestConnectAttachIntentAndCleanup(t *testing.T) {
	for _, command := range []string{"attach", "connect"} {
		for _, outcome := range []string{"accepted", "rejected", "error"} {
			t.Run(command+"/"+outcome, func(t *testing.T) {
				r := newRouter(RouterConfig{SimulatedIP: "10.0.0.1"})
				neighbor, slot, err := prepareAttach(r, []string{command, "127.0.0.1", "50002", "10.0.0.2", "3"})
				if err != nil || neighbor.AutoStart != (command == "connect") {
					t.Fatalf("wrong attach intent: %+v, %v", neighbor, err)
				}
				r.PendingLinks[slot] = &neighbor
				if _, _, err := prepareAttach(r, []string{command, "127.0.0.1", "50002", "10.0.0.2", "3"}); err == nil {
					t.Fatal("duplicate pending operation was accepted")
				}
				result := AttachResult{Neighbor: neighbor, Accepted: outcome == "accepted"}
				if outcome == "error" {
					result.Err = errors.New("unreachable")
				}
				port := handleAttachResult(r, result)
				if r.PendingLinks[slot] != nil {
					t.Fatal("attach outcome retained its reservation")
				}
				if outcome == "accepted" {
					if port != slot || r.Links[slot].AutoStart || r.Links[slot].State != LinkStateAttached {
						t.Fatal("accepted attach was not stored independently of transient intent")
					}
				} else if port != -1 || r.Links[slot] != nil {
					t.Fatal("failed attach created a link")
				}
				if r.LSDB[r.config.SimulatedIP].SeqNumber != 0 {
					t.Fatal("attach advertised a link before HELLO")
				}
			})
		}
	}
}
