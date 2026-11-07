package router

import (
	"slices"
	"testing"
)

func TestNewRouterInitialLSDB(t *testing.T) {
	cfg := RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: 50001, SimulatedIP: "192.168.1.1"}
	r := newRouter(cfg)
	if r.config != cfg {
		t.Fatalf("router config = %+v, want %+v", r.config, cfg)
	}
	if len(r.LSDB) != 1 {
		t.Fatalf("initial LSDB has %d entries, want 1", len(r.LSDB))
	}
	self, ok := r.LSDB[cfg.SimulatedIP]
	if !ok || self.LinkStateID != cfg.SimulatedIP || self.SeqNumber != 0 {
		t.Fatalf("missing or invalid own LSA: %+v", self)
	}
	want := LinkDescription{LinkID: cfg.SimulatedIP, PortNum: -1, Weight: 0}
	if len(self.Links) != 1 || self.Links[0] != want {
		t.Fatalf("initial links = %+v, want [%+v]", self.Links, want)
	}
}

func TestOwnLSARevisions(t *testing.T) {
	r, peer := testRouterWithPeer()
	remote := newRouter(peer).LSDB[peer.SimulatedIP]
	remoteLinks := slices.Clone(remote.Links)
	r.LSDB[peer.SimulatedIP] = remote
	self := LinkDescription{LinkID: r.config.SimulatedIP, PortNum: -1}
	check := func(seq int, neighbors ...LinkDescription) {
		t.Helper()
		own := r.LSDB[r.config.SimulatedIP]
		want := append([]LinkDescription{self}, neighbors...)
		if own.SeqNumber != seq || !slices.Equal(own.Links, want) || !validLSA(own) {
			t.Fatalf("own LSA = %+v, want sequence %d, links %+v", own, seq, want)
		}
		got := r.LSDB[peer.SimulatedIP]
		if got.SeqNumber != remote.SeqNumber || !slices.Equal(got.Links, remoteLinks) {
			t.Fatal("local revision changed a remote origin")
		}
	}
	check(0)
	if !r.advertiseLink(2) {
		t.Fatal("new neighbor did not revise own LSA")
	}
	first := LinkDescription{LinkID: peer.SimulatedIP, PortNum: 2, Weight: 7}
	check(1, first)
	old := r.LSDB[r.config.SimulatedIP]
	r.Links[2].Weight = 0
	if !r.advertiseLink(2) {
		t.Fatal("weight change did not revise own LSA")
	}
	first.Weight = 0
	check(2, first)
	if old.Links[1].Weight != 7 || old.SeqNumber != 1 {
		t.Fatal("weight update mutated the previous snapshot")
	}
	if r.advertiseLink(2) {
		t.Fatal("unchanged weight created a new version")
	}
	check(2, first)
	r.Links[0] = &Link{SimulatedIP: "10.0.0.3", Weight: 5, State: LinkStateTwoWay}
	if !r.advertiseLink(0) {
		t.Fatal("second neighbor was not advertised")
	}
	second := LinkDescription{LinkID: "10.0.0.3", PortNum: 0, Weight: 5}
	check(3, first, second)
	old = r.LSDB[r.config.SimulatedIP]
	r.Links[0] = nil
	if !r.removeAdvertisedLink(0) || r.NextAvailablePort() != 0 {
		t.Fatal("removed neighbor was not withdrawn or slot was not reusable")
	}
	check(4, first)
	if len(old.Links) != 3 || old.Links[2] != second {
		t.Fatal("removal mutated the previous snapshot")
	}
	if r.removeAdvertisedLink(0) {
		t.Fatal("duplicate removal created another version")
	}
	check(4, first)
	// Reuse a freed slot for a different neighbor.
	r.Links[0] = &Link{SimulatedIP: "10.0.0.4", Weight: 9, State: LinkStateTwoWay}
	if !r.advertiseLink(0) {
		t.Fatal("reused slot did not advertise its new neighbor")
	}
	check(5, first, LinkDescription{LinkID: "10.0.0.4", PortNum: 0, Weight: 9})
	old = r.LSDB[r.config.SimulatedIP]
	r.Links = [4]*Link{}
	if !r.clearAdvertisedLinks() {
		t.Fatal("clearing several neighbors did not create a revision")
	}
	check(6)
	if len(old.Links) != 3 {
		t.Fatal("clear mutated the previous snapshot")
	}
	if r.clearAdvertisedLinks() {
		t.Fatal("clearing self-only LSA created another version")
	}
	check(6)
}

func TestOwnLSARefreshesLocalSlot(t *testing.T) {
	r, peer := testRouterWithPeer()
	r.advertiseLink(2)
	old := r.LSDB[r.config.SimulatedIP]
	r.Links[0], r.Links[2] = r.Links[2], nil
	if !r.advertiseLink(0) {
		t.Fatal("changed local slot was not advertised")
	}
	own := r.LSDB[r.config.SimulatedIP]
	if own.SeqNumber != 2 || len(own.Links) != 2 ||
		own.Links[1] != (LinkDescription{LinkID: peer.SimulatedIP, PortNum: 0, Weight: 7}) ||
		old.Links[1].PortNum != 2 || !validLSA(own) {
		t.Fatalf("incorrect slot revision or mutated old snapshot: %+v, old %+v", own, old)
	}
}

func TestOwnLSARejectsInvalidChanges(t *testing.T) {
	for _, port := range []int{-1, 4, 99} {
		r, _ := testRouterWithPeer()
		if r.advertiseLink(port) || r.removeAdvertisedLink(port) {
			t.Fatalf("invalid slot %d changed own LSA", port)
		}
	}
	for _, change := range []func(*Link){
		func(l *Link) { l.Weight = -1 },
		func(l *Link) { l.SimulatedIP = "invalid" },
		func(l *Link) { l.SimulatedIP = "192.168.1.1" },
		func(l *Link) { l.State = LinkStateAttached },
	} {
		r, _ := testRouterWithPeer()
		change(r.Links[2])
		if r.advertiseLink(2) || r.LSDB[r.config.SimulatedIP].SeqNumber != 0 {
			t.Fatal("invalid or unestablished link changed own LSA")
		}
	}
	r, _ := testRouterWithPeer()
	if r.advertiseLink(0) || r.removeAdvertisedLink(0) || r.clearAdvertisedLinks() {
		t.Fatal("empty slot or self-only LSA created a revision")
	}
}
