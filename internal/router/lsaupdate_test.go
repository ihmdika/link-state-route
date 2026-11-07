package router

import (
	"encoding/json"
	"errors"
	"net"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func testRouterWithPeer() (*Router, RouterConfig) {
	r := newRouter(RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: 50001, SimulatedIP: "192.168.1.1"})
	peer := RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: 50002, SimulatedIP: "192.168.1.2"}
	r.Links[2] = &Link{ProcessIP: peer.ProcessIP, ProcessPort: peer.ProcessPort, SimulatedIP: peer.SimulatedIP, Weight: 7, State: LinkStateTwoWay}
	return r, peer
}

func TestHandshakeAdvertisesOnlySuccessfulLinks(t *testing.T) {
	r, _ := testRouterWithPeer()
	r.Links[0] = &Link{SimulatedIP: "192.168.1.3", State: LinkStateTwoWay, HandshakeInProgress: true}
	peer := *r.Links[2]
	peer.State = LinkStateAttached
	r.Links[2].HandshakeInProgress = true
	if handleHandshakeResult(r, HandshakeResult{Neighbor: peer, Err: errors.New("failed FINAL")}) {
		t.Fatal("failed handshake reported success")
	}
	if own := r.LSDB[r.config.SimulatedIP]; own.SeqNumber != 0 || len(own.Links) != 1 {
		t.Fatalf("failed handshake advertised an edge: %+v", own)
	}
	if handleHandshakeResult(r, HandshakeResult{Neighbor: peer}) {
		t.Fatal("an ATTACHED link was treated as established")
	}
	r.Links[2].State = LinkStateTwoWay
	r.Links[2].HandshakeInProgress = true
	if !handleHandshakeResult(r, HandshakeResult{Neighbor: peer}) {
		t.Fatal("successful handshake was not advertised")
	}
	own := r.LSDB[r.config.SimulatedIP]
	want := LinkDescription{LinkID: peer.SimulatedIP, PortNum: 2, Weight: 7}
	if own.SeqNumber != 1 || len(own.Links) != 2 || own.Links[1] != want || r.Links[2].HandshakeInProgress {
		t.Fatalf("incorrect own advertisement after success: %+v", own)
	}
	handleHandshakeResult(r, HandshakeResult{Neighbor: peer})
	if own := r.LSDB[r.config.SimulatedIP]; own.SeqNumber != 1 || len(own.Links) != 2 {
		t.Fatalf("repeated success duplicated an edge or changed its version: %+v", own)
	}
	previous := *r.Links[2]
	if handleHandshakeResult(r, HandshakeResult{Neighbor: previous, Err: errors.New("failed repeated handshake")}) {
		t.Fatal("failed repeated handshake reported success")
	}
	if own := r.LSDB[r.config.SimulatedIP]; own.SeqNumber != 1 || len(own.Links) != 2 {
		t.Fatal("failed repeated handshake removed an established edge")
	}
}

func TestMergeLSAUpdateVersionsAndOwnership(t *testing.T) {
	r, peer := testRouterWithPeer()
	remote := newRouter(peer).LSDB[peer.SimulatedIP]
	update := LSAUpdate{Type: MessageTypeLSAUpdate, Sender: peer, LSAs: []LSA{remote}}
	if !r.mergeLSAUpdate(update) {
		t.Fatal("unknown origin at version zero was discarded")
	}
	remote.SeqNumber = 2
	remote.Links = append(remote.Links, LinkDescription{LinkID: "192.168.1.3", PortNum: 0, Weight: 4})
	update.LSAs = []LSA{remote}
	if !r.mergeLSAUpdate(update) || !reflect.DeepEqual(r.LSDB[peer.SimulatedIP], remote) {
		t.Fatal("newer advertisement was not stored intact")
	}
	for _, version := range []int{2, 1, 0} {
		older := newRouter(peer).LSDB[peer.SimulatedIP]
		older.SeqNumber = version
		update.LSAs = []LSA{older}
		if r.mergeLSAUpdate(update) || !reflect.DeepEqual(r.LSDB[peer.SimulatedIP], remote) {
			t.Fatalf("equal/older version %d overwrote the database or requested propagation", version)
		}
	}
	forgedOwn := r.LSDB[r.config.SimulatedIP]
	forgedOwn.SeqNumber = 100
	update.LSAs = []LSA{forgedOwn}
	if r.mergeLSAUpdate(update) || r.LSDB[r.config.SimulatedIP].SeqNumber != 0 {
		t.Fatal("a remote router changed our own advertisement")
	}
}

func TestMergeLSAUpdateChecksPeerAndWholePacket(t *testing.T) {
	for _, test := range []struct {
		state LinkState
		busy  bool
		want  bool
	}{
		{LinkStateTwoWay, false, true},
		{LinkStateInit, true, true},
		{LinkStateInit, false, false},
		{LinkStateAttached, true, false},
	} {
		t.Run(string(test.state)+strconv.FormatBool(test.busy), func(t *testing.T) {
			r, peer := testRouterWithPeer()
			r.Links[2].State, r.Links[2].HandshakeInProgress = test.state, test.busy
			update := LSAUpdate{Type: MessageTypeLSAUpdate, Sender: peer, LSAs: []LSA{newRouter(peer).LSDB[peer.SimulatedIP]}}
			if got := r.mergeLSAUpdate(update); got != test.want {
				t.Fatalf("accepted = %v, want %v", got, test.want)
			}
		})
	}
	r, peer := testRouterWithPeer()
	update := LSAUpdate{Type: MessageTypeLSAUpdate, Sender: peer, LSAs: []LSA{newRouter(peer).LSDB[peer.SimulatedIP]}}
	update.Sender.ProcessPort++
	if r.mergeLSAUpdate(update) || len(r.LSDB) != 1 {
		t.Fatal("unrecognized peer endpoint was accepted")
	}
	update.Sender = peer
	update.LSAs = append(update.LSAs, LSA{LinkStateID: "bad origin"})
	if r.mergeLSAUpdate(update) || len(r.LSDB) != 1 {
		t.Fatal("malformed packet partially changed the database")
	}
}

func TestValidLSA(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*LSA)
	}{
		{"origin", func(l *LSA) { l.LinkStateID = "not an IP" }},
		{"version", func(l *LSA) { l.SeqNumber = -1 }},
		{"empty", func(l *LSA) { l.Links = nil }},
		{"self slot", func(l *LSA) { l.Links[0].PortNum = 0 }},
		{"self cost", func(l *LSA) { l.Links[0].Weight = 1 }},
		{"neighbor identity", func(l *LSA) { l.Links[1].LinkID = "bad IP" }},
		{"negative cost", func(l *LSA) { l.Links[1].Weight = -1 }},
		{"negative slot", func(l *LSA) { l.Links[1].PortNum = -1 }},
		{"fifth slot", func(l *LSA) { l.Links[1].PortNum = 4 }},
		{"duplicate identity", func(l *LSA) { l.Links = append(l.Links, l.Links[1]) }},
		{"duplicate slot", func(l *LSA) { l.Links = append(l.Links, LinkDescription{LinkID: "192.168.1.3", PortNum: 0, Weight: 2}) }},
		{"missing self", func(l *LSA) { l.Links = l.Links[1:] }},
	} {
		t.Run(test.name, func(t *testing.T) {
			lsa := LSA{LinkStateID: "192.168.1.1", Links: []LinkDescription{
				{LinkID: "192.168.1.1", PortNum: -1},
				{LinkID: "192.168.1.2", PortNum: 0, Weight: 7},
			}}
			if !validLSA(lsa) {
				t.Fatal("valid advertisement rejected")
			}
			test.change(&lsa)
			if validLSA(lsa) {
				t.Fatal("invalid advertisement accepted")
			}
		})
	}
}

func TestBroadcastLSDBSnapshotAndExcludedSender(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	excluded, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer excluded.Close()
	r, _ := testRouterWithPeer()
	r.Links[2].ProcessPort = listener.Addr().(*net.TCPAddr).Port
	r.Links[0] = &Link{ProcessIP: "127.0.0.1", ProcessPort: excluded.Addr().(*net.TCPAddr).Port, SimulatedIP: "192.168.1.3", State: LinkStateTwoWay}
	r.broadcastLSDB("192.168.1.3")
	// Mutate the live slice before the worker's packet is read.
	r.LSDB[r.config.SimulatedIP].Links[0].Weight = 99
	listener.(*net.TCPListener).SetDeadline(time.Now().Add(time.Second))
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(time.Second))
	var update LSAUpdate
	if err := json.NewDecoder(conn).Decode(&update); err != nil {
		t.Fatal(err)
	}
	if update.Type != MessageTypeLSAUpdate || update.Sender != r.config || len(update.LSAs) != 1 || update.LSAs[0].Links[0].Weight != 0 {
		t.Fatalf("invalid or mutable transmitted snapshot: %+v", update)
	}
	excluded.(*net.TCPListener).SetDeadline(time.Now().Add(100 * time.Millisecond))
	if conn, err := excluded.Accept(); err == nil {
		conn.Close()
		t.Fatal("update was sent back to its sender")
	} else if timeout, ok := err.(net.Error); !ok || !timeout.Timeout() {
		t.Fatal(err)
	}
}

func TestIncomingLSAUpdateReachesOwner(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	updates := make(chan LSAUpdate, 1)
	r, peer := testRouterWithPeer()
	want := LSAUpdate{Type: MessageTypeLSAUpdate, Sender: peer, LSAs: []LSA{newRouter(peer).LSDB[peer.SimulatedIP]}}
	finished := make(chan struct{})
	go func() {
		handleConnection(server, make(chan PendingAttach), make(chan HelloEvent), r.config, make(chan AttachResult), make(chan HandshakeResult), updates, make(chan AppMessage), nil, &r.stats)
		close(finished)
	}()
	client.SetWriteDeadline(time.Now().Add(time.Second))
	if err := json.NewEncoder(client).Encode(want); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-updates:
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("decoded packet = %+v, want %+v", got, want)
		}
	case <-time.After(time.Second):
		t.Fatal("LSAUPDATE never reached the owner channel")
	}
	<-finished
}

func TestNegativeAttachWeightRejected(t *testing.T) {
	r, peer := testRouterWithPeer()
	if _, _, err := prepareAttach(r, []string{"attach", "127.0.0.1", "50003", "192.168.1.3", "-1"}); err == nil {
		t.Fatal("negative outgoing cost accepted")
	}
	server, client := net.Pipe()
	defer client.Close()
	go handleConnection(server, make(chan PendingAttach), make(chan HelloEvent), r.config, make(chan AttachResult), make(chan HandshakeResult), make(chan LSAUpdate), make(chan AppMessage), nil, &r.stats)
	client.SetDeadline(time.Now().Add(time.Second))
	if err := json.NewEncoder(client).Encode(AttachHelloRequest{Type: MessageTypeHello, Phase: HelloPhaseAttachRequest, Sender: peer, TargetSimulatedIP: r.config.SimulatedIP, Weight: -1, AttachmentID: "test-attachment"}); err != nil {
		t.Fatal(err)
	}
	var response AttachHelloResponse
	if err := json.NewDecoder(client).Decode(&response); err != nil {
		t.Fatal(err)
	}
	if response.Accepted {
		t.Fatal("negative incoming cost accepted")
	}
}
