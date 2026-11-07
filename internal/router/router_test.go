package router

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRouter_NextAvailablePort_empty(t *testing.T) {
	r := Router{
		config: RouterConfig{},
		Links:  [4]*Link{},
	}

	got := r.NextAvailablePort()
	want := 0

	if got != want {
		t.Errorf("got %d, want %d", got, want)
	}
}

func TestRouter_NextAvailablePort_half_empty(t *testing.T) {
	r := Router{
		Links: [4]*Link{
			&Link{},
			&Link{},
		},
	}

	got := r.NextAvailablePort()
	want := 2
	if got != want {
		t.Errorf("got %d, want %d", got, want)
	}
}

func TestRouter_NextAvailablePort_Full(t *testing.T) {
	r := Router{
		Links: [4]*Link{
			&Link{},
			&Link{},
			&Link{},
			&Link{},
		},
	}

	got := r.NextAvailablePort()
	want := -1
	if got != want {
		t.Errorf("got %d, want %d", got, want)
	}
}

func TestRouter_NextAvailablePort(t *testing.T) {
	r := Router{
		config: RouterConfig{},
		Links:  [4]*Link{},
		PendingLinks: [4]*Link{
			&Link{},
		},
	}
	got := r.NextAvailablePort()
	want := 1
	if got != want {
		t.Errorf("got %d, want %d", got, want)
	}
}

func TestHasPendingHandshakes(t *testing.T) {
	for _, test := range []struct {
		name  string
		links [4]*Link
		want  bool
	}{
		{name: "empty"},
		{name: "idle", links: [4]*Link{0: {}}},
		{name: "busy last slot", links: [4]*Link{0: {}, 3: {HandshakeInProgress: true}}, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := Router{Links: test.links}
			if got := r.hasPendingHandshakes(); got != test.want {
				t.Fatalf("hasPendingHandshakes() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestStartRequestedByConsole(t *testing.T) {
	for _, test := range []struct {
		name, input string
		want        bool
	}{
		{name: "no START"},
		{name: "empty START", input: "start\n", want: true},
		{name: "repeated START", input: "start\nstart\n", want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := newRouter(RouterConfig{SimulatedIP: "192.168.1.1"})
			if r.StartRequested {
				t.Fatal("fresh router has START requested")
			}
			runConsole(r, strings.NewReader(test.input), nil, nil, nil, nil, nil, nil)
			if r.StartRequested != test.want {
				t.Fatalf("StartRequested = %v, want %v", r.StartRequested, test.want)
			}
			if r.StartCompleted != test.want {
				t.Fatalf("empty START completion = %v, want %v", r.StartCompleted, test.want)
			}
		})
	}
}

func TestHandshakeFailureRestoresState(t *testing.T) {
	for _, previous := range []LinkState{LinkStateAttached, LinkStateTwoWay} {
		t.Run(string(previous), func(t *testing.T) {
			peer := Link{ProcessIP: "127.0.0.1", ProcessPort: 50002, SimulatedIP: "192.168.1.2", State: previous}
			stored := peer
			r := Router{Links: [4]*Link{&stored}}
			done := make(chan HelloDecision, 1)
			initial := AttachHelloRequest{Phase: HelloPhaseStartInitial, Sender: RouterConfig{ProcessIP: peer.ProcessIP, ProcessPort: peer.ProcessPort, SimulatedIP: peer.SimulatedIP}}
			handleHelloEvent(&r, HelloEvent{Message: initial, Done: done})
			decision := <-done
			if r.StartRequested {
				t.Fatal("incoming HELLO marked local START requested")
			}
			if !decision.Accepted || decision.PreviousState != previous || !stored.HandshakeInProgress {
				t.Fatal("initial HELLO did not reserve the attempt")
			}
			handleHelloEvent(&r, HelloEvent{Message: initial, Done: done})
			if (<-done).Accepted {
				t.Fatal("overlapping incoming handshake was accepted")
			}
			handleHandshakeResult(&r, HandshakeResult{Neighbor: peer, Err: errors.New("failed FINAL")})
			if stored.State != previous || stored.HandshakeInProgress {
				t.Fatalf("failed handshake left %+v", stored)
			}
			handleHelloEvent(&r, HelloEvent{Message: initial, Done: done})
			if !(<-done).Accepted {
				t.Fatal("retry remained blocked")
			}
		})
	}
}

func TestIncomingAttachWriteFailureIsReportedAndRemoved(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	requests := make(chan PendingAttach)
	events := make(chan HelloEvent)
	results := make(chan AttachResult, 1)
	handshakes := make(chan HandshakeResult)
	cfg := RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: 50001, SimulatedIP: "192.168.1.1"}
	sender := RouterConfig{ProcessIP: "127.0.0.1", ProcessPort: 50002, SimulatedIP: "192.168.1.2"}
	finished := make(chan struct{})
	stats := &messageStats{}
	go func() {
		handleConnection(server, requests, events, cfg, results, handshakes, make(chan LSAUpdate), make(chan AppMessage), stats)
		close(finished)
	}()
	if err := json.NewEncoder(client).Encode(AttachHelloRequest{Type: MessageTypeHello, Phase: HelloPhaseAttachRequest, Sender: sender, TargetSimulatedIP: cfg.SimulatedIP, Weight: 2}); err != nil {
		t.Fatal(err)
	}
	request := <-requests
	r := Router{config: cfg}
	if !acceptIncomingAttach(&r, request.Request) {
		t.Fatal("valid attach rejected")
	}
	client.Close()
	request.Answer <- true
	select {
	case result := <-results:
		if !result.Incoming || result.Err == nil {
			t.Fatal("write failure not reported")
		}
		handleAttachResult(&r, result)
		if r.Links[0] != nil {
			t.Fatal("failed incoming attach kept its slot")
		}
	case <-time.After(time.Second):
		t.Fatal("handler did not report failure")
	}
	<-finished
	if counts := stats.snapshot(); counts[MessageTypeAttachResponse].Sent != 0 || counts[MessageTypeHello].Received != 1 {
		t.Fatalf("failed response write counted as sent or request missed: %+v", counts)
	}
}

func TestExpiredQueueEntryIsSkipped(t *testing.T) {
	expired := PendingAttach{Answer: make(chan bool, 1), Deadline: time.Now().Add(-time.Second)}
	live := PendingAttach{Answer: make(chan bool, 1), Deadline: time.Now().Add(time.Minute)}
	pending, waiting := activateNext([]PendingAttach{expired, live})
	if pending == nil || pending.Answer != live.Answer || len(waiting) != 0 {
		t.Fatal("expired request stranded the queue")
	}
	if <-expired.Answer {
		t.Fatal("expired request accepted")
	}
}

func TestLoadConfigRejectsInvalidIdentity(t *testing.T) {
	for _, cfg := range []RouterConfig{{}, {ProcessIP: "localhost", ProcessPort: 50001, SimulatedIP: "192.168.1.1"}, {ProcessIP: "127.0.0.1", ProcessPort: 65536, SimulatedIP: "192.168.1.1"}, {ProcessIP: "127.0.0.1", ProcessPort: 50001, SimulatedIP: "invalid"}} {
		path := filepath.Join(t.TempDir(), "router.json")
		data, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err = loadConfig(path); err == nil {
			t.Fatalf("accepted invalid config %+v", cfg)
		}
	}
}

func TestExpiredActiveAttachReleasesPrompt(t *testing.T) {
	input, writer := io.Pipe()
	requests := make(chan PendingAttach)
	expired := make(chan time.Time, 1)
	expired <- time.Now()
	answer := make(chan bool, 1)
	finished := make(chan struct{})
	go func() {
		runConsole(&Router{}, input, requests, make(chan HelloEvent), make(chan AttachResult), make(chan HandshakeResult), make(chan LSAUpdate), make(chan AppMessage))
		close(finished)
	}()
	requests <- PendingAttach{Answer: answer, Expired: expired, Deadline: time.Now().Add(-time.Second)}
	select {
	case accepted := <-answer:
		if accepted {
			t.Fatal("expired request accepted")
		}
	case <-time.After(time.Second):
		t.Fatal("expired prompt blocked the console")
	}
	writer.Close()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("console did not exit")
	}
	input.Close()
}

func TestOutgoingFinalFailureRestoresAttached(t *testing.T) {
	peer := Link{ProcessIP: "127.0.0.1", ProcessPort: 50002, SimulatedIP: "192.168.1.2", State: LinkStateAttached}
	stored := peer
	stored.State = LinkStateTwoWay
	stored.HandshakeInProgress = true
	r := Router{Links: [4]*Link{&stored}}
	handleHandshakeResult(&r, HandshakeResult{Neighbor: peer, Err: errors.New("failed final write")})
	if stored.State != LinkStateAttached || stored.HandshakeInProgress {
		t.Fatalf("failed final write left %+v", stored)
	}
}
