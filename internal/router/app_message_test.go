package router

import (
	"encoding/json"
	"net"
	"reflect"
	"testing"
	"time"
)

func TestAppMessageFollowsWeightedPathAndPreservesPayload(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if err := listener.(*net.TCPListener).SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	r := routerWithTestGraph([][3]int{{1, 2, 2}, {2, 3, 2}, {1, 3, 20}})
	r.config.ProcessIP, r.config.ProcessPort = "127.0.0.1", 50001
	r.Links[0] = &Link{SimulatedIP: "192.168.1.2", ProcessIP: "127.0.0.1", ProcessPort: listener.Addr().(*net.TCPAddr).Port, State: LinkStateTwoWay}
	message := AppMessage{Type: MessageTypeApp, SourceIP: "192.168.1.4", DestinationIP: "192.168.1.3", Message: "Hi  Router\t3 — مرحبا \"quoted\"  ", HopsLeft: 6}
	r.routeAppMessage(message)
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var got AppMessage
	if err := json.NewDecoder(conn).Decode(&got); err != nil {
		t.Fatal(err)
	}
	want := message
	want.Sender = r.config
	want.HopsLeft--
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("forwarded message = %+v, want %+v", got, want)
	}
	if message.HopsLeft != 6 || message.Sender == r.config {
		t.Fatal("forwarding mutated the original message value")
	}
}

func TestInvalidOrExpiredAppMessagesAreNotForwarded(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	for _, test := range []struct {
		name   string
		change func(*AppMessage)
	}{
		{"type", func(m *AppMessage) { m.Type = "HELLO" }},
		{"sender", func(m *AppMessage) { m.Sender.ProcessPort++ }},
		{"source", func(m *AppMessage) { m.SourceIP = "bad IP" }},
		{"destination", func(m *AppMessage) { m.DestinationIP = "bad IP" }},
		{"negative budget", func(m *AppMessage) { m.HopsLeft = -1 }},
		{"expired budget", func(m *AppMessage) { m.HopsLeft = 0 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			r, peer := testRouterWithPeer()
			r.Links[2].ProcessPort = listener.Addr().(*net.TCPAddr).Port
			peer.ProcessPort = r.Links[2].ProcessPort
			r.advertiseLink(2)
			message := AppMessage{Type: MessageTypeApp, Sender: peer, SourceIP: peer.SimulatedIP, DestinationIP: peer.SimulatedIP, Message: "private payload", HopsLeft: 3}
			test.change(&message)
			r.receiveAppMessage(message)
			if err := listener.(*net.TCPListener).SetDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			if conn, err := listener.Accept(); err == nil {
				conn.Close()
				t.Fatal("invalid or expired message was forwarded")
			} else if timeout, ok := err.(net.Error); !ok || !timeout.Timeout() {
				t.Fatal(err)
			}
		})
	}
}

func TestIncomingAppMessageReachesOwner(t *testing.T) {
	r, peer := testRouterWithPeer()
	server, client := net.Pipe()
	defer client.Close()
	if err := client.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	messages := make(chan AppMessage, 1)
	finished := make(chan struct{})
	go func() {
		handleConnection(server, nil, nil, r.config, nil, nil, nil, messages, nil, &r.stats)
		close(finished)
	}()
	want := AppMessage{Type: MessageTypeApp, Sender: peer, SourceIP: peer.SimulatedIP, DestinationIP: r.config.SimulatedIP, Message: "hello  مرحبا\t ", HopsLeft: 0}
	if err := json.NewEncoder(client).Encode(want); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-messages:
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("decoded packet = %+v, want %+v", got, want)
		}
	case <-time.After(time.Second):
		t.Fatal("APP_MESSAGE never reached the owner channel")
	}
	<-finished
}
