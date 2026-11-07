package router

import (
	"net"
	"sync"
	"testing"
)

func TestStatsConcurrentCountsAndIndependentSnapshots(t *testing.T) {
	var stats messageStats
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for j := 0; j < 1000; j++ {
				stats.sent(MessageTypeHello)
				stats.received(MessageTypeLSAUpdate)
			}
		}()
	}
	for i := 0; i < 100; i++ {
		stats.snapshot()
	}
	workers.Wait()
	counts := stats.snapshot()
	if counts[MessageTypeHello] != (messageCounts{Sent: 8000}) || counts[MessageTypeLSAUpdate] != (messageCounts{Received: 8000}) {
		t.Fatalf("lost concurrent updates: %+v", counts)
	}
	counts[MessageTypeHello] = messageCounts{}
	if stats.snapshot()[MessageTypeHello].Sent != 8000 {
		t.Fatal("snapshot changed live counters")
	}
	var another messageStats
	if len(another.snapshot()) != 0 {
		t.Fatal("separate router counters are not zero")
	}
}

func TestStatsClassifiesReceivedFrames(t *testing.T) {
	for _, test := range []struct {
		data    string
		untyped string
		want    string
	}{
		{`{"type":"HELLO","phase":"invalid"}`, "", MessageTypeHello},
		{`{"type":"LSAUPDATE","lsas":[]}`, "", MessageTypeLSAUpdate},
		{`{"type":"APP_MESSAGE","message":123}`, "", MessageTypeApp},
		{`{"type":"WEIGHT_UPDATE","weight":-1}`, "", MessageTypeWeightUpdate},
		{`{"type":"LINK_DOWN"}`, "", MessageTypeLinkDown},
		{`{"type":"CONTROL_RESPONSE","accepted":true}`, "", MessageTypeControlResponse},
		{`{"accepted":false}`, MessageTypeAttachResponse, MessageTypeAttachResponse},
		{`{"type":"HELLO"}`, MessageTypeAttachResponse, MessageTypeHello},
		{`{"type":"unknown"}`, MessageTypeAttachResponse, ""},
		{`{"type":"HELLO"`, "", ""},
		{`{"type":12}`, "", ""},
		{`{}`, "", ""},
	} {
		t.Run(test.data, func(t *testing.T) {
			var stats messageStats
			stats.receivedJSON([]byte(test.data), test.untyped)
			counts := stats.snapshot()
			if test.want == "" {
				if len(counts) != 0 {
					t.Fatalf("unrecognized frame was counted: %+v", counts)
				}
			} else if len(counts) != 1 || counts[test.want] != (messageCounts{Received: 1}) {
				t.Fatalf("wrong received type/count: %+v", counts)
			}
		})
	}
}

func TestFailedConnectionsDoNotCountAsSent(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	neighbor := Link{ProcessIP: "127.0.0.1", ProcessPort: port, SimulatedIP: "192.168.1.2"}
	var stats messageStats
	results := make(chan AttachResult, 1)
	handshakes := make(chan HandshakeResult, 1)
	attachNeighbor(RouterConfig{}, neighbor, results, &stats)
	if (<-results).Err == nil {
		t.Fatal("expected refused attach")
	}
	startHandshake(RouterConfig{}, neighbor, nil, handshakes, &stats)
	if (<-handshakes).Err == nil {
		t.Fatal("expected refused HELLO connection")
	}
	sendLSAUpdate(neighbor, []byte("{}\n"), &stats)
	sendAppMessage(neighbor, AppMessage{}, &stats)
	if len(stats.snapshot()) != 0 {
		t.Fatal("failed connections counted as sent")
	}
}
