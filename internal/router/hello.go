package router

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"time"
)

const NetworkTimeout = time.Second * 5
const AttachDecisionTimeout = time.Minute
const MessageTypeHello string = "HELLO"

// These phase names belong to this implementation's wire protocol.
const (
	HelloPhaseAttachRequest string = "ATTACH_REQUEST"
	HelloPhaseStartInitial  string = "START_INITIAL"
	HelloPhaseStartReply    string = "START_REPLY"
	HelloPhaseStartFinal    string = "START_FINAL"
)

// HelloEvent asks runConsole to update a link. Done reports whether the sender
// matched an available attached link and its previous state for rollback.
// It is a local channel, not a JSON field.
type HelloEvent struct {
	Message AttachHelloRequest
	Done    chan HelloDecision
}

type HelloDecision struct {
	Accepted      bool
	PreviousState LinkState
}

type HandshakeResult struct {
	Neighbor Link
	Err      error
}

// The initiator sends INITIAL, validates REPLY, asks runConsole for TWO_WAY,
// then sends FINAL on the same TCP connection. The receiver lives in handleConnection.
func startHandshake(localConfig RouterConfig, neighbor Link, helloEvent chan HelloEvent, handshakeResults chan HandshakeResult, stats *messageStats) {
	fmt.Println("Starting handshake")

	addr := net.JoinHostPort(neighbor.ProcessIP, strconv.Itoa(neighbor.ProcessPort))
	conn, err := net.DialTimeout("tcp", addr, NetworkTimeout)
	if err != nil {
		fmt.Println("Error connecting to server:", err)
		handshakeResults <- HandshakeResult{
			Neighbor: neighbor,
			Err:      err,
		}
		return
	}
	defer conn.Close()
	err = conn.SetDeadline(time.Now().Add(NetworkTimeout))
	if err != nil {
		fmt.Println("Error setting conn deadline:", err)
		handshakeResults <- HandshakeResult{
			Neighbor: neighbor,
			Err:      err,
		}
		return
	}

	msg := AttachHelloRequest{
		Type:         MessageTypeHello,
		Sender:       localConfig,
		Phase:        HelloPhaseStartInitial,
		AttachmentID: neighbor.AttachmentID,
	}
	err = json.NewEncoder(conn).Encode(msg)
	if err != nil {
		fmt.Println("Error encoding json:", err)
		handshakeResults <- HandshakeResult{
			Neighbor: neighbor,
			Err:      err,
		}
		return
	}

	stats.sent(MessageTypeHello)
	// read response
	reader := bufio.NewReader(conn)
	line, err := reader.ReadString('\n')
	if err != nil {
		fmt.Println("Error reading line:", err)
		handshakeResults <- HandshakeResult{
			Neighbor: neighbor,
			Err:      err,
		}
		return
	}

	stats.receivedJSON([]byte(line), "")
	var reply AttachHelloRequest
	err = json.Unmarshal([]byte(line), &reply)
	if err != nil {
		fmt.Println("Error decoding json:", err)
		handshakeResults <- HandshakeResult{
			Neighbor: neighbor,
			Err:      err,
		}
		return
	}

	if reply.Type != MessageTypeHello || reply.Phase != HelloPhaseStartReply || reply.Sender.ProcessIP != neighbor.ProcessIP || reply.Sender.ProcessPort != neighbor.ProcessPort || reply.Sender.SimulatedIP != neighbor.SimulatedIP || reply.AttachmentID != neighbor.AttachmentID {
		fmt.Println("Invalid reply")
		handshakeResults <- HandshakeResult{
			Neighbor: neighbor,
			Err:      fmt.Errorf("invalid HELLO reply"),
		}
		return
	}

	done := make(chan HelloDecision)
	helloEvent <- HelloEvent{
		Message: reply,
		Done:    done,
	}

	decision := <-done
	if !decision.Accepted {
		handshakeResults <- HandshakeResult{
			Neighbor: neighbor,
			Err:      fmt.Errorf("local HELLO state update failed"),
		}
		return
	}

	// shortcut: FINAL has no acknowledgement; add one if crash recovery is required.
	finalMsg := AttachHelloRequest{
		Type:         MessageTypeHello,
		Sender:       localConfig,
		Phase:        HelloPhaseStartFinal,
		AttachmentID: neighbor.AttachmentID,
	}
	err = json.NewEncoder(conn).Encode(finalMsg)
	if err != nil {
		fmt.Println("Error encoding json:", err)
		handshakeResults <- HandshakeResult{
			Neighbor: neighbor,
			Err:      err,
		}
		return
	}

	stats.sent(MessageTypeHello)
	handshakeResults <- HandshakeResult{
		Neighbor: neighbor,
		Err:      nil,
	}
}
