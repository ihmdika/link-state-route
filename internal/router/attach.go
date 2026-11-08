package router

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"strconv"
	"time"
)

// These request and response structs describe JSON sent over TCP.
// The request is also used for the three START HELLO phases.
type AttachHelloRequest struct {
	Type              string       `json:"type"`
	Sender            RouterConfig `json:"sender"`
	Weight            int          `json:"weight"`
	Phase             string       `json:"phase"`
	TargetSimulatedIP string       `json:"target_simulated_ip"`
	AttachmentID      string       `json:"attachment_id"`
}

type AttachHelloResponse struct {
	Accepted bool         `json:"accepted"`
	Sender   RouterConfig `json:"sender"`
}

// PendingAttach is a local event, not a packet. Answer connects a Y/N decision
// in runConsole to the connection handler waiting to send the response.
type PendingAttach struct {
	Request  AttachHelloRequest `json:"request"`
	Answer   chan bool
	Expired  <-chan time.Time
	Deadline time.Time
}

// AttachResult carries outgoing outcomes or incoming write failures to the owner.
type AttachResult struct {
	Neighbor Link
	Accepted bool
	Incoming bool
	Err      error
}

type attachmentIdentity struct {
	Sender RouterConfig
	ID     string
}

func (r *Router) attachmentCancelled(sender RouterConfig, id string) bool {
	now := time.Now()
	for key, expiry := range r.cancelledAttachments {
		if !now.Before(expiry) {
			delete(r.cancelledAttachments, key)
		}
	}
	_, cancelled := r.cancelledAttachments[attachmentIdentity{sender, id}]
	return cancelled
}

func (r *Router) cancelAttachment(sender RouterConfig, id string) {
	r.attachmentCancelled(sender, id) // Prune expired cancellations before recording another.
	if r.cancelledAttachments == nil {
		r.cancelledAttachments = make(map[attachmentIdentity]time.Time)
	}
	// Cover the entire attach read/decision window, including an attach arriving after cancellation.
	r.cancelledAttachments[attachmentIdentity{sender, id}] = time.Now().Add(AttachDecisionTimeout + NetworkTimeout)
}

func acceptConnections(listener net.Listener, localConfig RouterConfig, attachRequests chan PendingAttach, helloEvent chan HelloEvent, attachResults chan AttachResult, handshakeResults chan HandshakeResult, lsaUpdates chan LSAUpdate, appMessages chan AppMessage, peerControls chan PeerControlEvent, stats *messageStats) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Failed to accept connection: %v", err)
			return
		}
		go handleConnection(conn, attachRequests, helloEvent, localConfig, attachResults, handshakeResults, lsaUpdates, appMessages, peerControls, stats)
	}
}

// Each connection has one handler and one buffered reader. JSON packets end
// with a newline. A handler waits on its own channels without blocking the console.
func handleConnection(conn net.Conn, attachRequests chan PendingAttach, helloEvent chan HelloEvent, localConfig RouterConfig, attachResults chan AttachResult, handshakeResults chan HandshakeResult, lsaUpdates chan LSAUpdate, appMessages chan AppMessage, peerControls chan PeerControlEvent, stats *messageStats) {
	defer conn.Close()
	err := conn.SetReadDeadline(time.Now().Add(NetworkTimeout))
	if err != nil {
		log.Printf("Error setting deadline: %v", err)
		return
	}

	reader := bufio.NewReader(conn)
	line, err := reader.ReadString('\n')
	if err != nil {
		return
	}

	stats.receivedJSON([]byte(line), "")
	var message AttachHelloRequest
	err = json.Unmarshal([]byte(line), &message)
	if err != nil {
		log.Println("Error parsing json:", err)
		return
	}

	if message.Type == MessageTypeWeightUpdate || message.Type == MessageTypeLinkDown {
		receivePeerControl(conn, []byte(line), peerControls, stats)
		return
	}
	if message.Type == MessageTypeLSAUpdate {
		var update LSAUpdate
		if err := json.Unmarshal([]byte(line), &update); err != nil {
			log.Println("Error parsing LSAUPDATE:", err)
			return
		}
		if update.Final {
			receiveFinalLSA(conn, update, localConfig, lsaUpdates, stats)
		} else {
			lsaUpdates <- update
		}
		return
	}
	if message.Type == MessageTypeApp {
		var application AppMessage
		if err := json.Unmarshal([]byte(line), &application); err != nil {
			log.Println("Invalid APP_MESSAGE")
			return
		}
		appMessages <- application
		return
	}
	if message.Type != MessageTypeHello {
		log.Println("Invalid type:", message.Type)
		return
	}

	switch message.Phase {
	case HelloPhaseAttachRequest:

		if message.AttachmentID == "" || message.TargetSimulatedIP != localConfig.SimulatedIP || message.Weight < 0 ||
			message.Sender.ProcessPort < 1 || message.Sender.ProcessPort > 65535 ||
			net.ParseIP(message.Sender.SimulatedIP) == nil || net.ParseIP(message.Sender.ProcessIP) == nil ||
			message.Sender.SimulatedIP == localConfig.SimulatedIP ||
			(message.Sender.ProcessIP == localConfig.ProcessIP && message.Sender.ProcessPort == localConfig.ProcessPort) {
			response := AttachHelloResponse{
				Accepted: false,
				Sender:   localConfig,
			}
			if err = conn.SetWriteDeadline(time.Now().Add(NetworkTimeout)); err != nil {
				log.Println("Error setting write deadline:", err)
				return
			}
			err := json.NewEncoder(conn).Encode(response)
			if err != nil {
				log.Println("Error encoding response:", err)
				return
			}
			stats.sent(MessageTypeAttachResponse)
			fmt.Println("Invalid attach request")
			return
		}
		answer := make(chan bool, 1)
		deadline := time.Now().Add(AttachDecisionTimeout)
		timer := time.NewTimer(AttachDecisionTimeout)
		defer timer.Stop()
		attachRequests <- PendingAttach{
			Request:  message,
			Answer:   answer,
			Expired:  timer.C,
			Deadline: deadline,
		}
		accepted := <-answer
		// The owner removes an accepted link if its response cannot be written.
		defer func() {
			if accepted && err != nil {
				attachResults <- AttachResult{Neighbor: Link{ProcessIP: message.Sender.ProcessIP, ProcessPort: message.Sender.ProcessPort, SimulatedIP: message.Sender.SimulatedIP, AttachmentID: message.AttachmentID}, Incoming: true, Err: err}
			}
		}()
		response := AttachHelloResponse{
			Accepted: accepted,
			Sender:   localConfig,
		}

		if err = conn.SetWriteDeadline(time.Now().Add(NetworkTimeout)); err != nil {
			log.Println("Error setting write deadline:", err)
			return
		}
		err = json.NewEncoder(conn).Encode(&response)
		if err != nil {
			fmt.Println("Error encoding json:", err)
			return
		}
		stats.sent(MessageTypeAttachResponse)

		if !response.Accepted {
			fmt.Println("Not accepted")
		} else {
			fmt.Println("Accepted")
		}

	case HelloPhaseStartInitial:
		err = conn.SetDeadline(time.Now().Add(NetworkTimeout))
		if err != nil {
			fmt.Println("Error setting timeout:", err)
			return
		}

		done := make(chan HelloDecision)
		helloEvent <- HelloEvent{
			Message: message,
			Done:    done,
		}
		decision := <-done
		if !decision.Accepted {
			fmt.Println("Sender is not attached", message.Sender.SimulatedIP, "(or handshake is already in progress)")
			return
		}

		neighbor := Link{ProcessIP: message.Sender.ProcessIP, ProcessPort: message.Sender.ProcessPort, SimulatedIP: message.Sender.SimulatedIP, State: decision.PreviousState, AttachmentID: message.AttachmentID}
		defer func() { handshakeResults <- HandshakeResult{Neighbor: neighbor, Err: err} }()

		reply := AttachHelloRequest{
			Type:         MessageTypeHello,
			Sender:       localConfig,
			Phase:        HelloPhaseStartReply,
			AttachmentID: message.AttachmentID,
		}
		err = json.NewEncoder(conn).Encode(&reply)
		if err != nil {
			fmt.Println("Error encoding json:", err)
			return
		}
		stats.sent(MessageTypeHello)

		var finalLine string
		finalLine, err = reader.ReadString('\n')
		if err != nil {
			log.Println("Error reading line:", err)
			return
		}
		stats.receivedJSON([]byte(finalLine), "")
		var finalMessage AttachHelloRequest
		err = json.Unmarshal([]byte(finalLine), &finalMessage)
		if err != nil {
			log.Println("Error parsing json:", err)
			return
		}
		if finalMessage.Type != MessageTypeHello || finalMessage.Phase != HelloPhaseStartFinal || finalMessage.Sender != message.Sender || finalMessage.AttachmentID != message.AttachmentID {
			err = fmt.Errorf("invalid final HELLO msg")
			log.Println(err)
			return
		}

		helloEvent <- HelloEvent{
			Message: finalMessage,
			Done:    done,
		}
		decision = <-done
		if !decision.Accepted {
			err = fmt.Errorf("local final HELLO state update failed")
			fmt.Println("Failed to send a final HELLO msg from:", finalMessage.Sender.SimulatedIP)
			return
		}

	default:
		log.Println("Invalid phase:", message.Phase)
	}
}

// attachNeighbor receives copies of config and neighbor. It never edits Router;
// every outcome is reported to runConsole, which releases the reserved slot.
func attachNeighbor(localConfig RouterConfig, neighbour Link, results chan AttachResult, stats *messageStats) {
	addr := net.JoinHostPort(neighbour.ProcessIP, strconv.Itoa(neighbour.ProcessPort))
	conn, err := net.DialTimeout("tcp", addr, NetworkTimeout)
	if err != nil {
		results <- AttachResult{
			Neighbor: neighbour,
			Accepted: false,
			Err:      err,
		}
		return
	}
	defer conn.Close()
	err = conn.SetWriteDeadline(time.Now().Add(NetworkTimeout))
	if err != nil {
		results <- AttachResult{
			Neighbor: neighbour,
			Accepted: false,
			Err:      err,
		}
		return
	}

	msg := AttachHelloRequest{
		Type:              MessageTypeHello,
		Sender:            localConfig,
		Weight:            neighbour.Weight,
		Phase:             HelloPhaseAttachRequest,
		TargetSimulatedIP: neighbour.SimulatedIP,
		AttachmentID:      neighbour.AttachmentID,
	}
	err = json.NewEncoder(conn).Encode(msg)
	if err != nil {
		results <- AttachResult{
			Neighbor: neighbour,
			Accepted: false,
			Err:      err,
		}
		return
	}

	stats.sent(MessageTypeHello)
	if err = conn.SetReadDeadline(time.Now().Add(AttachDecisionTimeout + NetworkTimeout)); err != nil {
		results <- AttachResult{Neighbor: neighbour, Err: err}
		return
	}
	var response AttachHelloResponse
	var data json.RawMessage
	err = json.NewDecoder(conn).Decode(&data)
	if err == nil {
		stats.receivedJSON(data, MessageTypeAttachResponse)
		err = json.Unmarshal(data, &response)
	}
	if err != nil {
		results <- AttachResult{
			Neighbor: neighbour,
			Accepted: false,
			Err:      err,
		}
		return
	}
	if response.Accepted {
		if response.Sender.ProcessIP != neighbour.ProcessIP || response.Sender.SimulatedIP != neighbour.SimulatedIP || response.Sender.ProcessPort != neighbour.ProcessPort {
			results <- AttachResult{
				Neighbor: neighbour,
				Accepted: false,
				Err:      fmt.Errorf("identity mismatch"),
			}
			return
		}
	}
	results <- AttachResult{
		Neighbor: neighbour,
		Accepted: response.Accepted,
		Err:      nil,
	}

}
