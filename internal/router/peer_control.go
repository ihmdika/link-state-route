package router

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"time"
)

const (
	MessageTypeWeightUpdate    = "WEIGHT_UPDATE"
	MessageTypeLinkDown        = "LINK_DOWN"
	MessageTypeControlResponse = "CONTROL_RESPONSE"
)

type PeerControl struct {
	Type              string       `json:"type"`
	Sender            RouterConfig `json:"sender"`
	TargetSimulatedIP string       `json:"target_simulated_ip"`
	AttachmentID      string       `json:"attachment_id"`
	Weight            *int         `json:"weight,omitempty"`
}

type PeerControlResponse struct {
	Type         string       `json:"type"`
	Sender       RouterConfig `json:"sender"`
	RequestType  string       `json:"request_type"`
	AttachmentID string       `json:"attachment_id"`
	Accepted     bool         `json:"accepted"`
	Error        string       `json:"error,omitempty"`
}

type PeerControlEvent struct {
	Message  PeerControl
	Deadline time.Time
	Done     chan PeerControlResponse // Buffered once, so an abandoned reply cannot block the owner.
}

type PeerControlResult struct {
	Neighbor Link
	Request  PeerControl
	Accepted bool
	Err      error
}

// A reply acknowledges the owner's completed state change, not just packet receipt.
func (r *Router) handlePeerControl(event PeerControlEvent) PeerControlResponse {
	request := event.Message
	response := PeerControlResponse{
		Type: MessageTypeControlResponse, Sender: r.config,
		RequestType: request.Type, AttachmentID: request.AttachmentID,
		Error: "invalid or expired peer-control request",
	}
	if !time.Now().Before(event.Deadline) || request.TargetSimulatedIP != r.config.SimulatedIP || request.AttachmentID == "" {
		return response
	}
	if net.ParseIP(request.Sender.ProcessIP) == nil || net.ParseIP(request.Sender.SimulatedIP) == nil || request.Sender.ProcessPort < 1 || request.Sender.ProcessPort > 65535 {
		return response
	}
	switch request.Type {
	case MessageTypeWeightUpdate:
		if request.Weight == nil || *request.Weight < 0 {
			return response
		}
	case MessageTypeLinkDown:
		if request.Weight != nil {
			return response
		}
	default:
		return response
	}
	for port, link := range r.Links {
		if link == nil || link.AttachmentID != request.AttachmentID ||
			link.ProcessIP != request.Sender.ProcessIP || link.ProcessPort != request.Sender.ProcessPort ||
			link.SimulatedIP != request.Sender.SimulatedIP {
			continue
		}
		if !validLSA(r.LSDB[r.config.SimulatedIP]) {
			return response
		}
		if request.Type == MessageTypeWeightUpdate {
			if link.State != LinkStateTwoWay || link.HandshakeInProgress || link.UpdateInProgress {
				response.Error = "link is not established or is busy; retry update"
				return response
			}
			if !r.changeLinkWeight(port, *request.Weight) {
				return response
			}
		} else if !r.removeLink(port) {
			return response
		}
		if request.Type == MessageTypeLinkDown {
			r.cancelAttachment(request.Sender, request.AttachmentID)
		}
		response.Accepted, response.Error = true, ""
		return response
	}
	// Deleting an absent attachment is complete, including after a lost reply or reconnect.
	if request.Type == MessageTypeLinkDown {
		r.cancelAttachment(request.Sender, request.AttachmentID)
		response.Accepted, response.Error = true, ""
		return response
	}
	response.Error = "no matching established attachment"
	return response
}

// Workers use a snapshot; only the console consumes results and changes state.
func (r *Router) launchPeerControl(ctx context.Context, neighbor Link, kind string, weight int, results chan<- PeerControlResult) {
	go func() {
		result := sendPeerControl(ctx, r.config, neighbor, kind, weight, &r.stats)
		if kind == MessageTypeLinkDown && !result.Accepted && ctx.Err() == nil {
			result = sendPeerControl(ctx, r.config, neighbor, kind, weight, &r.stats)
		}
		select {
		case results <- result:
		case <-ctx.Done():
		}
	}()
}

func receivePeerControl(conn net.Conn, data []byte, events chan<- PeerControlEvent, stats *messageStats) {
	var request PeerControl
	if err := json.Unmarshal(data, &request); err != nil {
		return
	}
	deadline := time.Now().Add(NetworkTimeout)
	if err := conn.SetDeadline(deadline); err != nil {
		return
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	event := PeerControlEvent{Message: request, Deadline: deadline, Done: make(chan PeerControlResponse, 1)}
	select {
	case events <- event:
	case <-timer.C:
		return
	}
	select {
	case response := <-event.Done:
		if err := json.NewEncoder(conn).Encode(response); err == nil {
			stats.sent(MessageTypeControlResponse)
		}
	case <-timer.C:
	}
}

// Run in a worker; the returned result carries the original attachment and request.
// A timeout after sending leaves the peer's outcome unconfirmed; it is not rolled back.
func sendPeerControl(parent context.Context, local RouterConfig, neighbor Link, kind string, weight int, stats *messageStats) PeerControlResult {
	request := PeerControl{Type: kind, Sender: local, TargetSimulatedIP: neighbor.SimulatedIP, AttachmentID: neighbor.AttachmentID}
	if kind == MessageTypeWeightUpdate {
		request.Weight = &weight
	}
	result := PeerControlResult{Neighbor: neighbor, Request: request}
	if neighbor.AttachmentID == "" || (kind != MessageTypeWeightUpdate && kind != MessageTypeLinkDown) ||
		(kind == MessageTypeWeightUpdate && weight < 0) {
		result.Err = fmt.Errorf("invalid peer-control request")
		return result
	}
	ctx, cancel := context.WithTimeout(parent, NetworkTimeout)
	defer cancel()
	addr := net.JoinHostPort(neighbor.ProcessIP, strconv.Itoa(neighbor.ProcessPort))
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		result.Err = err
		return result
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	deadline, _ := ctx.Deadline()
	if err = conn.SetDeadline(deadline); err != nil {
		result.Err = err
		return result
	}
	if err = json.NewEncoder(conn).Encode(request); err != nil {
		result.Err = fmt.Errorf("peer-control outcome unconfirmed: %w", err)
		return result
	}
	stats.sent(kind)
	var data json.RawMessage
	if err = json.NewDecoder(conn).Decode(&data); err != nil {
		result.Err = fmt.Errorf("peer-control outcome unconfirmed: %w", err)
		return result
	}
	stats.receivedJSON(data, "")
	var response struct {
		PeerControlResponse
		Accepted *bool `json:"accepted"`
	}
	if err = json.Unmarshal(data, &response); err != nil {
		result.Err = fmt.Errorf("peer-control outcome unconfirmed: %w", err)
		return result
	}
	peer := RouterConfig{ProcessIP: neighbor.ProcessIP, ProcessPort: neighbor.ProcessPort, SimulatedIP: neighbor.SimulatedIP}
	if response.Accepted == nil || response.Type != MessageTypeControlResponse || response.Sender != peer || response.RequestType != kind || response.AttachmentID != neighbor.AttachmentID {
		result.Err = fmt.Errorf("invalid peer-control response; outcome unconfirmed")
		return result
	}
	result.Accepted = *response.Accepted
	if !result.Accepted {
		result.Err = fmt.Errorf("peer rejected control request: %s", response.Error)
	}
	return result
}
