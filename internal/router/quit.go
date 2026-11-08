package router

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"time"
)

func prepareQuit(parts []string) error {
	if len(parts) != 1 {
		return fmt.Errorf("usage: quit")
	}
	return nil
}

// removeAllLinks snapshots established and attached neighbors, clears all link
// slots and START requirements, and revises the local LSA to contain only its self-entry
// with an unconditionally incremented sequence number.
func (r *Router) removeAllLinks() ([]Link, []Link) {
	var established []Link
	var unestablished []Link
	for _, link := range r.Links {
		if link == nil || link.AttachmentID == "" {
			continue
		}
		if link.State == LinkStateTwoWay {
			established = append(established, *link)
		} else {
			unestablished = append(unestablished, *link)
		}
	}
	r.Links = [4]*Link{}
	r.startLinks = [4]*Link{}

	own, exists := r.LSDB[r.config.SimulatedIP]
	if exists {
		own.Links = []LinkDescription{
			{LinkID: r.config.SimulatedIP, PortNum: -1, Weight: 0},
		}
		own.SeqNumber++
		r.LSDB[r.config.SimulatedIP] = own
		fmt.Printf("LSDB updated: %s (sequence %d)\n", own.LinkStateID, own.SeqNumber)
	}
	return established, unestablished
}

func (r *Router) prepareFinalLSAUpdate() ([]byte, error) {
	update := LSAUpdate{Type: MessageTypeLSAUpdate, Sender: r.config, Final: true}
	for _, lsa := range r.LSDB {
		update.LSAs = append(update.LSAs, lsa)
	}
	data, err := json.Marshal(update)
	if err != nil {
		return nil, fmt.Errorf("cannot encode final LSAUPDATE: %w", err)
	}
	return append(data, '\n'), nil
}

func (r *Router) validFinalLSA(update LSAUpdate) bool {
	if !r.validLSAUpdate(update) {
		return false
	}
	for _, lsa := range update.LSAs {
		if lsa.LinkStateID == update.Sender.SimulatedIP {
			return len(lsa.Links) == 1
		}
	}
	return false
}

// The buffered owner reply cannot block if the socket times out.
func receiveFinalLSA(conn net.Conn, update LSAUpdate, local RouterConfig, events chan<- LSAUpdate, stats *messageStats) {
	deadline := time.Now().Add(NetworkTimeout)
	if conn.SetDeadline(deadline) != nil {
		return
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	update.Receipt = make(chan bool, 1)
	select {
	case events <- update:
	case <-timer.C:
		return
	}
	select {
	case accepted := <-update.Receipt:
		response := PeerControlResponse{Type: MessageTypeControlResponse, Sender: local, RequestType: MessageTypeLSAUpdate, Accepted: accepted}
		if json.NewEncoder(conn).Encode(response) == nil {
			stats.sent(MessageTypeControlResponse)
		}
	case <-timer.C:
	}
}

// Only an explicit owner acknowledgement confirms final-LSA acceptance.
func sendFinalLSA(ctx context.Context, neighbor Link, finalLSA []byte, stats *messageStats) error {
	addr := net.JoinHostPort(neighbor.ProcessIP, strconv.Itoa(neighbor.ProcessPort))
	dialer := net.Dialer{}
	lsaCtx, lsaCancel := context.WithTimeout(ctx, NetworkTimeout)
	defer lsaCancel()
	lsaConn, err := dialer.DialContext(lsaCtx, "tcp", addr)
	if err != nil {
		return err
	}
	defer lsaConn.Close()
	stop := context.AfterFunc(lsaCtx, func() { lsaConn.Close() })
	defer stop()
	deadline, _ := lsaCtx.Deadline()
	if err = lsaConn.SetDeadline(deadline); err != nil {
		return err
	}
	if _, err = lsaConn.Write(finalLSA); err != nil {
		return err
	}
	stats.sent(MessageTypeLSAUpdate)
	var response struct {
		PeerControlResponse
		Accepted *bool `json:"accepted"`
	}
	if err := json.NewDecoder(lsaConn).Decode(&response); err != nil {
		return fmt.Errorf("final LSA outcome unconfirmed: %w", err)
	}
	stats.received(response.Type)
	peer := RouterConfig{ProcessIP: neighbor.ProcessIP, ProcessPort: neighbor.ProcessPort, SimulatedIP: neighbor.SimulatedIP}
	if response.Type != MessageTypeControlResponse || response.RequestType != MessageTypeLSAUpdate || response.Sender != peer || response.AttachmentID != "" || response.Accepted == nil || !*response.Accepted {
		return fmt.Errorf("peer did not acknowledge final LSA acceptance")
	}
	return nil
}

// sendFinalDeparture orders final LSA delivery before adjacency withdrawal.
// It verifies owner confirmation of LSA delivery with bounded retry, then delivers
// LINK_DOWN with bounded retries. If final LSA delivery fails, the departure outcome
// is reported as unconfirmed.
func sendFinalDeparture(ctx context.Context, local RouterConfig, neighbor Link, finalLSA []byte, stats *messageStats) PeerControlResult {
	lsaErr := sendFinalLSA(ctx, neighbor, finalLSA, stats)
	if lsaErr != nil && ctx.Err() == nil {
		lsaErr = sendFinalLSA(ctx, neighbor, finalLSA, stats)
	}

	result := sendPeerControl(ctx, local, neighbor, MessageTypeLinkDown, 0, stats)
	if !result.Accepted && ctx.Err() == nil {
		result = sendPeerControl(ctx, local, neighbor, MessageTypeLinkDown, 0, stats)
	}

	if lsaErr != nil {
		result.Accepted = false
		if result.Err != nil {
			result.Err = fmt.Errorf("final LSA delivery failed (%v); peer cleanup: %w", lsaErr, result.Err)
		} else {
			result.Err = fmt.Errorf("final LSA delivery unconfirmed: %w", lsaErr)
		}
	}
	return result
}
