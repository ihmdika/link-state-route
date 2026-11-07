package router

import (
	"fmt"
	"strconv"
)

func prepareUpdate(r *Router, parts []string) (int, int, error) {
	if len(parts) != 3 {
		return -1, 0, fmt.Errorf("usage: update <port> <weight>")
	}
	port, err := strconv.Atoi(parts[1])
	if err != nil || port < 0 || port >= len(r.Links) {
		return -1, 0, fmt.Errorf("Invalid port: use a local slot from 0 to 3")
	}
	weight, err := strconv.Atoi(parts[2])
	if err != nil || weight < 0 {
		return -1, 0, fmt.Errorf("Invalid link weight: use a nonnegative integer")
	}
	link := r.Links[port]
	if link == nil {
		return -1, 0, fmt.Errorf("No link on port %d", port)
	}
	if link.State != LinkStateTwoWay || link.HandshakeInProgress || link.UpdateInProgress {
		return -1, 0, fmt.Errorf("Link is not established or is busy; retry update")
	}
	if link.AttachmentID == "" || !validLSA(r.LSDB[r.config.SimulatedIP]) {
		return -1, 0, fmt.Errorf("Invalid local link state")
	}
	return port, weight, nil
}

// Owner-only: keep the Link and its advertisement together, then flood all peers.
func (r *Router) changeLinkWeight(port, weight int) bool {
	link := r.Links[port]
	previous := link.Weight
	link.Weight = weight
	changed := r.advertiseLink(port)
	if !changed && previous != weight {
		link.Weight = previous
		return false
	}
	if changed {
		r.broadcastLSDB("")
	}
	return true
}

func (r *Router) handleWeightUpdateResult(result PeerControlResult) {
	for port, link := range r.Links {
		if link == nil || !link.UpdateInProgress || link.AttachmentID != result.Neighbor.AttachmentID ||
			link.ProcessIP != result.Neighbor.ProcessIP || link.ProcessPort != result.Neighbor.ProcessPort ||
			link.SimulatedIP != result.Neighbor.SimulatedIP {
			continue
		}
		link.UpdateInProgress = false
		if result.Err != nil {
			fmt.Println("Update failed:", result.Err)
			return
		}
		if !result.Accepted || result.Request.Weight == nil || !r.changeLinkWeight(port, *result.Request.Weight) {
			fmt.Println("Update outcome unconfirmed; retry update")
			return
		}
		fmt.Printf("Link weight updated on port %d: %d\n", port, link.Weight)
		return
	}
	fmt.Println("Update discarded: attachment no longer exists")
}
