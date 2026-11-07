package router

import (
	"fmt"
	"strconv"
)

func prepareDisconnect(r *Router, parts []string) (int, error) {
	if len(parts) != 2 {
		return -1, fmt.Errorf("usage: disconnect <port>")
	}
	port, err := strconv.Atoi(parts[1])
	if err != nil || port < 0 || port >= len(r.Links) {
		return -1, fmt.Errorf("Invalid port: use a local slot from 0 to 3")
	}
	if r.Links[port] == nil {
		return -1, fmt.Errorf("No link on port %d", port)
	}
	if r.Links[port].AttachmentID == "" {
		return -1, fmt.Errorf("Invalid local link state")
	}
	return port, nil
}

// Owner-only: withdraw once, free the slot, and forget any START requirement for it.
func (r *Router) removeLink(port int) bool {
	if port < 0 || port >= len(r.Links) || r.Links[port] == nil || !validLSA(r.LSDB[r.config.SimulatedIP]) {
		return false
	}
	changed := r.removeAdvertisedLink(port)
	// An unfinished HELLO may not have advertised this link yet.
	for _, advertised := range r.LSDB[r.config.SimulatedIP].Links {
		if advertised.PortNum == port {
			return false
		}
	}
	if r.startLinks[port] == r.Links[port] {
		r.startLinks[port] = nil
	}
	r.Links[port] = nil
	if changed {
		r.broadcastLSDB("")
	}
	if r.finishStartIfReady() {
		fmt.Println("START completed")
	}
	return true
}
