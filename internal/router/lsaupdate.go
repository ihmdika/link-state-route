package router

import (
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"time"
)

const MessageTypeLSAUpdate = "LSAUPDATE"

type LSAUpdate struct {
	Type   string       `json:"type"`
	Sender RouterConfig `json:"sender"`
	LSAs   []LSA        `json:"lsas"`
}

func validLSA(lsa LSA) bool {
	if net.ParseIP(lsa.LinkStateID) == nil || lsa.SeqNumber < 0 || len(lsa.Links) == 0 || len(lsa.Links) > 5 {
		return false
	}
	ids := make(map[string]bool)
	ports := make(map[int]bool)
	self := false
	for _, link := range lsa.Links {
		if net.ParseIP(link.LinkID) == nil || link.Weight < 0 || ids[link.LinkID] {
			return false
		}
		ids[link.LinkID] = true
		if link.LinkID == lsa.LinkStateID {
			if link.PortNum != -1 || link.Weight != 0 {
				return false
			}
			self = true
		} else {
			if link.PortNum < 0 || link.PortNum >= 4 || ports[link.PortNum] {
				return false
			}
			ports[link.PortNum] = true
		}
	}
	return self
}

func (r *Router) mergeLSAUpdate(update LSAUpdate) bool {
	knownPeer := false
	for _, link := range r.Links {
		if link != nil && link.SimulatedIP == update.Sender.SimulatedIP &&
			link.ProcessIP == update.Sender.ProcessIP && link.ProcessPort == update.Sender.ProcessPort {
			// A new connection can deliver the update before the final HELLO event.
			knownPeer = link.State == LinkStateTwoWay || (link.State == LinkStateInit && link.HandshakeInProgress)
			break
		}
	}
	if !knownPeer || update.Type != MessageTypeLSAUpdate || len(update.LSAs) == 0 {
		fmt.Println("Rejected LSAUPDATE from", update.Sender.SimulatedIP)
		return false
	}
	for _, lsa := range update.LSAs {
		if !validLSA(lsa) {
			fmt.Println("Rejected invalid LSA from", update.Sender.SimulatedIP)
			return false
		}
	}
	changed := false
	for _, lsa := range update.LSAs {
		// Only this router originates and changes its own advertisement.
		if lsa.LinkStateID == r.config.SimulatedIP {
			continue
		}
		current, exists := r.LSDB[lsa.LinkStateID]
		if !exists || lsa.SeqNumber > current.SeqNumber {
			r.LSDB[lsa.LinkStateID] = lsa
			changed = true
			fmt.Printf("LSDB updated: %s (sequence %d)\n", lsa.LinkStateID, lsa.SeqNumber)
		}
	}
	return changed
}

func (r *Router) broadcastLSDB(except string) {
	update := LSAUpdate{Type: MessageTypeLSAUpdate, Sender: r.config}
	for _, lsa := range r.LSDB {
		update.LSAs = append(update.LSAs, lsa)
	}
	// Serialize in the owner loop; socket workers receive an immutable snapshot.
	data, err := json.Marshal(update)
	if err != nil {
		fmt.Println("Cannot encode LSAUPDATE:", err)
		return
	}
	data = append(data, '\n')
	for _, link := range r.Links {
		if link != nil && link.State == LinkStateTwoWay && link.SimulatedIP != except {
			go sendLSAUpdate(*link, data)
		}
	}
}

// shortcut: failed sends retry on start; add acknowledgements/retries for failure recovery.
func sendLSAUpdate(neighbor Link, data []byte) {
	addr := net.JoinHostPort(neighbor.ProcessIP, strconv.Itoa(neighbor.ProcessPort))
	conn, err := net.DialTimeout("tcp", addr, NetworkTimeout)
	if err != nil {
		fmt.Printf("LSAUPDATE to %s failed: %v\n", neighbor.SimulatedIP, err)
		return
	}
	defer conn.Close()
	if err = conn.SetWriteDeadline(time.Now().Add(NetworkTimeout)); err == nil {
		_, err = conn.Write(data)
	}
	if err != nil {
		fmt.Printf("LSAUPDATE to %s failed: %v\n", neighbor.SimulatedIP, err)
	}
}
