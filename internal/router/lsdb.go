package router

import (
	"fmt"
	"slices"
)

type LinkDescription struct {
	LinkID  string `json:"link_id"`
	PortNum int    `json:"port_num"`
	Weight  int    `json:"weight"`
}

type LSA struct {
	LinkStateID string            `json:"link_state_id"`
	SeqNumber   int               `json:"seq_number"` // Starts at 0; increases when the originating router's links change.
	Links       []LinkDescription `json:"links"`
}

// Owner-only: refresh the advertised entry from an established local link.
func (r *Router) advertiseLink(port int) bool {
	if port < 0 || port >= len(r.Links) || r.Links[port] == nil {
		return false
	}
	link := r.Links[port]
	if link.State != LinkStateTwoWay {
		return false
	}
	own := r.LSDB[r.config.SimulatedIP]
	links := slices.Clone(own.Links)
	updated := LinkDescription{LinkID: link.SimulatedIP, PortNum: port, Weight: link.Weight}
	for i, description := range links {
		if description.LinkID == link.SimulatedIP {
			links[i] = updated
			return r.reviseOwnLSA(links)
		}
	}
	return r.reviseOwnLSA(append(links, updated))
}

// These helpers revise advertisements only; the owner separately changes Links.
func (r *Router) removeAdvertisedLink(port int) bool {
	if port < 0 || port >= len(r.Links) {
		return false
	}
	own := r.LSDB[r.config.SimulatedIP]
	links := make([]LinkDescription, 0, len(own.Links))
	for _, description := range own.Links {
		if description.PortNum != port {
			links = append(links, description)
		}
	}
	return r.reviseOwnLSA(links)
}

func (r *Router) clearAdvertisedLinks() bool {
	return r.reviseOwnLSA([]LinkDescription{
		{LinkID: r.config.SimulatedIP, PortNum: -1, Weight: 0},
	})
}

// Callers supply a fresh slice so previous LSA snapshots remain unchanged.
func (r *Router) reviseOwnLSA(links []LinkDescription) bool {
	own, exists := r.LSDB[r.config.SimulatedIP]
	if !exists || slices.Equal(own.Links, links) {
		return false
	}
	own.Links = links
	own.SeqNumber++
	if own.LinkStateID != r.config.SimulatedIP || !validLSA(own) {
		return false
	}
	r.LSDB[r.config.SimulatedIP] = own
	fmt.Printf("LSDB updated: %s (sequence %d)\n", own.LinkStateID, own.SeqNumber)
	return true
}
