package router

import "fmt"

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

func (r *Router) advertiseLink(port int) {
	link := r.Links[port]
	own := r.LSDB[r.config.SimulatedIP]
	for _, description := range own.Links {
		if description.LinkID == link.SimulatedIP {
			return
		}
	}
	own.Links = append(own.Links, LinkDescription{LinkID: link.SimulatedIP, PortNum: port, Weight: link.Weight})
	own.SeqNumber++
	r.LSDB[r.config.SimulatedIP] = own
	fmt.Printf("LSDB updated: %s (sequence %d)\n", own.LinkStateID, own.SeqNumber)
}
