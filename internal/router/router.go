package router

import "time"

type LinkState string

const (
	// ATTACHED is an accepted link before HELLO; neighbors lists only TWO_WAY links.
	LinkStateAttached LinkState = "ATTACHED"
	LinkStateInit     LinkState = "INIT"
	LinkStateTwoWay   LinkState = "TWO_WAY"
)

type Link struct {
	ProcessIP           string
	ProcessPort         int
	SimulatedIP         string
	Weight              int
	State               LinkState
	HandshakeInProgress bool
	UpdateInProgress    bool
	AttachmentID        string
	AutoStart           bool // Local outgoing attach intent; not part of the wire protocol.
}

// Only runConsole and its synchronous helpers change links and the LSDB.
// PendingLinks reserves the same four slots as Links; it adds no extra capacity.
type Router struct {
	config               RouterConfig
	Links                [4]*Link
	PendingLinks         [4]*Link
	StartRequested       bool
	StartCompleted       bool
	startLinks           [4]*Link
	LSDB                 map[string]LSA
	stats                messageStats
	cancelledAttachments map[attachmentIdentity]time.Time
}

func newRouter(cfg RouterConfig) *Router {
	self := LSA{
		LinkStateID: cfg.SimulatedIP,
		SeqNumber:   0,
		Links: []LinkDescription{
			{LinkID: cfg.SimulatedIP, PortNum: -1, Weight: 0},
		},
	}
	return &Router{
		config: cfg,
		LSDB:   map[string]LSA{cfg.SimulatedIP: self},
	}
}

// Only the links captured by local START must finish; later attaches are separate.
func (r *Router) finishStartIfReady() bool {
	if !r.StartRequested || r.StartCompleted {
		return false
	}
	for _, link := range r.startLinks {
		if link != nil && (link.HandshakeInProgress || link.State != LinkStateTwoWay) {
			return false
		}
	}
	r.StartCompleted = true
	r.startLinks = [4]*Link{}
	return true
}

func (r *Router) canReceiveFrom(sender RouterConfig) bool {
	for _, link := range r.Links {
		if link != nil && link.SimulatedIP == sender.SimulatedIP &&
			link.ProcessIP == sender.ProcessIP && link.ProcessPort == sender.ProcessPort {
			// A new connection can deliver a packet before the final HELLO event.
			return link.State == LinkStateTwoWay || (link.State == LinkStateInit && link.HandshakeInProgress)
		}
	}
	return false
}

// NextAvailablePort returns a local slot index, not a TCP port number.
func (router *Router) NextAvailablePort() int {
	for i := range router.Links {
		if router.Links[i] == nil && router.PendingLinks[i] == nil {
			return i
		}
	}
	return -1
}

// A duplicate has the same simulated identity OR the same complete TCP endpoint.
func hasDuplicateLink(links [4]*Link, neighbor Link) bool {
	for _, link := range links {
		if link != nil && (link.SimulatedIP == neighbor.SimulatedIP ||
			(link.ProcessIP == neighbor.ProcessIP && link.ProcessPort == neighbor.ProcessPort)) {
			return true
		}
	}
	return false
}

// Match the endpoint and attachment so old results cannot release a new attempt.
func (r *Router) releasePendingLink(neighbor Link) bool {
	for i, link := range r.PendingLinks {
		if link != nil && link.SimulatedIP == neighbor.SimulatedIP &&
			link.ProcessIP == neighbor.ProcessIP && link.ProcessPort == neighbor.ProcessPort && link.AttachmentID == neighbor.AttachmentID {
			r.PendingLinks[i] = nil
			return true
		}
	}
	return false
}
