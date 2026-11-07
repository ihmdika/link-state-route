package router

import (
	"encoding/json"
	"fmt"
	"sync"
)

// The existing untyped ATTACH reply has its own statistics category.
const MessageTypeAttachResponse = "ATTACH_RESPONSE"

type messageCounts struct {
	Sent     uint64
	Received uint64
}

type messageStats struct {
	mu     sync.Mutex
	counts map[string]messageCounts
}

func (s *messageStats) sent(kind string)     { s.record(kind, true) }
func (s *messageStats) received(kind string) { s.record(kind, false) }

func (s *messageStats) record(kind string, sent bool) {
	switch kind {
	case MessageTypeHello, MessageTypeLSAUpdate, MessageTypeApp, MessageTypeAttachResponse,
		MessageTypeWeightUpdate, MessageTypeLinkDown, MessageTypeControlResponse:
	default:
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.counts == nil {
		s.counts = make(map[string]messageCounts)
	}
	count := s.counts[kind]
	if sent {
		count.Sent++
	} else {
		count.Received++
	}
	s.counts[kind] = count
}

func (s *messageStats) receivedJSON(data []byte, untyped string) {
	var header struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(data, &header) == nil {
		if header.Type == "" {
			header.Type = untyped
		}
		s.received(header.Type)
	}
}

func (s *messageStats) snapshot() map[string]messageCounts {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make(map[string]messageCounts, len(s.counts))
	for kind, count := range s.counts {
		result[kind] = count
	}
	return result
}

func (r *Router) printStats() {
	counts := r.stats.snapshot()
	for _, kind := range []string{MessageTypeHello, MessageTypeLSAUpdate, MessageTypeApp, MessageTypeAttachResponse,
		MessageTypeWeightUpdate, MessageTypeLinkDown, MessageTypeControlResponse} {
		count := counts[kind]
		fmt.Printf("%s sent: %d\n%s received: %d\n", kind, count.Sent, kind, count.Received)
	}
}
