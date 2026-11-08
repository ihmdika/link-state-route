package router

import (
	"bufio"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// runConsole is the sole owner of links, reservations, and the FIFO prompt queue.
// Socket workers report events through channels; they do not mutate these values.
func runConsole(r *Router, input io.Reader, attachRequests chan PendingAttach, helloEvent chan HelloEvent, attachResults chan AttachResult, handshakeResults chan HandshakeResult, lsaUpdates chan LSAUpdate, appMessages chan AppMessage, peerControls chan PeerControlEvent) {
	commandChan := make(chan string)
	go readCommands(input, commandChan)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	controlResults := make(chan PeerControlResult)

	var pending *PendingAttach
	var waiting []PendingAttach

	quitting := false
	var quitResults chan PeerControlResult
	var quitDeadline <-chan time.Time
	totalToNotify := 0
	pendingOutgoing := 0
	pendingDisconnects := 0

	for {
		var expired <-chan time.Time
		if pending != nil {
			expired = pending.Expired
		}
		select {
		case <-expired:
			fmt.Println("Attach request expired")
			pending.Answer <- false
			pending, waiting = activateNext(waiting)
		case request := <-attachRequests:
			if quitting || r.attachmentCancelled(request.Request.Sender, request.Request.AttachmentID) {
				request.Answer <- false
				continue
			}
			if pending == nil {
				pending = &request
				fmt.Printf("%s wants to attach. Accept? (Y/N)\n", request.Request.Sender.SimulatedIP)
			} else {
				waiting = append(waiting, request)
				fmt.Printf("Queued attach request from %s\n", request.Request.Sender.SimulatedIP)
			}
		case result := <-attachResults:
			if quitting {
				if r.releasePendingLink(result.Neighbor) {
					pendingOutgoing--
				}
				if totalToNotify == 0 && pendingOutgoing == 0 && pendingDisconnects == 0 {
					fmt.Println("Router shutting down.")
					return
				}
				continue
			}
			if port := handleAttachResult(r, result); port >= 0 && result.Neighbor.AutoStart {
				r.launchHandshake(r.Links[port], helloEvent, handshakeResults)
			}
		case event := <-helloEvent:
			if quitting {
				event.Done <- HelloDecision{}
				continue
			}
			handleHelloEvent(r, event)

		case result := <-handshakeResults:
			if quitting {
				continue
			}
			if handleHandshakeResult(r, result) {
				r.broadcastLSDB("")
			}
		case update := <-lsaUpdates:
			accepted := update.Final && r.validFinalLSA(update)
			if update.Final && !accepted {
				fmt.Println("Rejected final LSAUPDATE from", update.Sender.SimulatedIP)
			} else if r.mergeLSAUpdate(update) {
				r.broadcastLSDB(update.Sender.SimulatedIP)
			}
			if update.Receipt != nil {
				update.Receipt <- accepted
			}
		case event := <-peerControls:
			response := r.handlePeerControl(event)
			if response.Accepted && event.Message.Type == MessageTypeLinkDown {
				kept := waiting[:0]
				for _, request := range waiting {
					if r.attachmentCancelled(request.Request.Sender, request.Request.AttachmentID) {
						request.Answer <- false
					} else {
						kept = append(kept, request)
					}
				}
				waiting = kept
				if pending != nil && r.attachmentCancelled(pending.Request.Sender, pending.Request.AttachmentID) {
					pending.Answer <- false
					pending, waiting = activateNext(waiting)
				}
			}
			event.Done <- response
		case result := <-controlResults:
			if result.Request.Type == MessageTypeLinkDown {
				pendingDisconnects--
				if result.Accepted {
					fmt.Println("Disconnect confirmed by", result.Neighbor.SimulatedIP)
				} else {
					fmt.Printf("Peer cleanup unconfirmed for %s: %v\n", result.Neighbor.SimulatedIP, result.Err)
				}
			} else {
				r.handleWeightUpdateResult(result)
			}
			if quitting && totalToNotify == 0 && pendingOutgoing == 0 && pendingDisconnects == 0 {
				fmt.Println("Router shutting down.")
				return
			}
		case result := <-quitResults:
			if result.Accepted {
				fmt.Println("Disconnect confirmed by", result.Neighbor.SimulatedIP)
			} else {
				fmt.Printf("Peer cleanup unconfirmed for %s: %v\n", result.Neighbor.SimulatedIP, result.Err)
			}
			totalToNotify--
			if totalToNotify <= 0 && pendingOutgoing == 0 && pendingDisconnects == 0 {
				fmt.Println("Router shutting down.")
				return
			}
		case <-quitDeadline:
			fmt.Printf("Peer cleanup unconfirmed: %d notifications unfinished\n", totalToNotify+pendingOutgoing+pendingDisconnects)
			fmt.Println("Router shutting down.")
			return
		case message := <-appMessages:
			r.receiveAppMessage(message)
		case input, ok := <-commandChan:
			if !ok {
				if !quitting {
					return
				}
				commandChan = nil
				continue
			}
			parts := strings.Fields(input)
			if len(parts) == 0 {
				continue
			}
			if quitting {
				continue
			}
			switch strings.ToUpper(parts[0]) {
			case "Y", "N":
				if pending == nil {
					fmt.Println("You need to attach first")
					continue
				}
				if time.Now().After(pending.Deadline) {
					pending.Answer <- false
					pending, waiting = activateNext(waiting)
					continue
				}
				accepted := false
				if strings.EqualFold(parts[0], "Y") {
					accepted = acceptIncomingAttach(r, pending.Request)
				}
				pending.Answer <- accepted
				pending, waiting = activateNext(waiting)
			case "ATTACH", "CONNECT":
				if strings.EqualFold(parts[0], "CONNECT") && !r.StartCompleted {
					fmt.Println("Run start and wait for it to complete before connect")
					continue
				}
				neighbor, slot, err := prepareAttach(r, parts)
				if err != nil {
					fmt.Println(err)
					continue
				}
				// Reserve before launching, so another command cannot claim the slot.
				r.PendingLinks[slot] = &neighbor
				go attachNeighbor(r.config, neighbor, attachResults, &r.stats)
			case "UPDATE":
				port, weight, err := prepareUpdate(r, parts)
				if err != nil {
					fmt.Println(err)
					continue
				}
				link := r.Links[port]
				link.UpdateInProgress = true
				// shortcut: conflicts and lost replies need manual retry; add recovery for unattended use.
				r.launchPeerControl(ctx, *link, MessageTypeWeightUpdate, weight, controlResults)
			case "DISCONNECT":
				port, err := prepareDisconnect(r, parts)
				if err != nil {
					fmt.Println(err)
					continue
				}
				neighbor := *r.Links[port]
				if !r.removeLink(port) {
					fmt.Println("Disconnect failed: invalid local link state")
					continue
				}
				fmt.Printf("Disconnected port %d from %s\n", port, neighbor.SimulatedIP)
				pendingDisconnects++
				r.launchPeerControl(ctx, neighbor, MessageTypeLinkDown, 0, controlResults)
			case "START":
				r.StartRequested = true
				if !r.StartCompleted {
					r.startLinks = r.Links
				}
				for _, link := range r.Links {
					if link != nil && link.State == LinkStateAttached && link.HandshakeInProgress == false {
						r.launchHandshake(link, helloEvent, handshakeResults)
					}
				}
				if r.finishStartIfReady() {
					fmt.Println("START completed")
				}
				r.broadcastLSDB("")
			case "NEIGHBORS":
				printNeighbors(r)
			case "STATS":
				if len(parts) != 1 {
					fmt.Println("usage: stats")
					continue
				}
				r.printStats()
			case "DETECT":
				if len(parts) != 2 {
					fmt.Println("usage: detect <simulated_ip>")
					continue
				}
				if net.ParseIP(parts[1]) == nil {
					fmt.Println("Invalid simulated IP:", parts[1])
					continue
				}
				fmt.Println(r.detect(parts[1]))
			case "SEND":
				if len(parts) < 3 {
					fmt.Println("usage: send <simulated_ip> <message>")
					continue
				}
				if net.ParseIP(parts[1]) == nil {
					fmt.Println("Invalid simulated IP:", parts[1])
					continue
				}
				// Keep the original payload spacing after the destination.
				_, payload, _ := strings.Cut(input, parts[1])
				payload = strings.TrimLeftFunc(payload, unicode.IsSpace)
				r.routeAppMessage(AppMessage{
					Type: MessageTypeApp, Sender: r.config, SourceIP: r.config.SimulatedIP,
					DestinationIP: parts[1], Message: payload, HopsLeft: len(r.LSDB),
				})
			case "QUIT":
				if err := prepareQuit(parts); err != nil {
					fmt.Println(err)
					continue
				}
				if quitting {
					continue
				}
				quitting = true
				if pending != nil {
					pending.Answer <- false
					pending = nil
				}
				for i := range waiting {
					waiting[i].Answer <- false
				}
				waiting = nil

				established, unestablished := r.removeAllLinks()
				for _, link := range r.PendingLinks {
					if link != nil {
						unestablished = append(unestablished, *link)
						pendingOutgoing++
					}
				}

				fmt.Println("Broadcasting final LSAUPDATE")
				totalToNotify = len(established) + len(unestablished)
				if totalToNotify == 0 && pendingOutgoing == 0 && pendingDisconnects == 0 {
					fmt.Println("Router shutting down.")
					return
				}

				quitResults = make(chan PeerControlResult, totalToNotify)
				quitDeadline = time.After(3 * NetworkTimeout)
				finalLSAData, err := r.prepareFinalLSAUpdate()
				if err != nil {
					fmt.Println("Cannot encode final LSA:", err)
				}

				for _, neighbor := range established {
					n := neighbor
					go func() {
						quitResults <- sendFinalDeparture(ctx, r.config, n, finalLSAData, &r.stats)
					}()
				}
				for _, neighbor := range unestablished {
					n := neighbor
					go func() {
						res := sendPeerControl(ctx, r.config, n, MessageTypeLinkDown, 0, &r.stats)
						if !res.Accepted && ctx.Err() == nil {
							res = sendPeerControl(ctx, r.config, n, MessageTypeLinkDown, 0, &r.stats)
						}
						quitResults <- res
					}()
				}
			case "EXIT":
				return
			default:
				fmt.Println("Unknown command:", parts[0])
			}
		}
	}
}

// One scanner reads stdin. Closing this channel makes EOF leave runConsole.
func readCommands(input io.Reader, commands chan string) {
	scanner := bufio.NewScanner(input)
	for scanner.Scan() {
		commands <- scanner.Text()
	}
	if err := scanner.Err(); err != nil {
		fmt.Println(err)
	}
	close(commands)
}

// prepareAttach checks the command and returns a candidate and its available
// slot. The caller owns the actual reservation. The original check order is retained.
func prepareAttach(r *Router, parts []string) (Link, int, error) {
	var neighbor Link
	if len(parts) != 5 {
		command := "attach"
		if len(parts) > 0 {
			command = strings.ToLower(parts[0])
		}
		return neighbor, -1, fmt.Errorf("usage: %s <process_ip> <process_port> <simulated_ip> <weight>", command)
	}
	processPort, err := strconv.Atoi(parts[2])
	if err != nil {
		return neighbor, -1, fmt.Errorf("Error parsing process port: %w", err)
	}
	if processPort < 1 || processPort > 65535 {
		return neighbor, -1, fmt.Errorf("Invalid process port: %d", processPort)
	}
	neighbor = Link{ProcessIP: parts[1], ProcessPort: processPort, SimulatedIP: parts[3], AutoStart: strings.EqualFold(parts[0], "connect")}
	if hasDuplicateLink(r.Links, neighbor) || hasDuplicateLink(r.PendingLinks, neighbor) {
		return neighbor, -1, fmt.Errorf("Router already attached")
	}
	weight, err := strconv.Atoi(parts[4])
	if err != nil {
		return neighbor, -1, fmt.Errorf("Error parsing weight: %w", err)
	}
	if weight < 0 {
		return neighbor, -1, fmt.Errorf("Invalid link weight: %d", weight)
	}
	neighbor.Weight = weight
	if net.ParseIP(neighbor.SimulatedIP) == nil {
		return neighbor, -1, fmt.Errorf("Invalid simulated IP: %s", neighbor.SimulatedIP)
	}
	if net.ParseIP(neighbor.ProcessIP) == nil {
		return neighbor, -1, fmt.Errorf("Invalid process IP: %s", neighbor.ProcessIP)
	}
	slot := r.NextAvailablePort()
	if slot == -1 {
		return neighbor, -1, fmt.Errorf("Router has 4 connections already established")
	}
	if r.config.SimulatedIP == neighbor.SimulatedIP ||
		(r.config.ProcessIP == neighbor.ProcessIP && r.config.ProcessPort == neighbor.ProcessPort) {
		return neighbor, -1, fmt.Errorf("Can't attach to your own router")
	}
	neighbor.AttachmentID = rand.Text()
	return neighbor, slot, nil
}

func acceptIncomingAttach(r *Router, request AttachHelloRequest) bool {
	if r.attachmentCancelled(request.Sender, request.AttachmentID) {
		return false
	}
	slot := r.NextAvailablePort()
	if slot == -1 {
		fmt.Println("Router has 4 connections already established")
		return false
	}
	neighbor := Link{
		ProcessIP: request.Sender.ProcessIP, ProcessPort: request.Sender.ProcessPort,
		SimulatedIP: request.Sender.SimulatedIP, Weight: request.Weight,
		State: LinkStateAttached, AttachmentID: request.AttachmentID,
	}
	if hasDuplicateLink(r.Links, neighbor) || hasDuplicateLink(r.PendingLinks, neighbor) {
		fmt.Println("Router already attached")
		return false
	}
	r.Links[slot] = &neighbor
	return true
}

// Release the reservation for every outcome before any early return.
func handleAttachResult(r *Router, result AttachResult) int {
	if result.Incoming {
		for i, link := range r.Links {
			if link != nil && link.State == LinkStateAttached && link.SimulatedIP == result.Neighbor.SimulatedIP && link.ProcessIP == result.Neighbor.ProcessIP && link.ProcessPort == result.Neighbor.ProcessPort && link.AttachmentID == result.Neighbor.AttachmentID {
				r.Links[i] = nil
				break
			}
		}
		fmt.Println("Incoming attach failed:", result.Err)
		return -1
	}
	if !r.releasePendingLink(result.Neighbor) {
		return -1
	}
	if result.Err != nil {
		fmt.Printf("error: %v, simulatedIP: %s\n", result.Err, result.Neighbor.SimulatedIP)
		return -1
	}
	if !result.Accepted {
		fmt.Printf("%s is not accepted\n", result.Neighbor.SimulatedIP)
		return -1
	}
	if hasDuplicateLink(r.Links, result.Neighbor) {
		fmt.Printf("%s is already duplicated\n", result.Neighbor.SimulatedIP)
		return -1
	}
	slot := r.NextAvailablePort()
	if slot == -1 {
		fmt.Println("Router has 4 connections already established")
		return -1
	}
	result.Neighbor.State = LinkStateAttached
	result.Neighbor.AutoStart = false
	r.Links[slot] = &result.Neighbor
	fmt.Println("Accepted")
	return slot
}

func (r *Router) launchHandshake(link *Link, events chan HelloEvent, results chan HandshakeResult) {
	link.HandshakeInProgress = true
	fmt.Println("Starting handshake with", link.SimulatedIP)
	go startHandshake(r.config, *link, events, results, &r.stats)
}

// This helper runs synchronously in the owner loop, not in a network worker.
func handleHelloEvent(r *Router, event HelloEvent) {
	var targetState LinkState
	switch event.Message.Phase {
	case HelloPhaseStartInitial:
		targetState = LinkStateInit
	case HelloPhaseStartReply, HelloPhaseStartFinal:
		targetState = LinkStateTwoWay
	default:
		event.Done <- HelloDecision{}
		return
	}
	decision := HelloDecision{}
	for _, link := range r.Links {
		if link != nil && link.SimulatedIP == event.Message.Sender.SimulatedIP && link.ProcessIP == event.Message.Sender.ProcessIP && link.ProcessPort == event.Message.Sender.ProcessPort && link.AttachmentID == event.Message.AttachmentID {
			decision.PreviousState = link.State
			if event.Message.Phase == HelloPhaseStartInitial {
				if link.HandshakeInProgress || link.UpdateInProgress {
					break
				}
				link.HandshakeInProgress = true
				if link.State == LinkStateTwoWay {
					decision.Accepted = true
					break
				}
			}
			fmt.Printf("%s: %s -> %s\n", link.SimulatedIP, link.State, targetState)
			link.State = targetState
			decision.Accepted = true
			break
		}
	}
	event.Done <- decision
}

func printNeighbors(r *Router) {
	var neighbors []string
	for _, link := range r.Links {
		if link != nil && link.State == LinkStateTwoWay {
			neighbors = append(neighbors, link.SimulatedIP)
		}
	}
	if len(neighbors) > 0 {
		for _, neighbor := range neighbors {
			fmt.Println(neighbor)
		}
	} else {
		fmt.Println("Neighbours not found")
	}
}

// Pop the oldest waiting request and display only that request's prompt.
func activateNext(waiting []PendingAttach) (*PendingAttach, []PendingAttach) {
	if len(waiting) == 0 {
		return nil, waiting
	}
	next := waiting[0]
	waiting = waiting[1:]
	if time.Now().After(next.Deadline) {
		next.Answer <- false
		return activateNext(waiting)
	}
	fmt.Printf("%s wants to attach. Accept? (Y/N)\n", next.Request.Sender.SimulatedIP)
	return &next, waiting
}

// Completion releases the per-peer busy flag and rolls back a failed exchange.
func handleHandshakeResult(r *Router, result HandshakeResult) bool {
	succeeded := false
	for port, link := range r.Links {
		if link != nil && link.SimulatedIP == result.Neighbor.SimulatedIP && link.ProcessIP == result.Neighbor.ProcessIP && link.ProcessPort == result.Neighbor.ProcessPort && link.AttachmentID == result.Neighbor.AttachmentID {
			link.HandshakeInProgress = false
			if result.Err != nil {
				link.State = result.Neighbor.State
			} else if link.State == LinkStateTwoWay {
				r.advertiseLink(port)
				fmt.Println("Link established with", link.SimulatedIP)
				succeeded = true
			}
			break
		}
	}
	fmt.Printf("Handshake results from %s\n", result.Neighbor.SimulatedIP)
	if result.Err != nil {
		fmt.Println("Handshake failed:", result.Err)
	}
	if r.finishStartIfReady() {
		fmt.Println("START completed")
	}
	return succeeded
}
