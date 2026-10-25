package router

import (
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"time"
)

const MessageTypeApp = "APP_MESSAGE"

type AppMessage struct {
	Type          string       `json:"type"`
	Sender        RouterConfig `json:"sender"`
	SourceIP      string       `json:"source_ip"`
	DestinationIP string       `json:"destination_ip"`
	Message       string       `json:"message"`
	HopsLeft      int          `json:"hops_left"` // Bounds forwarding if routers disagree about the topology.
}

func (r *Router) receiveAppMessage(message AppMessage) {
	if message.Type != MessageTypeApp || !r.canReceiveFrom(message.Sender) ||
		net.ParseIP(message.SourceIP) == nil || net.ParseIP(message.DestinationIP) == nil || message.HopsLeft < 0 {
		fmt.Println("Rejected APP_MESSAGE")
		return
	}
	r.routeAppMessage(message)
}

func (r *Router) routeAppMessage(message AppMessage) {
	if message.DestinationIP == r.config.SimulatedIP {
		fmt.Printf("Received message from %s;\nMessage: %s\n", message.SourceIP, message.Message)
		return
	}
	if message.HopsLeft == 0 {
		fmt.Println("Application message hop limit reached")
		return
	}
	path := r.shortestPath(message.DestinationIP)
	if len(path) < 2 {
		fmt.Println("Path not found")
		return
	}
	for _, link := range r.Links {
		if link != nil && link.State == LinkStateTwoWay && link.SimulatedIP == path[1] {
			if message.SourceIP == r.config.SimulatedIP {
				fmt.Printf("Sending message to %s\n", message.DestinationIP)
			} else {
				fmt.Printf("Forwarding message from %s to %s\n", message.SourceIP, message.DestinationIP)
			}
			fmt.Println("Next hop:", link.SimulatedIP)
			message.Sender = r.config
			message.HopsLeft--
			go sendAppMessage(*link, message, &r.stats)
			return
		}
	}
	fmt.Println("Next hop is not established:", path[1])
}

// shortcut: delivery has no acknowledgement; add one if confirmed delivery is required.
func sendAppMessage(neighbor Link, message AppMessage, stats *messageStats) {
	addr := net.JoinHostPort(neighbor.ProcessIP, strconv.Itoa(neighbor.ProcessPort))
	conn, err := net.DialTimeout("tcp", addr, NetworkTimeout)
	if err != nil {
		fmt.Printf("APP_MESSAGE to %s failed: %v\n", neighbor.SimulatedIP, err)
		return
	}
	defer conn.Close()
	if err = conn.SetWriteDeadline(time.Now().Add(NetworkTimeout)); err == nil {
		err = json.NewEncoder(conn).Encode(message)
	}
	if err != nil {
		fmt.Printf("APP_MESSAGE to %s failed: %v\n", neighbor.SimulatedIP, err)
	} else {
		stats.sent(MessageTypeApp)
	}
}
