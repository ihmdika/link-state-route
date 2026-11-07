package router

import (
	"fmt"
	"io"
	"net"
	"strconv"
)

// Run loads the router configuration, listens for peer TCP connections,
// and runs the interactive console until exit or quit.
func Run(configPath string, input io.Reader) error {
	cfg, err := loadConfig(configPath)
	if err != nil {
		return err
	}
	r := newRouter(cfg)

	fmt.Println("========================================")
	fmt.Printf("Process IP: %s\n", cfg.ProcessIP)
	fmt.Printf("Process Port: %d\n", cfg.ProcessPort)
	fmt.Printf("Simulated IP: %s\n", cfg.SimulatedIP)
	fmt.Println("========================================")

	addr := net.JoinHostPort(cfg.ProcessIP, strconv.Itoa(cfg.ProcessPort))
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen: %w", err)
	}
	defer listener.Close()

	attachRequests := make(chan PendingAttach)
	helloEvent := make(chan HelloEvent)
	attachResults := make(chan AttachResult)
	handshakeResults := make(chan HandshakeResult)
	lsaUpdates := make(chan LSAUpdate)
	appMessages := make(chan AppMessage)
	peerControls := make(chan PeerControlEvent)

	// Workers handle sockets; runConsole owns all mutable router state.
	go acceptConnections(listener, cfg, attachRequests, helloEvent, attachResults, handshakeResults, lsaUpdates, appMessages, peerControls, &r.stats)
	runConsole(r, input, attachRequests, helloEvent, attachResults, handshakeResults, lsaUpdates, appMessages, peerControls)
	return nil
}
