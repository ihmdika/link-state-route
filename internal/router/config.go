package router

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
)

// Process IP and port identify the real TCP endpoint. Simulated IP identifies
// the router inside simulated network.
type RouterConfig struct {
	ProcessIP   string `json:"process_ip"`
	ProcessPort int    `json:"process_port"`
	SimulatedIP string `json:"simulated_ip"`
}

func loadConfig(path string) (RouterConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return RouterConfig{}, fmt.Errorf("Failed to read file: %w", err)
	}
	var cfg RouterConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return RouterConfig{}, fmt.Errorf("Failed to parse json: %w", err)
	}
	if net.ParseIP(cfg.ProcessIP) == nil || net.ParseIP(cfg.SimulatedIP) == nil || cfg.ProcessPort < 1 || cfg.ProcessPort > 65535 {
		return RouterConfig{}, fmt.Errorf("invalid router config: use valid IP addresses and a process port from 1 to 65535")
	}
	return cfg, nil
}
