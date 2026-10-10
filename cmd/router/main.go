package main

import (
	"log"
	"os"

	"github.com/ihmdika/link-state-route/internal/router"
)

func main() {
	if len(os.Args) != 2 {
		log.Fatal("Usage: router <config file>")
	}
	if err := router.Run(os.Args[1], os.Stdin); err != nil {
		log.Fatal(err)
	}
}
