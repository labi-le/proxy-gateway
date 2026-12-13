package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/labile/proxy-gateway/pkg/agent"
)

func main() {
	token := flag.String("token", "", "shared agent authentication token (required)")
	endpoint := flag.String("endpoint", "", "gateway agent address, host:port (required)")
	flag.Parse()

	if *token == "" || *endpoint == "" {
		log.Fatal("agent: -token and -endpoint are required")
	}

	a := agent.New()
	if err := a.Start(*token, *endpoint); err != nil {
		log.Fatal(err)
	}
	log.Printf("agent: started, endpoint %s", *endpoint)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	a.Stop()
}
