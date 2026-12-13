package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"

	"github.com/labile/proxy-gateway/internal/gateway"
)

func main() {
	connectAddr := flag.String("connect-addr", ":8080", "address for CONNECT clients")
	agentAddr := flag.String("agent-addr", ":9090", "address for agent connections")
	token := flag.String("token", "", "shared agent authentication token (required)")
	flag.Parse()

	if *token == "" {
		log.Fatal("gateway: -token is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv := &gateway.Server{
		ConnectAddr: *connectAddr,
		AgentAddr:   *agentAddr,
		Token:       *token,
	}
	if err := srv.ListenAndServe(ctx); err != nil {
		log.Fatal(err)
	}
}
