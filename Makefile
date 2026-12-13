.PHONY: test run-gateway run-agent aar

TOKEN ?= dev-token
CONNECT_ADDR ?= :8080
AGENT_ADDR ?= :9090
AGENT_ENDPOINT ?= localhost:9090

test:
	go test -race ./...

run-gateway:
	go run ./cmd/gateway -token $(TOKEN) -connect-addr $(CONNECT_ADDR) -agent-addr $(AGENT_ADDR)

run-agent:
	go run ./cmd/agent -token $(TOKEN) -endpoint $(AGENT_ENDPOINT)

# Требует локальный Android SDK/NDK (gomobile bind).
aar:
	gomobile bind -target=android -o agent.aar ./pkg/agent
