.PHONY: test run-gateway run-agent aar

test:
	go test -race ./...

run-gateway:
	go run ./cmd/gateway

run-agent:
	go run ./cmd/agent

# Требует локальный Android SDK/NDK (gomobile bind).
aar:
	gomobile bind -target=android -o agent.aar ./pkg/agent
