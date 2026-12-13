# proxy-gateway

Reverse L4 proxy: a public gateway accepts `HTTP CONNECT` and tunnels raw TCP
through one multiplexed connection to an agent that dials the target.

```
curl ──CONNECT──► gateway :8080 ──yamux──► agent :9090 ──► host:port
```

## Run

With Go 1.23+:

```sh
go run ./cmd/gateway -token dev-token   # terminal 1
go run ./cmd/agent -token dev-token -endpoint localhost:9090   # terminal 2
curl -x http://localhost:8080 https://example.com -s -o /dev/null -w '%{http_code}\n'  # 200
```

Or via nix (`make run-gateway` / `make run-agent` wrap the same binaries):

```sh
nix-shell
make run-gateway   # terminal 1
make run-agent     # terminal 2
curl -x http://localhost:8080 https://example.com -s -o /dev/null -w '%{http_code}\n'  # 200
```

Both binaries share the `-token` value (Makefile default: `dev-token`).

The agent SDK is gomobile-compatible; `make aar` runs
`gomobile bind -target=android` for `pkg/agent` (needs a local Android SDK/NDK).

## Decisions

- yamux: maintained, with per-stream flow control and keepalive out of the
  box; a custom muxer is not worth it here.
- `agent.Start()` dials and sends the token synchronously (up to ~10s on a
  dead endpoint), then serves streams in the background. Call it off the UI
  thread; the returned agent never blocks it afterwards.
- One-shot `Agent`: after `Stop()` an instance cannot be reused. To reconnect,
  call `Stop()` on the old agent, discard it, and `Start()` a fresh
  `agent.New()`.

## Android production risks

1. Doze and background limits kill long-lived TCP sockets: run the agent in a
   foreground service and rely on yamux keepalive.
2. Network changes and NAT rebinding (Wi-Fi ↔ cellular, carrier-grade NAT)
   break the tunnel. The host app must detect connectivity loss and reconnect
   with exponential backoff (new `agent.New()` + `Start()`, see above); the
   SDK does not yet expose a session-state callback to observe the loss.
3. No TLS between agent and gateway: the shared token can be sniffed and
   replayed. Use mTLS or WireGuard for the agent link.
