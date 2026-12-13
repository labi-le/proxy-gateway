# proxy-gateway

Reverse L4 proxy: a public gateway accepts `HTTP CONNECT` and tunnels raw TCP
through one multiplexed connection to an agent that dials the target.

```
curl ──CONNECT──► gateway :8080 ──yamux──► agent :9090 ──► host:port
```

## Run

```sh
nix-shell
make run-gateway   # terminal 1
make run-agent     # terminal 2
curl -x http://localhost:8080 https://example.com -s -o /dev/null -w '%{http_code}\n'  # 200
```

Both binaries share the `-token` value (Makefile default: `dev-token`).

## Decisions

- **yamux** — mature and actively maintained, with per-stream flow control and
  keepalive out of the box; a custom muxer is not worth it here.
- **Asynchronous `Start()`** — `agent.Start()` dials, authenticates and returns
  once the session is up; streams are served in the background, so a mobile
  host never blocks its UI thread while the agent runs.

## Android production risks

1. **Doze / background limits** kill long-lived TCP sockets — run the agent in
   a foreground service and rely on yamux keepalive.
2. **Network changes and NAT rebinding** (Wi-Fi ↔ cellular, carrier-grade NAT)
   break the tunnel — the host app must reconnect with exponential backoff,
   calling `Start()`/`Stop()` again.
3. **No TLS between agent and gateway** — the shared token can be sniffed and
   replayed — use mTLS or WireGuard for the agent link.
