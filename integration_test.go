package proxygateway_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/labile/proxy-gateway/internal/gateway"
	"github.com/labile/proxy-gateway/internal/relay"
	"github.com/labile/proxy-gateway/pkg/agent"
)

const (
	testToken   = "integration-token"
	testTimeout = 5 * time.Second
	helloBody   = "hello"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func startGateway(t *testing.T) *gateway.Server {
	t.Helper()
	srv := &gateway.Server{ConnectAddr: freeAddr(t), AgentAddr: freeAddr(t), Token: testToken}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("ListenAndServe: %v", err)
			}
		case <-time.After(testTimeout):
			t.Error("ListenAndServe did not return after cancel")
		}
	})
	waitListening(t, srv.ConnectAddr)
	waitListening(t, srv.AgentAddr)
	return srv
}

func waitListening(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			conn.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("not listening on %s: %v", addr, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func startAgent(t *testing.T, srv *gateway.Server) *agent.Agent {
	t.Helper()
	a := agent.New()
	if err := a.Start(testToken, srv.AgentAddr); err != nil {
		t.Fatalf("agent.Start: %v", err)
	}
	t.Cleanup(a.Stop)
	return a
}

func waitAgent(t *testing.T, connectAddr string) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for {
		code, err := probeAgent(connectAddr)
		if err == nil && code != http.StatusServiceUnavailable {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("agent was not registered: code=%d err=%v", code, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// probeAgent connects through the gateway to a closed local port, which a
// registered agent answers with 502 while an unregistered gateway answers 503.
func probeAgent(connectAddr string) (int, error) {
	conn, err := net.DialTimeout("tcp", connectAddr, 100*time.Millisecond)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(testTimeout))
	if _, err := fmt.Fprintf(conn, "CONNECT 127.0.0.1:1 HTTP/1.1\r\nHost: 127.0.0.1:1\r\n\r\n"); err != nil {
		return 0, err
	}
	return readConnectStatus(conn)
}

func readConnectStatus(conn net.Conn) (int, error) {
	line, err := relay.ReadLine(conn, 4096)
	if err != nil {
		return 0, err
	}
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return 0, fmt.Errorf("malformed status line %q", line)
	}
	code, err := strconv.Atoi(fields[1])
	if err != nil {
		return 0, fmt.Errorf("malformed status code in %q: %w", line, err)
	}
	for {
		header, err := relay.ReadLine(conn, 4096)
		if err != nil {
			return 0, err
		}
		if header == "" {
			return code, nil
		}
	}
}

func helloServer(t *testing.T) *httptest.Server {
	t.Helper()
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, helloBody)
	}))
	t.Cleanup(ts.Close)
	return ts
}

func e2eTransport(t *testing.T, connectAddr string) *http.Transport {
	t.Helper()
	proxyURL, err := url.Parse("http://" + connectAddr)
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{
		Proxy:           http.ProxyURL(proxyURL),
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}
	t.Cleanup(transport.CloseIdleConnections)
	return transport
}

func tryFetch(client *http.Client, url string) (string, error) {
	resp, err := client.Get(url)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("status = %d", resp.StatusCode)
	}
	return string(body), nil
}

func fetchBody(t *testing.T, client *http.Client, url string) string {
	t.Helper()
	body, err := tryFetch(client, url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return body
}

func TestEndToEndHTTPS(t *testing.T) {
	srv := startGateway(t)
	target := helloServer(t)
	startAgent(t, srv)
	waitAgent(t, srv.ConnectAddr)

	client := &http.Client{Transport: e2eTransport(t, srv.ConnectAddr), Timeout: testTimeout}
	if body := fetchBody(t, client, target.URL); body != helloBody {
		t.Fatalf("body = %q, want %q", body, helloBody)
	}
}

func TestAgentReconnect(t *testing.T) {
	srv := startGateway(t)
	target := helloServer(t)
	transport := e2eTransport(t, srv.ConnectAddr)
	client := &http.Client{Transport: transport, Timeout: testTimeout}

	first := startAgent(t, srv)
	waitAgent(t, srv.ConnectAddr)
	if body := fetchBody(t, client, target.URL); body != helloBody {
		t.Fatalf("first agent body = %q, want %q", body, helloBody)
	}

	startAgent(t, srv)
	first.Stop()

	deadline := time.Now().Add(testTimeout)
	for {
		transport.CloseIdleConnections()
		if body, err := tryFetch(client, target.URL); err == nil && body == helloBody {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("replacement agent did not take over the tunnel")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestTunnelSurvivesHandshakeDeadline(t *testing.T) {
	const (
		bytesTotal = 32
		byteDelay  = 500 * time.Millisecond
	)

	targetLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { targetLn.Close() })
	go func() {
		conn, err := targetLn.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		for i := range bytesTotal {
			if _, err := conn.Write([]byte{byte(i)}); err != nil {
				return
			}
			time.Sleep(byteDelay)
		}
	}()

	srv := startGateway(t)
	startAgent(t, srv)
	waitAgent(t, srv.ConnectAddr)

	conn, err := net.Dial("tcp", srv.ConnectAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * bytesTotal * byteDelay))
	targetAddr := targetLn.Addr().String()
	if _, err := fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", targetAddr, targetAddr); err != nil {
		t.Fatal(err)
	}
	if code, err := readConnectStatus(conn); err != nil || code != http.StatusOK {
		t.Fatalf("CONNECT status: code=%d err=%v", code, err)
	}

	data, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("reading tunnel: %v", err)
	}
	if len(data) != bytesTotal {
		t.Fatalf("read %d bytes, want %d", len(data), bytesTotal)
	}
	for i, b := range data {
		if b != byte(i) {
			t.Fatalf("byte %d = %d, want %d", i, b, i)
		}
	}
}
