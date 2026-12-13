package gateway

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/labile/proxy-gateway/internal/relay"
)

const testTimeout = 5 * time.Second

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

func startServer(t *testing.T, token string) (*Server, string) {
	t.Helper()
	s := &Server{ConnectAddr: freeAddr(t), AgentAddr: freeAddr(t), Token: token}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.ListenAndServe(ctx) }()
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
	waitListening(t, s.ConnectAddr)
	waitListening(t, s.AgentAddr)
	return s, s.ConnectAddr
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

func waitSession(t *testing.T, s *Server) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for s.session.Load() == nil {
		if time.Now().After(deadline) {
			t.Fatal("agent session was not registered")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type fakeAgent struct {
	session *yamux.Session
	headers chan string
}

func startAgent(t *testing.T, s *Server, token string, respond func(string) string) *fakeAgent {
	t.Helper()
	conn, err := net.Dial("tcp", s.AgentAddr)
	if err != nil {
		t.Fatal(err)
	}
	if err := relay.WriteLine(conn, token); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	session, err := yamux.Client(conn, nil)
	if err != nil {
		conn.Close()
		t.Fatal(err)
	}
	a := &fakeAgent{session: session, headers: make(chan string, 1)}
	t.Cleanup(func() {
		session.Close()
		conn.Close()
	})
	go func() {
		stream, err := session.AcceptStream()
		if err != nil {
			return
		}
		defer stream.Close()
		header, err := relay.ReadLine(stream, 4096)
		if err != nil {
			return
		}
		a.headers <- header
		if err := relay.WriteLine(stream, respond(header)); err != nil {
			return
		}
		io.Copy(io.Discard, stream)
	}()
	return a
}

func dialGateway(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(testTimeout))
	return conn
}

func readResponse(t *testing.T, conn net.Conn) int {
	t.Helper()
	line, err := relay.ReadLine(conn, 4096)
	if err != nil {
		t.Fatalf("reading status line: %v", err)
	}
	fields := strings.Fields(line)
	if len(fields) < 2 {
		t.Fatalf("malformed status line %q", line)
	}
	code, err := strconv.Atoi(fields[1])
	if err != nil {
		t.Fatalf("malformed status code in %q: %v", line, err)
	}
	for {
		header, err := relay.ReadLine(conn, 4096)
		if err != nil {
			t.Fatalf("reading headers: %v", err)
		}
		if header == "" {
			return code
		}
	}
}

func writeConnect(t *testing.T, conn net.Conn, authority string) {
	t.Helper()
	_, err := fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", authority, authority)
	if err != nil {
		t.Fatal(err)
	}
}

func TestConnectNoAgent(t *testing.T) {
	_, addr := startServer(t, "secret")
	conn := dialGateway(t, addr)
	writeConnect(t, conn, "example.com:443")
	if code := readResponse(t, conn); code != 503 {
		t.Fatalf("status = %d, want 503", code)
	}
}

func TestConnectNotConnectMethod(t *testing.T) {
	_, addr := startServer(t, "secret")
	conn := dialGateway(t, addr)
	if _, err := fmt.Fprintf(conn, "GET / HTTP/1.1\r\nHost: example.com\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if code := readResponse(t, conn); code != 405 {
		t.Fatalf("status = %d, want 405", code)
	}
}

func TestConnectDefaultPort(t *testing.T) {
	s, addr := startServer(t, "secret")
	a := startAgent(t, s, "secret", func(string) string { return relay.StatusOK })
	waitSession(t, s)

	conn := dialGateway(t, addr)
	writeConnect(t, conn, "example.com")
	if code := readResponse(t, conn); code != 200 {
		t.Fatalf("status = %d, want 200", code)
	}

	select {
	case header := <-a.headers:
		if header != "example.com:443" {
			t.Fatalf("agent received %q, want %q", header, "example.com:443")
		}
	case <-time.After(testTimeout):
		t.Fatal("agent did not receive the target header")
	}
}

func TestConnectAgentError(t *testing.T) {
	s, addr := startServer(t, "secret")
	startAgent(t, s, "secret", func(string) string { return relay.ErrPrefix + "refused" })
	waitSession(t, s)

	conn := dialGateway(t, addr)
	writeConnect(t, conn, "example.com:443")
	if code := readResponse(t, conn); code != 502 {
		t.Fatalf("status = %d, want 502", code)
	}
}

func TestConnectTokenRejected(t *testing.T) {
	s, addr := startServer(t, "secret")

	conn, err := net.Dial("tcp", s.AgentAddr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := relay.WriteLine(conn, "wrong"); err != nil {
		t.Fatal(err)
	}
	conn.SetReadDeadline(time.Now().Add(testTimeout))
	if n, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatalf("gateway sent %d bytes to a rejected agent, want close", n)
	}
	if s.session.Load() != nil {
		t.Fatal("agent registered with a wrong token")
	}

	client := dialGateway(t, addr)
	writeConnect(t, client, "example.com:443")
	if code := readResponse(t, client); code != 503 {
		t.Fatalf("status = %d, want 503", code)
	}
}
