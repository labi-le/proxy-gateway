package agent

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/labile/proxy-gateway/internal/relay"
)

const testTimeout = 5 * time.Second

type gatewayResult struct {
	session *yamux.Session
	err     error
}

func fakeGateway(t *testing.T, token string) (string, <-chan gatewayResult) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })

	ch := make(chan gatewayResult, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			ch <- gatewayResult{err: err}
			return
		}
		got, err := relay.ReadLine(conn, 4096)
		if err != nil {
			conn.Close()
			ch <- gatewayResult{err: err}
			return
		}
		if got != token {
			conn.Close()
			ch <- gatewayResult{err: fmt.Errorf("token = %q, want %q", got, token)}
			return
		}
		session, err := yamux.Server(conn, nil)
		if err != nil {
			conn.Close()
		}
		ch <- gatewayResult{session: session, err: err}
	}()
	return ln.Addr().String(), ch
}

func waitSession(t *testing.T, ch <-chan gatewayResult) *yamux.Session {
	t.Helper()
	select {
	case r := <-ch:
		if r.err != nil {
			t.Fatalf("fake gateway: %v", r.err)
		}
		t.Cleanup(func() { r.session.Close() })
		return r.session
	case <-time.After(testTimeout):
		t.Fatal("fake gateway did not accept the agent")
		return nil
	}
}

func echoServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				io.Copy(conn, conn)
			}()
		}
	}()
	return ln.Addr().String()
}

func slowServer(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })

	releaseCh := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(releaseCh) }) }
	t.Cleanup(release)

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				<-releaseCh
			}()
		}
	}()
	return ln.Addr().String(), release
}

func closedPort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

func openStream(t *testing.T, session *yamux.Session) *yamux.Stream {
	t.Helper()
	stream, err := session.OpenStream()
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	t.Cleanup(func() { stream.Close() })
	if err := stream.SetDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	return stream
}

func readStatus(t *testing.T, stream *yamux.Stream) string {
	t.Helper()
	line, err := relay.ReadLine(stream, 4096)
	if err != nil {
		t.Fatalf("read status: %v", err)
	}
	return line
}

func TestAgentProxiesToTarget(t *testing.T) {
	echo := echoServer(t)
	endpoint, sessions := fakeGateway(t, "tok")

	a := New()
	if err := a.Start("tok", endpoint); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer a.Stop()
	gateway := waitSession(t, sessions)

	stream := openStream(t, gateway)
	if err := relay.WriteLine(stream, echo); err != nil {
		t.Fatalf("write target: %v", err)
	}
	if status := readStatus(t, stream); status != relay.StatusOK {
		t.Fatalf("status = %q, want %q", status, relay.StatusOK)
	}
	if err := stream.SetDeadline(time.Time{}); err != nil {
		t.Fatalf("clear deadline: %v", err)
	}

	payload := []byte("ping through the tunnel")
	if _, err := stream.Write(payload); err != nil {
		t.Fatalf("write payload: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, got); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echo = %q, want %q", got, payload)
	}
}

func TestAgentStreamLimit(t *testing.T) {
	slow, release := slowServer(t)
	endpoint, sessions := fakeGateway(t, "tok")

	a := New()
	a.maxStreams = 1
	if err := a.Start("tok", endpoint); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer a.Stop()
	gateway := waitSession(t, sessions)

	first := openStream(t, gateway)
	if err := relay.WriteLine(first, slow); err != nil {
		t.Fatalf("write target: %v", err)
	}
	if status := readStatus(t, first); status != relay.StatusOK {
		t.Fatalf("first status = %q, want %q", status, relay.StatusOK)
	}

	second := openStream(t, gateway)
	if err := relay.WriteLine(second, slow); err != nil {
		t.Fatalf("write second target: %v", err)
	}
	want := relay.ErrPrefix + "limit"
	if status := readStatus(t, second); status != want {
		t.Fatalf("second status = %q, want %q", status, want)
	}

	release()
}

func TestAgentBadTarget(t *testing.T) {
	target := closedPort(t)
	endpoint, sessions := fakeGateway(t, "tok")

	a := New()
	if err := a.Start("tok", endpoint); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer a.Stop()
	gateway := waitSession(t, sessions)

	stream := openStream(t, gateway)
	if err := relay.WriteLine(stream, target); err != nil {
		t.Fatalf("write target: %v", err)
	}
	status := readStatus(t, stream)
	if !strings.HasPrefix(status, relay.ErrPrefix) || len(status) == len(relay.ErrPrefix) {
		t.Fatalf("status = %q, want %q<reason>", status, relay.ErrPrefix)
	}

	if _, err := stream.Read(make([]byte, 1)); err == nil {
		t.Fatal("stream is still open after a failed dial")
	}
}

func TestAgentStopWhileTargetSilent(t *testing.T) {
	silent, release := slowServer(t)
	endpoint, sessions := fakeGateway(t, "tok")

	a := New()
	if err := a.Start("tok", endpoint); err != nil {
		t.Fatalf("Start: %v", err)
	}
	gateway := waitSession(t, sessions)

	stream := openStream(t, gateway)
	if err := relay.WriteLine(stream, silent); err != nil {
		t.Fatalf("write target: %v", err)
	}
	if status := readStatus(t, stream); status != relay.StatusOK {
		t.Fatalf("status = %q, want %q", status, relay.StatusOK)
	}

	stopped := make(chan struct{})
	go func() {
		a.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(testTimeout):
		t.Fatal("Stop blocked on a silent target")
	}

	release()
}

func TestAgentStopIdempotent(t *testing.T) {
	endpoint, sessions := fakeGateway(t, "tok")

	a := New()
	if err := a.Start("tok", endpoint); err != nil {
		t.Fatalf("Start: %v", err)
	}
	gateway := waitSession(t, sessions)

	a.Stop()
	a.Stop()

	select {
	case <-a.serveDone:
	case <-time.After(testTimeout):
		t.Fatal("accept loop is still running after Stop")
	}

	select {
	case <-gateway.CloseChan():
	case <-time.After(testTimeout):
		t.Fatal("gateway session is still open after Stop")
	}

	if _, err := gateway.OpenStream(); err == nil {
		t.Fatal("gateway opened a stream on a stopped agent")
	}
}
