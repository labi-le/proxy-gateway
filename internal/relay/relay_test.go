package relay

import (
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestReadLine(t *testing.T) {
	r := strings.NewReader("host:443\r\nrest")
	got, err := ReadLine(r, 4096)
	if err != nil {
		t.Fatalf("ReadLine: %v", err)
	}
	if got != "host:443" {
		t.Fatalf("ReadLine = %q, want %q", got, "host:443")
	}
	rest, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read rest: %v", err)
	}
	if string(rest) != "rest" {
		t.Fatalf("rest = %q, want %q", rest, "rest")
	}
}

func TestReadLineTooLong(t *testing.T) {
	const maxLen = 8
	r := strings.NewReader(strings.Repeat("a", maxLen+1))
	if _, err := ReadLine(r, maxLen); err == nil {
		t.Fatal("ReadLine accepted an overlong line")
	}
}

func tcpPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	type accepted struct {
		conn *net.TCPConn
		err  error
	}
	ch := make(chan accepted, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			ch <- accepted{err: err}
			return
		}
		ch <- accepted{conn: c.(*net.TCPConn)}
	}()

	d, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	a := <-ch
	if a.err != nil {
		t.Fatalf("accept: %v", a.err)
	}
	return a.conn, d.(*net.TCPConn)
}

func TestProxyHalfClose(t *testing.T) {
	a, aPeer := tcpPair(t)
	b, bPeer := tcpPair(t)

	proxyDone := make(chan struct{})
	go func() {
		Proxy(a, b, 5*time.Second)
		close(proxyDone)
	}()

	const outbound = "outbound payload"
	if _, err := aPeer.Write([]byte(outbound)); err != nil {
		t.Fatalf("write aPeer: %v", err)
	}
	if err := aPeer.CloseWrite(); err != nil {
		t.Fatalf("aPeer.CloseWrite: %v", err)
	}

	got := make([]byte, len(outbound))
	if _, err := io.ReadFull(bPeer, got); err != nil {
		t.Fatalf("read bPeer: %v", err)
	}
	if string(got) != outbound {
		t.Fatalf("bPeer got %q, want %q", got, outbound)
	}

	if err := bPeer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("bPeer.SetReadDeadline: %v", err)
	}
	if _, err := bPeer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("bPeer.Read after half-close = %v, want io.EOF", err)
	}

	const inbound = "inbound reply"
	if _, err := bPeer.Write([]byte(inbound)); err != nil {
		t.Fatalf("write bPeer after half-close: %v", err)
	}
	back := make([]byte, len(inbound))
	if err := aPeer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("aPeer.SetReadDeadline: %v", err)
	}
	if _, err := io.ReadFull(aPeer, back); err != nil {
		t.Fatalf("read aPeer: %v", err)
	}
	if string(back) != inbound {
		t.Fatalf("aPeer got %q, want %q", back, inbound)
	}

	if err := bPeer.CloseWrite(); err != nil {
		t.Fatalf("bPeer.CloseWrite: %v", err)
	}
	select {
	case <-proxyDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Proxy did not return after both directions closed")
	}
}

func TestProxyIdleTimeout(t *testing.T) {
	a, aPeer := tcpPair(t)
	b, bPeer := tcpPair(t)
	defer aPeer.Close()
	defer bPeer.Close()

	proxyDone := make(chan struct{})
	go func() {
		Proxy(a, b, 100*time.Millisecond)
		close(proxyDone)
	}()

	select {
	case <-proxyDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Proxy did not return within 2s of idle")
	}

	for name, c := range map[string]*net.TCPConn{"a": a, "b": b} {
		if _, err := c.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("%s.Write after Proxy returned = %v, want net.ErrClosed", name, err)
		}
	}
}

func TestProxyOneWayTrafficKeepsAlive(t *testing.T) {
	a, aPeer := tcpPair(t)
	b, bPeer := tcpPair(t)
	defer aPeer.Close()
	defer bPeer.Close()

	proxyDone := make(chan struct{})
	go func() {
		Proxy(a, b, 150*time.Millisecond)
		close(proxyDone)
	}()

	drained := make(chan struct{})
	go func() {
		io.Copy(io.Discard, aPeer)
		close(drained)
	}()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if _, err := bPeer.Write([]byte("tick")); err != nil {
			t.Fatalf("write bPeer: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	select {
	case <-proxyDone:
		t.Fatal("Proxy exited despite one-way traffic")
	default:
	}

	aPeer.Close()
	bPeer.Close()
	select {
	case <-proxyDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Proxy did not return after both peers closed")
	}
	<-drained
}
