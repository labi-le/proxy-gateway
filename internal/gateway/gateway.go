package gateway

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/labile/proxy-gateway/internal/relay"
)

const (
	maxLineLen             = 4096
	agentHandshakeTimeout  = 10 * time.Second
	streamHandshakeTimeout = 15 * time.Second
	idleTimeout            = 90 * time.Second
	shutdownTimeout        = 5 * time.Second
)

var establishedResponse = []byte("HTTP/1.1 200 Connection Established\r\n\r\n")

// Server listens for CONNECT clients and for the single active agent.
type Server struct {
	ConnectAddr string
	AgentAddr   string
	Token       string

	session atomic.Pointer[yamux.Session]
	closing atomic.Bool
}

func (s *Server) ListenAndServe(ctx context.Context) error {
	agentLn, err := net.Listen("tcp", s.AgentAddr)
	if err != nil {
		return err
	}
	connectLn, err := net.Listen("tcp", s.ConnectAddr)
	if err != nil {
		agentLn.Close()
		return err
	}

	httpSrv := &http.Server{Handler: http.HandlerFunc(s.handleConnect)}
	errCh := make(chan error, 2)

	go func() {
		errCh <- httpSrv.Serve(connectLn)
	}()
	go func() {
		errCh <- s.serveAgents(agentLn)
	}()

	var serveErr error
	select {
	case <-ctx.Done():
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			serveErr = err
		}
	}

	s.closing.Store(true)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	httpSrv.Shutdown(shutdownCtx)
	connectLn.Close()
	agentLn.Close()
	if session := s.session.Swap(nil); session != nil {
		session.Close()
	}
	return serveErr
}

func (s *Server) serveAgents(ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go s.serveAgent(conn)
	}
}

func (s *Server) serveAgent(conn net.Conn) {
	if err := conn.SetDeadline(time.Now().Add(agentHandshakeTimeout)); err != nil {
		conn.Close()
		return
	}
	token, err := relay.ReadLine(conn, maxLineLen)
	if err != nil || token != s.Token {
		conn.Close()
		return
	}
	// A lingering handshake deadline would kill the session once it is up.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		conn.Close()
		return
	}

	session, err := yamux.Server(conn, nil)
	if err != nil {
		conn.Close()
		return
	}
	if old := s.session.Swap(session); old != nil {
		old.Close()
	}
	if s.closing.Load() && s.session.CompareAndSwap(session, nil) {
		session.Close()
	}
}

func (s *Server) handleConnect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodConnect {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	host := r.Host
	if _, _, err := net.SplitHostPort(host); err != nil {
		host += ":443"
	}

	session := s.session.Load()
	if session == nil {
		http.Error(w, "no agent", http.StatusServiceUnavailable)
		return
	}
	stream, err := session.OpenStream()
	if err != nil {
		http.Error(w, "cannot open stream", http.StatusServiceUnavailable)
		return
	}

	// 15s covers the agent's 10s dial so a slow dial still reports ERR here.
	if err := stream.SetDeadline(time.Now().Add(streamHandshakeTimeout)); err != nil {
		stream.Close()
		http.Error(w, "stream deadline", http.StatusServiceUnavailable)
		return
	}
	if err := relay.WriteLine(stream, host); err != nil {
		stream.Close()
		http.Error(w, "stream handshake failed", http.StatusBadGateway)
		return
	}
	status, err := relay.ReadLine(stream, maxLineLen)
	if err != nil || status != relay.StatusOK {
		stream.Close()
		http.Error(w, "agent refused", http.StatusBadGateway)
		return
	}
	// A lingering handshake deadline would kill the tunnel after 15s.
	if err := stream.SetDeadline(time.Time{}); err != nil {
		stream.Close()
		http.Error(w, "stream deadline", http.StatusBadGateway)
		return
	}

	hijacker, ok := w.(http.Hijacker)
	if !ok {
		stream.Close()
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return
	}
	clientConn, brw, err := hijacker.Hijack()
	if err != nil {
		stream.Close()
		return
	}
	if _, err := clientConn.Write(establishedResponse); err != nil {
		clientConn.Close()
		stream.Close()
		return
	}
	if n := brw.Reader.Buffered(); n > 0 {
		if _, err := io.CopyN(stream, brw.Reader, int64(n)); err != nil {
			clientConn.Close()
			stream.Close()
			return
		}
	}
	relay.Proxy(clientConn, stream, idleTimeout)
}
