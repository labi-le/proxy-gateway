package agent

import (
	"errors"
	"net"
	"sync"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/labile/proxy-gateway/internal/relay"
)

const (
	defaultMaxStreams = 256
	maxLineLen        = 4096
	dialTimeout       = 10 * time.Second
	handshakeTimeout  = 10 * time.Second
	writeTimeout      = 10 * time.Second
	idleTimeout       = 90 * time.Second
)

// Agent is the gomobile-facing SDK. All state stays unexported so the bind
// layer only sees string arguments and errors.
type Agent struct {
	maxStreams int

	mu        sync.Mutex
	started   bool
	starting  bool
	stopped   bool
	session   *yamux.Session
	sem       chan struct{}
	wg        sync.WaitGroup
	done      chan struct{}
	serveDone chan struct{}
}

func New() *Agent {
	return &Agent{
		maxStreams: defaultMaxStreams,
		done:       make(chan struct{}),
	}
}

func (a *Agent) Start(token, endpoint string) error {
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		return errors.New("agent: stopped")
	}
	if a.started || a.starting {
		a.mu.Unlock()
		return errors.New("agent: already started")
	}
	a.starting = true
	a.mu.Unlock()

	defer func() {
		a.mu.Lock()
		a.starting = false
		a.mu.Unlock()
	}()

	conn, err := net.DialTimeout("tcp", endpoint, dialTimeout)
	if err != nil {
		return err
	}

	if err := conn.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		conn.Close()
		return err
	}
	if err := relay.WriteLine(conn, token); err != nil {
		conn.Close()
		return err
	}
	// A lingering handshake deadline would kill the tunnel once it is up.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		conn.Close()
		return err
	}

	session, err := yamux.Client(conn, nil)
	if err != nil {
		conn.Close()
		return err
	}

	a.mu.Lock()
	if a.started || a.stopped {
		stopped := a.stopped
		a.mu.Unlock()
		session.Close()
		if stopped {
			return errors.New("agent: stopped")
		}
		return errors.New("agent: already started")
	}
	a.started = true
	a.starting = false
	a.session = session
	a.sem = make(chan struct{}, a.maxStreams)
	a.serveDone = make(chan struct{})
	a.wg.Add(1)
	a.mu.Unlock()

	go func() {
		defer a.wg.Done()
		defer close(a.serveDone)
		a.acceptLoop(session)
	}()
	return nil
}

func (a *Agent) Stop() {
	a.mu.Lock()
	if a.stopped {
		a.mu.Unlock()
		a.wg.Wait()
		return
	}
	a.stopped = true
	close(a.done)
	session := a.session
	a.mu.Unlock()

	if session != nil {
		session.Close()
	}
	a.wg.Wait()
}

func (a *Agent) acceptLoop(session *yamux.Session) {
	for {
		stream, err := session.AcceptStream()
		if err != nil {
			return
		}
		a.wg.Add(1)
		go a.handleStream(stream)
	}
}

func (a *Agent) handleStream(stream *yamux.Stream) {
	defer a.wg.Done()
	defer stream.Close()

	if err := stream.SetDeadline(time.Now().Add(handshakeTimeout)); err != nil {
		return
	}
	target, err := relay.ReadLine(stream, maxLineLen)
	if err != nil {
		return
	}
	// The header read deadline must not cover the dial or the status write.
	if err := stream.SetDeadline(time.Time{}); err != nil {
		return
	}

	sem := a.sem
	select {
	case sem <- struct{}{}:
	default:
		writeStatus(stream, relay.ErrPrefix+"limit")
		return
	}
	defer func() { <-sem }()

	conn, err := net.DialTimeout("tcp", target, dialTimeout)
	if err != nil {
		writeStatus(stream, relay.ErrPrefix+err.Error())
		return
	}
	defer conn.Close()

	proxyDone := make(chan struct{})
	defer close(proxyDone)
	go func() {
		select {
		case <-a.done:
			conn.Close()
		case <-proxyDone:
		}
	}()

	if err := writeStatus(stream, relay.StatusOK); err != nil {
		return
	}
	// A lingering write deadline would terminate the proxied stream.
	if err := stream.SetDeadline(time.Time{}); err != nil {
		return
	}

	relay.Proxy(stream, conn, idleTimeout)
}

func writeStatus(stream *yamux.Stream, status string) error {
	if err := stream.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		return err
	}
	return relay.WriteLine(stream, status)
}
