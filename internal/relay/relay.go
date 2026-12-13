package relay

import (
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const StatusOK = "OK"

const ErrPrefix = "ERR "

var ErrLineTooLong = errors.New("relay: line too long")

// ReadLine reads up to '\n' one byte at a time and trims a trailing '\r'.
// Bytes after the newline stay unread in r, so the stream can be handed to
// io.Copy without buffered loss.
func ReadLine(r io.Reader, maxLen int) (string, error) {
	buf := make([]byte, 0, 64)
	var b [1]byte
	for {
		n, err := r.Read(b[:])
		if n == 1 {
			if b[0] == '\n' {
				return strings.TrimSuffix(string(buf), "\r"), nil
			}
			if len(buf) >= maxLen {
				return "", ErrLineTooLong
			}
			buf = append(buf, b[0])
		}
		if err != nil {
			if errors.Is(err, io.EOF) && len(buf) > 0 {
				return "", io.ErrUnexpectedEOF
			}
			return "", err
		}
		if n == 0 {
			return "", io.ErrNoProgress
		}
	}
}

func WriteLine(w io.Writer, s string) error {
	buf := make([]byte, len(s)+1)
	copy(buf, s)
	buf[len(s)] = '\n'
	for len(buf) > 0 {
		n, err := w.Write(buf)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		buf = buf[n:]
	}
	return nil
}

// Proxy copies in both directions until each direction ends or neither moves
// data for idle; it closes both connections on return. Read activity is
// tracked per pair, so a silent side does not time out an active transfer.
func Proxy(a, b net.Conn, idle time.Duration) {
	var last atomic.Int64
	last.Store(time.Now().UnixNano())

	done := make(chan struct{})
	defer close(done)
	defer a.Close()
	defer b.Close()

	if idle > 0 {
		interval := idle / 2
		if interval <= 0 {
			interval = time.Millisecond
		}
		go func() {
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-done:
					return
				case now := <-ticker.C:
					if now.UnixNano()-last.Load() > int64(idle) {
						a.Close()
						b.Close()
						return
					}
				}
			}
		}()
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		io.Copy(a, activityReader{b, &last})
		closeWrite(a)
	}()
	go func() {
		defer wg.Done()
		io.Copy(b, activityReader{a, &last})
		closeWrite(b)
	}()
	wg.Wait()
}

type activityReader struct {
	r    io.Reader
	last *atomic.Int64
}

func (r activityReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.last.Store(time.Now().UnixNano())
	}
	return n, err
}

func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		cw.CloseWrite()
		return
	}
	c.Close()
}
