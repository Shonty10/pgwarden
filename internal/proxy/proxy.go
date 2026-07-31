// Package proxy implements a transparent L4 TCP proxy. It forwards raw
// bytes between a client and whatever address is currently set as the
// target, so it works without parsing the protocol, as long as the client
// speaks first — true of Postgres's wire protocol (SSLRequest or
// StartupMessage), which is what this proxy targets. The target can be
// swapped at runtime, which is what lets failover redirect connections
// without restarting the listener.
package proxy

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type Proxy struct {
	listenAddr string
	target     atomic.Value // string

	// connectGrace bounds how long a new connection attempt keeps retrying
	// the current target before giving up. It's what lets a client that
	// dials in during a failover window get connected to the newly
	// promoted primary instead of being refused outright.
	connectGrace  time.Duration
	dialTimeout   time.Duration
	retryInterval time.Duration

	listener net.Listener

	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

type Option func(*Proxy)

func WithConnectGrace(d time.Duration) Option  { return func(p *Proxy) { p.connectGrace = d } }
func WithDialTimeout(d time.Duration) Option   { return func(p *Proxy) { p.dialTimeout = d } }
func WithRetryInterval(d time.Duration) Option { return func(p *Proxy) { p.retryInterval = d } }

func New(listenAddr, initialTarget string, opts ...Option) *Proxy {
	p := &Proxy{
		listenAddr:   listenAddr,
		conns:        make(map[net.Conn]struct{}),
		connectGrace: 10 * time.Second,
		// A dying backend can accept the TCP connection and go silent
		// without an immediate RST, so a single attempt shouldn't be
		// allowed to eat much of connectGrace — keep it short and lean on
		// retries to converge on a live target quickly.
		dialTimeout:   750 * time.Millisecond,
		retryInterval: 100 * time.Millisecond,
	}
	p.target.Store(initialTarget)
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// SetTarget changes where new connections are routed. Connections already
// in flight keep talking to whatever target they dialed.
func (p *Proxy) SetTarget(addr string) {
	p.target.Store(addr)
}

func (p *Proxy) Target() string {
	return p.target.Load().(string)
}

// ActiveConns returns the number of client connections currently proxied.
func (p *Proxy) ActiveConns() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}

// Listen opens the listening socket. Call Addr() after this returns to
// discover the bound address (useful when listenAddr uses port 0).
func (p *Proxy) Listen() error {
	ln, err := net.Listen("tcp", p.listenAddr)
	if err != nil {
		return err
	}
	p.listener = ln
	return nil
}

func (p *Proxy) Addr() net.Addr {
	return p.listener.Addr()
}

// Serve accepts connections until ctx is cancelled. Listen must be called
// first.
func (p *Proxy) Serve(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		p.listener.Close()
	}()

	for {
		conn, err := p.listener.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				log.Printf("proxy: accept error: %v", err)
				continue
			}
		}
		go p.handle(conn)
	}
}

// ListenAndServe is a convenience wrapper for production use.
func (p *Proxy) ListenAndServe(ctx context.Context) error {
	if err := p.Listen(); err != nil {
		return err
	}
	return p.Serve(ctx)
}

func (p *Proxy) handle(client net.Conn) {
	p.track(client)
	defer p.untrack(client)
	defer client.Close()

	upstream, err := p.connectUpstream(client)
	if err != nil {
		log.Printf("proxy: %v", err)
		return
	}
	defer upstream.Close()

	var wg sync.WaitGroup
	wg.Add(2)
	go pipe(&wg, upstream, client)
	go pipe(&wg, client, upstream)
	wg.Wait()
}

// connectUpstream reads the client's first message and dials the current
// target, retrying against whatever Target() returns until some backend
// actually answers or connectGrace elapses.
//
// A dial-then-retry alone only protects connections that haven't reached a
// backend yet. It does not protect the narrower, more common race: a
// connection dials the primary successfully microseconds before it dies,
// so the backend disappears mid-handshake. Buffering the client's first
// message and only committing to a backend once it has actually responded
// closes that gap too — a target that dies before answering just causes
// another retry, replaying the same bytes at the next target (typically
// the newly promoted replica).
func (p *Proxy) connectUpstream(client net.Conn) (net.Conn, error) {
	deadline := time.Now().Add(p.connectGrace)

	client.SetReadDeadline(deadline)
	buf := make([]byte, 8192)
	n, err := client.Read(buf)
	client.SetReadDeadline(time.Time{})
	if err != nil {
		return nil, fmt.Errorf("read initial client message: %w", err)
	}
	first := buf[:n]

	var lastErr error
	for {
		conn, err := p.tryUpstream(first)
		if err == nil {
			return conn, nil
		}
		lastErr = err
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("no reachable target within %s: %w", p.connectGrace, lastErr)
		}
		time.Sleep(p.retryInterval)
	}
}

// postgresCancelRequestCode is the Postgres wire protocol's fixed code for
// a CancelRequest packet (the high 16 bits are the protocol "major
// version" 1234, the low 16 bits are "minor version" 5678 — this
// particular combination is reserved to mean "this is a cancel request,
// not a startup packet").
const postgresCancelRequestCode = 1234<<16 | 5678

// isPostgresCancelRequest reports whether first is a complete Postgres
// CancelRequest packet: a fixed 16 bytes of length prefix, the special
// code above, a backend PID, and a secret key.
func isPostgresCancelRequest(first []byte) bool {
	return len(first) == 16 && binary.BigEndian.Uint32(first[4:8]) == postgresCancelRequestCode
}

// tryUpstream dials the current target once and sends the buffered first
// message. For an ordinary connection it requires at least one byte back
// before treating the backend as usable — that's what lets a dying
// backend that accepted the TCP connection but never answers be detected
// and retried instead of silently handed to the client. A CancelRequest
// is the one message type Postgres is defined to never respond to (it
// just acts on it and closes the connection), so waiting for a reply
// there would do nothing but block every attempt for the full dial
// timeout; those are handed off immediately instead.
func (p *Proxy) tryUpstream(first []byte) (net.Conn, error) {
	upstream, err := net.DialTimeout("tcp", p.Target(), p.dialTimeout)
	if err != nil {
		return nil, err
	}
	if _, err := upstream.Write(first); err != nil {
		upstream.Close()
		return nil, err
	}

	if isPostgresCancelRequest(first) {
		return upstream, nil
	}

	resp := make([]byte, 4096)
	upstream.SetReadDeadline(time.Now().Add(p.dialTimeout))
	n, err := upstream.Read(resp)
	upstream.SetReadDeadline(time.Time{})
	if err != nil {
		upstream.Close()
		return nil, err
	}

	return &prefixedConn{Conn: upstream, prefix: resp[:n]}, nil
}

// prefixedConn replays bytes already consumed while probing that a backend
// is alive, so they aren't lost once the bidirectional pipe takes over.
type prefixedConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixedConn) Read(b []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(b, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(b)
}

// CloseWrite is defined explicitly (rather than relying on promotion from
// the embedded net.Conn interface, which wouldn't include it) so pipe()'s
// closeWriter check still finds it and can half-close the real socket.
func (c *prefixedConn) CloseWrite() error {
	if cw, ok := c.Conn.(closeWriter); ok {
		return cw.CloseWrite()
	}
	return nil
}

type closeWriter interface {
	CloseWrite() error
}

func pipe(wg *sync.WaitGroup, dst, src net.Conn) {
	defer wg.Done()
	io.Copy(dst, src)
	if cw, ok := dst.(closeWriter); ok {
		cw.CloseWrite()
	}
}

func (p *Proxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns[c] = struct{}{}
	p.mu.Unlock()
}

func (p *Proxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
}
