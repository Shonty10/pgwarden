// Package proxy implements a transparent L4 TCP proxy. It forwards raw
// bytes between a client and whatever address is currently set as the
// target, so it works for any TCP protocol (including Postgres's wire
// protocol) without parsing it. The target can be swapped at runtime,
// which is what lets failover redirect new connections without restarting
// the listener.
package proxy

import (
	"context"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
)

type Proxy struct {
	listenAddr string
	target     atomic.Value // string

	listener net.Listener

	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

func New(listenAddr, initialTarget string) *Proxy {
	p := &Proxy{
		listenAddr: listenAddr,
		conns:      make(map[net.Conn]struct{}),
	}
	p.target.Store(initialTarget)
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
	target := p.Target()
	upstream, err := net.Dial("tcp", target)
	if err != nil {
		log.Printf("proxy: dial %s: %v", target, err)
		client.Close()
		return
	}

	p.track(client)
	defer p.untrack(client)
	defer client.Close()
	defer upstream.Close()

	var wg sync.WaitGroup
	wg.Add(2)
	go pipe(&wg, upstream, client)
	go pipe(&wg, client, upstream)
	wg.Wait()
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
