package proxy

import (
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// startEchoServer returns an address that echoes back whatever it reads.
func startEchoServer(t *testing.T) string {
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

func startProxy(t *testing.T, target string) *Proxy {
	t.Helper()
	p := New("127.0.0.1:0", target)
	if err := p.Listen(); err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go p.Serve(ctx)
	return p
}

func TestProxyForwardsDataBothWays(t *testing.T) {
	target := startEchoServer(t)
	p := startProxy(t, target)

	conn, err := net.Dial("tcp", p.Addr().String())
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer conn.Close()

	msg := []byte("hello pgwarden")
	if _, err := conn.Write(msg); err != nil {
		t.Fatalf("write: %v", err)
	}

	buf := make([]byte, len(msg))
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read: %v", err)
	}

	if string(buf) != string(msg) {
		t.Fatalf("got %q, want %q", buf, msg)
	}
}

func TestActiveConnsTracksOpenConnections(t *testing.T) {
	target := startEchoServer(t)
	p := startProxy(t, target)

	conn, err := net.Dial("tcp", p.Addr().String())
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}

	// Give the accept goroutine a moment to register the connection.
	deadline := time.Now().Add(time.Second)
	for p.ActiveConns() != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := p.ActiveConns(); got != 1 {
		t.Fatalf("ActiveConns() = %d, want 1", got)
	}

	conn.Close()

	deadline = time.Now().Add(time.Second)
	for p.ActiveConns() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := p.ActiveConns(); got != 0 {
		t.Fatalf("ActiveConns() after close = %d, want 0", got)
	}
}

func TestSetTargetAffectsOnlyNewConnections(t *testing.T) {
	targetA := startEchoServer(t)
	targetB := startEchoServer(t)
	p := startProxy(t, targetA)

	connA, err := net.Dial("tcp", p.Addr().String())
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer connA.Close()

	p.SetTarget(targetB)
	if p.Target() != targetB {
		t.Fatalf("Target() = %q, want %q", p.Target(), targetB)
	}

	// The already-open connection should still round-trip fine; it was
	// dialed against targetA before the swap.
	msg := []byte("still alive")
	connA.Write(msg)
	buf := make([]byte, len(msg))
	connA.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(connA, buf); err != nil {
		t.Fatalf("read from pre-swap connection: %v", err)
	}
	if string(buf) != string(msg) {
		t.Fatalf("got %q, want %q", buf, msg)
	}
}
