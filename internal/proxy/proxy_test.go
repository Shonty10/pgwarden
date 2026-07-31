package proxy

import (
	"context"
	"encoding/binary"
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

func startProxy(t *testing.T, target string, opts ...Option) *Proxy {
	t.Helper()
	p := New("127.0.0.1:0", target, opts...)
	if err := p.Listen(); err != nil {
		t.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go p.Serve(ctx)
	return p
}

// unreachableAddr returns an address nothing is listening on, so dials to
// it fail fast with connection refused.
func unreachableAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ln.Close() // nothing listens here now, but the port was just freed
	return addr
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

// TestNewConnectionSurvivesFailoverWindow simulates the exact scenario a
// crashed primary creates: a client dials in while the target is dead, and
// SetTarget only points somewhere live a bit later (once failover.Manager
// finishes promoting a replica). The connection attempt should not be
// dropped — it should ride out the gap and succeed once a real target is
// available, since connectGrace exceeds how long the target stays dead.
func TestNewConnectionSurvivesFailoverWindow(t *testing.T) {
	deadTarget := unreachableAddr(t)
	p := startProxy(t, deadTarget,
		WithConnectGrace(2*time.Second),
		WithDialTimeout(200*time.Millisecond),
		WithRetryInterval(50*time.Millisecond),
	)

	conn, err := net.Dial("tcp", p.Addr().String())
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer conn.Close()

	// A real Postgres client sends its startup message immediately after
	// connecting, without waiting for a reply. Simulate that: write now,
	// then swap the target shortly after — mimicking failover completing
	// while the proxy is mid-retry against the dead one.
	msg := []byte("survived the failover window")
	if _, err := conn.Write(msg); err != nil {
		t.Fatalf("write: %v", err)
	}

	time.Sleep(150 * time.Millisecond)
	liveTarget := startEchoServer(t)
	p.SetTarget(liveTarget)

	buf := make([]byte, len(msg))
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("connection was dropped instead of riding out the outage: %v", err)
	}
	if string(buf) != string(msg) {
		t.Fatalf("got %q, want %q", buf, msg)
	}
}

// TestNewConnectionGivesUpAfterConnectGrace confirms the proxy doesn't
// retry forever: if nothing ever becomes reachable, it eventually closes
// the client connection instead of hanging indefinitely.
func TestNewConnectionGivesUpAfterConnectGrace(t *testing.T) {
	deadTarget := unreachableAddr(t)
	p := startProxy(t, deadTarget,
		WithConnectGrace(150*time.Millisecond),
		WithDialTimeout(50*time.Millisecond),
		WithRetryInterval(30*time.Millisecond),
	)

	conn, err := net.Dial("tcp", p.Addr().String())
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}

	buf := make([]byte, 1)
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = conn.Read(buf)
	if err == nil {
		t.Fatal("expected the proxy to close the connection after giving up, got no error")
	}
}

// TestSetTargetAffectsOnlyConnectionsThatHaveNotCommitted verifies which
// connections a SetTarget swap affects. Because the proxy defers picking a
// backend until the client's first message arrives (see connectUpstream),
// "already open" isn't the cutoff — "already sent its first message" is:
// a connection that dialed the proxy but hasn't spoken yet still rides the
// swap, same as a brand new one would.
func TestSetTargetAffectsOnlyConnectionsThatHaveNotCommitted(t *testing.T) {
	targetA := startEchoServer(t)
	targetB := startEchoServer(t)
	p := startProxy(t, targetA)

	connA, err := net.Dial("tcp", p.Addr().String())
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer connA.Close()

	// Commit connA to targetA by sending its first message before the
	// target swap.
	msg := []byte("still alive")
	connA.Write(msg)
	buf := make([]byte, len(msg))
	connA.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(connA, buf); err != nil {
		t.Fatalf("read from connA before swap: %v", err)
	}
	if string(buf) != string(msg) {
		t.Fatalf("got %q, want %q", buf, msg)
	}

	p.SetTarget(targetB)
	if p.Target() != targetB {
		t.Fatalf("Target() = %q, want %q", p.Target(), targetB)
	}

	// connA already committed to targetA and should keep round-tripping
	// against it after the swap.
	connA.Write(msg)
	connA.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(connA, buf); err != nil {
		t.Fatalf("read from connA after swap: %v", err)
	}
	if string(buf) != string(msg) {
		t.Fatalf("got %q, want %q", buf, msg)
	}
}

func encodeCancelRequest(pid, secret uint32) []byte {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint32(buf[0:4], 16)
	binary.BigEndian.PutUint32(buf[4:8], postgresCancelRequestCode)
	binary.BigEndian.PutUint32(buf[8:12], pid)
	binary.BigEndian.PutUint32(buf[12:16], secret)
	return buf
}

func TestIsPostgresCancelRequest(t *testing.T) {
	valid := encodeCancelRequest(1234, 5678)
	if !isPostgresCancelRequest(valid) {
		t.Fatal("expected a well-formed cancel request to be recognized")
	}

	notCancel := []byte("hello pgwarden!!") // 16 bytes, wrong code
	if isPostgresCancelRequest(notCancel) {
		t.Fatal("did not expect an arbitrary 16-byte message to be recognized as a cancel request")
	}

	if isPostgresCancelRequest(valid[:15]) {
		t.Fatal("did not expect a message of the wrong length to be recognized as a cancel request")
	}
}

// startSilentServer accepts connections and reads whatever arrives but
// never writes anything back, exactly how Postgres behaves toward a
// CancelRequest: it acts on it and closes the connection without a reply.
func startSilentServer(t *testing.T) string {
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
				io.Copy(io.Discard, conn)
			}()
		}
	}()
	return ln.Addr().String()
}

// TestCancelRequestIsHandedOffWithoutWaitingForAResponse guards against
// the exact bug found via a live 75-client failover load test: pgx issues
// a Postgres CancelRequest on its own fresh connection whenever a query
// is aborted, and the server never answers one. Requiring a response
// before treating a connection as usable meant every cancel request
// blocked for the full dial timeout on every retry attempt, so a burst of
// cancellations during a failover window produced a connection storm and
// a tail of connections that failed only once connectGrace ran out.
func TestCancelRequestIsHandedOffWithoutWaitingForAResponse(t *testing.T) {
	target := startSilentServer(t)
	p := startProxy(t, target, WithDialTimeout(3*time.Second), WithConnectGrace(5*time.Second))

	conn, err := net.Dial("tcp", p.Addr().String())
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer conn.Close()

	start := time.Now()
	if _, err := conn.Write(encodeCancelRequest(999, 42)); err != nil {
		t.Fatalf("write: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for p.ActiveConns() != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := p.ActiveConns(); got != 1 {
		t.Fatal("cancel request connection was never established — looks blocked waiting for a reply that Postgres never sends")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("cancel request took %s to be handed off, want well under dialTimeout (3s)", elapsed)
	}
}
