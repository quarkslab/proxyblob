package mux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"proxyblob/internal/diag"

	"github.com/google/uuid"
)

func sessionPair(t *testing.T, cfg FlowConfig, opts ...SessionOption) (*Session, *Session) {
	t.Helper()
	a, b := net.Pipe()
	opener, err := NewSession(context.Background(), a, cfg)
	if err != nil {
		t.Fatal(err)
	}
	acceptor, err := NewSession(context.Background(), b, cfg, opts...)
	if err != nil {
		t.Fatal(err)
	}
	opener.StartReceiving()
	acceptor.StartReceiving()
	t.Cleanup(func() { opener.Stop(); acceptor.Stop(); a.Close(); b.Close() })
	return opener, acceptor
}

func openAccepted(t *testing.T, opener, acceptor *Session) (*ProtocolConn, *ProtocolConn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	local, err := opener.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	remote, err := acceptor.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return local, remote
}

func TestSessionOpenAcceptHalfClose(t *testing.T) {
	opener, acceptor := sessionPair(t, DefaultFlowConfig(), WithAccept())
	local, remote := openAccepted(t, opener, acceptor)
	request := bytes.Repeat([]byte("request"), 100000)
	go func() {
		local.Write(request)
		local.CloseWrite()
	}()
	got, err := io.ReadAll(remote)
	if err != nil || !bytes.Equal(got, request) {
		t.Fatalf("request: %d bytes, %v", len(got), err)
	}
	// The other direction stays writable after the peer's EOF.
	if _, err := remote.Write([]byte("response")); err != nil {
		t.Fatal(err)
	}
	remote.CloseWrite()
	if got, err := io.ReadAll(local); err != nil || string(got) != "response" {
		t.Fatalf("response: %q %v", got, err)
	}
}

func TestSessionRejectsStreamsWithoutAccept(t *testing.T) {
	opener, _ := sessionPair(t, DefaultFlowConfig())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := opener.Open(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unaccepted stream: %v", err)
	}
}

func TestSessionReserveRefusesLocallyAndReleases(t *testing.T) {
	cfg := DefaultFlowConfig()
	cfg.MaxStreams = 1
	cfg.ControlSlots = 4
	opener, acceptor := sessionPair(t, cfg, WithAccept())
	r, err := opener.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := opener.Reserve(); !errors.Is(err, diag.ErrCapacity) {
		t.Fatalf("second reservation: %v", err)
	}
	r.Release()
	local, _ := openAccepted(t, opener, acceptor)
	local.Close()
}

func TestSessionGracefulCloseKeepsSentBytes(t *testing.T) {
	opener, acceptor := sessionPair(t, DefaultFlowConfig(), WithAccept())
	local, remote := openAccepted(t, opener, acceptor)
	if _, err := remote.Write([]byte("reply")); err != nil {
		t.Fatal(err)
	}
	remote.CloseWithCode(diag.ErrNone)
	if got, err := io.ReadAll(local); err != nil || string(got) != "reply" {
		t.Fatalf("graceful close lost bytes: %q %v", got, err)
	}
}

func TestSessionStreamDatagrams(t *testing.T) {
	opener, acceptor := sessionPair(t, DefaultFlowConfig(), WithAccept())
	local, remote := openAccepted(t, opener, acceptor)
	send, receive := local.EnableDatagrams(), remote.EnableDatagrams()
	if send == nil || receive == nil || local.EnableDatagrams() != nil {
		t.Fatal("datagram enablement")
	}
	for _, size := range []int{0, 1, MaxDatagramSize} {
		message := bytes.Repeat([]byte{byte(size)}, size)
		if err := send.Send(message); err != nil {
			t.Fatal(err)
		}
		got, err := receive.Receive()
		if err != nil || !bytes.Equal(got, message) {
			t.Fatalf("datagram of %d bytes: got %d, %v", size, len(got), err)
		}
	}
}

func TestSessionReserveWaitQueuesUntilSlotFrees(t *testing.T) {
	cfg := DefaultFlowConfig()
	cfg.MaxStreams = 1
	cfg.ControlSlots = 4
	opener, _ := sessionPair(t, cfg, WithAccept())
	first, err := opener.Reserve()
	if err != nil {
		t.Fatal(err)
	}
	// A bounded wait on a full session ends with the capacity error.
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := opener.ReserveWait(short); !errors.Is(err, diag.ErrCapacity) {
		t.Fatalf("full session: %v", err)
	}
	// A waiter is admitted as soon as the slot is released.
	got := make(chan error, 1)
	go func() {
		r, err := opener.ReserveWait(context.Background())
		if err == nil {
			r.Release()
		}
		got <- err
	}()
	time.Sleep(20 * time.Millisecond)
	first.Release()
	select {
	case err := <-got:
		if err != nil {
			t.Fatalf("waiter: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter was not admitted after release")
	}
}

func TestLatePacketForClosedStreamGetsNoReply(t *testing.T) {
	opener, acceptor := sessionPair(t, DefaultFlowConfig(), WithAccept())
	var mu sync.Mutex
	var codes []byte
	acceptor.OnError = func(_ uuid.UUID, code byte) { mu.Lock(); codes = append(codes, code); mu.Unlock() }
	local, remote := openAccepted(t, opener, acceptor)
	id := local.ID()
	local.Close()
	remote.Close()
	// The acceptor sends DATA and EOF for a stream the opener has already closed.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := opener.Connections.Load(id); !ok {
			break
		}
		time.Sleep(time.Millisecond)
	}
	acceptor.sendPacket(CmdData, id, []byte("late"))
	acceptor.sendPacket(CmdEOF, id, nil)
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	for _, c := range codes {
		if c == diag.ErrConnectionNotFound {
			t.Fatalf("peer was told %d for a late packet", c)
		}
	}
}

// A peer at capacity must report diag.ErrCapacity, not a state error.
func TestSessionPeerCapacityReportsCapacity(t *testing.T) {
	small := DefaultFlowConfig()
	small.MaxStreams, small.ControlSlots = 1, 64 // MaxStreams 1 has no peer headroom
	a, b := net.Pipe()
	opener, err := NewSession(context.Background(), a, DefaultFlowConfig())
	if err != nil {
		t.Fatal(err)
	}
	codes := make(chan byte, 4)
	opener.OnError = func(_ uuid.UUID, code byte) { codes <- code }
	acceptor, err := NewSession(context.Background(), b, small, WithAccept())
	if err != nil {
		t.Fatal(err)
	}
	opener.StartReceiving()
	acceptor.StartReceiving()
	t.Cleanup(func() { opener.Stop(); acceptor.Stop(); a.Close(); b.Close() })

	openAccepted(t, opener, acceptor) // fills the acceptor's only slot
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := opener.Open(ctx); err == nil {
		t.Fatal("stream beyond peer capacity opened")
	}
	select {
	case code := <-codes:
		if code != byte(diag.ErrCapacity) {
			t.Fatalf("peer refusal code %d, want ErrCapacity (%d)", code, diag.ErrCapacity)
		}
	case <-ctx.Done():
		t.Fatal("no refusal code reported")
	}
}

// A stream the peer closes before Accept takes it is skipped, not handed out.
func TestSessionAcceptSkipsStreamsClosedWhileQueued(t *testing.T) {
	opener, acceptor := sessionPair(t, DefaultFlowConfig(), WithAccept())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first, err := opener.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first.Close()
	for acceptor.Streams() != 0 {
		if ctx.Err() != nil {
			t.Fatal("peer close never reached the acceptor")
		}
		time.Sleep(time.Millisecond)
	}
	second, err := opener.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, err := acceptor.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID() != second.ID() {
		t.Fatalf("Accept returned stream %v, closed while queued; want %v", got.ID(), second.ID())
	}
}

// Cancelling Open tells the peer the stream was cancelled locally.
func TestSessionOpenCancelSendsStreamCanceled(t *testing.T) {
	a, b := net.Pipe()
	opener, err := NewSession(context.Background(), a, DefaultFlowConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { opener.Stop(); a.Close(); b.Close() }()
	go opener.ReceiveLoop()
	// Read the NEW, never acknowledge it, then capture the CLOSE.
	records := make(chan *Packet, 4)
	go func() {
		buf, acc := make([]byte, 4096), []byte(nil)
		for {
			n, err := b.Read(buf)
			if err != nil {
				return
			}
			acc = append(acc, buf[:n]...)
			for {
				p, used, err := ParseNext(acc)
				if err != nil {
					break
				}
				acc = acc[used:]
				records <- p
			}
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-records // NEW
		cancel()
	}()
	if _, err := opener.Open(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Open: %v", err)
	}
	select {
	case p := <-records:
		if p.Command != CmdClose || len(p.Data) != 1 || p.Data[0] != diag.ErrStreamCanceled {
			t.Fatalf("close record %d %v, want CmdClose [%d]", p.Command, p.Data, diag.ErrStreamCanceled)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no CLOSE after cancelled Open")
	}
}

// When both ends close a stream at once, the peer's close for a stream already
// closed here must not be reported a second time.
func TestSessionOnCloseReportsOnlyOpenStreams(t *testing.T) {
	opener, acceptor := sessionPair(t, DefaultFlowConfig(), WithAccept())
	var reported []uuid.UUID
	var mu sync.Mutex
	opener.OnError = func(id uuid.UUID, _ byte) { mu.Lock(); reported = append(reported, id); mu.Unlock() }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	open := func() *ProtocolConn {
		pc, err := opener.Open(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := acceptor.Accept(ctx); err != nil {
			t.Fatal(err)
		}
		return pc
	}
	closedHere, live := open(), open()

	closedHere.CloseWithCode(byte(diag.ErrHalfClosedIdle))
	opener.OnClose(closedHere.ID(), byte(diag.ErrHalfClosedIdle)) // the crossing close
	opener.OnClose(live.ID(), byte(diag.ErrHalfClosedIdle))

	mu.Lock()
	defer mu.Unlock()
	if len(reported) != 1 || reported[0] != live.ID() {
		t.Fatalf("reported %v, want only the live stream %v", reported, live.ID())
	}
}
