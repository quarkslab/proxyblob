package main

import (
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"proxyblob/internal/operator"

	"github.com/atsika/aznet"
	"github.com/desertbit/grumble"
)

// oneConnListener hands out a single connection, then blocks until closed.
type oneConnListener struct {
	conn   chan net.Conn
	closed chan struct{}
}

func (l *oneConnListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conn:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}
func (l *oneConnListener) Close() error                    { close(l.closed); return nil }
func (*oneConnListener) Addr() net.Addr                    { return nil }
func (*oneConnListener) ConnectionString() (string, error) { return "test", nil }

type failedCloseConn struct{ net.Conn }

func (c failedCloseConn) Close() error { c.Conn.Close(); return os.ErrDeadlineExceeded }

func TestRemoveAgentClearsSelectionOnCleanupFailure(t *testing.T) {
	c, peer := net.Pipe()
	defer peer.Close()
	l := &oneConnListener{conn: make(chan net.Conn, 1), closed: make(chan struct{})}
	l.conn <- failedCloseConn{c}
	oldOp := op
	op = operator.New([]operator.ListenerConfig{{Name: "removal", Driver: "fake", Address: "https://example.invalid", StorageAccountName: "account", StorageAccountKey: "key"}},
		operator.WithListen(func(string, string, ...aznet.Option) (net.Listener, error) { return l, nil }))
	defer func() { op = oldOp }()
	if err := op.StartListener("removal"); err != nil {
		t.Fatal(err)
	}
	defer op.StopListener("removal")
	if _, err := peer.Write([]byte{0, 1, 'x'}); err != nil {
		t.Fatal(err)
	}
	var id string
	for deadline := time.Now().Add(3 * time.Second); id == "" && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if ids := op.AgentIDs(); len(ids) == 1 {
			id = ids[0]
		}
	}
	if id == "" {
		t.Fatal("agent did not connect")
	}
	old := selectedAgent
	selectedAgent = id
	defer func() { selectedAgent = old }()
	app := grumble.New(&grumble.Config{Name: "removal-test"})
	AddCommands(app)
	if err := app.RunCommand([]string{"agent", "rm", id}); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("lost cleanup failure: %v", err)
	}
	if op.HasAgent(id) {
		t.Fatal("removed agent still listed")
	}
	if selectedAgent != "" {
		t.Fatalf("removed agent remains selected: %s", selectedAgent)
	}
}

// An agent that disconnects on its own must clear the selection and prompt,
// rather than leaving commands acting on a stale ID.
func TestDisconnectClearsAgentSelection(t *testing.T) {
	c, peer := net.Pipe()
	l := &oneConnListener{conn: make(chan net.Conn, 1), closed: make(chan struct{})}
	l.conn <- c
	oldOp := op
	op = operator.New([]operator.ListenerConfig{{Name: "stale", Driver: "fake", Address: "https://example.invalid", StorageAccountName: "account", StorageAccountKey: "key"}},
		operator.WithListen(func(string, string, ...aznet.Option) (net.Listener, error) { return l, nil }))
	defer func() { op = oldOp }()
	if err := op.StartListener("stale"); err != nil {
		t.Fatal(err)
	}
	defer op.StopListener("stale")
	if _, err := peer.Write([]byte{0, 1, 'x'}); err != nil {
		t.Fatal(err)
	}
	var id string
	for deadline := time.Now().Add(3 * time.Second); id == "" && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if ids := op.AgentIDs(); len(ids) == 1 {
			id = ids[0]
		}
	}
	if id == "" {
		t.Fatal("agent did not connect")
	}
	old := selectedAgent
	selectedAgent = ""
	defer func() { selectedAgent = old }()

	app := grumble.New(&grumble.Config{Name: "proxyblob"})
	AddCommands(app)
	if err := app.RunCommand([]string{"agent", "select", id}); err != nil {
		t.Fatal(err)
	}
	if selectedAgent != id {
		t.Fatal("agent not selected")
	}
	peer.Close()
	for deadline := time.Now().Add(3 * time.Second); op.HasAgent(id) && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
	}
	if op.HasAgent(id) {
		t.Fatal("agent did not disconnect")
	}
	if err := app.RunCommand([]string{"agent", "stop"}); err != nil {
		t.Fatal(err)
	}
	if selectedAgent != "" {
		t.Fatalf("disconnected agent remains selected: %s", selectedAgent)
	}
	// A subsequent start must report that nothing is selected, not act on the
	// disconnected ID or claim a proxy is already running for it.
	if err := app.RunCommand([]string{"agent", "start"}); err != nil {
		t.Fatal(err)
	}
	if selectedAgent != "" {
		t.Fatalf("start reselected a disconnected agent: %s", selectedAgent)
	}
}

func TestListenerCommandsArgumentHandling(t *testing.T) {
	oldConfig, oldOp, oldSelected := config, op, selectedListener
	config = &Config{Listeners: []operator.ListenerConfig{
		{Name: "one", Driver: "fake", Address: "https://example.invalid", StorageAccountName: "account", StorageAccountKey: "key"},
		{Name: "two", Driver: "fake", Address: "https://example.invalid", StorageAccountName: "account", StorageAccountKey: "key"},
	}}
	op = operator.New(config.Listeners, operator.WithListen(func(string, string, ...aznet.Option) (net.Listener, error) {
		return &oneConnListener{conn: make(chan net.Conn, 1), closed: make(chan struct{})}, nil
	}))
	selectedListener = ""
	defer func() { config, op, selectedListener = oldConfig, oldOp, oldSelected }()
	app := grumble.New(&grumble.Config{Name: "proxyblob"})
	AddCommands(app)
	for _, args := range [][]string{{"listener", "start", "one", "two"}, {"listener", "stop", "one", "two"}} {
		if err := app.RunCommand(args); err == nil {
			t.Fatalf("%v accepted extra arguments", args)
		}
	}
	if err := app.RunCommand([]string{"listener", "start", "one"}); err != nil {
		t.Fatal(err)
	}
	if err := app.RunCommand([]string{"listener", "stop"}); err != nil {
		t.Fatal(err)
	}
	selectedListener = "two"
	if err := app.RunCommand([]string{"listener", "start"}); err != nil {
		t.Fatal(err)
	}
	if err := app.RunCommand([]string{"listener", "stop", "two"}); err != nil {
		t.Fatal(err)
	}
}
