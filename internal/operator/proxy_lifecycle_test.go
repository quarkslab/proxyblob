package operator

import (
	"errors"
	"net"
	"proxyblob/internal/proxy"
	"sync"
	"testing"
	"time"
)

// StartProxy and StopProxy must not interleave: a start that observes no proxy
// while a stop has removed the entry but not yet closed the listener would
// report a running SOCKS port that the stop immediately tears down.
func TestStartStopProxyExcludeEachOther(t *testing.T) {
	o := New(nil)
	l := newFakeListener()
	testGeneration(t, o, "proxy-race", l)
	agent, _, _ := connectAgent(t, o, l)

	o.proxyMu.Lock()
	started := make(chan error, 1)
	stopped := make(chan error, 1)
	go func() { _, err := o.StartProxy(agent.ID, "127.0.0.1:0"); started <- err }()
	go func() { stopped <- o.StopProxy(agent.ID) }()
	select {
	case err := <-started:
		o.proxyMu.Unlock()
		t.Fatalf("StartProxy ran while proxyMu was held: %v", err)
	case err := <-stopped:
		o.proxyMu.Unlock()
		t.Fatalf("StopProxy ran while proxyMu was held: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	o.proxyMu.Unlock()

	if err := <-started; err != nil {
		t.Fatalf("StartProxy: %v", err)
	}
	if err := <-stopped; err != nil && !errors.Is(err, ErrProxyNotRunning) {
		t.Fatalf("StopProxy: %v", err)
	}
	checkProxyState(t, o, agent.ID)
}

// Repeated concurrent starts and stops must never leave a registered proxy
// without a live SOCKS listener.
func TestConcurrentStartStopProxyKeepsStateConsistent(t *testing.T) {
	o := New(nil)
	l := newFakeListener()
	testGeneration(t, o, "proxy-stress", l)
	agent, _, _ := connectAgent(t, o, l)

	for range 50 {
		var wg sync.WaitGroup
		wg.Go(func() {
			_, err := o.StartProxy(agent.ID, "127.0.0.1:0")
			if err != nil && !errors.Is(err, ErrProxyRunning) {
				t.Errorf("StartProxy: %v", err)
			}
		})
		wg.Go(func() {
			if err := o.StopProxy(agent.ID); err != nil && !errors.Is(err, ErrProxyNotRunning) {
				t.Errorf("StopProxy: %v", err)
			}
		})
		wg.Wait()
		checkProxyState(t, o, agent.ID)
	}
}

func checkProxyState(t *testing.T, o *Operator, agentID string) {
	t.Helper()
	val, ok := o.proxies.Load(agentID)
	if !ok {
		return
	}
	addr := val.(*proxy.ProxyServer).ListenerAddr()
	if addr == nil {
		t.Fatal("proxy registered without a live listener")
	}
	conn, err := net.DialTimeout("tcp", addr.String(), time.Second)
	if err != nil {
		t.Fatalf("registered proxy is not listening on %s: %v", addr, err)
	}
	conn.Close()
}

func TestStartProxyRejectsServicePort(t *testing.T) {
	o := New(nil)
	l := newFakeListener()
	testGeneration(t, o, "proxy-port", l)
	agent, _, _ := connectAgent(t, o, l)
	if _, err := o.StartProxy(agent.ID, "127.0.0.1:socks"); err == nil {
		t.Fatal("accepted non-numeric service port")
	}
}

func TestStartProxyPicksNextFreePort(t *testing.T) {
	o := New(nil)
	l := newFakeListener()
	testGeneration(t, o, "proxy-conflict", l)
	first, _, _ := connectAgent(t, o, l)
	second, _, _ := connectAgent(t, o, l)

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	probe.Close()

	if _, err := o.StartProxy(first.ID, addr); err != nil {
		t.Fatal(err)
	}
	if _, err := o.StartProxy(second.ID, addr); err != nil {
		t.Fatal(err)
	}
	_, wantPort, _ := net.SplitHostPort(addr)
	val, ok := o.proxies.Load(second.ID)
	if !ok {
		t.Fatal("second proxy not registered")
	}
	_, gotPort, _ := net.SplitHostPort(val.(*proxy.ProxyServer).ListenerAddr().String())
	if gotPort == wantPort {
		t.Fatalf("second proxy reused port %s", wantPort)
	}
	checkProxyState(t, o, first.ID)
	checkProxyState(t, o, second.ID)
}
