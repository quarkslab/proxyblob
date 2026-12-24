//go:build js

package agent

import (
	"io"
	"net"
	"testing"

	"proxyblob/internal/agent/netenv/netenvtest"
	"proxyblob/internal/diag"
	"proxyblob/internal/relay"
	"proxyblob/internal/socks5"
)

// A WASM CONNECT reply must be well formed even though the host hides the
// local address: the target's first bytes follow the reply on the stream and
// must not be read as the bound address.
func TestJSConnectReplyKeepsTargetFirstBytes(t *testing.T) {
	port := netenvtest.RealPeer(t, "peerFIN") // writes "peer-fin" first, then FIN
	stream := agentStream(t)
	target := socks5.UDPAddress(&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err := relay.WriteRequest(stream, relay.Connect, target); err != nil {
		t.Fatal(err)
	}
	code, bound, err := relay.ReadReply(stream)
	if err != nil || code != diag.ErrNone {
		t.Fatalf("connect reply %d %v", code, err)
	}
	if host, c := relay.ParseAddress(bound); c != diag.ErrNone || host != "0.0.0.0:0" {
		t.Fatalf("bound address %q (code %d), want 0.0.0.0:0", host, c)
	}
	if err := stream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(stream)
	if err != nil || string(got) != "peer-fin" {
		t.Fatalf("target bytes %q %v, want \"peer-fin\"", got, err)
	}
}
