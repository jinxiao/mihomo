//go:build go1.24

package outbound

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"runtime"
	"testing"
	"time"
	"weak"

	C "github.com/metacubex/mihomo/constant"
)

// Keep the pool reachable to catch any callback that retains the adapter.
func checkPoolOwner[T any](t *testing.T, pool any, owner weak.Pointer[T]) {
	t.Helper()
	defer runtime.KeepAlive(pool)
	for i := 0; i < 10; i++ {
		runtime.GC()
		if owner.Value() == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("pool retains its adapter")
}

func TestSnellPoolReleasesAdapter(t *testing.T) {
	for _, version := range []int{2, 4, 5, 6} {
		s, err := NewSnell(SnellOption{Version: version, Reuse: true, Psk: "local-test-key"})
		if err != nil {
			t.Fatal(err)
		}
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err = s.pool.Get(); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("v%d: pool is still open: %v", version, err)
		}
		checkPoolOwner(t, s.pool, weak.Make(s))
	}
}

type failedPacketDialer struct{ C.Dialer }

func (failedPacketDialer) ListenPacket(context.Context, string, string, netip.AddrPort) (net.PacketConn, error) {
	return nil, context.Canceled
}

func TestTuicPoolReleasesAdapter(t *testing.T) {
	for _, token := range []string{"test-v4", ""} {
		p, err := NewTuic(TuicOption{Token: token, Server: "127.0.0.1", Port: 443})
		if err != nil {
			t.Fatal(err)
		}
		p.dialer = failedPacketDialer{}
		if _, err = p.DialContext(context.Background(), &C.Metadata{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected stub dial: %v", err)
		}
		if err = p.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err = p.DialContext(context.Background(), &C.Metadata{}); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("pool is still open: %v", err)
		}
		checkPoolOwner(t, p.client, weak.Make(p))
	}
}
