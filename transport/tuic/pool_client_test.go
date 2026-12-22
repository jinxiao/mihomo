package tuic

import (
	"context"
	"errors"
	"net"
	"testing"

	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/transport/tuic/types"
)

func TestPoolClose(t *testing.T) {
	for _, p := range []*PoolClient{NewPoolClientV4(&ClientOptionV4{}, nil), NewPoolClientV5(&ClientOptionV5{}, nil)} {
		tcp, udp := p.getClient(false, false), p.getClient(true, false)
		p.Close()
		p.Close()
		if p.tcpClients.Len() != 0 || p.udpClients.Len() != 0 {
			t.Fatal("clients retained after close")
		}
		ctx := context.Background()
		md := &C.Metadata{}
		if _, err := tcp.DialContext(ctx, md); !errors.Is(err, types.ClientClosed) {
			t.Fatalf("TCP client still open: %v", err)
		}
		if _, err := udp.ListenPacket(ctx, md); !errors.Is(err, types.ClientClosed) {
			t.Fatalf("UDP client still open: %v", err)
		}
		if _, err := p.DialContext(ctx, md); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("TCP pool accepts dials after close: %v", err)
		}
		if _, err := p.ListenPacket(ctx, md); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("UDP pool accepts dials after close: %v", err)
		}
	}
}
