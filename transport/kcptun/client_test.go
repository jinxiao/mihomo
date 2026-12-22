package kcptun

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

type trackedSocket struct {
	net.PacketConn
	closes atomic.Int32
}

func (s *trackedSocket) Close() error {
	s.closes.Add(1)
	return s.PacketConn.Close()
}

func TestCloseSessions(t *testing.T) {
	for _, expire := range []int{0, 60} {
		c := NewClient(Config{Conn: 2, AutoExpire: expire, ScavengeTTL: 30})
		t.Cleanup(func() { c.Close() })
		var sockets []*trackedSocket
		dial := func(context.Context) (net.PacketConn, net.Addr, error) {
			pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
			if err != nil {
				return nil, nil, err
			}
			t.Cleanup(func() { pc.Close() })
			s := &trackedSocket{PacketConn: pc}
			sockets = append(sockets, s)
			return s, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}, nil
		}
		for i := 0; i < 3; i++ {
			if i == 2 && expire != 0 {
				// Replace one session before the scavenger has retired it.
				c.muxes[0].expiryDate = time.Time{}
			}
			if _, err := c.OpenStream(context.Background(), dial); err != nil {
				t.Fatal(err)
			}
		}
		if len(sockets) != 2 && expire == 0 || len(sockets) != 3 && expire > 0 {
			t.Fatalf("autoexpire=%d: unexpected socket count %d", expire, len(sockets))
		}
		c.Close()
		c.Close()
		if _, err := c.OpenStream(context.Background(), dial); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("session reopened after close: %v", err)
		}
		for _, s := range sockets {
			if got := s.closes.Load(); got != 1 {
				t.Fatalf("autoexpire=%d: got %d socket closes", expire, got)
			}
		}
	}
}

func TestCloseCancelsDial(t *testing.T) {
	c := NewClient(Config{AutoExpire: 60, ScavengeTTL: 30})
	started := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		_, err := c.OpenStream(context.Background(), func(ctx context.Context) (net.PacketConn, net.Addr, error) {
			close(started)
			<-ctx.Done()
			return nil, nil, ctx.Err()
		})
		result <- err
	}()
	<-started
	c.Close()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("dial did not stop")
	}
}
