package tuic

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	N "github.com/metacubex/mihomo/common/net"
	C "github.com/metacubex/mihomo/constant"

	list "github.com/bahlo/generic-list-go"
)

type PoolClient struct {
	newClientOptionV4 *ClientOptionV4
	newClientOptionV5 *ClientOptionV5

	dialFn     DialFunc
	tcpClients list.List[Client]
	mu         sync.Mutex
	udpClients list.List[Client]
	closed     bool
}

func (t *PoolClient) DialContext(ctx context.Context, metadata *C.Metadata) (net.Conn, error) {
	client := t.getClient(false, false)
	if client == nil {
		return nil, net.ErrClosed
	}
	conn, err := client.DialContext(ctx, metadata)
	if errors.Is(err, TooManyOpenStreams) {
		client = t.getClient(false, true)
		if client == nil {
			return nil, net.ErrClosed
		}
		conn, err = client.DialContext(ctx, metadata)
	}
	if err != nil {
		return nil, err
	}
	return N.NewRefConn(conn, t), err
}

func (t *PoolClient) ListenPacket(ctx context.Context, metadata *C.Metadata) (net.PacketConn, error) {
	client := t.getClient(true, false)
	if client == nil {
		return nil, net.ErrClosed
	}
	pc, err := client.ListenPacket(ctx, metadata)
	if errors.Is(err, TooManyOpenStreams) {
		client = t.getClient(true, true)
		if client == nil {
			return nil, net.ErrClosed
		}
		pc, err = client.ListenPacket(ctx, metadata)
	}
	if err != nil {
		return nil, err
	}
	return N.NewRefPacketConn(pc, t), nil
}

// Close detaches both pools before asking clients to drain existing streams.
func (t *PoolClient) Close() {
	t.mu.Lock()
	t.closed = true
	var detached []Client
	for _, clients := range []*list.List[Client]{&t.tcpClients, &t.udpClients} {
		for clients.Len() > 0 {
			detached = append(detached, clients.Remove(clients.Front()))
		}
	}
	t.mu.Unlock()
	for _, client := range detached {
		client.Close()
	}
}

func (t *PoolClient) getClient(udp, forceNew bool) Client {
	var stale []Client
	t.mu.Lock()
	defer func() {
		t.mu.Unlock()
		for _, client := range stale {
			client.Close()
		}
	}()
	if t.closed {
		return nil
	}
	clients := &t.tcpClients
	if udp {
		clients = &t.udpClients
	}
	now := time.Now()
	var best Client
	if !forceNew {
		for it := clients.Front(); it != nil; it = it.Next() {
			if best == nil || it.Value.OpenStreams() < best.OpenStreams() {
				best = it.Value
			}
		}
		for it := clients.Front(); it != nil; {
			next := it.Next()
			client := it.Value
			if client != best && client.OpenStreams() == 0 && now.Sub(client.LastVisited()) > 30*time.Minute {
				stale = append(stale, clients.Remove(it))
			}
			it = next
		}
	}
	if best == nil {
		if t.newClientOptionV4 != nil {
			best = NewClientV4(t.newClientOptionV4, udp, t.dialFn)
		} else {
			best = NewClientV5(t.newClientOptionV5, udp, t.dialFn)
		}
		clients.PushFront(best)
	}
	best.SetLastVisited(now)
	return best
}

func NewPoolClientV4(clientOption *ClientOptionV4, dialFn DialFunc) *PoolClient {
	p := &PoolClient{
		dialFn: dialFn,
	}
	newClientOption := *clientOption
	p.newClientOptionV4 = &newClientOption
	return p
}

func NewPoolClientV5(clientOption *ClientOptionV5, dialFn DialFunc) *PoolClient {
	p := &PoolClient{
		dialFn: dialFn,
	}
	newClientOption := *clientOption
	p.newClientOptionV5 = &newClientOption
	return p
}
