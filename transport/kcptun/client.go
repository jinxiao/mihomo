package kcptun

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/kcp-go"
	"github.com/metacubex/randv2"
	"github.com/metacubex/smux"
)

const Mode = "kcptun"

type DialFn func(ctx context.Context) (net.PacketConn, net.Addr, error)

type Client struct {
	closeOnce sync.Once
	config    Config
	block     kcp.BlockCrypt

	// Serialize session selection, but let Close interrupt an in-flight dial.
	dialMu     sync.Mutex
	connMu     sync.Mutex
	cancelDial context.CancelFunc
	closed     bool
	muxes      []timedSession
	rr         int

	chScavenger   chan timedSession
	scavengerDone chan struct{}
}

func NewClient(config Config) *Client {
	config.FillDefaults()
	return &Client{config: config, block: config.NewBlock()}
}

func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.connMu.Lock()
		c.closed = true
		if c.cancelDial != nil {
			c.cancelDial()
		}
		muxes := c.muxes
		c.muxes = nil
		done := c.scavengerDone
		if done != nil {
			close(c.chScavenger)
		}
		c.connMu.Unlock()

		if done != nil {
			// With auto-expiry the scavenger owns all sessions, including
			// replaced ones that have not yet reached their cleanup deadline.
			<-done
			return
		}
		for _, mux := range muxes {
			if mux.session != nil {
				_ = mux.session.Close()
			}
		}
	})
	return nil
}

func (c *Client) createConn(ctx context.Context, dial DialFn) (*smux.Session, error) {
	conn, addr, err := dial(ctx)
	if err != nil {
		return nil, err
	}

	config := c.config
	convid := randv2.Uint32()
	kcpconn, err := kcp.NewConn4(convid, addr, c.block, config.DataShard, config.ParityShard, true, conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	kcpconn.SetStreamMode(true)
	kcpconn.SetWriteDelay(false)
	kcpconn.SetNoDelay(config.NoDelay, config.Interval, config.Resend, config.NoCongestion)
	kcpconn.SetWindowSize(config.SndWnd, config.RcvWnd)
	kcpconn.SetMtu(config.MTU)
	kcpconn.SetACKNoDelay(config.AckNodelay)
	kcpconn.SetRateLimit(uint32(config.RateLimit))

	_ = kcpconn.SetDSCP(config.DSCP)
	_ = kcpconn.SetReadBuffer(config.SockBuf)
	_ = kcpconn.SetWriteBuffer(config.SockBuf)
	smuxConfig := smux.DefaultConfig()
	smuxConfig.Version = config.SmuxVer
	smuxConfig.MaxReceiveBuffer = config.SmuxBuf
	smuxConfig.MaxStreamBuffer = config.StreamBuf
	smuxConfig.MaxFrameSize = config.FrameSize
	smuxConfig.KeepAliveInterval = time.Duration(config.KeepAlive) * time.Second
	if smuxConfig.KeepAliveInterval >= smuxConfig.KeepAliveTimeout {
		smuxConfig.KeepAliveTimeout = 3 * smuxConfig.KeepAliveInterval
	}

	if err := smux.VerifyConfig(smuxConfig); err != nil {
		_ = kcpconn.Close()
		return nil, err
	}

	var netConn net.Conn = kcpconn
	if !config.NoComp {
		netConn = NewCompStream(netConn)
	}
	// stream multiplex
	return smux.Client(netConn, smuxConfig)
}

func (c *Client) OpenStream(ctx context.Context, dial DialFn) (*smux.Stream, error) {
	session, err := c.getSession(ctx, dial)
	if err != nil {
		return nil, err
	}
	return session.OpenStream()
}

func (c *Client) getSession(ctx context.Context, dial DialFn) (*smux.Session, error) {
	c.dialMu.Lock()
	defer c.dialMu.Unlock()
	c.connMu.Lock()
	if c.closed {
		c.connMu.Unlock()
		return nil, net.ErrClosed
	}
	if c.muxes == nil {
		c.muxes = make([]timedSession, c.config.Conn)
		if c.config.AutoExpire > 0 {
			c.chScavenger = make(chan timedSession, 128)
			c.scavengerDone = make(chan struct{})
			go scavenger(c.chScavenger, &c.config, c.scavengerDone)
		}
	}

	idx := c.rr
	mux := c.muxes[idx]
	if mux.session == nil || mux.session.IsClosed() ||
		(c.config.AutoExpire > 0 && time.Now().After(mux.expiryDate)) {
		dialCtx, cancel := context.WithCancel(ctx)
		c.cancelDial = cancel
		c.connMu.Unlock()
		session, err := c.createConn(dialCtx, dial)
		cancel()
		c.connMu.Lock()
		c.cancelDial = nil
		if err != nil {
			c.connMu.Unlock()
			return nil, err
		}
		if c.closed {
			c.connMu.Unlock()
			_ = session.Close()
			return nil, net.ErrClosed
		}

		mux = timedSession{session, time.Now().Add(time.Duration(c.config.AutoExpire) * time.Second)}
		c.muxes[idx] = mux
		if c.chScavenger != nil {
			c.chScavenger <- mux
		}
	}
	c.rr = (idx + 1) % len(c.muxes)
	c.connMu.Unlock()
	return mux.session, nil
}

// timedSession is a wrapper for smux.Session with expiry date
type timedSession struct {
	session    *smux.Session
	expiryDate time.Time
}

// scavenger goroutine is used to close expired sessions
func scavenger(ch <-chan timedSession, config *Config, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(scavengePeriod * time.Second)
	defer ticker.Stop()
	var sessionList []timedSession
	for {
		select {
		case item, ok := <-ch:
			if !ok {
				for _, s := range sessionList {
					_ = s.session.Close()
				}
				return
			}
			sessionList = append(sessionList, timedSession{
				item.session,
				item.expiryDate.Add(time.Duration(config.ScavengeTTL) * time.Second)})
		case <-ticker.C:
			var newList []timedSession
			for k := range sessionList {
				s := sessionList[k]
				if s.session.IsClosed() {
					log.Debugln("scavenger: session normally closed: %s", s.session.LocalAddr())
				} else if time.Now().After(s.expiryDate) {
					s.session.Close()
					log.Debugln("scavenger: session closed due to ttl: %s", s.session.LocalAddr())
				} else {
					newList = append(newList, sessionList[k])
				}
			}
			sessionList = newList
		}
	}
}
