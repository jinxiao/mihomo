package pool

import (
	"context"
	"net"
	"runtime"
	"sync"
	"time"
)

type Factory[T any] func(context.Context) (T, error)

type entry[T any] struct {
	elm  T
	time time.Time
}

type Option[T any] func(*pool[T])

// WithEvict set the evict callback
func WithEvict[T any](cb func(T)) Option[T] {
	return func(p *pool[T]) {
		p.evict = cb
	}
}

// WithAge defined element max age (millisecond)
func WithAge[T any](maxAge int64) Option[T] {
	return func(p *pool[T]) {
		p.maxAge = maxAge
	}
}

// WithSize defined max size of Pool
func WithSize[T any](maxSize int) Option[T] {
	return func(p *pool[T]) {
		p.ch = make(chan *entry[T], maxSize)
	}
}

// Pool owns the idle entries until Close or garbage collection.
type Pool[T any] struct {
	*pool[T]
}

type pool[T any] struct {
	mu      sync.Mutex // protects ch, which is nil after Close
	ch      chan *entry[T]
	factory Factory[T]
	evict   func(T)
	maxAge  int64
}

func (p *Pool[T]) GetContext(ctx context.Context) (T, error) {
	defer runtime.KeepAlive(p)
	var zero T
	for {
		p.mu.Lock()
		if p.ch == nil {
			p.mu.Unlock()
			return zero, net.ErrClosed
		}
		select {
		case item := <-p.ch:
			p.mu.Unlock()
			if p.maxAge != 0 && time.Since(item.time).Milliseconds() > p.maxAge {
				if p.evict != nil {
					p.evict(item.elm)
				}
				continue
			}
			return item.elm, nil
		default:
			p.mu.Unlock()
			// A slow factory must not hold up Close.
			elm, err := p.factory(ctx)
			if err != nil {
				return elm, err
			}
			p.mu.Lock()
			closed := p.ch == nil
			p.mu.Unlock()
			if closed {
				if p.evict != nil {
					p.evict(elm)
				}
				return zero, net.ErrClosed
			}
			return elm, nil
		}
	}
}

func (p *Pool[T]) Get() (T, error) {
	return p.GetContext(context.Background())
}

func (p *Pool[T]) Put(item T) {
	defer runtime.KeepAlive(p)
	p.mu.Lock()
	select {
	case p.ch <- &entry[T]{elm: item, time: time.Now()}:
		p.mu.Unlock()
	default:
		p.mu.Unlock()
		// Full or closed. Never invoke user callbacks under the lock.
		if p.evict != nil {
			p.evict(item)
		}
	}
}

// Close evicts idle entries. Borrowed entries are evicted when returned.
func (p *Pool[T]) Close() {
	p.mu.Lock()
	ch := p.ch
	p.ch = nil
	p.mu.Unlock()
	if ch == nil {
		return
	}
	close(ch)
	for item := range ch {
		if p.evict != nil {
			p.evict(item.elm)
		}
	}
}

func recycle[T any](p *Pool[T]) {
	p.Close()
}

func New[T any](factory Factory[T], options ...Option[T]) *Pool[T] {
	p := &pool[T]{
		ch:      make(chan *entry[T], 10),
		factory: factory,
	}

	for _, option := range options {
		option(p)
	}

	P := &Pool[T]{p}
	runtime.SetFinalizer(P, recycle[T])
	return P
}
