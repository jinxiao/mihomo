package pool

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func lg() Factory[int] {
	initial := -1
	return func(context.Context) (int, error) {
		initial++
		return initial, nil
	}
}

func TestPool_Basic(t *testing.T) {
	g := lg()
	pool := New[int](g)

	elm, _ := pool.Get()
	assert.Equal(t, 0, elm)
	pool.Put(elm)
	elm, _ = pool.Get()
	assert.Equal(t, 0, elm)
	elm, _ = pool.Get()
	assert.Equal(t, 1, elm)
}

func TestPool_MaxSize(t *testing.T) {
	g := lg()
	size := 5
	pool := New[int](g, WithSize[int](size))

	var items []int

	for i := 0; i < size; i++ {
		item, _ := pool.Get()
		items = append(items, item)
	}

	extra, _ := pool.Get()
	assert.Equal(t, size, extra)

	for _, item := range items {
		pool.Put(item)
	}

	pool.Put(extra)

	for _, item := range items {
		elm, _ := pool.Get()
		assert.Equal(t, item, elm)
	}
}

func TestPool_MaxAge(t *testing.T) {
	g := lg()
	pool := New[int](g, WithAge[int](20))

	elm, _ := pool.Get()
	pool.Put(elm)

	elm, _ = pool.Get()
	assert.Equal(t, 0, elm)
	pool.Put(elm)

	time.Sleep(time.Millisecond * 22)
	elm, _ = pool.Get()
	assert.Equal(t, 1, elm)
}

func TestCloseDuringFactory(t *testing.T) {
	started := make(chan struct{})
	finish := make(chan struct{})
	evicted := make(chan int, 1)
	p := New(func(context.Context) (int, error) {
		close(started)
		<-finish
		return 1, nil
	}, WithEvict(func(item int) { evicted <- item }))
	done := make(chan error, 1)
	go func() {
		_, err := p.Get()
		done <- err
	}()
	<-started
	p.Close()
	close(finish)
	assert.ErrorIs(t, <-done, net.ErrClosed)
	assert.Equal(t, 1, <-evicted)
}

func TestCloseDrainsAndRejectsReturns(t *testing.T) {
	var evicted atomic.Int32
	p := New(lg(), WithEvict(func(int) { evicted.Add(1) }))
	p.Put(0)
	var wg sync.WaitGroup
	for i := 1; i <= 50; i++ {
		wg.Add(1)
		go func(item int) {
			defer wg.Done()
			p.Put(item)
		}(i)
	}
	p.Close()
	wg.Wait()
	p.Close()
	p.Put(51)
	assert.Equal(t, int32(52), evicted.Load())
	_, err := p.Get()
	assert.ErrorIs(t, err, net.ErrClosed)
}
