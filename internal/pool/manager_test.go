package pool

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

type testResetter struct {
	mu    sync.Mutex
	calls int
	err   error
}

func (r *testResetter) Reset(context.Context, net.Conn) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return r.err
}

func (r *testResetter) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func testFactory() Factory {
	return FactoryFunc(func(context.Context) (net.Conn, error) {
		c, peer := net.Pipe()
		_ = peer.Close()
		return c, nil
	})
}

func newTestManager(t *testing.T, maxOpen, maxIdle int, r Resetter) *Manager {
	t.Helper()
	m, err := NewManager(Config{MaxOpen: maxOpen, MaxIdle: maxIdle}, testFactory(), r)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func TestAcquireReleaseAndReuse(t *testing.T) {
	r := &testResetter{}
	m := newTestManager(t, 1, 1, r)
	a, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	conn := a.Conn()
	if err := a.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r.Calls() != 1 {
		t.Fatalf("reset calls=%d", r.Calls())
	}
	b, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if b.Conn() != conn {
		t.Fatal("backend was not reused")
	}
	if err := b.Discard(); err != nil {
		t.Fatal(err)
	}
}

func TestResetFailureDiscards(t *testing.T) {
	m := newTestManager(t, 1, 1, &testResetter{err: errors.New("reset failure")})
	l, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Release(context.Background()); !errors.Is(err, ErrResetFailed) {
		t.Fatalf("got %v", err)
	}
	if got := m.Stats().Open; got != 0 {
		t.Fatalf("open=%d want 0", got)
	}
}

func TestAcquireWaitCancellation(t *testing.T) {
	m := newTestManager(t, 1, 1, &testResetter{})
	l, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := m.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if err := l.Discard(); err != nil {
		t.Fatal(err)
	}
}

func TestFIFOWaiters(t *testing.T) {
	m := newTestManager(t, 1, 1, &testResetter{})
	first, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	order := make(chan int, 2)
	leases := make(chan *Lease, 2)
	var wg sync.WaitGroup
	for i := 1; i <= 2; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			l, e := m.Acquire(context.Background())
			if e != nil {
				t.Errorf("acquire %d: %v", i, e)
				return
			}
			order <- i
			leases <- l
		}()
		// Ensure the goroutine has had an opportunity to enqueue before starting
		// the next waiter. The assertion below checks FIFO under this ordering.
		deadline := time.Now().Add(time.Second)
		for m.Stats().Waiting < i && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	}
	if err := first.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := <-order
	if got != 1 {
		t.Fatalf("first waiter=%d want 1", got)
	}
	l1 := <-leases
	if err := l1.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	got = <-order
	if got != 2 {
		t.Fatalf("second waiter=%d want 2", got)
	}
	l2 := <-leases
	if err := l2.Discard(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}

func TestMaxIdleAndManagerClose(t *testing.T) {
	m := newTestManager(t, 2, 1, &testResetter{})
	a, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := b.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := m.Stats(); s.Open != 1 || s.Idle != 1 {
		t.Fatalf("stats=%+v", s)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Acquire(context.Background()); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("got %v", err)
	}
}

func TestFactoryNilConnection(t *testing.T) {
	f := FactoryFunc(func(context.Context) (net.Conn, error) { return nil, nil })
	m, err := NewManager(Config{MaxOpen: 1, MaxIdle: 1}, f, &testResetter{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err := m.Acquire(context.Background()); !errors.Is(err, ErrNilConnection) {
		t.Fatalf("got %v", err)
	}
	if m.Stats().Opening != 0 {
		t.Fatal("opening count leaked")
	}
}

func TestLeaseFinishesExactlyOnce(t *testing.T) {
	m := newTestManager(t, 1, 1, &testResetter{})
	l, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Discard(); err != nil {
		t.Fatal(err)
	}
	if err := l.Discard(); !errors.Is(err, ErrLeaseFinished) {
		t.Fatalf("got %v", err)
	}
	if l.Conn() != nil {
		t.Fatal("finished lease returned a connection")
	}
}

func TestResetTimeoutDiscards(t *testing.T) {
	resetter := ResetterFunc(func(ctx context.Context, _ net.Conn) error {
		<-ctx.Done()
		return ctx.Err()
	})
	m, err := NewManager(Config{MaxOpen: 1, MaxIdle: 1, ResetTimeout: 10 * time.Millisecond}, testFactory(), resetter)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	l, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Release(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want deadline exceeded", err)
	}
	if got := m.Stats().Open; got != 0 {
		t.Fatalf("open=%d want 0", got)
	}
}

func TestManagerCloseDuringReset(t *testing.T) {
	clientPeer := make(chan net.Conn, 1)
	factory := FactoryFunc(func(context.Context) (net.Conn, error) {
		client, peer := net.Pipe()
		clientPeer <- peer
		return client, nil
	})
	resetStarted := make(chan struct{})
	resetter := ResetterFunc(func(_ context.Context, conn net.Conn) error {
		close(resetStarted)
		var one [1]byte
		_, err := conn.Read(one[:]) // Manager.Close must close this connection.
		return err
	})
	m, err := NewManager(Config{MaxOpen: 1, MaxIdle: 1}, factory, resetter)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	lease, err := m.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	peer := <-clientPeer
	defer peer.Close()

	releaseResult := make(chan error, 1)
	go func() { releaseResult <- lease.Release(context.Background()) }()
	<-resetStarted

	deadline := time.Now().Add(time.Second)
	for m.Stats().Resetting != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := m.Stats().Resetting; got != 1 {
		t.Fatalf("resetting=%d, want 1", got)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-releaseResult:
		if !errors.Is(err, ErrManagerClosed) {
			t.Fatalf("release returned %v, want ErrManagerClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Release did not unblock after Manager.Close")
	}
	if got := m.Stats().Open; got != 0 {
		t.Fatalf("open=%d after Close, want 0", got)
	}
}
