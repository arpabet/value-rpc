/*
 * Copyright (c) 2026 Karagatan LLC.
 * SPDX-License-Identifier: BUSL-1.1
 */

package valueclient_test

// A call waits for a connection no longer than its context, and never for one
// that nobody is making. Found by Gridolith's nightly run (2026-12-15): a call
// that had found its connection lost it to a server that closed, the reconnect
// failed, and the call went on waiting for a connection, past its context,
// until its client was closed ("vrpc Unavailable: client closed").

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.arpabet.com/value"
	"go.arpabet.com/value-rpc/valueclient"
	"go.arpabet.com/value-rpc/valuerpc"
	"go.arpabet.com/value-rpc/valueserver"
	"golang.org/x/xerrors"
)

// gatedDialer dials the server's socket. Each dial asks gate first, with its
// number counted from 1; gate may hold the dial or fail it.
func gatedDialer(sock string, gate func(ctx context.Context, n int) error) valuerpc.Dialer {
	var n atomic.Int64
	return valuerpc.NewFuncDialer(func(ctx context.Context) (io.ReadWriteCloser, error) {
		if err := gate(ctx, int(n.Add(1))); err != nil {
			return nil, err
		}
		var d net.Dialer
		return d.DialContext(ctx, "unix", sock)
	}, 0)
}

// heldDial holds one dial: entered closes when the dial begins, and the dial
// waits until it is let go, or for its own context.
type heldDial struct {
	entered chan struct{}
	open    chan struct{}
	once    sync.Once
}

func newHeldDial() *heldDial {
	return &heldDial{entered: make(chan struct{}), open: make(chan struct{})}
}

func (h *heldDial) hold(ctx context.Context) error {
	close(h.entered)
	select {
	case <-h.open:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *heldDial) letGo() { h.once.Do(func() { close(h.open) }) }

func echoServer(t *testing.T) (string, func()) {
	t.Helper()
	return serve(t, func(s valueserver.Server) {
		s.AddFunction("echo", valuerpc.Any, valuerpc.Any,
			func(_ context.Context, v value.Value) (value.Value, error) { return v, nil })
	})
}

// refused is what the test's dials fail with: a server that is gone.
var refused = xerrors.New("connection refused by the test")

// within waits for an outcome, and fails the test if none comes: the bound only
// tells a call that waits for good from one that ends.
func within[T any](t *testing.T, c <-chan T, what string) T {
	t.Helper()
	bound := time.NewTimer(20 * time.Second)
	defer bound.Stop()
	select {
	case v := <-c:
		return v
	case <-bound.C:
		t.Fatalf("%s: still waiting", what)
		var zero T
		return zero
	}
}

// A call that comes while a dial is under way waits for it no longer than its
// context: the dial here holds for a minute (the client's dial timeout), the
// call's context ends after 50 ms.
func TestCallWaitsForADialNoLongerThanItsContext(t *testing.T) {
	sock, stop := echoServer(t)
	defer stop()
	first := newHeldDial()
	defer first.letGo()
	cli := valueclient.NewClientWithDialer(gatedDialer(sock, func(ctx context.Context, n int) error {
		if n == 1 {
			return first.hold(ctx)
		}
		return nil
	}), valueclient.WithDialTimeout(time.Minute))
	defer cli.Close()
	cli.SetTimeout(0)

	connected := make(chan error, 1)
	go func() { connected <- cli.Connect() }()
	<-first.entered

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	called := make(chan error, 1)
	go func() {
		_, err := cli.CallFunction(ctx, "echo", value.Long(1))
		called <- err
	}()
	if err := within(t, called, "the call, its context over while a dial is under way"); !xerrors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the call, its context over while a dial is under way: %v, want the deadline", err)
	}

	first.letGo()
	if err := <-connected; err != nil {
		t.Fatalf("the dial let go: %v", err)
	}
	if v, err := cli.CallFunction(context.Background(), "echo", value.Long(2)); err != nil || v.(value.Number).Long() != 2 {
		t.Fatalf("a call once connected: %v %v", v, err)
	}
}

// A call that waits for the reconnect's dial is not left waiting when that dial
// fails: it dials itself, as a call that finds no connection does, and ends
// with that dial's outcome.
func TestCallAfterAFailedReconnectDialsItself(t *testing.T) {
	sock, stop := echoServer(t)
	defer stop()
	redial := newHeldDial()
	defer redial.letGo()
	var own atomic.Bool
	cli := valueclient.NewClientWithDialer(gatedDialer(sock, func(ctx context.Context, n int) error {
		switch n {
		case 2: // the reconnect's
			if err := redial.hold(ctx); err != nil {
				return err
			}
			return refused
		case 3: // the waiting call's own
			own.Store(true)
			return refused
		}
		return nil
	}), valueclient.WithDialTimeout(time.Minute))
	defer cli.Close()
	cli.SetTimeout(0)
	if err := cli.Connect(); err != nil {
		t.Fatalf("connect: %v", err)
	}

	reconnected := make(chan error, 1)
	go func() { reconnected <- cli.Reconnect() }()
	<-redial.entered
	called := make(chan error, 1)
	go func() {
		_, err := cli.CallFunction(context.Background(), "echo", value.Long(1))
		called <- err
	}()
	redial.letGo()
	if err := <-reconnected; !xerrors.Is(err, refused) {
		t.Fatalf("the reconnect: %v, want its dial refused", err)
	}
	if err := within(t, called, "the call after the reconnect failed"); !xerrors.Is(err, refused) || !own.Load() {
		t.Fatalf("the call after the reconnect failed: %v (dialed itself: %v), want its own dial refused", err, own.Load())
	}
}

// A call canceled while its connection is made again ends at once. Its cancel
// goes on the connection there is, or nowhere: here there is none, the
// reconnect holds in its dial, and keeps the call to send it again (an
// idempotent one). A caller sends its cancel on its own goroutine, so a cancel
// that waited for the connection would hold the call.
func TestCanceledCallDoesNotWaitForAReconnect(t *testing.T) {
	held := make(chan struct{})
	free := make(chan struct{})
	var once sync.Once
	sock, stop := serve(t, func(s valueserver.Server) {
		s.AddFunction("hold", valuerpc.Any, valuerpc.Any,
			func(ctx context.Context, _ value.Value) (value.Value, error) {
				once.Do(func() { close(held) })
				select {
				case <-free:
				case <-ctx.Done():
				}
				return value.Utf8("late"), nil
			})
	})
	defer stop()
	defer close(free)
	redial := newHeldDial()
	defer redial.letGo()
	cli := valueclient.NewClientWithDialer(gatedDialer(sock, func(ctx context.Context, n int) error {
		if n == 2 {
			return redial.hold(ctx)
		}
		return nil
	}), valueclient.WithDialTimeout(time.Minute), valueclient.WithReconnectPolicy(valueclient.ReconnectPolicy{
		ReplayUnary: func(method string) bool { return method == "hold" },
	}))
	defer cli.Close()
	cli.SetTimeout(0)
	if err := cli.Connect(); err != nil {
		t.Fatalf("connect: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	called := make(chan error, 1)
	go func() {
		_, err := cli.CallFunction(ctx, "hold", nil)
		called <- err
	}()
	<-held
	reconnected := make(chan error, 1)
	go func() { reconnected <- cli.Reconnect() }()
	<-redial.entered

	cancel()
	if err := within(t, called, "the call canceled while its connection is made again"); !xerrors.Is(err, context.Canceled) {
		t.Fatalf("the call canceled while its connection is made again: %v, want canceled", err)
	}
	redial.letGo()
	if err := <-reconnected; err != nil {
		t.Fatalf("the reconnect: %v", err)
	}
}

// sentValues tells of each stream value the client sends.
type sentValues chan struct{}

func (s sentValues) RequestBegin(string)                             {}
func (s sentValues) RequestEnd(string, valuerpc.Code, time.Duration) {}
func (s sentValues) Reconnect()                                      {}
func (s sentValues) StreamValue(string) {
	select {
	case s <- struct{}{}:
	default:
	}
}

// A put stream lives on the connection it was opened on. When that connection
// is lost and not made again, the stream ends as soon as its sender closes it,
// with the loss, instead of waiting for a connection nobody is making.
func TestPutStreamEndsWhenItsConnectionIsGone(t *testing.T) {
	sock, stop := serve(t, func(s valueserver.Server) {
		s.AddIncomingStream("sink", valuerpc.Any,
			func(_ context.Context, _ value.Value, in <-chan value.Value) error {
				go func() { // the stream is accepted when the handler returns
					for range in {
					}
				}()
				return nil
			})
	})
	defer stop()
	redial := newHeldDial()
	defer redial.letGo()
	sent := make(sentValues, 1)
	var dials atomic.Int64
	cli := valueclient.NewClientWithDialer(gatedDialer(sock, func(ctx context.Context, n int) error {
		dials.Store(int64(n))
		if n == 2 {
			if err := redial.hold(ctx); err != nil {
				return err
			}
			return refused
		}
		return nil
	}), valueclient.WithDialTimeout(time.Minute), valueclient.WithMetrics(sent))
	defer cli.Close()
	cli.SetTimeout(0)
	if err := cli.Connect(); err != nil {
		t.Fatalf("connect: %v", err)
	}

	putCh := make(chan value.Value)
	done, err := cli.PutStreamWait(context.Background(), "sink", nil, putCh)
	if err != nil {
		t.Fatalf("open the stream: %v", err)
	}
	putCh <- value.Long(1)
	<-sent // the stream sent it and goes back to wait for the next value

	reconnected := make(chan error, 1)
	go func() { reconnected <- cli.Reconnect() }()
	<-redial.entered
	redial.letGo()
	if err := <-reconnected; !xerrors.Is(err, refused) {
		t.Fatalf("the reconnect: %v, want its dial refused", err)
	}
	close(putCh)
	// The stream ends with the loss; or with no error when it saw itself failed
	// by the reconnect before it read the end (a sender held between two values).
	if err := within(t, done, "the stream closed after its connection was lost"); err != nil && !xerrors.Is(err, valueclient.ErrConnectionLost) {
		t.Fatalf("the stream closed after its connection was lost: %v, want the loss", err)
	}
	if n := dials.Load(); n != 2 {
		t.Fatalf("the stream made a connection (dial %d) to end itself on, after the one it lived on was lost", n)
	}
}
