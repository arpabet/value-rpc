/*
 * Copyright (c) 2026 Karagatan LLC.
 * SPDX-License-Identifier: BUSL-1.1
 */

package valueclient

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.arpabet.com/value"
	"go.arpabet.com/value-rpc/valuerpc"
	"go.arpabet.com/value-rpc/valueserver"
	"golang.org/x/xerrors"
)

// A call that waits for a dial under way uses no link of the resumption chain:
// only a dial takes one. A link is a one-time token that the server accepts
// within DefaultResyncWindow of the last it saw, so callers that each took one
// while a reconnect dialed would use up the chain, and past the window lose the
// session.
func TestWaitingForADialUsesNoResumptionLink(t *testing.T) {
	sock, stop := fixServe(t, func(s valueserver.Server) {
		s.AddFunction("echo", valuerpc.Any, valuerpc.Any,
			func(_ context.Context, v value.Value) (value.Value, error) { return v, nil })
	})
	defer stop()
	entered, open := make(chan struct{}), make(chan struct{})
	var dials atomic.Int64
	cli := NewClientWithDialer(valuerpc.NewFuncDialer(func(ctx context.Context) (io.ReadWriteCloser, error) {
		if dials.Add(1) == 2 { // the reconnect's: held
			close(entered)
			select {
			case <-open:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		var d net.Dialer
		return d.DialContext(ctx, "unix", sock)
	}, 0), WithDialTimeout(time.Minute)).(*rpcClient)
	defer cli.Close()
	cli.SetTimeout(0)
	if err := cli.Connect(); err != nil {
		t.Fatalf("connect: %v", err)
	}
	left := func() int {
		cli.resumeMu.Lock()
		defer cli.resumeMu.Unlock()
		return cli.resumeChain.Remaining()
	}
	before := left()

	reconnected := make(chan error, 1)
	go func() { reconnected <- cli.Reconnect() }()
	<-entered
	const callers = 8
	called := make(chan error, callers)
	for i := 0; i < callers; i++ {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			_, err := cli.CallFunction(ctx, "echo", value.Long(1))
			called <- err
		}()
	}
	bound := time.NewTimer(20 * time.Second)
	defer bound.Stop()
	for i := 0; i < callers; i++ {
		select {
		case err := <-called:
			if !xerrors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("a call while the reconnect dials: %v, want its deadline", err)
			}
		case <-bound.C:
			t.Fatal("a call waits for the reconnect's dial past its context")
		}
	}
	close(open)
	if err := <-reconnected; err != nil {
		t.Fatalf("the reconnect: %v", err)
	}
	if used := before - left(); used != 1 {
		t.Fatalf("the reconnect and %d calls that waited for it used %d links of the resumption chain, want the reconnect's one", callers, used)
	}
}
