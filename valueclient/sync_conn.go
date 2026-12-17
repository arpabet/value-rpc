/*
 * Copyright (c) 2025-2026 Karagatan LLC.
 * SPDX-License-Identifier: BUSL-1.1
 */

package valueclient

import (
	"context"
	"sync/atomic"

	"go.arpabet.com/value"
	"go.arpabet.com/value-rpc/valuerpc"
)

type syncConn struct {
	dialing chan struct{} // one slot: one caller at a time dials a connection
	conn    atomic.Value
	closed  atomic.Bool // set by close(); no connection is made after it
}

type connHolder struct {
	value *rpcConn
}

func NewSyncConn() *syncConn {

	t := &syncConn{dialing: make(chan struct{}, 1)}
	t.conn.Store(connHolder{nil})
	return t
}

// connect makes the connection unless there is one. One caller dials at a time:
// a caller that finds a dial under way, a reconnect's included, waits for it no
// longer than ctx allows, and dials itself only when that dial did not connect,
// so that a dial that fails leaves no caller waiting for a connection nobody is
// making. The resumption token is taken for a dial only (token), so a caller
// that finds the connection made uses no link of the chain.
func (t *syncConn) connect(ctx context.Context, dialer valuerpc.Dialer, clientId int64, token func() (string, error), credential value.Value, sendingCap int64, respHandler responseHandler, errorHandler ErrorHandler) error {

	if err := ctx.Err(); err != nil {
		return t.ended(err)
	}
	select {
	case t.dialing <- struct{}{}:
	case <-ctx.Done():
		return t.ended(ctx.Err())
	}
	defer func() { <-t.dialing }()

	if t.hasConn() {
		return nil
	}
	// A reconnect racing Close must not resurrect a connection on a closed
	// client (leaking its loops and socket until process exit).
	if t.closed.Load() {
		return ErrClientClosed
	}

	resumeToken, err := token()
	if err != nil {
		return err
	}
	conn, err := newConn(ctx, dialer, clientId, resumeToken, credential, sendingCap, respHandler, errorHandler)
	if err != nil {
		return err
	}
	if t.closed.Load() { // closed while dialing
		conn.Close()
		return ErrClientClosed
	}

	t.conn.Store(connHolder{conn})

	return nil
}

// ended is the error of a connect whose context ended before it could dial:
// ErrClientClosed when the client closed (its Close cancels the context of a
// connect), the context's error otherwise.
func (t *syncConn) ended(err error) error {
	if t.closed.Load() {
		return ErrClientClosed
	}
	return err
}

func (t *syncConn) hasConn() bool {
	return t.conn.Load().(connHolder).value != nil
}

// peekConn returns the current connection or nil, never blocking. Nothing waits
// here for a connection: a request makes one when there is none (see
// rpcClient.connection), and a stream or a system message goes on the
// connection there is.
func (t *syncConn) peekConn() *rpcConn {
	return t.conn.Load().(connHolder).value
}

// close permanently marks the connection provider shut down: no connection is
// made after it. A caller waiting for a dial ends with its context, which the
// client's Close cancels. Idempotent.
func (t *syncConn) close() {
	t.closed.Store(true)
}

func (t *syncConn) reset() {
	conn := t.conn.Load().(connHolder)
	t.conn.Store(connHolder{nil})
	if conn.value != nil {
		conn.value.Close()
	}
}
