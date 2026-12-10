package centrifuge

import (
	"sync/atomic"
)

// The bits of deferState.word. The number of RPCs in flight takes the low bits, and the two flags sit above them, so one
// atomic operation admits an RPC or sets a flag without a lock.
const (
	deferCountMask uint64 = 1<<32 - 1
	deferredFlag   uint64 = 1 << 32
	deferBegunFlag uint64 = 1 << 33
)

// ErrorConnectionClosing refuses a command which arrives while a deferred close of the connection waits for its RPCs to
// finish. The command did not run, so the client may send it again after it reconnects. Code 399 counts down from the
// top of the range the server reserves, while upstream codes count up from 100, so the two never meet.
var ErrorConnectionClosing = &Error{
	Code:      399,
	Message:   "connection closing",
	Temporary: true,
}

// deferState is the deferred close of a connection. It is allocated by the first RPC, deferral or BeginDisconnect of
// the connection, and only a connection which uses one of them holds it.
type deferState struct {
	// word holds the number of RPCs in flight, the deferred flag and the begun flag. See the constants above.
	word atomic.Uint64
	// pending holds the disconnect that the deferred close uses. It is stored before the deferred flag is set, so whoever
	// sees the flag also sees the disconnect.
	pending atomic.Pointer[Disconnect]
}

// WithDisconnectDeferClient makes the disconnect defer the close of the connection of clientID. The connection gets its
// RPC replies first: it closes once no RPC of it is in flight. Every other matching connection closes at once, as
// without this option. The option is ignored when no connection matches clientID.
func WithDisconnectDeferClient(clientID string) DisconnectOption {
	return func(opts *DisconnectOptions) {
		opts.DeferClient = clientID
	}
}

// DeferDisconnect closes the client with disconnect once no RPC of the client is in flight. If none is in flight, the
// close starts at once. Until the close starts, the client refuses new RPCs and other commands with ErrorConnectionClosing,
// and Closing reports true. A second call keeps the disconnect of the first one, unless the second one is terminal and
// the first one is not.
//
// The order of the steps decides which side starts the close. The disconnect is stored before the deferred flag is set,
// so the side that sees the flag also sees the disconnect. The flag is set by compare-and-swap on the same word that
// counts the RPCs, so a deferral either sees the count of the RPCs in flight, or the last RPC sees the flag. An RPC
// admitted before the flag is counted, and the last one to finish starts the close. An RPC admitted after the flag is
// refused. So the close starts exactly once.
func (c *Client) DeferDisconnect(disconnect Disconnect) {
	ds := c.deferStateOf()
	ds.mergePending(disconnect)
	for {
		word := ds.word.Load()
		if word&(deferredFlag|deferBegunFlag) != 0 {
			// Either a deferral already runs, or BeginDisconnect started the close with its own disconnect.
			return
		}
		if ds.word.CompareAndSwap(word, word|deferredFlag) {
			if word&deferCountMask == 0 {
				c.startDeferredClose(ds)
			}
			return
		}
	}
}

// mergePending stores disconnect unless a stored one is already there and the new one does not upgrade it. A terminal
// disconnect replaces a stored non-terminal one, so the client does not reconnect after the close.
func (ds *deferState) mergePending(disconnect Disconnect) {
	for {
		stored := ds.pending.Load()
		if stored != nil && !(isTerminalDisconnect(disconnect) && !isTerminalDisconnect(*stored)) {
			return
		}
		var next Disconnect = disconnect
		if ds.pending.CompareAndSwap(stored, &next) {
			return
		}
	}
}

// isTerminalDisconnect reports whether the client must not reconnect after disconnect. Codes 3500-3999 and 4500-4999
// are application terminal codes, as the Disconnect type documents.
func isTerminalDisconnect(disconnect Disconnect) bool {
	return (disconnect.Code >= 3500 && disconnect.Code < 4000) || (disconnect.Code >= 4500 && disconnect.Code < 5000)
}

// deferStateOf returns the deferral state of the client, allocating it when it is not set yet. Setting it twice at once
// keeps one of the two allocations.
func (c *Client) deferStateOf() *deferState {
	e := c.extension()
	if ds := e.deferral.Load(); ds != nil {
		return ds
	}
	ds := &deferState{}
	if e.deferral.CompareAndSwap(nil, ds) {
		return ds
	}
	return e.deferral.Load()
}

// deferredClose reports whether a deferral of the client is set. It does not allocate state, so it is cheap for the
// connections which never deferred.
func (c *Client) deferredClose() bool {
	e := c.ext.Load()
	if e == nil {
		return false
	}
	ds := e.deferral.Load()
	if ds == nil {
		return false
	}
	return ds.word.Load()&deferredFlag != 0
}

// admitRPC counts an RPC as in flight. It reports false, and counts nothing, when a deferral is set: the RPC then gets
// ErrorConnectionClosing. The check and the increment are one compare-and-swap, so no RPC can start after the flag is set.
func (c *Client) admitRPC() (*deferState, bool) {
	ds := c.deferStateOf()
	for {
		word := ds.word.Load()
		if word&deferredFlag != 0 {
			return nil, false
		}
		if ds.word.CompareAndSwap(word, word+1) {
			return ds, true
		}
	}
}

// finishRPC counts an RPC as finished. The RPC that leaves the flag set with no RPC in flight starts the deferred close.
// The callback of the RPC calls it after the reply is queued, so the reply is written before the close starts.
func (c *Client) finishRPC(ds *deferState) {
	if ds.word.Add(^uint64(0)) == deferredFlag {
		c.startDeferredClose(ds)
	}
}

// startDeferredClose starts the close with the pending disconnect. It ignores the deferred flag, since the deferral has
// decided to close, but it swaps closing as BeginDisconnect does, so the close starts once.
func (c *Client) startDeferredClose(ds *deferState) {
	var disconnect Disconnect = DisconnectForceNoReconnect
	if pending := ds.pending.Load(); pending != nil {
		disconnect = *pending
	}
	if c.closing.Swap(true) {
		return
	}
	go func() {
		_ = c.close(disconnect)
	}()
}

// closeOrDefer closes the client with disconnect, or defers the close when the client is the one named by deferClient.
// The hub calls it for each matching connection, so only the connection named by deferClient waits for its RPCs.
func closeOrDefer(c *Client, disconnect Disconnect, deferClient string) {
	if deferClient != "" && c.ID() == deferClient {
		c.DeferDisconnect(disconnect)
		return
	}
	c.Disconnect(disconnect)
}
