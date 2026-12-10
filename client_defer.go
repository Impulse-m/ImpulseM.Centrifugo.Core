package centrifuge

// The bits of Client.deferWord. The number of RPCs in flight takes the low 30 bits, and the deferred flag and the begun
// flag sit above them, so one atomic operation admits an RPC or sets a flag without a lock.
const (
	deferCountMask uint32 = 1<<30 - 1
	deferredFlag   uint32 = 1 << 30
	deferBegunFlag uint32 = 1 << 31
)

// ErrorConnectionClosing refuses a command which arrives while a deferred close of the connection waits for its RPCs to
// finish. The command did not run, so the client may send it again after it reconnects. Code 399 counts down from the
// top of the range the server reserves, while upstream codes count up from 100, so the two never meet.
var ErrorConnectionClosing = &Error{
	Code:      399,
	Message:   "connection closing",
	Temporary: true,
}

// WithDisconnectDeferClient makes the disconnect defer the close of the connection of clientID. The connection gets its
// RPC replies first: it closes once no RPC of it is in flight. Every other matching connection closes at once, as
// without this option. The option is ignored when no connection matches clientID.
func WithDisconnectDeferClient(clientID string) DisconnectOption {
	return func(opts *DisconnectOptions) {
		opts.deferClient = clientID
	}
}

// DeferDisconnect closes the client with disconnect once no RPC of the client is in flight. If none is in flight, the
// close starts at once. Until the close starts, the client refuses new RPCs and other commands with ErrorConnectionClosing,
// and Closing reports true. A second call keeps the disconnect of the first one, unless the second one is terminal and
// the first one is not. A call made after a close of the client has begun changes nothing: that close completes with its
// own disconnect, and no disconnect is stored.
//
// The order of the steps decides which side starts the close. The disconnect is stored before the deferred flag is set,
// so the side that sees the flag also sees the disconnect. The flag is set by compare-and-swap on the same word that
// counts the RPCs, so a deferral either sees the count of the RPCs in flight, or the last RPC sees the flag. An RPC
// admitted before the flag is counted, and the last one to finish starts the close. An RPC admitted after the flag is
// refused. So the close starts exactly once.
func (c *Client) DeferDisconnect(disconnect Disconnect) {
	if c.closing.Load() {
		return
	}
	c.mergeDeferPending(disconnect)
	for {
		word := c.deferWord.Load()
		if word&(deferredFlag|deferBegunFlag) != 0 {
			// Either a deferral already runs, or BeginDisconnect started the close with its own disconnect.
			return
		}
		if c.deferWord.CompareAndSwap(word, word|deferredFlag) {
			if word&deferCountMask == 0 {
				c.startDeferredClose()
			}
			return
		}
	}
}

// IsTerminal reports whether the client must not reconnect after d. Codes 3500-3999 and 4500-4999 are application
// terminal codes, as the Disconnect type documents.
func (d Disconnect) IsTerminal() bool {
	return (d.Code >= 3500 && d.Code < 4000) || (d.Code >= 4500 && d.Code < 5000)
}

// mergeDeferPending stores disconnect unless a stored one is already there and the new one does not upgrade it. A terminal
// disconnect replaces a stored non-terminal one, so the client does not reconnect after the close.
func (c *Client) mergeDeferPending(disconnect Disconnect) {
	e := c.extension()
	for {
		stored := e.deferPending.Load()
		if stored != nil && (!disconnect.IsTerminal() || stored.IsTerminal()) {
			return
		}
		next := disconnect
		if e.deferPending.CompareAndSwap(stored, &next) {
			return
		}
	}
}

// deferredClose reports whether a deferral of the client is set. It reads one word and allocates nothing, so it is cheap
// for the connections which never deferred.
func (c *Client) deferredClose() bool {
	return c.deferWord.Load()&deferredFlag != 0
}

// markCloseBegun marks that a close of the client has begun with BeginDisconnect. It reports false, and marks nothing,
// when a deferral or an earlier begin is set.
func (c *Client) markCloseBegun() bool {
	for {
		word := c.deferWord.Load()
		if word&(deferredFlag|deferBegunFlag) != 0 {
			return false
		}
		if c.deferWord.CompareAndSwap(word, word|deferBegunFlag) {
			return true
		}
	}
}

// admitRPC counts an RPC as in flight. It reports false, and counts nothing, when a deferral is set: the RPC then gets
// ErrorConnectionClosing. The check and the increment are one compare-and-swap, so no RPC can start after the flag is set.
func (c *Client) admitRPC() bool {
	for {
		word := c.deferWord.Load()
		if word&deferredFlag != 0 {
			return false
		}
		if c.deferWord.CompareAndSwap(word, word+1) {
			return true
		}
	}
}

// finishRPC counts an RPC as finished. The RPC that leaves the flag set with no RPC in flight starts the deferred close.
// The callback of the RPC calls it after the reply is queued, so the reply is written before the close starts.
//
// A call with no RPC in flight changes nothing. This guards against a reply callback which is called twice: without it,
// the second call would decrement a zero count into the flag bits, and every later RPC of the connection would be refused.
func (c *Client) finishRPC() {
	for {
		word := c.deferWord.Load()
		if word&deferCountMask == 0 {
			return
		}
		next := word - 1
		if c.deferWord.CompareAndSwap(word, next) {
			if next == deferredFlag {
				c.startDeferredClose()
			}
			return
		}
	}
}

// startDeferredClose starts the close with the pending disconnect. It ignores the deferred flag, since the deferral has
// decided to close, but it swaps closing as BeginDisconnect does, so the close starts once. The swap comes before the read
// of the pending disconnect, so a merge which saw closing false and stored before the read is used.
func (c *Client) startDeferredClose() {
	if c.closing.Swap(true) {
		return
	}
	disconnect := DisconnectForceNoReconnect
	if e := c.ext.Load(); e != nil {
		if pending := e.deferPending.Load(); pending != nil {
			disconnect = *pending
		}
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
