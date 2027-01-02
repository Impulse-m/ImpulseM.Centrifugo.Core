package centrifuge

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/protocol"
	"github.com/stretchr/testify/require"
)

// newDeferTestClient connects a client whose frames go to a sink, so that a test can check the order of its frames.
// The frames written while connecting are dropped.
func newDeferTestClient(t *testing.T, node *Node, userID string) (*Client, *testTransport, chan []byte) {
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	sink := make(chan []byte, 1000)
	transport.setSink(sink)
	client := newTestClientCustomTransport(t, ctx, node, transport, userID)
	connectClientV2(t, client)
	_ = drainFrames(sink)
	return client, transport, sink
}

// drainFrames returns the frames written to the sink so far, joined, without waiting for more.
func drainFrames(sink chan []byte) string {
	var frames []string
	for {
		select {
		case frame := <-sink:
			frames = append(frames, string(frame))
		default:
			return strings.Join(frames, "\n")
		}
	}
}

// requireClosed waits until the transport of the client is closed.
func requireClosed(t *testing.T, transport *testTransport) {
	t.Helper()
	select {
	case <-transport.closeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("client was not closed")
	}
}

// requireOpen checks that the transport of the client is not closed yet.
func requireOpen(t *testing.T, transport *testTransport) {
	t.Helper()
	select {
	case <-transport.closeCh:
		t.Fatal("client closed before its RPCs finished")
	default:
	}
}

// isClosedClient reports whether the client status is closed.
func isClosedClient(client *Client) bool {
	client.mu.RLock()
	defer client.mu.RUnlock()
	return client.status == statusClosed
}

// pendingDisconnectOf returns the disconnect stored for the deferred close of the client.
func pendingDisconnectOf(client *Client) Disconnect {
	return *client.ext.Load().deferPending.Load()
}

// holdRPC sets an RPC handler which keeps every callback, and admits one RPC, so a deferred close waits for it.
func holdRPC(t *testing.T, client *Client, held *[]RPCCallback) {
	t.Helper()
	client.OnRPC(func(_ RPCEvent, cb RPCCallback) {
		*held = append(*held, cb)
	})
	require.NoError(t, client.handleRPC(&protocol.RPCRequest{Method: "logout"}, &protocol.Command{Id: 2}, time.Now(), nil))
}

func TestDeferDisconnectWithoutRPCClosesAtOnce(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client, transport, _ := newDeferTestClient(t, node, "42")

	client.DeferDisconnect(DisconnectForceReconnect)

	requireClosed(t, transport)
	require.Equal(t, DisconnectForceReconnect.Code, transport.disconnect.Code)
}

func TestDeferDisconnectRepliesBeforeClose(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client, transport, sink := newDeferTestClient(t, node, "42")
	var held []RPCCallback
	holdRPC(t, client, &held)
	require.False(t, client.Closing())

	client.DeferDisconnect(DisconnectForceNoReconnect)
	require.True(t, client.Closing())
	requireOpen(t, transport)

	held[0](RPCReply{Data: []byte(`{}`)}, nil)
	requireClosed(t, transport)

	// The test transport is bidirectional, so the disconnect goes in the transport close, not in a push. A frame
	// written after the close never reaches the sink (Write returns io.EOF then), so a reply in the sink was written
	// before the close.
	require.Contains(t, drainFrames(sink), `"id":2`)
	require.Equal(t, DisconnectForceNoReconnect.Code, transport.disconnect.Code)
}

func TestDeferDisconnectWaitsForLastOfTwoRPCs(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client, transport, _ := newDeferTestClient(t, node, "42")
	var held []RPCCallback
	holdRPC(t, client, &held)
	require.NoError(t, client.handleRPC(&protocol.RPCRequest{Method: "logout"}, &protocol.Command{Id: 3}, time.Now(), nil))
	require.Len(t, held, 2)

	client.DeferDisconnect(DisconnectForceNoReconnect)
	held[0](RPCReply{}, nil)
	requireOpen(t, transport)

	held[1](RPCReply{}, nil)
	requireClosed(t, transport)
}

func TestDeferDisconnectRefusesCommands(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client, transport, sink := newDeferTestClient(t, node, "42")
	var rpcCalls int
	var held []RPCCallback
	client.OnRPC(func(_ RPCEvent, cb RPCCallback) {
		rpcCalls++
		held = append(held, cb)
	})
	require.NoError(t, client.handleRPC(&protocol.RPCRequest{Method: "logout"}, &protocol.Command{Id: 2}, time.Now(), nil))
	client.DeferDisconnect(DisconnectForceNoReconnect)

	commands := []*protocol.Command{
		{Id: 3, Rpc: &protocol.RPCRequest{Method: "m"}},
		{Id: 4, Subscribe: &protocol.SubscribeRequest{Channel: "test"}},
		{Id: 5, Refresh: &protocol.RefreshRequest{}},
		{Send: &protocol.SendRequest{Data: []byte(`{}`)}},
	}
	for _, cmd := range commands {
		disconnect, ok := client.dispatchCommand(cmd, 10)
		require.Nil(t, disconnect)
		require.True(t, ok)
	}
	require.Equal(t, 1, rpcCalls)
	// Replies go through the write queue, which a goroutine of the writer flushes, so collect frames until all four
	// refusals are written.
	var frames strings.Builder
	require.Eventually(t, func() bool {
		frames.WriteString(drainFrames(sink))
		return strings.Count(frames.String(), `"code":399`) == 4
	}, 2*time.Second, 10*time.Millisecond)
	require.NotContains(t, client.channels, "test")

	// A pong is not a command, so it is still handled during the deferral.
	client.mu.Lock()
	client.lastPing = time.Now().UnixNano()
	client.mu.Unlock()
	disconnect, ok := client.dispatchCommand(&protocol.Command{}, 10)
	require.Nil(t, disconnect)
	require.True(t, ok)

	held[0](RPCReply{}, nil)
	requireClosed(t, transport)
}

func TestDeferDisconnectRefusesRPCAfterDeferral(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client, _, _ := newDeferTestClient(t, node, "42")
	var rpcCalls int
	client.OnRPC(func(_ RPCEvent, cb RPCCallback) {
		rpcCalls++
		cb(RPCReply{}, nil)
	})

	client.DeferDisconnect(DisconnectForceNoReconnect)

	require.Equal(t, ErrorConnectionClosing, client.handleRPC(&protocol.RPCRequest{Method: "m"}, &protocol.Command{Id: 2}, time.Now(), nil))
	require.Equal(t, 0, rpcCalls)
}

func TestDeferDisconnectBeginDisconnectRefused(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client, transport, _ := newDeferTestClient(t, node, "42")
	var held []RPCCallback
	holdRPC(t, client, &held)

	client.DeferDisconnect(DisconnectForceNoReconnect)
	require.False(t, client.BeginDisconnect(DisconnectForceReconnect))
	requireOpen(t, transport)

	held[0](RPCReply{}, nil)
	requireClosed(t, transport)
	require.Equal(t, DisconnectForceNoReconnect.Code, transport.disconnect.Code)
}

func TestDeferDisconnectDirectDisconnectClosesAtOnce(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client, transport, _ := newDeferTestClient(t, node, "42")
	var held []RPCCallback
	holdRPC(t, client, &held)

	client.DeferDisconnect(DisconnectForceNoReconnect)
	client.Disconnect(DisconnectForceReconnect)
	requireClosed(t, transport)
	require.Equal(t, DisconnectForceReconnect.Code, transport.disconnect.Code)

	// The late callback of the RPC finds the close begun, and starts nothing.
	held[0](RPCReply{}, nil)
	require.Equal(t, DisconnectForceReconnect.Code, transport.disconnect.Code)
}

func TestDeferDisconnectKeepsFirstUnlessTerminal(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	first, _, _ := newDeferTestClient(t, node, "42")
	first.OnRPC(func(_ RPCEvent, _ RPCCallback) {})
	require.NoError(t, first.handleRPC(&protocol.RPCRequest{Method: "m"}, &protocol.Command{Id: 2}, time.Now(), nil))
	first.DeferDisconnect(DisconnectForceReconnect)
	first.DeferDisconnect(DisconnectForceNoReconnect)
	require.Equal(t, DisconnectForceNoReconnect.Code, pendingDisconnectOf(first).Code)
	first.DeferDisconnect(DisconnectForceReconnect)
	require.Equal(t, DisconnectForceNoReconnect.Code, pendingDisconnectOf(first).Code)

	second, _, _ := newDeferTestClient(t, node, "43")
	second.OnRPC(func(_ RPCEvent, _ RPCCallback) {})
	require.NoError(t, second.handleRPC(&protocol.RPCRequest{Method: "m"}, &protocol.Command{Id: 2}, time.Now(), nil))
	second.DeferDisconnect(DisconnectForceNoReconnect)
	second.DeferDisconnect(DisconnectForceReconnect)
	require.Equal(t, DisconnectForceNoReconnect.Code, pendingDisconnectOf(second).Code)
}

func TestDeferDisconnectConcurrentMergeKeepsTerminal(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client, _, _ := newDeferTestClient(t, node, "42")
	client.OnRPC(func(_ RPCEvent, _ RPCCallback) {})
	require.NoError(t, client.handleRPC(&protocol.RPCRequest{Method: "m"}, &protocol.Command{Id: 2}, time.Now(), nil))

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%2 == 0 {
				client.DeferDisconnect(DisconnectForceReconnect)
				return
			}
			client.DeferDisconnect(DisconnectForceNoReconnect)
		}()
	}
	wg.Wait()

	require.Equal(t, DisconnectForceNoReconnect.Code, pendingDisconnectOf(client).Code)
}

func TestBeginDisconnectRacesDeferDisconnect(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	for i := 0; i < 50; i++ {
		client := newTestConnectedClientV2(t, node, "42")
		var began atomic.Bool
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			began.Store(client.BeginDisconnect(DisconnectForceReconnect))
		}()
		go func() {
			defer wg.Done()
			client.DeferDisconnect(DisconnectForceNoReconnect)
		}()
		wg.Wait()

		// Exactly one of the two wins: the deferral sets the deferred flag, or BeginDisconnect starts the close.
		require.NotEqual(t, began.Load(), client.deferredClose())
		require.Eventually(t, func() bool { return isClosedClient(client) }, 2*time.Second, time.Millisecond)
	}
}

func TestBeginDisconnectRacesDeferDisconnectWithRPC(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	for i := 0; i < 50; i++ {
		client, transport, _ := newDeferTestClient(t, node, "42")
		var held []RPCCallback
		holdRPC(t, client, &held)
		require.Len(t, held, 1)

		var began atomic.Bool
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			began.Store(client.BeginDisconnect(DisconnectForceReconnect))
		}()
		go func() {
			defer wg.Done()
			client.DeferDisconnect(DisconnectForceNoReconnect)
		}()
		wg.Wait()

		if began.Load() {
			// BeginDisconnect won the race: its close starts at once, whatever the RPC in flight does.
			requireClosed(t, transport)
			require.Equal(t, DisconnectForceReconnect.Code, transport.disconnect.Code)
			held[0](RPCReply{}, nil)
			continue
		}

		// The deferral won the race: no close starts before the held RPC callback is called.
		require.True(t, client.deferredClose())
		require.False(t, isClosedClient(client))
		requireOpen(t, transport)

		held[0](RPCReply{}, nil)
		requireClosed(t, transport)
		require.Equal(t, DisconnectForceNoReconnect.Code, transport.disconnect.Code)
	}
}

func TestDeferDisconnectExpiryClosesAtOnce(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	newCtx := SetCredentials(ctx, &Credentials{UserID: "42", ExpireAt: time.Now().Unix() + 60})
	client, err := newClient(t, newCtx, node, transport)
	require.NoError(t, err)
	connectClientV2(t, client)

	var held []RPCCallback
	holdRPC(t, client, &held)
	client.OnRefresh(func(_ RefreshEvent, cb RefreshCallback) {
		cb(RefreshReply{Expired: true}, nil)
	})

	client.DeferDisconnect(DisconnectForceNoReconnect)
	requireOpen(t, transport)

	// The token expires while the RPC is in flight: the expiry closes the client at once, with its own disconnect.
	client.expire()
	requireClosed(t, transport)
	require.Equal(t, DisconnectExpired.Code, transport.disconnect.Code)

	// The late callback of the RPC finds the close begun, and does not start a second one.
	held[0](RPCReply{}, nil)
	require.Equal(t, DisconnectExpired.Code, transport.disconnect.Code)
}

func TestDeferDisconnectConcurrentRPCs(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	for i := 0; i < 20; i++ {
		client := newTestConnectedClientV2(t, node, "42")
		var closes atomic.Int64
		client.OnDisconnect(func(_ DisconnectEvent) {
			closes.Add(1)
		})
		var calls atomic.Int64
		client.OnRPC(func(_ RPCEvent, cb RPCCallback) {
			calls.Add(1)
			cb(RPCReply{}, nil)
		})

		var admitted atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 50; j++ {
					err := client.handleRPC(&protocol.RPCRequest{Method: "m"}, &protocol.Command{Id: uint32(j + 1)}, time.Now(), nil)
					if err == nil {
						admitted.Add(1)
						continue
					}
					if err != ErrorConnectionClosing {
						t.Errorf("unexpected error: %v", err)
					}
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			client.DeferDisconnect(DisconnectForceNoReconnect)
		}()
		wg.Wait()

		// Every admitted RPC ran once, and the close started once.
		require.Equal(t, admitted.Load(), calls.Load())
		require.Eventually(t, func() bool { return closes.Load() == 1 }, 2*time.Second, time.Millisecond)
		require.Equal(t, ErrorConnectionClosing, client.handleRPC(&protocol.RPCRequest{Method: "m"}, &protocol.Command{Id: 1}, time.Now(), nil))
	}
}

// newDeferHubPair connects two clients of userID on node. The first client holds an RPC, so its deferred close waits.
func newDeferHubPair(t *testing.T, node *Node, userID string, deferredLabels, otherLabels map[string]string) (*Client, *Client) {
	deferred := newTestConnectedClientV2(t, node, userID)
	other := newTestConnectedClientV2(t, node, userID)
	deferred.labels = deferredLabels
	other.labels = otherLabels
	deferred.OnRPC(func(_ RPCEvent, _ RPCCallback) {})
	require.NoError(t, deferred.handleRPC(&protocol.RPCRequest{Method: "logout"}, &protocol.Command{Id: 2}, time.Now(), nil))
	return deferred, other
}

// requireWaitsForRPC checks that the client has a deferred close, and that its close has not started.
func requireWaitsForRPC(t *testing.T, client *Client) {
	t.Helper()
	require.True(t, client.deferredClose())
	require.False(t, client.closing.Load())
}

// requireUntouched checks that the client has neither a deferred close nor a close begun.
func requireUntouched(t *testing.T, client *Client) {
	t.Helper()
	require.False(t, client.deferredClose())
	require.False(t, client.Closing())
}

func TestHubDisconnectDeferClient(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	t.Run("NoFilter", func(t *testing.T) {
		deferred, other := newDeferHubPair(t, node, "u-hub-1", nil, nil)
		require.NoError(t, node.hub.disconnect("u-hub-1", DisconnectForceNoReconnect, "", "", nil, nil, deferred.ID()))
		requireWaitsForRPC(t, deferred)
		require.Eventually(t, other.Closing, 2*time.Second, time.Millisecond)
	})

	t.Run("WhitelistedDeferClient", func(t *testing.T) {
		deferred, other := newDeferHubPair(t, node, "u-hub-2", nil, nil)
		require.NoError(t, node.hub.disconnect("u-hub-2", DisconnectForceNoReconnect, "", "", []string{deferred.ID()}, nil, deferred.ID()))
		requireUntouched(t, deferred)
		require.Eventually(t, other.Closing, 2*time.Second, time.Millisecond)
	})

	t.Run("ClientIDFilterNamesOther", func(t *testing.T) {
		deferred, other := newDeferHubPair(t, node, "u-hub-3", nil, nil)
		require.NoError(t, node.hub.disconnect("u-hub-3", DisconnectForceNoReconnect, other.ID(), "", nil, nil, deferred.ID()))
		requireUntouched(t, deferred)
		require.Eventually(t, other.Closing, 2*time.Second, time.Millisecond)
	})

	t.Run("LabelFilterMatchesDeferClient", func(t *testing.T) {
		deferred, other := newDeferHubPair(t, node, "u-hub-4", map[string]string{"region": "us-east"}, map[string]string{"region": "eu-west"})
		require.NoError(t, node.hub.disconnect("u-hub-4", DisconnectForceNoReconnect, "", "", nil, labelFilterEQ("region", "us-east"), deferred.ID()))
		requireWaitsForRPC(t, deferred)
		requireUntouched(t, other)
	})

	t.Run("LabelFilterExcludesDeferClient", func(t *testing.T) {
		deferred, other := newDeferHubPair(t, node, "u-hub-5", map[string]string{"region": "us-east"}, map[string]string{"region": "eu-west"})
		require.NoError(t, node.hub.disconnect("u-hub-5", DisconnectForceNoReconnect, "", "", nil, labelFilterEQ("region", "eu-west"), deferred.ID()))
		requireUntouched(t, deferred)
		require.Eventually(t, other.Closing, 2*time.Second, time.Millisecond)
	})
}

func TestHubDisconnectAcrossUsersDeferClient(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	deferred, other := newDeferHubPair(t, node, "u-all-a", nil, nil)
	otherUser := newTestConnectedClientV2(t, node, "u-all-b")

	require.NoError(t, node.hub.disconnectAcrossUsers(DisconnectForceNoReconnect, "", "", nil, nil, deferred.ID()))
	requireWaitsForRPC(t, deferred)
	require.Eventually(t, other.Closing, 2*time.Second, time.Millisecond)
	require.Eventually(t, otherUser.Closing, 2*time.Second, time.Millisecond)
}

func TestNodeDisconnectWithDeferClientOption(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	deferred, other := newDeferHubPair(t, node, "u-node", nil, nil)
	require.NoError(t, node.Disconnect("u-node", WithDisconnectDeferClient(deferred.ID())))
	requireWaitsForRPC(t, deferred)
	require.Eventually(t, other.Closing, 2*time.Second, time.Millisecond)
}

// newDeferSessionClient connects a unidirectional client, which gets a session ID, so the session filter can name it.
func newDeferSessionClient(t *testing.T, node *Node, userID string) *Client {
	ctx, cancelFn := context.WithCancel(context.Background())
	transport := newTestTransport(cancelFn)
	transport.setUnidirectional(true)
	transport.setProtocolVersion(ProtocolVersion2)
	client := newTestClientCustomTransport(t, ctx, node, transport, userID)
	connectClientV2(t, client)
	return client
}

func TestHubDisconnectDeferClientSessionFilter(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()

	t.Run("SessionMatchesDeferClient", func(t *testing.T) {
		deferred := newDeferSessionClient(t, node, "u-sess-1")
		other := newDeferSessionClient(t, node, "u-sess-1")
		require.NotEmpty(t, deferred.sessionID())
		require.NotEqual(t, deferred.sessionID(), other.sessionID())
		var held []RPCCallback
		holdRPC(t, deferred, &held)

		require.NoError(t, node.hub.disconnect("u-sess-1", DisconnectForceNoReconnect, "", deferred.sessionID(), nil, nil, deferred.ID()))
		requireWaitsForRPC(t, deferred)
		requireUntouched(t, other)

		held[0](RPCReply{}, nil)
		requireClosed(t, deferred.transport.(*testTransport))
	})

	t.Run("SessionExcludesDeferClient", func(t *testing.T) {
		deferred := newDeferSessionClient(t, node, "u-sess-2")
		other := newDeferSessionClient(t, node, "u-sess-2")
		var held []RPCCallback
		holdRPC(t, deferred, &held)

		// The session filter names the other connection, so the deferred one is not matched and is not deferred.
		require.NoError(t, node.hub.disconnect("u-sess-2", DisconnectForceNoReconnect, "", other.sessionID(), nil, nil, deferred.ID()))
		requireUntouched(t, deferred)
		require.Eventually(t, other.Closing, 2*time.Second, time.Millisecond)

		held[0](RPCReply{}, nil)
	})
}

func TestFinishRPCCalledTwiceKeepsRPCsAdmitted(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client, transport, _ := newDeferTestClient(t, node, "42")

	require.True(t, client.admitRPC())
	client.finishRPC()
	client.finishRPC()

	require.True(t, client.admitRPC())
	require.False(t, client.Closing())
	client.finishRPC()

	client.DeferDisconnect(DisconnectForceNoReconnect)
	requireClosed(t, transport)
}

func TestDeferDisconnectAfterCloseBegunChangesNothing(t *testing.T) {
	t.Parallel()
	node := defaultNodeNoHandlers()
	defer func() { _ = node.Shutdown(context.Background()) }()
	client, transport, _ := newDeferTestClient(t, node, "42")

	require.True(t, client.BeginDisconnect(DisconnectForceReconnect))
	client.DeferDisconnect(DisconnectForceNoReconnect)

	requireClosed(t, transport)
	require.Equal(t, DisconnectForceReconnect.Code, transport.disconnect.Code)
	if ext := client.ext.Load(); ext != nil {
		require.Nil(t, ext.deferPending.Load())
	}
}

func TestDisconnectIsTerminal(t *testing.T) {
	t.Parallel()
	tests := []struct {
		code     uint32
		terminal bool
	}{
		{code: 3499, terminal: false},
		{code: 3500, terminal: true},
		{code: 3999, terminal: true},
		{code: 4000, terminal: false},
		{code: 4499, terminal: false},
		{code: 4500, terminal: true},
		{code: 4999, terminal: true},
		{code: 5000, terminal: false},
	}
	for _, tt := range tests {
		require.Equal(t, tt.terminal, Disconnect{Code: tt.code}.IsTerminal(), "code %d", tt.code)
	}
}

// TestAdmitRPCAllocatesNothing is not parallel: testing.AllocsPerRun counts the allocations of the whole process. The
// client is bare, so no goroutine of a node or a connection allocates while it counts.
func TestAdmitRPCAllocatesNothing(t *testing.T) {
	client := &Client{}

	allocs := testing.AllocsPerRun(100, func() {
		if client.admitRPC() {
			client.finishRPC()
		}
	})
	require.Zero(t, allocs)
	require.Nil(t, client.ext.Load())
}

func BenchmarkClientRPCDeferral(b *testing.B) {
	client := &Client{}
	b.ReportAllocs()
	for range b.N {
		if client.admitRPC() {
			client.finishRPC()
		}
	}
}
