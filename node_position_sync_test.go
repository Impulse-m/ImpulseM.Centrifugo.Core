package centrifuge

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

const positionSyncTestCheckDelay = time.Minute

var errPositionSyncTestBoom = errors.New("position sync test boom")

// testClock is a goroutine-safe fake clock. Time moves only when it is set or advanced.
type testClock struct {
	unixNano atomic.Int64
}

func newTestClock(start time.Time) *testClock {
	c := &testClock{}
	c.set(start)
	return c
}

func (c *testClock) now() time.Time {
	return time.Unix(0, c.unixNano.Load())
}

func (c *testClock) set(t time.Time) {
	c.unixNano.Store(t.UnixNano())
}

func (c *testClock) advance(d time.Duration) {
	c.unixNano.Add(int64(d))
}

// metricValue returns the current value of a counter or a gauge, read the way upstream tests read metrics.
func metricValue(t testing.TB, metric prometheus.Metric) float64 {
	t.Helper()
	var pb dto.Metric
	require.NoError(t, metric.Write(&pb))
	if pb.GetCounter() != nil {
		return pb.GetCounter().GetValue()
	}
	return pb.GetGauge().GetValue()
}

// positionSyncTestStream is a stream top controlled by a test, served by TestBroker history.
type positionSyncTestStream struct {
	mu      sync.Mutex
	top     StreamPosition
	err     error
	calls   int32
	history func(_ string, _ HistoryOptions) ([]*Publication, StreamPosition, error)
}

func newPositionSyncTestStream(top StreamPosition) *positionSyncTestStream {
	s := &positionSyncTestStream{top: top}
	s.history = func(_ string, _ HistoryOptions) ([]*Publication, StreamPosition, error) {
		atomic.AddInt32(&s.calls, 1)
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.err != nil {
			return nil, StreamPosition{}, s.err
		}
		return nil, s.top, nil
	}
	return s
}

func (s *positionSyncTestStream) setTop(top StreamPosition) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.top = top
}

func (s *positionSyncTestStream) setErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *positionSyncTestStream) historyCalls() int32 {
	return atomic.LoadInt32(&s.calls)
}

// newPositionSyncTestNode returns a node with SharedPositionSync enabled for all channels. Channel medium
// clock is controlled by the returned setter so that position check intervals can be advanced in tests.
func newPositionSyncTestNode(t *testing.T, stream *positionSyncTestStream) (*Node, func(time.Time)) {
	t.Helper()
	clock := newTestClock(time.Now())
	node, err := New(Config{
		ClientChannelPositionCheckDelay: positionSyncTestCheckDelay,
		GetChannelMediumOptions: func(_ string) ChannelMediumOptions {
			return ChannelMediumOptions{SharedPositionSync: true}
		},
		Metrics: MetricsConfig{
			RegistererGatherer: prometheus.NewRegistry(),
		},
	})
	require.NoError(t, err)
	// Channel mediums take their clock from the node.
	node.nowTimeGetter = clock.now
	broker := NewTestBroker()
	broker.historyFunc = stream.history
	node.SetBroker(broker)
	require.NoError(t, node.Run())
	node.OnConnect(func(client *Client) {
		client.OnSubscribe(func(_ SubscribeEvent, cb SubscribeCallback) {
			cb(SubscribeReply{Options: SubscribeOptions{EnablePositioning: true}}, nil)
		})
	})
	t.Cleanup(func() {
		_ = node.Shutdown(context.Background())
	})
	return node, clock.set
}

// subscribePositionSyncTestClients connects and subscribes n positioned clients to ch.
func subscribePositionSyncTestClients(t *testing.T, node *Node, ch string, n int) []*Client {
	t.Helper()
	clients := make([]*Client, 0, n)
	for i := 0; i < n; i++ {
		client := newTestConnectedClientV2(t, node, strconv.Itoa(i))
		result := subscribeClientV2(t, client, ch)
		require.True(t, result.Positioned)
		clients = append(clients, client)
	}
	return clients
}

func TestSharedPositionSyncMediumCreateTeardownConcurrent(t *testing.T) {
	stream := newPositionSyncTestStream(StreamPosition{Offset: 5, Epoch: "epoch"})
	node, setClock := newPositionSyncTestNode(t, stream)
	setClock(time.Now())

	const ch = "concurrent_medium_channel"
	const numWorkers = 8
	const numIterations = 20

	clients := make([]*Client, numWorkers)
	for i := range clients {
		clients[i] = newTestClient(t, node, strconv.Itoa(i))
	}

	// Sample the gauge during the run: a channel must never have more than one medium.
	var maxMediums atomic.Int64
	stopSampling := make(chan struct{})
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		for {
			select {
			case <-stopSampling:
				return
			default:
			}
			if v := int64(metricValue(t, node.metrics.channelMediumsGauge)); v > maxMediums.Load() {
				maxMediums.Store(v)
			}
			time.Sleep(time.Millisecond)
		}
	}()

	errCh := make(chan error, numWorkers*numIterations*3)
	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func(client *Client) {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				subGen := uint64(j + 1)
				_, err := node.addSubscription(ch, subInfo{client: client, subGen: subGen})
				if err != nil {
					errCh <- err
					return
				}
				// Publications and position checks race with medium creation and teardown.
				_ = node.HandlePublication(ch, &Publication{Offset: uint64(j + 1), Data: []byte("{}")}, StreamPosition{Offset: uint64(j + 1), Epoch: "epoch"}, false, nil)
				_, err = node.checkPosition(ch, StreamPosition{Offset: 5, Epoch: "epoch"}, 0, 0, false)
				// A check right after the medium was created has nothing to compare against yet.
				if err != nil && !errors.Is(err, errPositionNotChecked) {
					errCh <- err
					return
				}
				err = node.removeSubscription(ch, client, subGen)
				if err != nil {
					errCh <- err
					return
				}
			}
		}(clients[i])
	}
	wg.Wait()
	close(stopSampling)
	<-samplerDone
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
	require.LessOrEqual(t, maxMediums.Load(), int64(1))

	// Last subscriber left the channel, medium must be torn down once the dissolver runs.
	require.Eventually(t, func() bool {
		return metricValue(t, node.metrics.channelMediumsGauge) == 0
	}, 15*time.Second, 50*time.Millisecond)
}

func TestSharedPositionSyncBrokerErrorCountedAsError(t *testing.T) {
	stream := newPositionSyncTestStream(StreamPosition{Offset: 5, Epoch: "epoch"})
	node, setClock := newPositionSyncTestNode(t, stream)
	base := time.Now()
	setClock(base)

	const ch = "error_check_channel"
	subscribePositionSyncTestClients(t, node, ch, 1)

	stream.setErr(errPositionSyncTestBoom)
	setClock(base.Add(positionSyncTestCheckDelay + time.Second))
	valid, err := node.checkPosition(ch, StreamPosition{Offset: 5, Epoch: "epoch"}, 0, 0, false)
	require.ErrorIs(t, err, errPositionSyncTestBoom)
	require.False(t, valid)
	require.Equal(t, float64(1), metricValue(t, node.metrics.positionChecksShared.failed))

	// The failed read is not retried within the interval: the position is not checked, and that is not an error.
	before := stream.historyCalls()
	valid, err = node.checkPosition(ch, StreamPosition{Offset: 5, Epoch: "epoch"}, 0, 0, false)
	require.ErrorIs(t, err, errPositionNotChecked)
	require.False(t, valid)
	require.Equal(t, before, stream.historyCalls())
	require.Equal(t, float64(1), metricValue(t, node.metrics.positionChecksShared.failed))
}

func TestPositionCheckCountersCount(t *testing.T) {
	vec := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "test_position_checks_total",
	}, []string{"result", "shared"})
	counters := newPositionCheckCounters(vec, "true")

	valid, err := counters.count(true, nil)
	require.NoError(t, err)
	require.True(t, valid)
	require.Equal(t, float64(1), metricValue(t, counters.valid))

	valid, err = counters.count(false, nil)
	require.NoError(t, err)
	require.False(t, valid)
	require.Equal(t, float64(1), metricValue(t, counters.invalid))

	valid, err = counters.count(false, errStreamWentBack)
	require.ErrorIs(t, err, errStreamWentBack)
	require.False(t, valid)
	require.Equal(t, float64(2), metricValue(t, counters.invalid))

	behind := errPositionBehind{top: StreamPosition{Offset: 7, Epoch: "epoch"}}
	valid, err = counters.count(false, behind)
	require.Equal(t, behind, err)
	require.False(t, valid)
	require.Equal(t, float64(1), metricValue(t, counters.behind))

	// Nothing was compared, so nothing is counted.
	valid, err = counters.count(false, errPositionNotChecked)
	require.ErrorIs(t, err, errPositionNotChecked)
	require.False(t, valid)
	require.Equal(t, float64(1), metricValue(t, counters.valid))
	require.Equal(t, float64(2), metricValue(t, counters.invalid))
	require.Equal(t, float64(1), metricValue(t, counters.behind))
	require.Zero(t, metricValue(t, counters.failed))

	valid, err = counters.count(false, errPositionSyncTestBoom)
	require.ErrorIs(t, err, errPositionSyncTestBoom)
	require.False(t, valid)
	require.Equal(t, float64(1), metricValue(t, counters.failed))
}
